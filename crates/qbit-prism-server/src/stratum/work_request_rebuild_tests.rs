//! #882: `mining.subscribe`, `mining.configure` and
//! `mining.suggest_difficulty` each asked for a new job, built and saved, even
//! when they changed nothing, so a session that looped them saved one issued
//! job per delivery. Each session here is served as a listener serves one, on
//! a paused clock, by a backend that counts the jobs it saves. The session's
//! one-second timer ticks at whole seconds from its start, so the waits below
//! end between ticks.
use super::*;
use qbit_pool_builder::{build_manifest, CoinbaseBuildRequest, WeightedEntitlement};
use std::sync::atomic::AtomicU32;
use tokio::sync::{mpsc, Notify};

// The waits below assume the one-second spacing.
const _: () = assert!(
    WORK_REQUEST_REBUILD_SPACING.as_secs() == 1 && WORK_REQUEST_REBUILD_SPACING.subsec_nanos() == 0
);

/// Held once armed: `entered` fires when a build reaches it, and the build
/// waits for `release`.
#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

/// What a build was asked for, carried to persistence as the job's context.
struct Built {
    difficulty: f64,
    generation: u64,
}

/// One saved job: its worker, the difficulty its build was asked for, the
/// version mask it was saved with and the publication it was built on.
#[derive(Clone, Debug, PartialEq)]
struct Saved {
    username: String,
    difficulty: f64,
    version_mask: u32,
    generation: u64,
}

/// Builds a job for every delivery, records every job it saves and accepts
/// every share that meets its job's target.
#[derive(Default)]
struct Counting {
    sessions: AtomicU32,
    /// The publication builds are on; the test moves it with `refresh`.
    generation: AtomicU64,
    jobs: AtomicU64,
    saved: Mutex<Vec<Saved>>,
    /// Saves still to fail, as a stalled or failed persistence does.
    fail_saves: AtomicU32,
    build_gate: Mutex<Option<Arc<Gate>>>,
    /// Every job built, by ID, so a test can solve shares for it.
    built: Mutex<HashMap<String, Job>>,
}

impl MiningBackend for Counting {
    type Context = Built;
    async fn new_session_id(&self) -> Result<SessionId, StratumError> {
        Ok((self.sessions.fetch_add(1, Ordering::SeqCst) + 1).into())
    }
    async fn authorize(&self, username: &str) -> Result<Worker, StratumError> {
        Ok(Worker {
            username: username.into(),
            payout_address: username.into(),
            worker_name: None,
            p2mr_program_hex: "ab".repeat(32),
        })
    }
    async fn build_job(
        &self,
        worker: &Worker,
        extranonce1: &str,
        difficulty: f64,
        minimum: f64,
    ) -> Result<MiningJob<Built>, StratumError> {
        // The publication the build starts on, as the coordinator's does.
        let generation = self.generation.load(Ordering::SeqCst);
        let gate = self.build_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        // A network target every difficulty below stays under, so a job's
        // share difficulty is the one its build was asked for.
        let template = json!({"version":0x20000000u32,"bits":"1d00ffff","curtime":1_700_000_000u32,
            "previousblockhash":format!("{generation:064x}"),"transactions":[]});
        let manifest = build_manifest(CoinbaseBuildRequest {
            block_height: 1 + generation,
            coinbase_value_sats: 5_000_000_000,
            entitlements: vec![WeightedEntitlement {
                recipient_id: worker.payout_address.clone(),
                order_key: worker.payout_address.clone(),
                p2mr_program_hex: worker.p2mr_program_hex.clone(),
                weight: 1,
            }],
            witness_nonce_hex: None,
            witness_merkle_leaves_hex: vec![],
            coinbase_script_sig_suffix_hex: Some(format!("{extranonce1}{}", "00".repeat(8))),
            pinned_first_output: None,
        })
        .unwrap();
        let mut wire = Job::from_manifest(
            format!("job-{}", self.jobs.fetch_add(1, Ordering::SeqCst)),
            &template,
            &manifest,
            extranonce1,
            8,
            difficulty,
            minimum,
            true,
        )
        .unwrap();
        wire.refresh_generation = generation;
        self.built
            .lock()
            .unwrap()
            .insert(wire.job_id.clone(), wire.clone());
        Ok(MiningJob {
            wire,
            context: Arc::new(Built {
                difficulty,
                generation,
            }),
        })
    }
    async fn persist_issued_job(
        &self,
        worker: &Worker,
        job: &MiningJob<Built>,
        version_mask: u32,
        _ttl: Duration,
    ) -> Result<(), StratumError> {
        if self
            .fail_saves
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(StratumError::backend("controlled persistence failure"));
        }
        self.saved.lock().unwrap().push(Saved {
            username: worker.username.clone(),
            difficulty: job.context.difficulty,
            version_mask,
            generation: job.context.generation,
        });
        Ok(())
    }
    async fn submit(
        &self,
        _worker: &Worker,
        _job: &MiningJob<Built>,
        _submission: Submission,
        _grace: StaleGrace,
    ) -> Result<(), StratumError> {
        Ok(())
    }
}

/// A difficulty other than the default startup difficulty, and others in turn.
const A: f64 = 0.5;
const B: f64 = 0.25;
const C: f64 = 0.125;
const D: f64 = 0.0625;

/// A miner's end of one session served by `serve_connection`.
struct Miner {
    backend: Arc<Counting>,
    writer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    frames: mpsc::UnboundedReceiver<Value>,
    /// Every frame the session sent, in order.
    seen: Vec<Value>,
    refresh: watch::Sender<u64>,
    _shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<()>>,
    next_id: u64,
}

impl Drop for Miner {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Miner {
    fn start() -> Self {
        Self::with(|_| {})
    }

    fn with(adjust: impl FnOnce(&mut StratumConfig)) -> Self {
        let mut config = StratumConfig::default();
        // No shares are sent; keep vardiff from ever moving the difficulty.
        config.vardiff.enabled = false;
        adjust(&mut config);
        let backend = Arc::new(Counting::default());
        let (client, server) = tokio::io::duplex(1 << 20);
        let (reader, writer) = tokio::io::split(server);
        let (refresh, refresh_receiver) = watch::channel(0);
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let task = tokio::spawn(serve_connection(
            reader,
            writer,
            backend.clone(),
            config,
            refresh_receiver,
            shutdown_receiver,
            Arc::new(crate::metrics::Metrics::default()),
        ));
        let (client_reader, writer) = tokio::io::split(client);
        let (sender, frames) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut lines = BufReader::new(client_reader).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if sender.send(serde_json::from_str(&line).unwrap()).is_err() {
                    break;
                }
            }
        });
        Self {
            backend,
            writer,
            frames,
            seen: Vec::new(),
            refresh,
            _shutdown: shutdown,
            task,
            next_id: 0,
        }
    }

    /// Send `requests` in one write, as a client that pipelines them, and
    /// return the last one's ID.
    async fn send<'a>(&mut self, requests: impl IntoIterator<Item = (&'a str, Value)>) -> u64 {
        let mut bytes = Vec::new();
        for (method, params) in requests {
            self.next_id += 1;
            let request = json!({"id":self.next_id,"method":method,"params":params});
            bytes.extend_from_slice(format!("{request}\n").as_bytes());
        }
        self.writer.write_all(&bytes).await.unwrap();
        self.next_id
    }

    /// Read frames until one matches `wanted`, and return it. The clock moves
    /// on only while the session has nothing to do.
    async fn until(&mut self, wanted: impl Fn(&Value) -> bool) -> Value {
        loop {
            let frame = timeout(Duration::from_secs(60), self.frames.recv())
                .await
                .expect("the session never sent the frame this test waits for")
                .expect("the session ended");
            self.seen.push(frame.clone());
            if wanted(&frame) {
                return frame;
            }
        }
    }

    async fn answer(&mut self, id: u64) -> Value {
        let answer = self.until(|frame| frame["id"] == id).await;
        assert!(answer["error"].is_null(), "{answer}");
        answer
    }

    async fn notify(&mut self) -> Value {
        self.until(|frame| frame["method"] == "mining.notify").await
    }

    /// Let `seconds` pass on the paused clock, then take what was sent.
    async fn wait(&mut self, seconds: f64) {
        tokio::time::sleep(Duration::from_secs_f64(seconds)).await;
        self.settle().await;
    }

    /// Take what the session sent once it has nothing left to do. The clock
    /// moves by a millisecond only once every task is idle.
    async fn settle(&mut self) {
        tokio::time::sleep(Duration::from_millis(1)).await;
        while let Ok(frame) = self.frames.try_recv() {
            self.seen.push(frame);
        }
    }

    async fn subscribe(&mut self) -> String {
        let id = self.send([("mining.subscribe", json!([]))]).await;
        let answer = self.answer(id).await;
        answer["result"][1].as_str().unwrap().into()
    }

    async fn authorize(&mut self, username: &str) {
        let id = self
            .send([("mining.authorize", json!([username, "x"]))])
            .await;
        assert_eq!(self.answer(id).await["result"], true);
    }

    /// Subscribe and authorize, then read the first job.
    async fn login(&mut self) -> String {
        let extranonce1 = self.subscribe().await;
        self.authorize("miner.one").await;
        self.notify().await;
        assert_eq!(self.saved().len(), 1, "login saves the first job");
        extranonce1
    }

    fn saved(&self) -> Vec<Saved> {
        self.backend.saved.lock().unwrap().clone()
    }

    /// The difficulty of the last `mining.set_difficulty` received.
    fn last_difficulty(&self) -> f64 {
        self.seen
            .iter()
            .rev()
            .find(|frame| frame["method"] == "mining.set_difficulty")
            .and_then(|frame| frame["params"][0].as_f64())
            .unwrap()
    }

    fn notifications(&self) -> usize {
        self.seen
            .iter()
            .filter(|frame| frame["method"] == "mining.notify")
            .count()
    }

    /// A share for job `job_id` that meets its share target, searching
    /// nonces from `nonce` on.
    fn share(&self, job_id: &str, nonce: &mut u32) -> (&'static str, Value) {
        let job = self.backend.built.lock().unwrap()[job_id].clone();
        let extranonce2 = "00".repeat(job.extranonce2_size);
        let ntime = format!("{:08x}", job.ntime);
        loop {
            let tried = format!("{:08x}", *nonce);
            *nonce += 1;
            let submission = job
                .assemble_submission(&extranonce2, &ntime, &tried, None, 0)
                .unwrap();
            if submission.share_pass {
                return (
                    "mining.submit",
                    json!(["miner.one", job_id, extranonce2, ntime, tried]),
                );
            }
        }
    }
}

/// Vardiff on, converging after two shares: a session's first shares, sent at
/// once, step its difficulty up.
fn vardiff_converging(config: &mut StratumConfig) {
    config.vardiff.enabled = true;
    config.vardiff.initial_min_shares = 2;
    config.vardiff.initial_min_seconds = 1e-9;
}

fn suggest(difficulty: f64) -> (&'static str, Value) {
    ("mining.suggest_difficulty", json!([difficulty]))
}

fn configure(mask: u32) -> (&'static str, Value) {
    (
        "mining.configure",
        json!([["version-rolling"], {"version-rolling.mask": format!("{mask:08x}")}]),
    )
}

/// Whether a share difficulty the job announced is the one `asked` for: a
/// job's share target is derived from the difficulty, so its exact value may
/// differ in the last bits.
fn announced(difficulty: f64, asked: f64) -> bool {
    (difficulty - asked).abs() <= asked * 1e-9
}

/// T1. Only the first suggestion changes the difficulty; the 99 repeats
/// change nothing, so nothing is built or saved for them. Before #882 each
/// saved a job.
#[tokio::test(start_paused = true)]
async fn an_unchanged_difficulty_suggestion_builds_and_saves_nothing() {
    let mut miner = Miner::start();
    miner.login().await;
    let last = miner.send((0..100).map(|_| suggest(A))).await;
    miner.answer(last).await;
    miner.wait(3.5).await;
    let saved = miner.saved();
    assert_eq!(
        saved.len(),
        2,
        "100 identical suggestions saved {} jobs, not 1",
        saved.len() - 1
    );
    assert_eq!(saved[1].difficulty, A);
    assert_eq!(miner.notifications(), 2);
    assert!(announced(miner.last_difficulty(), A));
}

/// T2. Suggestions that keep changing the difficulty are applied at once the
/// first time; the rest are carried by one later rebuild, with the session's
/// values when it starts, not when they arrived. The spacing runs from the
/// start of the rebuild that carried the first change, here 0.3 s past one of
/// the timer's ticks, as in production: the next change is built at the
/// first tick at least a second after that, 1.7 s after it.
#[tokio::test(start_paused = true)]
async fn changed_suggestions_coalesce_to_one_rebuild_per_spacing_with_the_last_value() {
    let mut miner = Miner::start();
    miner.login().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let last = miner
        .send(
            (0..99)
                .map(|i| suggest(if i % 2 == 0 { A } else { B }))
                .chain([suggest(C)]),
        )
        .await;
    miner.answer(last).await;
    miner.wait(0.2).await;
    let saved = miner.saved();
    assert_eq!(
        saved.len(),
        2,
        "100 changing suggestions saved {} jobs at once, not 1",
        saved.len() - 1
    );
    assert_eq!(
        saved[1].difficulty, A,
        "the first change is applied at once"
    );
    let last = miner.send([suggest(D)]).await;
    miner.answer(last).await;
    // Past the tick 0.7 s after the first change's rebuild started.
    miner.wait(0.75).await;
    assert_eq!(
        miner.saved().len(),
        2,
        "a change was built within the spacing"
    );
    // Past the tick 1.7 s after it.
    miner.wait(1.0).await;
    let saved = miner.saved();
    assert_eq!(
        saved.len(),
        3,
        "the changes after the first were not carried by exactly one rebuild at the timer"
    );
    assert_eq!(saved[2].difficulty, D, "the rebuild carried an older value");
    assert!(announced(miner.last_difficulty(), D));
    miner.wait(2.5).await;
    assert_eq!(miner.saved().len(), 3, "nothing was left to rebuild");
}

/// T3. A suggestion that changes nothing leaves a rebuild already owed in
/// place: here a publication seen while a delivery was in flight.
#[tokio::test(start_paused = true)]
async fn a_no_op_suggestion_keeps_a_rebuild_already_owed() {
    let mut miner = Miner::start();
    miner.login().await;
    let changed = miner.send([suggest(A)]).await;
    miner.answer(changed).await;
    miner.notify().await;
    let gate = Arc::new(Gate::default());
    *miner.backend.build_gate.lock().unwrap() = Some(gate.clone());
    miner.backend.generation.store(1, Ordering::SeqCst);
    miner.refresh.send(1).unwrap();
    gate.entered.notified().await;
    // While generation 1 is built: generation 2 is published, and a same
    // value suggestion is held for the delivery. One write: the session
    // takes the publication before it reads the probe, answers the probe
    // during the delivery and holds the suggestion, all before this test
    // reads the probe's answer.
    miner.backend.generation.store(2, Ordering::SeqCst);
    miner.refresh.send(2).unwrap();
    let unchanged = miner
        .send([("mining.get_health", json!([])), suggest(A)])
        .await;
    miner.answer(unchanged - 1).await;
    gate.release.notify_one();
    miner.answer(unchanged).await;
    assert_eq!(
        miner.notifications(),
        3,
        "the suggestion was not held for the delivery of generation 1"
    );
    miner.settle().await;
    let saved = miner.saved();
    assert_eq!(
        saved
            .iter()
            .map(|saved| saved.generation)
            .collect::<Vec<_>>(),
        [0, 0, 1, 2],
        "the publication owed before the unchanged suggestion was dropped"
    );
}

/// T4. A rebuild that waits out the spacing starts on the session's own
/// timer, with no other frame to wake the session: at the first tick at
/// least a second after the last such rebuild started, so within two seconds
/// of it. That rebuild starts here 0.3 s past a tick, as in production.
#[tokio::test(start_paused = true)]
async fn a_deferred_rebuild_starts_on_the_timer_without_another_event() {
    let mut miner = Miner::start();
    miner.login().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let started = tokio::time::Instant::now();
    let first = miner.send([suggest(A)]).await;
    miner.answer(first).await;
    miner.notify().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let second = miner.send([suggest(B)]).await;
    miner.answer(second).await;
    miner.settle().await;
    assert_eq!(miner.saved().len(), 2, "the second change was not deferred");
    miner.notify().await;
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_secs(1) && waited <= Duration::from_secs(2),
        "the deferred rebuild started {waited:?} after the last one, not at the first tick past the spacing"
    );
    assert_eq!(miner.saved().last().unwrap().difficulty, B);
}

/// T5. A repeated subscribe is answered with the session's extranonce1 and
/// allocates nothing; the work it asks for is rebuilt at most once per
/// spacing.
#[tokio::test(start_paused = true)]
async fn a_repeated_subscribe_keeps_its_extranonce_and_rebuilds_at_most_once_per_spacing() {
    let mut miner = Miner::start();
    let extranonce1 = miner.login().await;
    let last = miner
        .send((0..50).map(|_| ("mining.subscribe", json!([]))))
        .await;
    miner.answer(last).await;
    for answer in miner.seen.iter().filter(|frame| frame["result"].is_array()) {
        assert_eq!(answer["result"][1], extranonce1.as_str(), "{answer}");
    }
    assert_eq!(miner.backend.sessions.load(Ordering::SeqCst), 1);
    miner.wait(3.5).await;
    assert_eq!(
        miner.saved().len(),
        3,
        "50 repeated subscribes did not save exactly one job at once and one at the timer"
    );
}

/// T6. A repeated `mining.configure`, or one whose mask negotiates the same
/// mask within the server's, changes nothing and saves nothing; a new mask is
/// saved with the job that carries it.
#[tokio::test(start_paused = true)]
async fn a_repeated_configure_with_the_same_mask_saves_nothing_and_a_new_mask_is_saved_with_its_job(
) {
    // The miner's mask, wider than the server's, so the mask negotiated for
    // it differs from it, and then a narrower one.
    const FIRST: u32 = 0xffff_ffff;
    const SECOND: u32 = 0x0000_e000;
    let negotiated = codec::VERSION_ROLLING_MASK;
    let mut miner = Miner::start();
    let id = miner.send([configure(FIRST)]).await;
    assert_eq!(
        miner.answer(id).await["result"]["version-rolling.mask"],
        format!("{negotiated:08x}")
    );
    miner.login().await;
    assert_eq!(miner.saved()[0].version_mask, negotiated);
    // The same mask, and another that negotiates the same one.
    let last = miner
        .send((0..50).map(|i| configure(if i % 2 == 0 { FIRST } else { negotiated })))
        .await;
    miner.answer(last).await;
    miner.wait(3.5).await;
    assert_eq!(
        miner.saved().len(),
        1,
        "50 configures negotiating the mask already in use saved jobs"
    );
    let id = miner.send([configure(SECOND)]).await;
    assert_eq!(
        miner.answer(id).await["result"]["version-rolling.mask"],
        format!("{SECOND:08x}")
    );
    miner.notify().await;
    let saved = miner.saved();
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[1].version_mask, SECOND);
}

/// T7. A first job never waits for the spacing, whichever of subscribe and
/// authorize comes second, and neither does the change a first suggestion
/// after it asks for. An authorize, budgeted on its own, never waits either:
/// a new worker must not mine on the previous worker's job.
#[tokio::test(start_paused = true)]
async fn first_jobs_and_authorize_are_never_deferred() {
    for subscribe_first in [true, false] {
        let mut miner = Miner::start();
        let start = tokio::time::Instant::now();
        if subscribe_first {
            miner.subscribe().await;
            miner.authorize("miner.one").await;
        } else {
            miner.authorize("miner.one").await;
            miner.subscribe().await;
        }
        miner.notify().await;
        let id = miner.send([suggest(A)]).await;
        miner.answer(id).await;
        miner.notify().await;
        let id = miner.send([suggest(B)]).await;
        miner.answer(id).await;
        // Without moving the clock: a rebuild started now would be saved.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert_eq!(miner.saved().len(), 2, "the second change was not deferred");
        miner.authorize("miner.two").await;
        miner.notify().await;
        assert_eq!(
            start.elapsed(),
            Duration::ZERO,
            "a first job, a first change or an authorize waited for the clock"
        );
        let saved = miner.saved();
        assert_eq!(saved.len(), 3);
        assert_eq!(saved[2].username, "miner.two");
        assert_eq!(
            saved[2].difficulty, B,
            "the authorize's job carried the deferred change"
        );
        miner.wait(2.5).await;
        assert_eq!(
            miner.saved().len(),
            3,
            "the carried change was rebuilt again"
        );
    }
}

/// The retry after a failed delivery (a persistence that failed, or a
/// delivery past its deadline) is never held to the spacing, and when it
/// carries no change a work request asked for, it does not start the spacing
/// either.
#[tokio::test(start_paused = true)]
async fn a_retry_after_a_failed_delivery_is_neither_delayed_nor_charged() {
    let mut miner = Miner::start();
    miner.login().await;
    let start = tokio::time::Instant::now();
    // A change whose delivery fails is retried on the next event, here a
    // request that changes nothing, not after the spacing.
    miner.backend.fail_saves.store(1, Ordering::SeqCst);
    let id = miner.send([suggest(A)]).await;
    miner.answer(id).await;
    miner.settle().await;
    assert_eq!(miner.saved().len(), 1, "a failed save saved a job");
    let id = miner
        .send([("mining.extranonce.subscribe", json!([]))])
        .await;
    miner.answer(id).await;
    miner.notify().await;
    assert_eq!(start.elapsed(), Duration::from_millis(1));
    assert_eq!(miner.saved()[1].difficulty, A);
    // A publication's delivery that fails, and its retry, start no spacing:
    // past the first change's, the next change is applied at once.
    miner.wait(1.5).await;
    miner.backend.fail_saves.store(1, Ordering::SeqCst);
    miner.backend.generation.store(1, Ordering::SeqCst);
    miner.refresh.send(1).unwrap();
    miner.settle().await;
    let id = miner
        .send([("mining.extranonce.subscribe", json!([]))])
        .await;
    miner.answer(id).await;
    miner.notify().await;
    let saved = miner.saved();
    assert_eq!(saved.len(), 3);
    assert_eq!(saved[2].generation, 1);
    let retried = tokio::time::Instant::now();
    let id = miner.send([suggest(B)]).await;
    miner.answer(id).await;
    miner.notify().await;
    assert_eq!(
        retried.elapsed(),
        Duration::ZERO,
        "the retry of a publication started the spacing"
    );
    assert_eq!(miner.saved()[3].difficulty, B);
}

/// A version-rolling mask that grants bits the newest job lacks, a session's
/// first included, is built at once, even right after another work request's
/// rebuild: a share rolled with those bits is refused on that job. A narrower
/// mask waits out the spacing like any other change, and such grants are
/// themselves at most one a second, so a client alternating masks, nested or
/// not, still saves at most about two jobs a second.
#[tokio::test(start_paused = true)]
async fn a_mask_that_grants_new_bits_is_built_at_once() {
    const WIDE: u32 = 0x0000_e000;
    const NARROW: u32 = 0x0000_6000;
    let mut miner = Miner::start();
    miner.login().await;
    assert_eq!(miner.saved()[0].version_mask, 0);
    let start = tokio::time::Instant::now();
    let id = miner.send([suggest(A)]).await;
    miner.answer(id).await;
    miner.notify().await;
    let id = miner.send([configure(WIDE)]).await;
    miner.answer(id).await;
    miner.notify().await;
    assert_eq!(
        start.elapsed(),
        Duration::ZERO,
        "the session's first mask waited for the spacing"
    );
    assert_eq!(miner.saved()[2].version_mask, WIDE);
    let id = miner.send([configure(NARROW)]).await;
    miner.answer(id).await;
    miner.settle().await;
    assert_eq!(miner.saved().len(), 3, "a narrower mask was not deferred");
    miner.wait(2.5).await;
    assert_eq!(miner.saved()[3].version_mask, NARROW);
    let widened = tokio::time::Instant::now();
    let id = miner.send([configure(WIDE)]).await;
    miner.answer(id).await;
    miner.notify().await;
    assert_eq!(
        widened.elapsed(),
        Duration::ZERO,
        "a mask granting bits the newest job lacks waited for the spacing"
    );
    let saved = miner.saved();
    assert_eq!(saved.len(), 5);
    assert_eq!(saved[4].version_mask, WIDE);
    let last = miner
        .send((0..50).map(|i| configure(if i % 2 == 0 { NARROW } else { WIDE })))
        .await;
    miner.answer(last).await;
    miner.wait(3.5).await;
    let alternating = miner.saved().len() - 5;
    assert!(
        alternating <= 4,
        "50 alternating masks saved {alternating} jobs in 3.5 s"
    );
    // Masks that do not nest each grant a bit the newest job lacks.
    let before = miner.saved().len();
    let started = tokio::time::Instant::now();
    for i in 0..60 {
        let mask = if i % 2 == 0 { 0x0000_2000 } else { 0x0000_4000 };
        let id = miner.send([configure(mask)]).await;
        miner.answer(id).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    miner.settle().await;
    let disjoint = miner.saved().len() - before;
    let seconds = started.elapsed().as_secs_f64().ceil() as usize;
    assert!(
        disjoint <= 2 * seconds + 2,
        "60 alternating disjoint masks saved {disjoint} jobs in {seconds} s"
    );
    // A grant held back is still built, with the last mask sent.
    miner.wait(2.0).await;
    assert_eq!(miner.saved().last().unwrap().version_mask, 0x0000_4000);
}

/// A rebuild owed for a repeated subscribe or a narrower mask carries no new
/// difficulty, so vardiff still retargets while it is owed: a client that
/// keeps re-subscribing does not hold its difficulty still.
#[tokio::test(start_paused = true)]
async fn a_rebuild_owed_without_a_difficulty_change_does_not_hold_off_a_retarget() {
    let mut miner = Miner::with(vardiff_converging);
    miner.login().await;
    let start_difficulty = miner.last_difficulty();
    let id = miner.send([("mining.subscribe", json!([]))]).await;
    miner.answer(id).await;
    let job = miner.notify().await["params"][0]
        .as_str()
        .unwrap()
        .to_owned();
    let id = miner.send([("mining.subscribe", json!([]))]).await;
    miner.answer(id).await;
    let start = tokio::time::Instant::now();
    let mut nonce = 0;
    for _ in 0..2 {
        let share = miner.share(&job, &mut nonce);
        let id = miner.send([share]).await;
        assert_eq!(miner.answer(id).await["result"], true);
    }
    miner.notify().await;
    assert_eq!(
        start.elapsed(),
        Duration::ZERO,
        "the retarget waited for the rebuild the subscribe owes"
    );
    assert!(
        miner.last_difficulty() > start_difficulty,
        "the shares earned no retarget"
    );
}

/// A difficulty a suggestion changed, which no job has announced yet, is not
/// stepped from by a retarget: the miner's shares meanwhile were mined at the
/// previous one. The owed rebuild carries the suggested difficulty as it was
/// suggested, also when its first delivery fails and is retried.
#[tokio::test(start_paused = true)]
async fn a_retarget_waits_for_an_owed_difficulty_change() {
    const FIRST: f64 = 1e-8;
    const SECOND: f64 = 2e-8;
    for fail_its_delivery in [false, true] {
        let mut miner = Miner::with(vardiff_converging);
        miner.login().await;
        let id = miner.send([suggest(FIRST)]).await;
        miner.answer(id).await;
        let job = miner.notify().await["params"][0]
            .as_str()
            .unwrap()
            .to_owned();
        let id = miner.send([suggest(SECOND)]).await;
        miner.answer(id).await;
        if fail_its_delivery {
            miner.backend.fail_saves.store(1, Ordering::SeqCst);
        }
        let mut nonce = 0;
        for _ in 0..2 {
            let share = miner.share(&job, &mut nonce);
            let id = miner.send([share]).await;
            assert_eq!(miner.answer(id).await["result"], true);
        }
        miner
            .until(|frame| frame["method"] == "mining.set_difficulty")
            .await;
        assert!(
            announced(miner.last_difficulty(), SECOND),
            "a retarget stepped from a difficulty the miner was never sent \
             (its delivery failed first: {fail_its_delivery}): {}",
            miner.last_difficulty()
        );
        assert_eq!(miner.backend.fail_saves.load(Ordering::SeqCst), 0);
    }
}

/// The retry after a delivery that failed at its deadline is not held to the
/// spacing and does not start it: the deadline failure is retried at the
/// next event, here a frame that changes nothing before the timer's next
/// tick, and once a second has passed since the failed delivery started, a
/// change is built at once.
#[tokio::test(start_paused = true)]
async fn a_retry_after_a_delivery_deadline_is_neither_delayed_nor_charged() {
    let mut miner = Miner::with(|config| config.initial_job_timeout_seconds = 0.5);
    miner.login().await;
    // The change's build stalls: its delivery fails at 0.5 s.
    let gate = Arc::new(Gate::default());
    *miner.backend.build_gate.lock().unwrap() = Some(gate.clone());
    let start = tokio::time::Instant::now();
    let id = miner.send([suggest(A)]).await;
    miner.answer(id).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let id = miner
        .send([("mining.extranonce.subscribe", json!([]))])
        .await;
    miner.answer(id).await;
    miner.notify().await;
    assert_eq!(
        start.elapsed(),
        Duration::from_millis(600),
        "the retry after the deadline waited for the spacing"
    );
    let saved = miner.saved();
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[1].difficulty, A);
    tokio::time::sleep(Duration::from_millis(600)).await;
    let retried = tokio::time::Instant::now();
    let id = miner.send([suggest(B)]).await;
    miner.answer(id).await;
    miner.notify().await;
    assert_eq!(
        retried.elapsed(),
        Duration::ZERO,
        "the retry after the deadline started the spacing"
    );
    assert_eq!(miner.saved()[2].difficulty, B);
}
