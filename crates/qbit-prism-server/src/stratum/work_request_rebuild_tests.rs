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

/// Builds a job for every delivery and records every job it saves.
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
        Err(StratumError::backend("no shares in this test"))
    }
}

/// A difficulty other than the default startup difficulty.
const A: f64 = 0.5;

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
        let mut config = StratumConfig::default();
        // No shares are sent; keep vardiff from ever moving the difficulty.
        config.vardiff.enabled = false;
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
