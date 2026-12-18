use qbit_pool_builder::{build_manifest, CoinbaseBuildRequest, WeightedEntitlement};
use qbit_prism_server::{
    codec::{Job, JobKind, Submission},
    stratum::*,
};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{
        tcp::{OwnedReadHalf, OwnedWriteHalf},
        TcpListener, TcpStream,
    },
    sync::watch,
    time::timeout,
};
#[path = "support/pool_fee.rs"]
mod pool_fee;

type StoredMockJob = (MiningJob<()>, Worker, u32, Instant);
type MockDifficulties = Mutex<HashMap<(String, String), (f64, Instant)>>;

#[derive(Default)]
struct Backend {
    sessions: AtomicU32,
    generation: AtomicU64,
    payout_revision: AtomicU64,
    jobs: AtomicU64,
    shares: Mutex<HashSet<String>>,
    credited_workers: Mutex<Vec<String>>,
    grace: Mutex<Vec<bool>>,
    /// The kind of every job that reached `submit`, in order (#478).
    kinds: Mutex<Vec<JobKind>>,
    stored: Mutex<HashMap<String, StoredMockJob>>,
    hints: MockDifficulties,
    ready: AtomicBool,
    network_bits: AtomicU32,
    fail_builds: AtomicU32,
    hint_reads_unavailable: AtomicBool,
    submit_gate: Mutex<Option<Arc<observability::Gate>>>,
    submit_error: Mutex<Option<StratumError>>,
    build_gate: Mutex<Option<Arc<observability::Gate>>>,
    hint_gate: Mutex<Option<Arc<observability::Gate>>>,
    /// Holds the next `authorize` until released (#933).
    authorize_gate: Mutex<Option<Arc<observability::Gate>>>,
    authorize_calls: AtomicU32,
    resume_calls: AtomicU32,
}

impl MiningBackend for Backend {
    async fn observed_tip_hint(&self) -> Option<RetentionTip> {
        let generation = self.generation.load(Ordering::SeqCst);
        Some(RetentionTip {
            hash: format!("{generation:064x}"),
            parent: None,
            transitioned: generation > 0,
        })
    }
    type Context = ();
    async fn health_ready(&self) -> bool {
        self.ready.load(Ordering::Relaxed)
    }
    async fn worker_difficulty(
        &self,
        listener: &str,
        worker: &Worker,
        ttl: u64,
    ) -> anyhow::Result<Option<(f64, Duration)>> {
        anyhow::ensure!(
            !self.hint_reads_unavailable.load(Ordering::Relaxed),
            "hint store unavailable"
        );
        Ok(self
            .hints
            .lock()
            .unwrap()
            .get(&(listener.into(), worker.username.clone()))
            .filter(|(_, at)| at.elapsed() <= Duration::from_secs(ttl))
            .map(|(difficulty, at)| (*difficulty, at.elapsed())))
    }
    async fn remember_worker_difficulty(
        &self,
        listener: &str,
        worker: &Worker,
        difficulty: f64,
        evidence: Option<&str>,
        downward: bool,
    ) -> anyhow::Result<()> {
        let gate = self.hint_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait().await;
        }
        let mut hints = self.hints.lock().unwrap();
        let key = (listener.into(), worker.username.clone());
        if downward {
            if let Some((old, _)) = hints.get_mut(&key) {
                *old = old.min(difficulty);
            }
        } else if evidence.is_some() {
            hints.insert(key, (difficulty, Instant::now()));
        }
        Ok(())
    }
    async fn new_session_id(&self) -> Result<qbit_prism_server::ledger::SessionId, StratumError> {
        Ok((self.sessions.fetch_add(1, Ordering::Relaxed) + 1).into())
    }
    async fn authorize(&self, username: &str) -> Result<Worker, StratumError> {
        self.authorize_calls.fetch_add(1, Ordering::SeqCst);
        let gate = self.authorize_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait().await;
        }
        if !username.starts_with("miner") {
            return Err(StratumError::new(
                20,
                "invalid payout",
                "unauthorized-worker",
            ));
        }
        Ok(Worker {
            username: username.into(),
            payout_address: username.split('.').next().unwrap().into(),
            worker_name: username.split_once('.').map(|(_, w)| w.into()),
            p2mr_program_hex: "ab".repeat(32),
        })
    }
    async fn build_job(
        &self,
        worker: &Worker,
        extranonce1: &str,
        difficulty: f64,
        minimum: f64,
    ) -> Result<MiningJob<()>, StratumError> {
        if self
            .fail_builds
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err(StratumError::backend("temporary builder failure"));
        }
        let gate = self.build_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait().await;
        }
        let generation = self.generation.load(Ordering::SeqCst);
        let bits = self.network_bits.load(Ordering::Relaxed);
        let bits = if bits == 0 { 0x207fffff } else { bits };
        let template = json!({"version":0x20000000u32,"bits":format!("{bits:08x}"),"curtime":1_700_000_000u32,"previousblockhash":format!("{generation:064x}"),"transactions":[]});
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
        let mut job = Job::from_manifest(
            format!("job-{}", self.jobs.fetch_add(1, Ordering::Relaxed)),
            &template,
            &manifest,
            extranonce1,
            8,
            difficulty,
            minimum,
            true,
        )
        .unwrap();
        job.refresh_generation = generation;
        job.payout_revision = self.payout_revision.load(Ordering::Relaxed) as i64;
        Ok(MiningJob {
            wire: job,
            context: Arc::new(()),
        })
    }
    async fn submit(
        &self,
        worker: &Worker,
        job: &MiningJob<()>,
        submission: Submission,
        grace: StaleGrace,
    ) -> Result<(), StratumError> {
        let gate = self.submit_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait().await;
        }
        self.kinds.lock().unwrap().push(job.wire.kind);
        if let Some(error) = self.submit_error.lock().unwrap().take() {
            return Err(error);
        }
        let tip = format!("{:064x}", self.generation.load(Ordering::SeqCst));
        let grace = grace.eligible_for(&tip);
        if job.wire.previousblockhash != tip && !grace {
            return Err(StratumError::new(21, "stale job", "stale-job"));
        }
        if !submission.share_pass && !submission.block_pass {
            return Err(StratumError::new(
                23,
                "low difficulty share",
                "low-difficulty",
            ));
        }
        if !self
            .shares
            .lock()
            .unwrap()
            .insert(submission.block_hash_hex)
        {
            return Err(StratumError::new(22, "duplicate share", "duplicate-share"));
        }
        self.credited_workers
            .lock()
            .unwrap()
            .push(worker.username.clone());
        self.grace.lock().unwrap().push(grace);
        Ok(())
    }
    async fn persist_issued_job(
        &self,
        worker: &Worker,
        job: &MiningJob<()>,
        mask: u32,
        ttl: Duration,
    ) -> Result<(), StratumError> {
        self.stored.lock().unwrap().insert(
            job.wire.job_id.clone(),
            (job.clone(), worker.clone(), mask, Instant::now() + ttl),
        );
        Ok(())
    }
    async fn resume_job(
        &self,
        worker: &Worker,
        id: &str,
    ) -> Result<Option<MiningJob<()>>, StratumError> {
        self.resume_calls.fetch_add(1, Ordering::SeqCst);
        let stored = self.stored.lock().unwrap();
        let Some((job, original, mask, expires)) = stored.get(id) else {
            return Ok(None);
        };
        if worker.username != original.username
            || Instant::now() >= *expires
            || job.wire.previousblockhash
                != format!("{:064x}", self.generation.load(Ordering::SeqCst))
            || job.wire.payout_revision != self.payout_revision.load(Ordering::Relaxed) as i64
        {
            return Ok(None);
        }
        let mut job = job.clone();
        job.wire.version_mask = *mask;
        job.wire.resume_expires_at = Some(*expires);
        Ok(Some(job))
    }
}

struct Client {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    extranonce1: String,
    notify: Value,
    difficulty: f64,
}
impl Client {
    async fn connect(address: std::net::SocketAddr) -> Self {
        let (reader, writer) = TcpStream::connect(address).await.unwrap().into_split();
        Self {
            reader: BufReader::new(reader),
            writer,
            extranonce1: String::new(),
            notify: Value::Null,
            difficulty: 0.0,
        }
    }
    async fn send(&mut self, value: Value) {
        self.writer
            .write_all(format!("{value}\n").as_bytes())
            .await
            .unwrap();
    }
    async fn read(&mut self) -> Value {
        let mut line = String::new();
        assert!(
            timeout(Duration::from_secs(5), self.reader.read_line(&mut line))
                .await
                .unwrap()
                .unwrap()
                > 0
        );
        let value: Value = serde_json::from_str(&line).unwrap();
        if value["method"] == "mining.set_difficulty" {
            self.difficulty = value["params"][0].as_f64().unwrap();
        }
        value
    }
    async fn request_health(&mut self, id: u64) -> Value {
        self.send(json!({"id":id,"method":"mining.get_health","params":[]}))
            .await;
        self.response(id).await
    }
    /// A well-formed submit for a job this session was never issued.
    fn unknown_job_submit(&self, id: u64, username: &str, job_id: &str) -> Value {
        json!({"id":id,"method":"mining.submit","params":[username,job_id,"0".repeat(16),"00000000","00000000"]})
    }
    async fn request_submit(&mut self, id: u64, username: &str, job_id: &str) -> Value {
        let request = self.unknown_job_submit(id, username, job_id);
        self.send(request).await;
        self.response(id).await
    }
    /// Read every remaining response and require the listener to close. The
    /// error answer that names a spent budget arrives before the close.
    async fn expect_closed(&mut self) -> Vec<Value> {
        let mut seen = Vec::new();
        loop {
            let mut line = String::new();
            let read = timeout(Duration::from_secs(5), self.reader.read_line(&mut line))
                .await
                .expect("the listener never closed the connection")
                .unwrap();
            if read == 0 {
                return seen;
            }
            seen.push(serde_json::from_str(&line).unwrap());
        }
    }
    async fn response(&mut self, id: u64) -> Value {
        loop {
            let value = self.read().await;
            if value["id"] == id {
                return value;
            }
        }
    }
    async fn next_job(&mut self) {
        loop {
            let value = self.read().await;
            if value["method"] == "mining.notify" {
                self.notify = value;
                break;
            }
        }
    }
    async fn login(&mut self, username: &str) {
        self.send(json!({"id":1,"method":"mining.subscribe","params":[]}))
            .await;
        self.extranonce1 = self.response(1).await["result"][1].as_str().unwrap().into();
        self.send(json!({"id":2,"method":"mining.authorize","params":[username,"x"]}))
            .await;
        assert_eq!(self.response(2).await["result"], true);
        self.next_job().await;
    }
    fn solved_submit(&self, id: u64, username: &str, nonce_start: u32) -> Value {
        self.solved_submit_version(id, username, nonce_start, None)
    }
    fn solved_share(&self, id: u64, username: &str, nonce_start: u32) -> Value {
        let p = self.notify["params"].as_array().unwrap();
        let coinbase = hex::decode(format!(
            "{}{}0000000000000000{}",
            p[2].as_str().unwrap(),
            self.extranonce1,
            p[3].as_str().unwrap()
        ))
        .unwrap();
        let merkle = qbit_prism_server::codec::double_sha256(&coinbase);
        let mut previous = hex::decode(p[1].as_str().unwrap()).unwrap();
        for word in previous.as_chunks_mut::<4>().0 {
            word.reverse();
        }
        let target = qbit_prism_server::codec::difficulty_target(self.difficulty).unwrap();
        for nonce in nonce_start..nonce_start + 100_000 {
            let header = [
                u32::from_str_radix(p[5].as_str().unwrap(), 16)
                    .unwrap()
                    .to_le_bytes()
                    .as_slice(),
                previous.as_slice(),
                merkle.as_slice(),
                u32::from_str_radix(p[7].as_str().unwrap(), 16)
                    .unwrap()
                    .to_le_bytes()
                    .as_slice(),
                u32::from_str_radix(p[6].as_str().unwrap(), 16)
                    .unwrap()
                    .to_le_bytes()
                    .as_slice(),
                nonce.to_le_bytes().as_slice(),
            ]
            .concat();
            if num_bigint::BigUint::from_bytes_le(&qbit_prism_server::codec::double_sha256(&header))
                <= target
            {
                return json!({"id":id,"method":"mining.submit","params":[username,p[0],"0000000000000000",p[7],format!("{nonce:08x}")]});
            }
        }
        panic!("constrained share proof not found");
    }
    fn solved_submit_version(
        &self,
        id: u64,
        username: &str,
        nonce_start: u32,
        version_bits: Option<u32>,
    ) -> Value {
        let p = self.notify["params"].as_array().unwrap();
        let coinbase = hex::decode(format!(
            "{}{}0000000000000000{}",
            p[2].as_str().unwrap(),
            self.extranonce1,
            p[3].as_str().unwrap()
        ))
        .unwrap();
        let merkle = qbit_prism_server::codec::double_sha256(&coinbase);
        let mut previous = hex::decode(p[1].as_str().unwrap()).unwrap();
        for word in previous.as_chunks_mut::<4>().0 {
            word.reverse();
        }
        for nonce in nonce_start..nonce_start + 1000 {
            let header = [
                (u32::from_str_radix(p[5].as_str().unwrap(), 16).unwrap()
                    | version_bits.unwrap_or(0))
                .to_le_bytes()
                .as_slice(),
                previous.as_slice(),
                merkle.as_slice(),
                u32::from_str_radix(p[7].as_str().unwrap(), 16)
                    .unwrap()
                    .to_le_bytes()
                    .as_slice(),
                0x207fffffu32.to_le_bytes().as_slice(),
                nonce.to_le_bytes().as_slice(),
            ]
            .concat();
            let hash = qbit_prism_server::codec::double_sha256(&header);
            if hash[31] < 127 {
                let mut request = json!({"id":id,"method":"mining.submit","params":[username,p[0],"0000000000000000",p[7],format!("{nonce:08x}")]});
                if let Some(bits) = version_bits {
                    request["params"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!(format!("{bits:08x}")));
                }
                return request;
            }
        }
        panic!("regtest nonce not found")
    }
}

async fn start(
    config: StratumConfig,
) -> (
    std::net::SocketAddr,
    Arc<Backend>,
    watch::Sender<u64>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    start_with_metrics(
        config,
        Arc::new(qbit_prism_server::metrics::Metrics::default()),
    )
    .await
}

async fn start_with_metrics(
    config: StratumConfig,
    metrics: Arc<qbit_prism_server::metrics::Metrics>,
) -> (
    std::net::SocketAddr,
    Arc<Backend>,
    watch::Sender<u64>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let backend = Arc::new(Backend::default());
    let (refresh, refresh_rx) = watch::channel(0);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let task = {
        let backend = backend.clone();
        tokio::spawn(async move {
            run_listener(listener, config, backend, refresh_rx, shutdown_rx, metrics)
                .await
                .unwrap();
        })
    };
    (address, backend, refresh, shutdown, task)
}

#[tokio::test]
async fn identity_free_health_probe_reports_readiness_without_creating_jobs() {
    let config = StratumConfig::default();
    let stats = config.stats.clone();
    let (address, backend, _refresh, shutdown, task) = start(config).await;
    let mut client = Client::connect(address).await;
    for (id, ready) in [(1, false), (2, true)] {
        backend.ready.store(ready, Ordering::Relaxed);
        client
            .send(json!({"id":id,"method":"mining.get_health","params":[]}))
            .await;
        let response = client.response(id).await;
        assert_eq!(response["result"], json!({"ready":ready}));
        assert!(response["error"].is_null());
    }
    client
        .send(json!({"id":3,"method":"mining.get_health","params":["miner.secret"]}))
        .await;
    assert!(!client.response(3).await["error"].is_null());
    assert_eq!(backend.jobs.load(Ordering::Relaxed), 0);
    assert_eq!(stats.snapshot(0).authorized, 0);
    assert_eq!(stats.snapshot(0).accepted_submissions, 0);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fast_arrival_retries_failed_paired_delivery_and_only_proven_difficulty_resumes() {
    let mut config = StratumConfig {
        startup_difficulty: 1e-8,
        ..Default::default()
    };
    config.vardiff.minimum = 1e-8;
    config.vardiff.initial_min_seconds = 0.05;
    let (address, backend, _refresh, shutdown, task) = start(config).await;
    backend.network_bits.store(0x1d00ffff, Ordering::Relaxed);
    let mut client = Client::connect(address).await;
    client.login("miner.fast").await;
    let start_difficulty = client.difficulty;
    for index in 0..8u32 {
        if index == 7 {
            backend.fail_builds.store(1, Ordering::Relaxed);
        }
        client
            .send(client.solved_share(u64::from(index) + 10, "miner.fast", index * 100_000))
            .await;
        assert_eq!(client.response(u64::from(index) + 10).await["result"], true);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    client.next_job().await;
    assert!(
        client.difficulty >= start_difficulty * 4.0
            && client.difficulty <= start_difficulty * 64.000001
    );
    assert_eq!(backend.fail_builds.load(Ordering::Relaxed), 0);
    let retained = backend.hints.lock().unwrap()[&("default".into(), "miner.fast".into())].0;
    assert!(
        (retained - start_difficulty).abs() < 1e-16,
        "unproven early jump was durably retained"
    );
    let advertised = client.difficulty;
    client
        .send(client.solved_share(99, "miner.fast", 1_000_000))
        .await;
    assert_eq!(client.response(99).await["result"], true);
    timeout(Duration::from_secs(1), async {
        loop {
            if backend.hints.lock().unwrap()[&("default".into(), "miner.fast".into())].0
                == advertised
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut reconnect = Client::connect(address).await;
    reconnect.login("miner.fast").await;
    assert!(
        (reconnect.difficulty - advertised).abs() < 1e-15,
        "share-backed retarget did not survive reconnect"
    );
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn idle_retarget_lowers_reconnect_difficulty_without_renewing_evidence() {
    let mut config = StratumConfig {
        startup_difficulty: 0.004,
        resume_ttl_seconds: 60,
        ..Default::default()
    };
    config.vardiff.minimum = 0.001;
    config.vardiff.retarget_seconds = 0.05;
    let cache = config.retained_difficulties.clone();
    let (address, backend, _refresh, shutdown, task) = start(config).await;
    backend.network_bits.store(0x1d00ffff, Ordering::Relaxed);
    let key = ("default".into(), "miner.idle".into());
    let evidence = Instant::now() - Duration::from_secs(10);
    backend
        .hints
        .lock()
        .unwrap()
        .insert(key.clone(), (0.004, evidence));
    let mut client = Client::connect(address).await;
    client.login("miner.idle").await;
    assert_eq!(client.difficulty, 0.004);
    let cached_evidence = cache.lock().unwrap()[&key].1;
    client.next_job().await;
    assert_eq!(client.difficulty, 0.001);
    timeout(Duration::from_secs(1), async {
        loop {
            if cache.lock().unwrap()[&key].0 == 0.001 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(backend.hints.lock().unwrap()[&key].1, evidence);
    assert_eq!(cache.lock().unwrap()[&key].1, cached_evidence);
    backend
        .hint_reads_unavailable
        .store(true, Ordering::Relaxed);
    let mut reconnect = Client::connect(address).await;
    reconnect.login("miner.idle").await;
    assert_eq!(reconnect.difficulty, 0.001);
    cache.lock().unwrap().get_mut(&key).unwrap().1 = Instant::now() - Duration::from_secs(61);
    let mut expired = Client::connect(address).await;
    expired.login("miner.idle").await;
    assert_eq!(
        expired.difficulty, 0.004,
        "outage fallback revived expired evidence"
    );
    assert!(backend.shares.lock().unwrap().is_empty());
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn resumed_difficulty_is_lane_scoped_ttl_bounded_and_explicit_requests_win() {
    let mut config = StratumConfig {
        startup_difficulty: 0.001,
        resume_max_start_factor: 4.0,
        resume_ttl_seconds: 1,
        ..Default::default()
    };
    config.vardiff.minimum = 0.001;
    config.vardiff.maximum = 1.0;
    let (address, backend, refresh, shutdown, task) = start(config.clone()).await;
    backend.network_bits.store(0x1d00ffff, Ordering::Relaxed);
    backend.hints.lock().unwrap().insert(
        ("default".into(), "miner.retained".into()),
        (0.1, Instant::now()),
    );
    let mut first = Client::connect(address).await;
    first.login("miner.retained").await;
    assert!(
        (first.difficulty - 0.004).abs() < 1e-12,
        "resume did not obey startup-factor cap"
    );
    first
        .send(json!({"id":4,"method":"mining.authorize","params":["miner.retained","d=0.02"]}))
        .await;
    assert_eq!(first.response(4).await["result"], true);
    first.next_job().await;
    assert!((first.difficulty - 0.02).abs() < 1e-12);
    first
        .send(json!({"id":5,"method":"mining.authorize","params":["miner.retained","md=0.03"]}))
        .await;
    assert_eq!(first.response(5).await["result"], true);
    first.next_job().await;
    assert!(
        (first.difficulty - 0.03).abs() < 1e-12,
        "md should clamp the live converged value"
    );
    let evidence_before =
        backend.hints.lock().unwrap()[&("default".into(), "miner.retained".into())].1;
    drop(first);
    assert_eq!(
        backend.hints.lock().unwrap()[&("default".into(), "miner.retained".into())].1,
        evidence_before,
        "unproven password request renewed durable evidence"
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let high_address = listener.local_addr().unwrap();
    config.listener_name = "highdiff".into();
    let high_task = tokio::spawn(run_listener(
        listener,
        config,
        backend.clone(),
        refresh.subscribe(),
        shutdown.subscribe(),
        std::sync::Arc::new(qbit_prism_server::metrics::Metrics::default()),
    ));
    let mut other_lane = Client::connect(high_address).await;
    other_lane.login("miner.retained").await;
    assert!(
        (other_lane.difficulty - 0.001).abs() < 1e-12,
        "other listener inherited the default lane hint"
    );
    backend.hints.lock().unwrap().insert(
        ("default".into(), "miner.retained".into()),
        (0.1, Instant::now() - Duration::from_secs(2)),
    );
    let mut expired = Client::connect(address).await;
    expired.login("miner.retained").await;
    assert!(
        (expired.difficulty - 0.001).abs() < 1e-12,
        "expired evidence resumed"
    );
    shutdown.send(true).unwrap();
    task.await.unwrap();
    high_task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiple_miners_unique_extranonces_durable_accept_and_duplicate_rejection() {
    let config = StratumConfig::default();
    let stats = config.stats.clone();
    let (address, backend, _refresh, shutdown, task) = start(config).await;
    let mut miners = Vec::new();
    for worker in ["miner.rig1", "miner.rig2", "miner2.rig1"] {
        let mut client = Client::connect(address).await;
        client.login(worker).await;
        let submit = client.solved_submit(10, worker, 0);
        client.send(submit.clone()).await;
        assert_eq!(client.response(10).await["result"], true);
        client.send(submit).await;
        let duplicate = client.response(10).await;
        assert_eq!(duplicate["error"][0], 22);
        assert_eq!(duplicate["error"][2]["reason_id"], "duplicate-share");
        miners.push(client);
    }
    assert_eq!(
        miners
            .iter()
            .map(|m| &m.extranonce1)
            .collect::<HashSet<_>>()
            .len(),
        3
    );
    assert_eq!(backend.shares.lock().unwrap().len(), 3);
    miners[0]
        .send(json!({"id":20,"method":"mining.authorize","params":["invalid-address","x"]}))
        .await;
    assert_eq!(miners[0].response(20).await["error"][0], 20);
    assert_eq!(
        stats.snapshot(0).rejected_submissions,
        3,
        "authorization errors must not count as rejected shares"
    );
    miners[0]
        .send(json!({"id":21,"method":"mining.submit","params":[]}))
        .await;
    assert_eq!(miners[0].response(21).await["error"][0], 20);
    miners[0].send(json!({"id":22,"method":"mining.submit","params":["miner.rig1","missing-job","0000000000000000","6553f100","00000000"]})).await;
    assert_eq!(miners[0].response(22).await["error"][0], 21);
    let mut malformed = miners[0].solved_submit(23, "miner.rig1", 0);
    malformed["params"][4] = json!("not-hex!");
    miners[0].send(malformed).await;
    assert_eq!(miners[0].response(23).await["error"][0], 20);
    let low_nonce = {
        let stored = backend.stored.lock().unwrap();
        let job = &stored[miners[0].notify["params"][0].as_str().unwrap()]
            .0
            .wire;
        (0..1000)
            .find(|nonce| {
                let proof = job
                    .assemble_submission(
                        "0000000000000000",
                        "6553f100",
                        &format!("{nonce:08x}"),
                        None,
                        0,
                    )
                    .unwrap();
                !proof.share_pass && !proof.block_pass
            })
            .unwrap()
    };
    let mut low = miners[0].solved_submit(24, "miner.rig1", 0);
    low["params"][4] = json!(format!("{low_nonce:08x}"));
    miners[0].send(low).await;
    assert_eq!(miners[0].response(24).await["error"][0], 23);
    assert_eq!(stats.snapshot(0).accepted_submissions, 3);
    assert_eq!(stats.snapshot(0).rejected_submissions, 7);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn negotiation_reauthorization_retains_original_job_worker_and_grace_expires() {
    let config = StratumConfig {
        stale_grace_seconds: 0.05,
        ..Default::default()
    };
    let (address, backend, refresh, shutdown, task) = start(config).await;
    let mut client = Client::connect(address).await;
    client.send(json!({"id":0,"method":"mining.configure","params":[["version-rolling","unknown"],{"version-rolling.mask":"0000e000"}]})).await;
    let configured = client.response(0).await;
    assert_eq!(configured["result"]["version-rolling.mask"], "0000e000");
    assert_eq!(configured["result"]["unknown"], false);
    client.login("miner.old").await;
    let mut old_submit = client.solved_submit(4, "miner.new", 0);
    client
        .send(json!({"id":3,"method":"mining.authorize","params":["miner.new","d=2,md=1"]}))
        .await;
    assert_eq!(client.response(3).await["result"], true);
    client.next_job().await;
    assert_eq!(client.notify["params"][8], false);
    client.send(old_submit.clone()).await;
    assert_eq!(client.response(4).await["result"], true);
    assert_eq!(backend.credited_workers.lock().unwrap()[0], "miner.old");
    backend.generation.store(1, Ordering::SeqCst);
    refresh.send(1).unwrap();
    client.next_job().await;
    assert_eq!(client.notify["params"][8], true);
    tokio::time::sleep(Duration::from_millis(100)).await;
    old_submit["id"] = json!(5);
    client.send(old_submit).await;
    assert_eq!(client.response(5).await["error"][0], 21);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn same_parent_payout_replacement_retains_the_superseded_job_for_block_submission() {
    let (address, backend, refresh, shutdown, task) = start(StratumConfig::default()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.payout").await;
    let old = client.solved_submit(10, "miner.payout", 0);
    let parent = client.notify["params"][1].clone();
    refresh.send(1).unwrap();
    client.next_job().await;
    assert_eq!(client.notify["params"][8], false);
    backend.payout_revision.store(1, Ordering::Relaxed);
    refresh.send(2).unwrap();
    client.next_job().await;
    assert_eq!(client.notify["params"][1], parent);
    assert_eq!(client.notify["params"][8], true);
    // #478 block capture: the superseded same-parent job is RETAINED, so a
    // solved submit on it reaches the backend instead of being refused
    // unknown-job, and it reaches it as BLOCK-ONLY work. This in-memory backend
    // does not model `submit_share`, which refuses block-only work every credit
    // path and captures only its block; that is pinned by the coordinator suite
    // and tests/b478_stale_revision_block.rs. Here the point is that the
    // stratum layer keeps the job reachable and marks what it may earn.
    client.send(old).await;
    assert_eq!(client.response(10).await["result"], true);
    assert_eq!(
        backend.kinds.lock().unwrap().as_slice(),
        [JobKind::BlockOnly]
    );
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

// #478 (general review B1): block-only work never earns stale grace after a
// flip. Once its parent is not the tip it cannot be captured either, so the
// graveyard drops it and the answer is base's `unknown-job`. Work issued at the
// latest revision on the same prior parent keeps its grace credit (control).
#[tokio::test]
async fn superseded_same_parent_work_is_dropped_not_grace_credited_after_a_flip() {
    let (address, backend, refresh, shutdown, task) = start(StratumConfig::default()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.grace").await;
    let superseded = client.solved_submit(10, "miner.grace", 0);
    let parent = client.notify["params"][1].clone();
    backend.payout_revision.store(1, Ordering::Relaxed);
    refresh.send(1).unwrap();
    client.next_job().await;
    assert_eq!(
        client.notify["params"][1], parent,
        "same-parent payout replacement"
    );
    let latest = client.solved_submit(11, "miner.grace", 50_000);
    backend.generation.store(1, Ordering::SeqCst);
    refresh.send(2).unwrap();
    client.next_job().await;
    assert_ne!(client.notify["params"][1], parent, "the parent flipped");
    client.send(superseded).await;
    let dropped = client.response(10).await;
    assert_eq!(dropped["error"][0], 21, "{dropped}");
    assert_eq!(dropped["error"][2]["reason_id"], "unknown-job", "{dropped}");
    client.send(latest).await;
    assert_eq!(client.response(11).await["result"], true);
    assert_eq!(backend.grace.lock().unwrap().as_slice(), [true]);
    assert_eq!(backend.kinds.lock().unwrap().as_slice(), [JobKind::Credit]);
    assert_eq!(
        backend.credited_workers.lock().unwrap().as_slice(),
        ["miner.grace"]
    );
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

// #621: a session answers a submit while its own job rebuild is held inside
// the build, and announces the rebuilt job only once it is persisted, after
// that answer. Before the fix the session read nothing until the rebuild
// returned, so the answer never came while the build was held.
#[tokio::test]
async fn a_submit_is_answered_while_the_sessions_own_rebuild_is_held() {
    let (address, backend, refresh, shutdown, task) = start(StratumConfig::default()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.rebuild").await;
    let current = client.notify["params"][0].clone();
    let gate = Arc::new(observability::Gate::default());
    *backend.build_gate.lock().unwrap() = Some(gate.clone());
    refresh.send(1).unwrap();
    gate.entered.notified().await;
    client
        .send(client.solved_submit(20, "miner.rebuild", 0))
        .await;
    let answer = client.read().await;
    assert_eq!(answer["id"], 20, "answered before the rebuild: {answer}");
    assert_eq!(answer["result"], true, "{answer}");
    assert_eq!(client.request_health(21).await["result"]["ready"], false);
    assert_eq!(backend.stored.lock().unwrap().len(), 1, "nothing persisted");
    gate.release.notify_one();
    // Difficulty precedes the work it applies to, and the work is durable.
    assert_eq!(client.read().await["method"], "mining.set_difficulty");
    let notify = client.read().await;
    assert_eq!(notify["method"], "mining.notify");
    let rebuilt = notify["params"][0].as_str().unwrap();
    assert_ne!(notify["params"][0], current);
    assert!(backend.stored.lock().unwrap().contains_key(rebuilt));
    assert_eq!(notify["params"][8], false, "same tip and revision");
    client.notify = notify;
    client
        .send(client.solved_submit(22, "miner.rebuild", 50_000))
        .await;
    assert_eq!(client.response(22).await["result"], true);
    assert_eq!(
        backend.credited_workers.lock().unwrap().as_slice(),
        ["miner.rebuild", "miner.rebuild"]
    );
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

// #621: the session keeps building and persisting its job while it handles a
// submit, and announces that job only after the submit's answer.
#[tokio::test]
async fn a_rebuild_keeps_moving_while_a_submit_is_handled() {
    let (address, backend, refresh, shutdown, task) = start(StratumConfig::default()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.overlap").await;
    let build = Arc::new(observability::Gate::default());
    *backend.build_gate.lock().unwrap() = Some(build.clone());
    refresh.send(1).unwrap();
    build.entered.notified().await;
    let submit = Arc::new(observability::Gate::default());
    *backend.submit_gate.lock().unwrap() = Some(submit.clone());
    client
        .send(client.solved_submit(20, "miner.overlap", 0))
        .await;
    submit.entered.notified().await;
    build.release.notify_one();
    timeout(Duration::from_secs(5), async {
        while backend.stored.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the rebuild stalled behind the submit");
    submit.release.notify_one();
    let answer = client.read().await;
    assert_eq!(answer["id"], 20, "{answer}");
    assert_eq!(answer["result"], true, "{answer}");
    assert_eq!(client.read().await["method"], "mining.set_difficulty");
    assert_eq!(client.read().await["method"], "mining.notify");
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

fn difficulty_hints(metrics: &qbit_prism_server::metrics::Metrics, outcome: &str) -> f64 {
    let name = format!("qbit_prism_stratum_difficulty_hints_total{{outcome=\"{outcome}\"}} ");
    metrics
        .render()
        .lines()
        .find_map(|line| line.strip_prefix(&name))
        .unwrap()
        .parse()
        .unwrap()
}

// #856: an accepted share's difficulty hint is written beside the listener,
// not awaited by the session. With the first share's hint write held, the
// same session's next share is answered while that write is still pending.
#[tokio::test]
async fn a_submit_is_answered_while_the_previous_shares_difficulty_hint_write_is_held() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    // The write is held for as long as the test needs, never cut short by
    // its bound.
    let config = StratumConfig {
        difficulty_hint_timeout_seconds: 60.0,
        ..Default::default()
    };
    let (address, backend, _refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    backend.network_bits.store(0x1d00ffff, Ordering::Relaxed);
    let gate = Arc::new(observability::Gate::default());
    *backend.hint_gate.lock().unwrap() = Some(gate.clone());
    let mut client = Client::connect(address).await;
    client.login("miner.hinted").await;
    client
        .send(client.solved_share(10, "miner.hinted", 0))
        .await;
    assert_eq!(client.response(10).await["result"], true);
    gate.entered.notified().await;
    client
        .send(client.solved_share(11, "miner.hinted", 100_000))
        .await;
    let answer = client.response(11).await;
    assert_eq!(answer["result"], true, "{answer}");
    let key = ("default".to_string(), "miner.hinted".to_string());
    assert!(
        !backend.hints.lock().unwrap().contains_key(&key),
        "the hint write finished before the next share was answered"
    );
    gate.release.notify_one();
    timeout(Duration::from_secs(5), async {
        while difficulty_hints(&metrics, "written") < 1. {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the held hint was never written");
    assert_eq!(backend.hints.lock().unwrap()[&key].0, client.difficulty);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

// #856: the listener's hint queue is bounded. With its writer held in one
// write and its one queue slot taken, a third worker's hint is dropped and
// counted, and that worker's session goes on answering shares.
#[tokio::test]
async fn a_full_difficulty_hint_queue_drops_and_counts_a_new_hint_without_blocking_its_session() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let config = StratumConfig {
        difficulty_hint_queue_capacity: 1,
        difficulty_hint_timeout_seconds: 60.0,
        ..Default::default()
    };
    let (address, backend, _refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    backend.network_bits.store(0x1d00ffff, Ordering::Relaxed);
    let gate = Arc::new(observability::Gate::default());
    *backend.hint_gate.lock().unwrap() = Some(gate.clone());
    let workers = ["miner.held", "miner.queued", "miner.dropped"];
    let mut clients = Vec::new();
    for worker in workers {
        let mut client = Client::connect(address).await;
        client.login(worker).await;
        clients.push(client);
    }
    for (index, (client, worker)) in clients.iter_mut().zip(workers).enumerate() {
        client.send(client.solved_share(10, worker, 0)).await;
        assert_eq!(client.response(10).await["result"], true, "{worker}");
        if index == 0 {
            // The writer takes the first hint and is held in its write.
            gate.entered.notified().await;
        }
    }
    assert_eq!(difficulty_hints(&metrics, "dropped"), 1.);
    let dropped = &mut clients[2];
    dropped
        .send(dropped.solved_share(11, "miner.dropped", 100_000))
        .await;
    assert_eq!(dropped.response(11).await["result"], true);
    assert!(
        backend.hints.lock().unwrap().is_empty(),
        "the write was not held"
    );
    gate.release.notify_one();
    timeout(Duration::from_secs(5), async {
        while difficulty_hints(&metrics, "written") < 2. {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the held and queued hints were never written");
    let mut stored: Vec<_> = backend
        .hints
        .lock()
        .unwrap()
        .keys()
        .map(|(_, worker)| worker.clone())
        .collect();
    stored.sort();
    assert_eq!(stored, ["miner.held", "miner.queued"]);
    assert_eq!(difficulty_hints(&metrics, "dropped"), 1.);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

/// A writer whose writes wait, once armed, until the test releases them, or
/// fail, once broken.
#[derive(Default)]
struct WriteHold {
    armed: AtomicBool,
    broken: AtomicBool,
    held: tokio::sync::Notify,
    waker: Mutex<Option<std::task::Waker>>,
}
impl WriteHold {
    fn release(&self) {
        self.armed.store(false, Ordering::SeqCst);
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }
}
struct HeldWriter<W> {
    inner: W,
    hold: Arc<WriteHold>,
}
impl<W: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for HeldWriter<W> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if this.hold.broken.load(Ordering::SeqCst) {
            return std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        }
        if this.hold.armed.load(Ordering::SeqCst) {
            if this
                .hold
                .waker
                .lock()
                .unwrap()
                .replace(cx.waker().clone())
                .is_none()
            {
                this.hold.held.notify_one();
            }
            return std::task::Poll::Pending;
        }
        std::pin::Pin::new(&mut this.inner).poll_write(cx, buf)
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

async fn next_frame(lines: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>) -> Value {
    let line = timeout(Duration::from_secs(5), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

type DuplexLines = tokio::io::Lines<BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>;

/// One session served over an in-memory pipe whose server-side writes the
/// test can hold or break, logged in as `username` with its first job read.
async fn held_writer_session(
    config: StratumConfig,
    username: &str,
) -> (
    Arc<Backend>,
    watch::Sender<u64>,
    watch::Sender<bool>,
    Arc<WriteHold>,
    tokio::io::WriteHalf<tokio::io::DuplexStream>,
    DuplexLines,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let backend = Arc::new(Backend::default());
    let (refresh, refresh_rx) = watch::channel(0);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (client, server) = tokio::io::duplex(64 * 1024);
    let (server_reader, server_writer) = tokio::io::split(server);
    let hold = Arc::new(WriteHold::default());
    let task = tokio::spawn(serve_connection(
        server_reader,
        HeldWriter {
            inner: server_writer,
            hold: hold.clone(),
        },
        backend.clone(),
        config,
        refresh_rx,
        shutdown_rx,
        Arc::new(qbit_prism_server::metrics::Metrics::default()),
    ));
    let (client_reader, mut client_writer) = tokio::io::split(client);
    let mut lines = BufReader::new(client_reader).lines();
    for request in [
        json!({"id":1,"method":"mining.subscribe","params":[]}),
        json!({"id":2,"method":"mining.authorize","params":[username,"x"]}),
    ] {
        client_writer
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
    }
    while next_frame(&mut lines).await["method"] != "mining.notify" {}
    (backend, refresh, shutdown, hold, client_writer, lines, task)
}

// #621: a peer that stops reading cannot stall the session's rebuild through
// the answer to an invalid frame: the delivery keeps moving while that write
// is held, as it does for every other answer.
#[tokio::test]
async fn a_rebuild_keeps_moving_while_an_invalid_frame_answer_is_held() {
    let config = StratumConfig::default();
    let (backend, refresh, shutdown, hold, mut client_writer, mut lines, task) =
        held_writer_session(config, "miner.held-write").await;
    let build = Arc::new(observability::Gate::default());
    *backend.build_gate.lock().unwrap() = Some(build.clone());
    refresh.send(1).unwrap();
    build.entered.notified().await;
    hold.armed.store(true, Ordering::SeqCst);
    client_writer.write_all(b"not json\n").await.unwrap();
    hold.held.notified().await;
    build.release.notify_one();
    timeout(Duration::from_secs(5), async {
        while backend.stored.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the rebuild stalled behind a held write");
    hold.release();
    let answer = next_frame(&mut lines).await;
    assert_eq!(
        answer["error"][2]["reason_id"], "malformed-submit",
        "{answer}"
    );
    assert_eq!(
        next_frame(&mut lines).await["method"],
        "mining.set_difficulty"
    );
    assert_eq!(next_frame(&mut lines).await["method"], "mining.notify");
    shutdown.send(true).unwrap();
    task.await.unwrap().unwrap();
}

// #621: a delivery its session abandons (the miner left, or the listener shut
// down) is neither a success nor a failure: it is counted as a cancellation,
// so the failure counter keeps meaning a build, persistence or write failed.
#[tokio::test]
async fn a_delivery_abandoned_by_its_session_is_a_cancellation_not_a_failure() {
    let config = StratumConfig::default();
    let stats = config.stats.clone();
    let (address, backend, refresh, shutdown, task) = start(config).await;
    for (generation, username) in [(1, "miner.leaves"), (2, "miner.stays")] {
        let mut client = Client::connect(address).await;
        client.login(username).await;
        let gate = Arc::new(observability::Gate::default());
        *backend.build_gate.lock().unwrap() = Some(gate.clone());
        refresh.send(generation).unwrap();
        gate.entered.notified().await;
        if generation == 1 {
            drop(client);
            wait_for_connections(&stats, 0).await;
        } else {
            shutdown.send(true).unwrap();
        }
    }
    task.await.unwrap();
    let snapshot = stats.snapshot(0);
    assert_eq!(snapshot.job_delivery_failures, 0);
    assert_eq!(snapshot.job_delivery_successes, 2, "the two first jobs");
    assert_eq!(snapshot.job_delivery_cancellations, 2);
    assert_eq!(snapshot.pending_builds, 0);
}

// #621 review: a session that breaches a per-session budget closes right
// after its answer, as before, even when its delivery finished while that
// answer was written: the job is not announced, and the delivery counts as
// a cancellation.
#[tokio::test]
async fn a_budget_breach_closes_the_session_before_a_finished_delivery_is_announced() {
    let config = StratumConfig {
        max_malformed_frames_per_interval: 1,
        ..Default::default()
    };
    let stats = config.stats.clone();
    let (backend, refresh, _shutdown, hold, mut client_writer, mut lines, task) =
        held_writer_session(config, "miner.breach").await;
    let build = Arc::new(observability::Gate::default());
    *backend.build_gate.lock().unwrap() = Some(build.clone());
    refresh.send(1).unwrap();
    build.entered.notified().await;
    client_writer.write_all(b"first junk\n").await.unwrap();
    assert!(next_frame(&mut lines).await["error"].is_array());
    // The breaching frame's answer is held while the delivery finishes.
    hold.armed.store(true, Ordering::SeqCst);
    client_writer.write_all(b"second junk\n").await.unwrap();
    hold.held.notified().await;
    build.release.notify_one();
    timeout(Duration::from_secs(5), async {
        while backend.stored.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the rebuild stalled behind a held write");
    hold.release();
    assert!(next_frame(&mut lines).await["error"].is_array());
    let after = timeout(Duration::from_secs(5), lines.next_line())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after, None, "the session announced work after its breach");
    task.await.unwrap().unwrap();
    let snapshot = stats.snapshot(0);
    assert_eq!(snapshot.job_delivery_successes, 1, "the first job only");
    assert_eq!(snapshot.job_delivery_cancellations, 1);
}

// #621 review: a session that closes on an oversized frame abandons its
// delivery before it writes the rejection, so a peer that is not reading
// cannot hold the delivery's admission permit through that write.
#[tokio::test]
async fn an_oversized_frame_abandons_the_delivery_before_its_rejection_is_written() {
    let config = StratumConfig::default();
    let stats = config.stats.clone();
    let admission = config.initial_job_limit.clone();
    let permits = admission.available_permits();
    let max_message_bytes = config.max_message_bytes;
    let (backend, refresh, _shutdown, hold, mut client_writer, _lines, task) =
        held_writer_session(config, "miner.oversized").await;
    let build = Arc::new(observability::Gate::default());
    *backend.build_gate.lock().unwrap() = Some(build.clone());
    refresh.send(1).unwrap();
    build.entered.notified().await;
    assert_eq!(admission.available_permits(), permits - 1);
    hold.armed.store(true, Ordering::SeqCst);
    client_writer
        .write_all(&vec![b'a'; max_message_bytes + 1])
        .await
        .unwrap();
    hold.held.notified().await;
    assert_eq!(
        admission.available_permits(),
        permits,
        "the delivery kept its admission permit through the held rejection"
    );
    let snapshot = stats.snapshot(0);
    assert_eq!(snapshot.pending_builds, 0);
    assert_eq!(snapshot.job_delivery_cancellations, 1);
    hold.release();
    task.await.unwrap().unwrap();
}

// The boundary of the test above: a delivery whose announcement write fails
// still counts as a failed delivery, as it did before #621.
#[tokio::test]
async fn a_failed_announcement_write_is_still_a_failed_delivery() {
    let config = StratumConfig::default();
    let stats = config.stats.clone();
    let (backend, refresh, _shutdown, hold, _client_writer, _lines, task) =
        held_writer_session(config, "miner.broken-pipe").await;
    let build = Arc::new(observability::Gate::default());
    *backend.build_gate.lock().unwrap() = Some(build.clone());
    refresh.send(1).unwrap();
    build.entered.notified().await;
    hold.broken.store(true, Ordering::SeqCst);
    build.release.notify_one();
    assert!(
        task.await.unwrap().is_err(),
        "the write failure ends the session"
    );
    let snapshot = stats.snapshot(0);
    assert_eq!(snapshot.job_delivery_successes, 1, "the first job");
    assert_eq!(snapshot.job_delivery_failures, 1);
    assert_eq!(snapshot.job_delivery_cancellations, 0);
    assert_eq!(snapshot.pending_builds, 0);
}

// #621: a publication the session sees while its rebuild is held is not lost
// when that older delivery finishes: the session delivers again after it.
#[tokio::test]
async fn a_publication_seen_during_a_held_rebuild_is_delivered_after_it() {
    let (address, backend, refresh, shutdown, task) = start(StratumConfig::default()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.republish").await;
    let gate = Arc::new(observability::Gate::default());
    *backend.build_gate.lock().unwrap() = Some(gate.clone());
    refresh.send(1).unwrap();
    gate.entered.notified().await;
    let built = backend.jobs.load(Ordering::Relaxed);
    backend.payout_revision.store(1, Ordering::Relaxed);
    refresh.send(2).unwrap();
    // The session takes a publication before a request, so this answer means
    // it has seen the one above while its rebuild was still held.
    client.request_health(20).await;
    gate.release.notify_one();
    client.next_job().await;
    assert_eq!(client.notify["params"][8], true, "the held rebuild");
    client.next_job().await;
    assert_eq!(client.notify["params"][8], false, "the delivery after it");
    assert_eq!(backend.jobs.load(Ordering::Relaxed), built + 2);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

// #621: shares answered during a held rebuild do not retarget under it (that
// job keeps the difficulty it was built at), and the retarget they earn rides
// the very next delivery, so back-to-back rebuilds cannot starve vardiff.
#[tokio::test]
async fn a_retarget_earned_during_a_held_rebuild_rides_the_next_delivery() {
    let mut config = StratumConfig {
        startup_difficulty: 1e-8,
        ..Default::default()
    };
    config.vardiff.minimum = 1e-8;
    config.vardiff.initial_min_shares = 2;
    config.vardiff.initial_min_seconds = 1e-9;
    let (address, backend, refresh, shutdown, task) = start(config).await;
    backend.network_bits.store(0x1d00ffff, Ordering::Relaxed);
    let mut client = Client::connect(address).await;
    client.login("miner.retarget").await;
    let start_difficulty = client.difficulty;
    let gate = Arc::new(observability::Gate::default());
    *backend.build_gate.lock().unwrap() = Some(gate.clone());
    refresh.send(1).unwrap();
    gate.entered.notified().await;
    for id in [20, 21] {
        let share = client.solved_share(id, "miner.retarget", id as u32 * 100_000);
        client.send(share).await;
        assert_eq!(client.response(id).await["result"], true);
    }
    refresh.send(2).unwrap();
    client.request_health(22).await;
    gate.release.notify_one();
    client.next_job().await;
    assert_eq!(client.difficulty, start_difficulty, "the held rebuild");
    client.next_job().await;
    assert!(
        client.difficulty >= start_difficulty * 4.0,
        "the delivery right after it carries the retarget: {}",
        client.difficulty
    );
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

// #882: a session that loops difficulty requests no longer has a job built
// and saved for each one. Each change is applied, the first at once and the
// rest at most once a second with the latest value, so the jobs it saves are
// bounded by how long it runs, not by how many requests it sends.
#[tokio::test]
async fn a_session_looping_difficulty_requests_saves_a_bounded_number_of_jobs() {
    let mut config = StratumConfig::default();
    config.vardiff.enabled = false;
    let (address, backend, _refresh, shutdown, task) = start(config).await;
    // A network target the requested share difficulties stay below.
    backend.network_bits.store(0x1d00ffff, Ordering::Relaxed);
    let mut client = Client::connect(address).await;
    client.login("miner.looping").await;
    let saved_at_login = backend.stored.lock().unwrap().len();
    let started = Instant::now();
    let requests: String = (0..200u64)
        .map(|i| {
            let difficulty = match i {
                199 => 0.125,
                _ if i % 2 == 0 => 0.5,
                _ => 0.25,
            };
            let request =
                json!({"id":100 + i,"method":"mining.suggest_difficulty","params":[difficulty]});
            format!("{request}\n")
        })
        .collect();
    client.writer.write_all(requests.as_bytes()).await.unwrap();
    assert_eq!(client.response(299).await["result"], true);
    // The last value is applied, within about two seconds.
    while (client.difficulty - 0.125).abs() > 1e-9 {
        client.read().await;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let saved = backend.stored.lock().unwrap().len() - saved_at_login;
    assert!(
        saved as f64 <= 2.0 + elapsed.ceil(),
        "200 difficulty requests saved {saved} jobs in {elapsed:.3} s"
    );
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

// This runs against an in-memory backend, so it proves only that the frame is
// forwarded: the credited amount and its timing are covered by
// `coordinator::d2_below_target_tests` (decision D2b).
#[tokio::test]
async fn highdiff_floor_still_forwards_valid_block_below_share_target() {
    let mut config = StratumConfig {
        minimum_difficulty: 500_000.0,
        startup_difficulty: 500_000.0,
        ..Default::default()
    };
    config.vardiff.minimum = 500_000.0;
    config.vardiff.maximum = 1_000_000.0;
    let (address, backend, _refresh, shutdown, task) = start(config).await;
    let advertised =
        probe_first_difficulty(&address.to_string(), "miner.probe", Duration::from_secs(2))
            .await
            .unwrap();
    assert!(advertised >= 500_000.0);
    let mut client = Client::connect(address).await;
    client.login("miner.large").await;
    client.send(client.solved_submit(8, "miner.large", 0)).await;
    assert_eq!(client.response(8).await["result"], true);
    assert_eq!(backend.shares.lock().unwrap().len(), 1);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn oversized_frames_close_connection_and_fragmented_json_survives_timer_ticks() {
    let (address, _backend, _refresh, shutdown, task) = start(StratumConfig {
        max_message_bytes: 256,
        ..Default::default()
    })
    .await;
    let mut client = Client::connect(address).await;
    client
        .writer
        .write_all(b"{\"id\":42,\"method\":")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    client
        .writer
        .write_all(b"\"mining.subscribe\",\"params\":[]}\n")
        .await
        .unwrap();
    assert!(client.response(42).await["result"].is_array());
    client.writer.write_all(&vec![b'x'; 257]).await.unwrap();
    assert_eq!(
        client.read().await["error"][2]["reason_id"],
        "malformed-submit"
    );
    let mut trailing = String::new();
    assert_eq!(
        timeout(
            Duration::from_secs(2),
            client.reader.read_line(&mut trailing)
        )
        .await
        .unwrap()
        .unwrap(),
        0
    );
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_on_another_listener_preserves_original_entropy_mask_and_expiry() {
    let config = StratumConfig {
        job_retention_seconds: 0.25,
        stale_grace_seconds: 0.0,
        ..Default::default()
    };
    let (first, backend, refresh, shutdown, first_task) = start(config.clone()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = listener.local_addr().unwrap();
    let second_task = {
        let backend = backend.clone();
        let refresh = refresh.subscribe();
        let shutdown = shutdown.subscribe();
        tokio::spawn(async move {
            run_listener(
                listener,
                config,
                backend,
                refresh,
                shutdown,
                std::sync::Arc::new(qbit_prism_server::metrics::Metrics::default()),
            )
            .await
            .unwrap();
        })
    };
    let mut original = Client::connect(first).await;
    original.send(json!({"id":0,"method":"mining.configure","params":[["version-rolling"],{"version-rolling.mask":"0000e000"}]})).await;
    assert_eq!(
        original.response(0).await["result"]["version-rolling"],
        true
    );
    original.login("miner.resume").await;
    let submit = original.solved_submit_version(42, "miner.resume", 0, Some(0x2000));
    let old_extra = original.extranonce1.clone();
    drop(original);
    let mut resumed = Client::connect(second).await;
    resumed.login("miner.resume").await;
    assert_ne!(resumed.extranonce1, old_extra);
    // No configure on the replacement: its negotiated mask is zero, while
    // the old work was rolled under 0000e000 on another physical frontend.
    resumed.send(submit.clone()).await;
    assert_eq!(resumed.response(42).await["result"], true);
    let mut thief = Client::connect(second).await;
    thief.login("miner.thief").await;
    let mut stolen = submit.clone();
    stolen["params"][0] = json!("miner.thief");
    thief.send(stolen).await;
    assert_eq!(thief.response(42).await["error"][0], 21);
    tokio::time::sleep(Duration::from_millis(300)).await;
    resumed.send(submit).await;
    assert_eq!(resumed.response(42).await["error"][0], 21);
    shutdown.send(true).unwrap();
    first_task.await.unwrap();
    second_task.await.unwrap();
}

#[tokio::test]
async fn per_username_capacity_preserves_prior_authorization_on_failed_reauthorize() {
    let (address, backend, _refresh, shutdown, task) = start(StratumConfig {
        max_connections_per_username: 1,
        ..Default::default()
    })
    .await;
    let mut first = Client::connect(address).await;
    first.login("miner.one").await;
    let mut second = Client::connect(address).await;
    second.login("miner.two").await;
    second
        .send(json!({"id":9,"method":"mining.authorize","params":["miner.one","d=100"]}))
        .await;
    assert_eq!(
        second.response(9).await["error"][1],
        "too many connections for username"
    );
    second.send(second.solved_submit(10, "miner.two", 0)).await;
    assert_eq!(second.response(10).await["result"], true);
    assert_eq!(backend.credited_workers.lock().unwrap()[0], "miner.two");
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

/// Polls `mining.authorize` every 20 ms, so a test using it disables the
/// authorization budget, which it does not measure.
async fn authorize_eventually(client: &mut Client, username: &str) {
    timeout(Duration::from_secs(5), async {
        loop {
            client
                .send(json!({"id":90,"method":"mining.authorize","params":[username,"x"]}))
                .await;
            let response = client.response(90).await;
            if response["result"] == true {
                break;
            }
            assert_eq!(response["error"][1], "too many connections for username");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("username capacity was not reclaimed");
}

async fn assert_username_full(client: &mut Client, username: &str) {
    client
        .send(json!({"id":91,"method":"mining.authorize","params":[username,"x"]}))
        .await;
    assert_eq!(
        client.response(91).await["error"][1],
        "too many connections for username"
    );
}

#[tokio::test]
async fn reauthorization_retains_original_username_capacity_until_timer_expiry() {
    let mut config = StratumConfig {
        max_connections_per_username: 1,
        max_jobs_per_connection: 1,
        job_retention_seconds: 0.5,
        stale_grace_seconds: 0.0,
        max_authorize_attempts_per_interval: 0,
        ..Default::default()
    };
    config.vardiff.enabled = false;
    let (address, backend, _refresh, shutdown, task) = start(config).await;
    let mut first = Client::connect(address).await;
    first.login("miner.A").await;
    let mut old_submit = first.solved_submit(10, "miner.B", 0);
    first
        .send(json!({"id":3,"method":"mining.authorize","params":["miner.B","x"]}))
        .await;
    assert_eq!(first.response(3).await["result"], true);
    first.next_job().await;
    let mut second = Client::connect(address).await;
    assert_username_full(&mut second, "miner.A").await;
    first.send(old_submit.clone()).await;
    assert_eq!(first.response(10).await["result"], true);
    assert_eq!(backend.credited_workers.lock().unwrap()[0], "miner.A");

    // Switching back must reuse the session's retained A slot, including when
    // one is the entire limit. Both names still have exactly one occupied slot.
    for (id, username) in [(4, "miner.A"), (5, "miner.B")] {
        first
            .send(json!({"id":id,"method":"mining.authorize","params":[username,"x"]}))
            .await;
        assert_eq!(first.response(id).await["result"], true);
        first.next_job().await;
    }
    assert_username_full(&mut second, "miner.A").await;
    assert_username_full(&mut second, "miner.B").await;

    // The first connection receives no requests or new work while its timer
    // releases expired A jobs. A second connection can then enter as A.
    authorize_eventually(&mut second, "miner.A").await;
    old_submit["id"] = json!(11);
    first.send(old_submit).await;
    assert_eq!(first.response(11).await["error"][0], 21);
    first.send(first.solved_submit(12, "miner.B", 100)).await;
    assert_eq!(first.response(12).await["result"], true);
    assert_eq!(backend.credited_workers.lock().unwrap()[1], "miner.B");
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn reauthorization_disconnect_reclaims_current_and_retained_username_capacity() {
    let (address, _backend, _refresh, shutdown, task) = start(StratumConfig {
        max_connections_per_username: 1,
        max_jobs_per_connection: 1,
        max_authorize_attempts_per_interval: 0,
        ..Default::default()
    })
    .await;
    let mut first = Client::connect(address).await;
    first.login("miner.A").await;
    first
        .send(json!({"id":3,"method":"mining.authorize","params":["miner.B","x"]}))
        .await;
    assert_eq!(first.response(3).await["result"], true);
    first.next_job().await;
    let mut second = Client::connect(address).await;
    let mut third = Client::connect(address).await;
    assert_username_full(&mut second, "miner.A").await;
    assert_username_full(&mut third, "miner.B").await;
    drop(first);
    authorize_eventually(&mut second, "miner.A").await;
    authorize_eventually(&mut third, "miner.B").await;
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

// #478 (coordinator decision): a same-parent payout REPLACEMENT still reclaims
// the username reservation immediately. Option B keeps the superseded jobs as
// BLOCK-ONLY work: their reservation is released at the replacement, exactly as
// discarding them did before, so capacity is reclaimed at once. Block-only
// same-tip work is capped at N per session, counting the graveyard's evicted
// work too. With N = 1 the replacement supersedes two A-era jobs (the evicted
// A job and the live B job), so the older one, A's, is dropped: `unknown-job`.
// With N = 64 both stay reachable for a solved submit, as block-only work.
#[tokio::test]
async fn retained_username_capacity_reclaims_evicted_and_replaced_jobs() {
    for (max_jobs, old_job_kept) in [(1, false), (64, true)] {
        let (address, backend, refresh, shutdown, task) = start(StratumConfig {
            max_connections_per_username: 1,
            max_jobs_per_connection: max_jobs,
            ..Default::default()
        })
        .await;
        let mut first = Client::connect(address).await;
        first.login("miner.A").await;
        let old_submit = first.solved_submit(10, "miner.B", 0);
        first
            .send(json!({"id":3,"method":"mining.authorize","params":["miner.B","x"]}))
            .await;
        assert_eq!(first.response(3).await["result"], true);
        first.next_job().await;
        let mut second = Client::connect(address).await;
        // Active eviction keeps original work creditable in this connection's
        // graveyard, so it also keeps the original username reservation.
        assert_username_full(&mut second, "miner.A").await;
        backend.payout_revision.store(1, Ordering::Relaxed);
        refresh.send(1).unwrap();
        first.next_job().await;
        assert_eq!(first.notify["params"][8], true);
        authorize_eventually(&mut second, "miner.A").await;
        // The superseded job's reservation is released (capacity reclaimed
        // above). Within the block-only cap the job is kept: a solved submit
        // on it reaches the backend as block-only work.
        first.send(old_submit).await;
        let answer = first.response(10).await;
        if old_job_kept {
            assert_eq!(answer["result"], true, "N={max_jobs}: {answer}");
            assert_eq!(
                backend.kinds.lock().unwrap().as_slice(),
                [JobKind::BlockOnly]
            );
        } else {
            assert_eq!(answer["error"][0], 21, "N={max_jobs}: {answer}");
            assert_eq!(
                answer["error"][2]["reason_id"], "unknown-job",
                "N={max_jobs}"
            );
            assert!(backend.kinds.lock().unwrap().is_empty());
        }
        shutdown.send(true).unwrap();
        task.await.unwrap();
    }
}

#[tokio::test]
async fn resumed_expiry_does_not_release_other_retained_work_during_build_failure() {
    let mut config = StratumConfig {
        max_connections_per_username: 1,
        max_jobs_per_connection: 1,
        job_retention_seconds: 30.0,
        ..Default::default()
    };
    config.vardiff.enabled = false;
    let (address, backend, refresh, shutdown, task) = start(config).await;
    let mut original = Client::connect(address).await;
    original.login("miner.A").await;
    let submit = original.solved_submit(10, "miner.A", 0);
    drop(original);
    let mut resumed = Client::connect(address).await;
    authorize_eventually(&mut resumed, "miner.A").await;
    resumed
        .send(json!({"id":1,"method":"mining.subscribe","params":[]}))
        .await;
    resumed.extranonce1 = resumed.response(1).await["result"][1]
        .as_str()
        .unwrap()
        .into();
    resumed.next_job().await;
    backend
        .stored
        .lock()
        .unwrap()
        .get_mut(submit["params"][1].as_str().unwrap())
        .unwrap()
        .3 = Instant::now() + Duration::from_millis(500);
    // With one retained job, restoring the original evicts the new A job.
    resumed.send(submit).await;
    assert_eq!(resumed.response(10).await["result"], true);
    backend.fail_builds.store(100, Ordering::Relaxed);
    resumed
        .send(json!({"id":3,"method":"mining.authorize","params":["miner.B","x"]}))
        .await;
    assert_eq!(resumed.response(3).await["result"], true);
    let mut second = Client::connect(address).await;
    assert_username_full(&mut second, "miner.A").await;
    assert_username_full(&mut second, "miner.B").await;
    // The resumed job expires, but the newly issued A work it evicted still
    // belongs to this connection's graveyard and can credit A.
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_username_full(&mut second, "miner.A").await;
    backend.fail_builds.store(0, Ordering::Relaxed);
    backend.payout_revision.store(1, Ordering::Relaxed);
    refresh.send(1).unwrap();
    resumed.next_job().await;
    authorize_eventually(&mut second, "miner.A").await;
    assert_username_full(&mut second, "miner.B").await;
    assert_eq!(
        backend.credited_workers.lock().unwrap().as_slice(),
        ["miner.A"]
    );
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_cpu_miner_obeys_rate_budget_and_solves_real_headers() {
    let (address, backend, _refresh, shutdown, task) = start(StratumConfig::default()).await;
    let output = timeout(
        Duration::from_secs(10),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_qbit-prism-miner"))
            .args([
                "--address",
                &address.to_string(),
                "--username",
                "miner.native",
                "--threads",
                "2",
                "--hashes-per-second",
                "20",
                "--duration-seconds",
                "5",
                "--max-shares",
                "2",
                "--pause-after-share-ms",
                "10",
            ])
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    let summary: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    assert_eq!(summary["accepted"], 2);
    assert_eq!(summary["threads"], 2);
    let hashes = summary["hashes"].as_u64().unwrap() as f64;
    let elapsed = summary["elapsed_seconds"].as_f64().unwrap();
    assert!(
        hashes <= elapsed * 20.0 + 4.0,
        "miner exceeded aggregate budget: {summary}"
    );
    assert_eq!(backend.shares.lock().unwrap().len(), 2);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_stats_follow_admission_progress_generation_and_disconnect() {
    let config = StratumConfig::default();
    let stats = config.stats.clone();
    let admission = config.initial_job_limit.clone();
    let held = admission.acquire_many_owned(128).await.unwrap();
    let (address, backend, refresh, shutdown, task) = start(config).await;
    let mut client = Client::connect(address).await;
    client
        .send(json!({"id":1,"method":"mining.subscribe","params":[]}))
        .await;
    client.extranonce1 = client.response(1).await["result"][1]
        .as_str()
        .unwrap()
        .into();
    client
        .send(json!({"id":2,"method":"mining.authorize","params":["miner.stats","x"]}))
        .await;
    assert_eq!(client.response(2).await["result"], true);
    timeout(Duration::from_secs(2), async {
        while stats.snapshot(0).pending_builds == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let waiting = stats.snapshot(0);
    assert_eq!(waiting.connections, 1);
    assert_eq!(waiting.authorized, 1);
    assert_eq!(waiting.pending_builds, 1);
    assert_eq!(waiting.authorized_with_current_work, 0);
    drop(held);
    client.next_job().await;
    timeout(Duration::from_secs(2), async {
        while stats.snapshot(0).job_delivery_successes == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let delivered = stats.snapshot(0);
    assert_eq!(delivered.pending_builds, 0);
    assert_eq!(delivered.authorized_with_current_work, 1);
    assert!(delivered.last_delivery_progress_age_seconds.is_some());
    backend.generation.store(1, Ordering::SeqCst);
    refresh.send(1).unwrap();
    client.next_job().await;
    timeout(Duration::from_secs(2), async {
        while stats.snapshot(1).authorized_with_current_work == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(stats.snapshot(0).authorized_with_current_work, 0);
    drop(client);
    timeout(Duration::from_secs(2), async {
        while stats.snapshot(1).connections != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let drained = stats.snapshot(1);
    assert_eq!(drained.authorized, 0);
    assert_eq!(drained.pending_builds, 0);
    assert_eq!(drained.authorized_with_current_work, 0);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn admission_timeout_records_failure_and_shutdown_releases_session_stats() {
    let config = StratumConfig {
        initial_job_timeout_seconds: 0.1,
        ..Default::default()
    };
    let stats = config.stats.clone();
    let held = config
        .initial_job_limit
        .clone()
        .acquire_many_owned(128)
        .await
        .unwrap();
    let (address, _backend, _refresh, shutdown, task) = start(config).await;
    let mut client = Client::connect(address).await;
    client
        .send(json!({"id":1,"method":"mining.subscribe","params":[]}))
        .await;
    client.response(1).await;
    client
        .send(json!({"id":2,"method":"mining.authorize","params":["miner.timeout","x"]}))
        .await;
    assert_eq!(client.response(2).await["result"], true);
    timeout(Duration::from_secs(2), async {
        while stats.snapshot(0).job_delivery_failures == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(stats.snapshot(0).pending_builds, 0);
    shutdown.send(true).unwrap();
    task.await.unwrap();
    drop(held);
    let snapshot = stats.snapshot(0);
    assert_eq!(snapshot.connections, 0);
    assert_eq!(snapshot.authorized, 0);
    assert_eq!(snapshot.pending_builds, 0);
}

// --- P2 admission: per-source cap and per-session budgets (#276) -------------

fn refusal_total(metrics: &qbit_prism_server::metrics::Metrics, reason: &str) -> f64 {
    let key = format!("qbit_prism_stratum_connection_refusals_total{{reason=\"{reason}\"}} ");
    metrics
        .render()
        .lines()
        .find_map(|line| line.strip_prefix(&key))
        .map(|value| value.parse().unwrap())
        .unwrap_or(f64::NAN)
}

fn budget_refusals(metrics: &qbit_prism_server::metrics::Metrics) -> [f64; 3] {
    [
        refusal_total(metrics, "malformed_frame_budget"),
        refusal_total(metrics, "unknown_job_budget"),
        refusal_total(metrics, "authorize_budget"),
    ]
}

async fn wait_for_connections(stats: &Arc<StratumStats>, count: usize) {
    timeout(Duration::from_secs(5), async {
        while stats.snapshot(0).connections != count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the session count never reached the expected value");
}

/// Refusal at accept closes the socket without writing a byte, exactly as the
/// existing global limit does.
async fn assert_socket_refused(address: std::net::SocketAddr) {
    use tokio::io::AsyncReadExt;
    let mut refused = TcpStream::connect(address).await.unwrap();
    let mut bytes = Vec::new();
    match timeout(Duration::from_secs(5), refused.read_to_end(&mut bytes))
        .await
        .expect("the refused socket stayed open")
    {
        Ok(_) => assert!(bytes.is_empty(), "refused socket received {bytes:?}"),
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset),
    }
}

#[tokio::test]
async fn per_source_cap_refuses_at_accept_without_backend_work_and_frees_the_slot_on_close() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let config = StratumConfig {
        max_connections_per_ip: 1,
        ..Default::default()
    };
    let stats = config.stats.clone();
    let (address, backend, _refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    let mut held = Client::connect(address).await;
    held.login("miner.held").await;
    assert_eq!(refusal_total(&metrics, "ip_limit"), 0.);
    let allocated = backend.sessions.load(Ordering::SeqCst);

    assert_socket_refused(address).await;
    assert_eq!(refusal_total(&metrics, "ip_limit"), 1.);
    // The decision is taken at accept: no session identity was allocated and
    // no other refusal reason was recorded for it.
    assert_eq!(backend.sessions.load(Ordering::SeqCst), allocated);
    assert_eq!(backend.authorize_calls.load(Ordering::SeqCst), 1);
    assert_eq!(refusal_total(&metrics, "global_limit"), 0.);
    assert_eq!(stats.snapshot(0).connections, 1);

    // The permit is released by the session task, so the slot returns.
    drop(held);
    wait_for_connections(&stats, 0).await;
    let mut replacement = Client::connect(address).await;
    replacement.login("miner.replacement").await;
    assert_eq!(refusal_total(&metrics, "ip_limit"), 1.);
    drop(replacement);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn per_source_cap_is_one_budget_across_the_default_and_highdiff_listeners() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let config = StratumConfig {
        max_connections_per_ip: 2,
        ..Default::default()
    };
    // `highdiff_config` derives its listener by cloning the default config;
    // derive it the same way so both listeners hold the one registry Arc.
    let mut highdiff = config.clone();
    highdiff.listener_name = "highdiff".into();
    let stats = config.stats.clone();
    let (address, backend, refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let high_address = listener.local_addr().unwrap();
    let high_task = tokio::spawn(run_listener(
        listener,
        highdiff,
        backend.clone(),
        refresh.subscribe(),
        shutdown.subscribe(),
        metrics.clone(),
    ));
    let mut ordinary = Client::connect(address).await;
    ordinary.login("miner.ordinary").await;
    let mut high = Client::connect(high_address).await;
    high.login("miner.high").await;
    // Two slots are spent, one on each port: both ports now refuse.
    assert_socket_refused(high_address).await;
    assert_socket_refused(address).await;
    assert_eq!(refusal_total(&metrics, "ip_limit"), 2.);

    // Closing the highdiff connection frees a slot the default port can use.
    drop(high);
    wait_for_connections(&stats, 1).await;
    let mut replacement = Client::connect(address).await;
    replacement.login("miner.replacement").await;
    assert_eq!(refusal_total(&metrics, "ip_limit"), 2.);
    drop((ordinary, replacement));
    shutdown.send(true).unwrap();
    task.await.unwrap();
    high_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn per_source_cap_of_zero_admits_every_connection_from_one_address() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let config = StratumConfig::default();
    assert_eq!(config.max_connections_per_ip, 0, "the default must be off");
    let stats = config.stats.clone();
    let (address, _backend, _refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    let mut clients = Vec::new();
    for index in 0..8 {
        let mut client = Client::connect(address).await;
        client.login(&format!("miner.rig{index}")).await;
        clients.push(client);
    }
    wait_for_connections(&stats, 8).await;
    assert_eq!(refusal_total(&metrics, "ip_limit"), 0.);
    drop(clients);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn malformed_frame_budget_counts_frames_not_bytes_and_then_disconnects() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let config = StratumConfig {
        max_malformed_frames_per_interval: 4,
        session_budget_interval_seconds: 600.0,
        ..Default::default()
    };
    let (address, _backend, _refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.junk").await;
    // Valid traffic is never charged, so the whole budget is still available.
    // Each junk frame is far longer than the budget: a byte count would have
    // disconnected on the first one.
    for (index, frame) in ["not json at all", "[1,2,3]", "{\"id\":1}", "null"]
        .into_iter()
        .enumerate()
    {
        client.writer.write_all(frame.as_bytes()).await.unwrap();
        client.writer.write_all(b"\n").await.unwrap();
        let error = client.read().await;
        assert_eq!(
            error["error"][2]["reason_id"], "malformed-submit",
            "{index}"
        );
    }
    let health = client.request_health(90).await;
    assert_eq!(health["result"]["ready"], false, "budget closed early");
    assert_eq!(budget_refusals(&metrics), [0., 0., 0.]);

    client
        .send(json!({"id":91,"method":"mining.nonsense","params":[]}))
        .await;
    let closing = client.expect_closed().await;
    assert_eq!(
        closing.last().unwrap()["error"][2]["reason_id"],
        "malformed-submit",
        "the spent budget must answer before closing"
    );
    assert_eq!(budget_refusals(&metrics), [1., 0., 0.]);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn every_unknown_job_miss_is_requeried_and_charged_until_the_budget_disconnects() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let config = StratumConfig {
        max_unknown_jobs_per_interval: 8,
        session_budget_interval_seconds: 600.0,
        ..Default::default()
    };
    let (address, backend, _refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.stale").await;
    // No negative cache: a repeated unknown ID is looked up again every time,
    // and every lookup that misses is charged.
    for id in 0..8 {
        let rejected = client
            .request_submit(1000 + id, "miner.stale", "repeated-unknown")
            .await;
        assert_eq!(rejected["error"][2]["reason_id"], "unknown-job");
    }
    assert_eq!(backend.resume_calls.load(Ordering::SeqCst), 8);
    assert_eq!(budget_refusals(&metrics), [0., 0., 0.]);

    for id in 0..200 {
        let request = client.unknown_job_submit(3000 + id, "miner.stale", "repeated-unknown");
        client.send(request).await;
    }
    client.expect_closed().await;
    let lookups = backend.resume_calls.load(Ordering::SeqCst);
    assert_eq!(
        lookups, 9,
        "200 unknown submits beyond a budget of 8 must cost exactly one more lookup"
    );
    assert_eq!(budget_refusals(&metrics), [0., 1., 0.]);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn a_transient_resume_miss_recovers_on_the_next_submit_of_the_same_job() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let (address, backend, _refresh, shutdown, task) =
        start_with_metrics(StratumConfig::default(), metrics.clone()).await;
    // The job is issued to one connection and submitted on another, so the
    // second session must resume it from the backend.
    let mut issuer = Client::connect(address).await;
    issuer.login("miner.race").await;
    let job_id = issuer.notify["params"][0].as_str().unwrap().to_string();
    let mut resumer = Client::connect(address).await;
    resumer.login("miner.race").await;
    assert_ne!(resumer.notify["params"][0], issuer.notify["params"][0]);

    // A frontend momentarily behind on the payout revision misses the resume.
    backend.payout_revision.fetch_add(1, Ordering::SeqCst);
    let missed = resumer.request_submit(1, "miner.race", &job_id).await;
    assert_eq!(missed["error"][2]["reason_id"], "unknown-job");
    backend.payout_revision.fetch_sub(1, Ordering::SeqCst);
    // The very next submit re-queries and finds the job: nothing remembered
    // the transient miss.
    let recovered = resumer.request_submit(2, "miner.race", &job_id).await;
    assert_ne!(
        recovered["error"][2]["reason_id"], "unknown-job",
        "a transient miss must not stick: {recovered}"
    );
    assert_eq!(backend.resume_calls.load(Ordering::SeqCst), 2);
    assert_eq!(budget_refusals(&metrics), [0., 0., 0.]);
    drop((issuer, resumer));
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn authorize_budget_bounds_username_cycling_and_keeps_reauthorization_working() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let config = StratumConfig {
        max_authorize_attempts_per_interval: 8,
        session_budget_interval_seconds: 600.0,
        ..Default::default()
    };
    let (address, backend, _refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.first").await;
    // Re-authorizing to switch usernames stays supported inside the budget.
    for id in 0..7 {
        client
            .send(json!({"id":500+id,"method":"mining.authorize","params":[format!("miner.rig{id}"),"x"]}))
            .await;
        assert_eq!(client.response(500 + id).await["result"], true);
    }
    assert_eq!(backend.authorize_calls.load(Ordering::SeqCst), 8);
    assert_eq!(budget_refusals(&metrics), [0., 0., 0.]);

    for id in 0..200 {
        client
            .send(json!({"id":600+id,"method":"mining.authorize","params":[format!("miner.cycle{id}"),"x"]}))
            .await;
    }
    client.expect_closed().await;
    let calls = backend.authorize_calls.load(Ordering::SeqCst);
    assert!(
        calls <= 8,
        "{calls} address validations for 200 authorize attempts beyond a budget of 8"
    );
    assert_eq!(budget_refusals(&metrics), [0., 0., 1.]);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

/// #823: unconfigured, a session has 32 authorization attempts per interval,
/// so username cycling on one connection is bounded by default.
#[tokio::test]
async fn the_default_authorize_budget_bounds_username_cycling() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let config = StratumConfig::default();
    assert_eq!(config.max_authorize_attempts_per_interval, 32);
    assert_eq!(config.session_budget_interval_seconds, 60.0);
    let (address, backend, _refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.first").await;
    let mut switched = 0;
    for id in 0..200 {
        client
            .send(json!({"id":600+id,"method":"mining.authorize","params":[format!("miner.cycle{id}"),"x"]}))
            .await;
        let response = client.response(600 + id).await;
        if response["result"] != true {
            assert_eq!(response["error"][1], "too many authorization attempts");
            break;
        }
        switched += 1;
    }
    // The login and 31 switches spend the whole window's allowance.
    assert_eq!(switched, 31);
    client.expect_closed().await;
    assert_eq!(backend.authorize_calls.load(Ordering::SeqCst), 32);
    assert_eq!(budget_refusals(&metrics), [0., 0., 1.]);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn recommended_budgets_admit_a_thousand_valid_submits_and_an_honest_stale_burst() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    // The values docs/prism-b4-stratum-admission.md recommends as a start.
    let config = StratumConfig {
        session_budget_interval_seconds: 60.0,
        max_malformed_frames_per_interval: 64,
        max_unknown_jobs_per_interval: 256,
        max_authorize_attempts_per_interval: 32,
        max_connections_per_ip: 0,
        ..Default::default()
    };
    // Hold the share difficulty still so the control measures budgets only.
    let mut config = config;
    config.vardiff.enabled = false;
    let stats = config.stats.clone();
    let (address, backend, refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.honest").await;
    let started = Instant::now();
    for index in 0..1000u32 {
        let request =
            client.solved_submit_version(10_000 + index as u64, "miner.honest", index * 4096, None);
        client.send(request).await;
        let accepted = client.response(10_000 + index as u64).await;
        assert!(
            accepted["error"].is_null(),
            "valid submit {index} was refused: {accepted}"
        );
    }
    assert!(
        started.elapsed() < Duration::from_secs(60),
        "the control must stay inside one budget window"
    );
    assert_eq!(budget_refusals(&metrics), [0., 0., 0.]);
    assert_eq!(stats.snapshot(0).connections, 1);

    // An honest staleness burst: a payout revision change retires the work
    // this session still holds, so its in-flight submits arrive as unknown.
    let stale: Vec<Value> = (0..64)
        .map(|index| {
            client.solved_submit_version(
                20_000 + index,
                "miner.honest",
                900_000 + index as u32 * 4096,
                None,
            )
        })
        .collect();
    backend.payout_revision.fetch_add(1, Ordering::SeqCst);
    backend.generation.fetch_add(1, Ordering::SeqCst);
    refresh.send(1).unwrap();
    for (index, request) in stale.into_iter().enumerate() {
        let id = request["id"].as_u64().unwrap();
        client.send(request).await;
        let response = client.response(id).await;
        assert!(
            response["error"].is_null()
                || response["error"][2]["reason_id"] == "unknown-job"
                || response["error"][2]["reason_id"] == "stale-job",
            "unexpected answer to stale submit {index}: {response}"
        );
    }
    assert_eq!(
        budget_refusals(&metrics),
        [0., 0., 0.],
        "an honest staleness burst inside the budget must not disconnect"
    );
    assert_eq!(stats.snapshot(0).connections, 1);

    // Re-authorizing still works with every budget enabled.
    client
        .send(json!({"id":30_000,"method":"mining.authorize","params":["miner.second","x"]}))
        .await;
    assert_eq!(client.response(30_000).await["result"], true);
    drop(client);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn a_budget_disconnect_releases_the_global_per_source_and_per_username_permits() {
    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let config = StratumConfig {
        connection_limit: ConnectionLimit::new(1),
        max_connections_per_ip: 1,
        max_connections_per_username: 1,
        max_malformed_frames_per_interval: 1,
        session_budget_interval_seconds: 600.0,
        ..Default::default()
    };
    let stats = config.stats.clone();
    let (address, _backend, _refresh, shutdown, task) =
        start_with_metrics(config, metrics.clone()).await;
    let mut client = Client::connect(address).await;
    client.login("miner.only").await;
    for _ in 0..2 {
        client
            .send(json!({"id":1,"method":"mining.nonsense","params":[]}))
            .await;
    }
    client.expect_closed().await;
    drop(client);
    wait_for_connections(&stats, 0).await;
    assert_eq!(budget_refusals(&metrics), [1., 0., 0.]);
    // Every keyed and global permit the disconnected session held is back.
    let mut replacement = Client::connect(address).await;
    replacement.login("miner.only").await;
    assert_eq!(refusal_total(&metrics, "global_limit"), 0.);
    assert_eq!(refusal_total(&metrics, "ip_limit"), 0.);
    assert_eq!(refusal_total(&metrics, "username_limit"), 0.);
    drop(replacement);
    shutdown.send(true).unwrap();
    task.await.unwrap();
}

/// Run the real `check-config` entry point in an isolated process, as
/// `config_cli.rs` does, so validation sees the same effective value the
/// runtime reads.
async fn check_config(settings: &[(&str, &str)]) -> std::process::Output {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_qbit-prism-server"));
    command.arg("check-config").kill_on_drop(true);
    for (name, _) in std::env::vars().filter(|(name, _)| {
        name.starts_with("PRISM_") || name.starts_with("QBIT_") || name == "RUST_LOG"
    }) {
        command.env_remove(name);
    }
    command
        .env("PRISM_RUNTIME_WORKERS", "2")
        .env(
            "PRISM_DATABASE_URL",
            "postgresql://operator:test-only-password@127.0.0.1:1/offline",
        )
        .env("QBIT_RPC_URL", "http://127.0.0.1:1/")
        .env("QBIT_CHAIN", "regtest")
        .env("PRISM_ALLOW_TEST_SIGNING_SEEDS", "1");
    for (name, value) in pool_fee::default_pool_fee(settings.iter().map(|(name, _)| *name)) {
        command.env(name, value);
    }
    for (name, value) in settings {
        command.env(name, value);
    }
    timeout(Duration::from_secs(30), command.output())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn admission_settings_reject_malformed_and_out_of_range_values_by_name() {
    let names = [
        "PRISM_STRATUM_MAX_CONNECTIONS_PER_IP",
        "PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS",
        "PRISM_STRATUM_MAX_MALFORMED_FRAMES_PER_INTERVAL",
        "PRISM_STRATUM_MAX_UNKNOWN_JOBS_PER_INTERVAL",
        "PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL",
    ];
    // Malformed values fail as `invalid <name>` through the shared parser.
    for name in names {
        for value in ["banana", "-1", "1e999999"] {
            let output = check_config(&[(name, value)]).await;
            let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
            assert!(!output.status.success(), "{name}={value} was accepted");
            assert!(stderr.contains(name), "{name}={value}: {stderr}");
        }
    }
    // Out-of-range values fail with the setting's own named failure.
    for (name, value) in [
        ("PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS", "3601"),
        ("PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS", "0"),
        ("PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS", "NaN"),
        ("PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS", "inf"),
        ("PRISM_STRATUM_MAX_MALFORMED_FRAMES_PER_INTERVAL", "1000001"),
        ("PRISM_STRATUM_MAX_UNKNOWN_JOBS_PER_INTERVAL", "1000001"),
        (
            "PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL",
            "1000001",
        ),
    ] {
        let output = check_config(&[(name, value)]).await;
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success(), "{name}={value} was accepted");
        assert!(stderr.contains(name), "{name}={value}: {stderr}");
    }
    // Empty selects the default, and every boundary value is accepted.
    for (name, value) in [
        ("PRISM_STRATUM_MAX_CONNECTIONS_PER_IP", ""),
        ("PRISM_STRATUM_MAX_CONNECTIONS_PER_IP", "0"),
        ("PRISM_STRATUM_MAX_CONNECTIONS_PER_IP", "1"),
        ("PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS", ""),
        ("PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS", "3600"),
        ("PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS", "0.5"),
        ("PRISM_STRATUM_MAX_MALFORMED_FRAMES_PER_INTERVAL", "1000000"),
        ("PRISM_STRATUM_MAX_UNKNOWN_JOBS_PER_INTERVAL", "0"),
        ("PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL", "1"),
    ] {
        let output = check_config(&[(name, value)]).await;
        assert!(
            output.status.success(),
            "{name}={value} rejected: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[path = "observability/stratum.rs"]
mod observability;

#[path = "observability/privacy.rs"]
mod metrics_privacy;

/// Set in the child [`a_listener_out_of_descriptors_keeps_its_sessions_and_serves_the_next_miner`]
/// runs itself as, under [`DESCRIPTOR_EXHAUSTION_NOFILE`].
#[cfg(target_os = "linux")]
const DESCRIPTOR_EXHAUSTION_CHILD: &str = "PRISM_TEST_DESCRIPTOR_EXHAUSTION_CHILD";
#[cfg(target_os = "linux")]
const DESCRIPTOR_EXHAUSTION_NOFILE: libc::rlim_t = 64;
#[cfg(target_os = "linux")]
const DESCRIPTOR_EXHAUSTION_DONE: &str = "descriptor exhaustion ridden out";

/// `accept()` failing for want of a descriptor (`EMFILE`) used to end the
/// listener, abort its sessions and stop the frontend. The listener runs in a
/// child process whose descriptor limit is low: connections are opened until
/// the process has none left, so every accept fails; a session already open
/// is still answered and the listener still runs; once the connections close,
/// a new miner's `mining.subscribe` is answered. The retries are paced: no
/// more failed accepts than one per pause in the time descriptors ran out.
#[cfg(target_os = "linux")]
#[test]
fn a_listener_out_of_descriptors_keeps_its_sessions_and_serves_the_next_miner() {
    if std::env::var_os(DESCRIPTOR_EXHAUSTION_CHILD).is_some() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(descriptor_exhaustion_child());
        return;
    }
    use std::os::unix::process::CommandExt;
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            "a_listener_out_of_descriptors_keeps_its_sessions_and_serves_the_next_miner",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(DESCRIPTOR_EXHAUSTION_CHILD, "1");
    // SAFETY: the closure only calls setrlimit, which is async-signal-safe,
    // and reads errno.
    unsafe {
        child.pre_exec(|| {
            let limit = libc::rlimit {
                rlim_cur: DESCRIPTOR_EXHAUSTION_NOFILE,
                rlim_max: DESCRIPTOR_EXHAUSTION_NOFILE,
            };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &limit) == 0 {
                Ok(())
            } else {
                Err(std::io::Error::last_os_error())
            }
        });
    }
    // The child is waited for with a deadline: a hung child is killed and
    // fails the test with what it printed, not the whole job at its timeout.
    let child = child
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || sender.send(child.wait_with_output()));
    let output = match receiver.recv_timeout(Duration::from_secs(120)) {
        Ok(output) => output.unwrap(),
        Err(_) => {
            // SAFETY: kill(2) on the child's own PID, which it still holds:
            // its waiter has not reaped it.
            unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
            let output = receiver.recv().unwrap().unwrap();
            panic!(
                "the child hung and was killed:\n{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains(DESCRIPTOR_EXHAUSTION_DONE),
        "the child failed ({}):\n{stdout}\n{stderr}",
        output.status
    );
    for line in stdout
        .lines()
        .filter(|line| line.contains(DESCRIPTOR_EXHAUSTION_DONE))
    {
        eprintln!("{line}");
    }
}

#[cfg(target_os = "linux")]
async fn descriptor_exhaustion_child() {
    let log = Arc::new(Mutex::new(Vec::<u8>::new()));
    let sink = log.clone();
    let _dump = DumpLogOnPanic(log.clone());
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .json()
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || LogSink(sink.clone()))
            .finish(),
    )
    .unwrap();
    let lines = |message: &str| -> Vec<Value> {
        String::from_utf8_lossy(&log.lock().unwrap())
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|line| {
                line["fields"]["message"]
                    .as_str()
                    .is_some_and(|m| m.starts_with(message))
            })
            .collect()
    };
    const FAILED: &str = "Stratum listener accept failed";
    const RECOVERED: &str = "Stratum listener accepting again";

    let metrics = Arc::new(qbit_prism_server::metrics::Metrics::default());
    let (address, _backend, _refresh, shutdown, task) =
        start_with_metrics(StratumConfig::default(), metrics.clone()).await;
    let mut served = Client::connect(address).await;
    served
        .send(json!({"id":1,"method":"mining.subscribe","params":[]}))
        .await;
    assert!(served.response(1).await["error"].is_null());

    // Nothing yields to the listener while these connect, so every one waits
    // in its accept queue and the process ends with no descriptor left.
    let exhausted_from = Instant::now();
    let mut held = Vec::new();
    loop {
        match std::net::TcpStream::connect(address) {
            Ok(stream) => held.push(stream),
            Err(error) if error.raw_os_error() == Some(libc::EMFILE) => break,
            Err(error) => panic!("connect failed other than for want of a descriptor: {error}"),
        }
    }
    assert!(!held.is_empty(), "no connection fit under the limit");
    let deadline = Instant::now() + Duration::from_secs(10);
    while lines(FAILED).is_empty() {
        assert!(Instant::now() < deadline, "no accept failed");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let warning = &lines(FAILED)[0];
    assert_eq!(warning["level"], "WARN", "{warning}");
    assert_eq!(warning["fields"]["kind"], "EMFILE", "{warning}");
    // The listener rides it out: still running, and its session still served.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!task.is_finished(), "the listener ended on EMFILE");
    assert_eq!(served.request_health(2).await["result"]["ready"], false);
    assert!(
        lines(RECOVERED).is_empty(),
        "an accept succeeded with no descriptor free"
    );

    drop(held);
    let mut miner = Client::connect(address).await;
    miner
        .send(json!({"id":1,"method":"mining.subscribe","params":[]}))
        .await;
    let subscribed = miner.response(1).await;
    assert!(
        subscribed["error"].is_null() && subscribed["result"][1].is_string(),
        "{subscribed}"
    );
    let window = exhausted_from.elapsed();
    assert!(!task.is_finished(), "the listener ended");
    // The first line after the warned run reports it whole. Once the
    // connections close, more are queued than descriptors are free, so a
    // second, shorter run can follow; no line names it within the interval.
    let recovered = lines(RECOVERED);
    assert!(
        !recovered.is_empty(),
        "no accept after the run was reported"
    );
    // Each line counts the failures since the one before: the warning was
    // the run's first, and the recovery line counts the rest.
    let failures = lines(FAILED)[0]["fields"]["failed_accepts"]
        .as_u64()
        .unwrap()
        + recovered[0]["fields"]["failed_accepts"].as_u64().unwrap();
    // Every retry waits out the pause, so the failures cannot outnumber the
    // pauses that fit in the window; a spinning loop fails millions of times.
    let pause = qbit_prism_server::listen::ACCEPT_RETRY_PAUSE;
    let pauses = (window.as_millis() / pause.as_millis()) as u64;
    assert!(
        (1..=pauses + 1).contains(&failures),
        "{failures} failed accepts in {window:?}"
    );
    // #933: every one the lines report is counted as a want of descriptors,
    // with any of a second run that no line has reported yet.
    let counted = |kind: &str| {
        let key = format!("qbit_prism_stratum_accept_failures_total{{kind=\"{kind}\"}} ");
        metrics
            .render()
            .lines()
            .find_map(|line| line.strip_prefix(&key).map(str::to_owned))
            .unwrap_or_else(|| panic!("no {key}sample"))
            .parse::<f64>()
            .unwrap() as u64
    };
    let descriptors = counted("descriptors");
    assert!(
        descriptors >= failures,
        "{descriptors} failed accepts counted, {failures} logged"
    );

    shutdown.send(true).unwrap();
    timeout(Duration::from_secs(15), task)
        .await
        .expect("the listener did not drain")
        .unwrap();
    println!(
        "{DESCRIPTOR_EXHAUSTION_DONE}: {failures} failed accepts in {} ms",
        window.as_millis()
    );
}

/// Prints the child's log to stderr, which the parent shows, when the child
/// fails.
#[cfg(target_os = "linux")]
struct DumpLogOnPanic(Arc<Mutex<Vec<u8>>>);

#[cfg(target_os = "linux")]
impl Drop for DumpLogOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let log = self
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            eprintln!("the child's log:\n{}", String::from_utf8_lossy(&log));
        }
    }
}

/// The child's log, kept in memory: a descriptor-starved process cannot
/// rely on writing anywhere else.
#[cfg(target_os = "linux")]
struct LogSink(Arc<Mutex<Vec<u8>>>);

#[cfg(target_os = "linux")]
impl std::io::Write for LogSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
