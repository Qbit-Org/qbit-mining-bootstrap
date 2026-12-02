//! #887: one deadline covers a whole job delivery, from the start of its
//! rebuild-lane and admission waits through its build and its persistence.
//! Before, the build and the persistence each had the session's whole
//! deadline, so a delivery whose build was slow held its session's one
//! delivery slot for up to twice that deadline, and every request the session
//! holds for a delivery waited as long. The clock is paused: a test sleeps
//! and times on Tokio's clock, which jumps to the next timer whenever every
//! task is idle, so these take no real time.
use super::*;
use qbit_pool_builder::{build_manifest, CoinbaseBuildRequest, WeightedEntitlement};

/// The session deadline under test (`initial_job_timeout_seconds`).
const DEADLINE: Duration = Duration::from_secs(30);

/// How long a build may take before persistence must give up. Under the
/// pre-#887 deadlines the persistence still had the whole `DEADLINE` after it,
/// so a delivery failed at `DEADLINE + SLOW_BUILD`.
const SLOW_BUILD: Duration = Duration::from_secs(20);

const PARENT: &str = "11111111111111111111111111111111111111111111111111111111111111aa";

/// Builds after `build_delay` and never finishes persisting a job, as when
/// the ledger stops answering once the build is done.
struct StalledPersistence {
    build_delay: Duration,
    /// The published work's parent and payout revision, so a session whose
    /// newest job is on it holds current work and rebuilds through the lane.
    published: Option<(String, i64)>,
    persist_calls: AtomicU64,
}

impl StalledPersistence {
    fn new(build_delay: Duration) -> Self {
        Self {
            build_delay,
            published: None,
            persist_calls: AtomicU64::new(0),
        }
    }
}

impl MiningBackend for StalledPersistence {
    type Context = ();
    async fn published_work_hint(&self) -> Option<(String, i64)> {
        self.published.clone()
    }
    async fn new_session_id(&self) -> std::result::Result<SessionId, StratumError> {
        Ok(SessionId::from(1))
    }
    async fn authorize(&self, username: &str) -> std::result::Result<Worker, StratumError> {
        Ok(worker(username))
    }
    async fn build_job(
        &self,
        worker: &Worker,
        extranonce1: &str,
        difficulty: f64,
        minimum: f64,
    ) -> std::result::Result<MiningJob<()>, StratumError> {
        tokio::time::sleep(self.build_delay).await;
        let template = json!({"version":0x20000000u32,"bits":"207fffff","curtime":1_700_000_000u32,"previousblockhash":PARENT,"transactions":[]});
        let manifest = build_manifest(CoinbaseBuildRequest {
            block_height: 1,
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
        let wire = Job::from_manifest(
            "stalled-persistence".into(),
            &template,
            &manifest,
            extranonce1,
            8,
            difficulty,
            minimum,
            true,
        )
        .unwrap();
        Ok(MiningJob {
            wire,
            context: Arc::new(()),
        })
    }
    async fn persist_issued_job(
        &self,
        _worker: &Worker,
        _job: &MiningJob<()>,
        _version_mask: u32,
        _ttl: Duration,
    ) -> std::result::Result<(), StratumError> {
        self.persist_calls.fetch_add(1, Ordering::SeqCst);
        std::future::pending().await
    }
    async fn submit(
        &self,
        _worker: &Worker,
        _job: &MiningJob<()>,
        _submission: Submission,
        _grace: StaleGrace,
    ) -> std::result::Result<(), StratumError> {
        Err(StratumError::backend("no shares in this test"))
    }
}

fn worker(username: &str) -> Worker {
    Worker {
        username: username.into(),
        payout_address: username.split('.').next().unwrap().into(),
        worker_name: username.split_once('.').map(|(_, name)| name.into()),
        p2mr_program_hex: "ab".repeat(32),
    }
}

fn config() -> StratumConfig {
    let mut config = StratumConfig {
        initial_job_timeout_seconds: DEADLINE.as_secs_f64(),
        ..Default::default()
    };
    config.vardiff.enabled = false;
    config
}

/// Drive one delivery as the session loop does, with `prior` as the session's
/// newest job: its error and how long it took on Tokio's clock.
async fn deliver(
    backend: &StalledPersistence,
    config: &StratumConfig,
    prior: Option<(String, i64)>,
) -> (StratumError, Duration) {
    let (_publications, refresh) = watch::channel(0);
    let started = tokio::time::Instant::now();
    let delivery = prepare_job(
        backend,
        DeliveryInputs {
            worker: worker("miner.rig"),
            extranonce1: "00000001".into(),
            difficulty: 1e-12,
            miner_version_mask: None,
            prior,
        },
        config,
        &crate::metrics::Metrics::default(),
        refresh,
    )
    .await;
    let elapsed = started.elapsed();
    let Err(error) = delivery else {
        panic!("a delivery whose persistence never finishes was delivered");
    };
    (error, elapsed)
}

/// The session's answer to request `id`, skipping the notifications and
/// answers before it.
async fn answer<R: tokio::io::AsyncBufRead + Unpin>(
    lines: &mut tokio::io::Lines<R>,
    id: u64,
) -> Value {
    loop {
        let line = lines
            .next_line()
            .await
            .unwrap()
            .expect("the session closed");
        let message: Value = serde_json::from_str(&line).unwrap();
        if message["id"] == id {
            return message;
        }
    }
}

/// The delivery ended at its one deadline, give or take the timer's
/// millisecond granularity.
fn assert_ended_at_the_deadline(elapsed: Duration) {
    assert!(
        elapsed >= DEADLINE && elapsed < DEADLINE + Duration::from_millis(10),
        "the delivery ended after {elapsed:?}, not at its {DEADLINE:?} deadline"
    );
}

/// The issue's case: a build that took most of the deadline leaves its
/// persistence only the rest of it, so the delivery ends at the deadline,
/// not a whole deadline after its build.
#[tokio::test(start_paused = true)]
async fn a_slow_build_leaves_persistence_only_the_rest_of_the_deadline() {
    let backend = StalledPersistence::new(SLOW_BUILD);
    let (error, elapsed) = deliver(&backend, &config(), None).await;
    assert_eq!(error.message, "job persistence timed out");
    assert_eq!(backend.persist_calls.load(Ordering::SeqCst), 1);
    assert_ended_at_the_deadline(elapsed);
}

/// The deadline starts before the wait for the shared initial-job admission,
/// not when the build is admitted.
#[tokio::test(start_paused = true)]
async fn the_delivery_deadline_includes_the_admission_wait() {
    let config = config();
    let admission = config.initial_job_limit.clone();
    let held = admission
        .clone()
        .acquire_many_owned(admission.available_permits() as u32)
        .await
        .unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(SLOW_BUILD).await;
        drop(held);
    });
    let backend = StalledPersistence::new(Duration::ZERO);
    let (error, elapsed) = deliver(&backend, &config, None).await;
    assert_eq!(error.message, "job persistence timed out");
    assert_eq!(backend.persist_calls.load(Ordering::SeqCst), 1);
    assert_ended_at_the_deadline(elapsed);
}

/// And before a rebuild of current work waits in the rebuild lane (#604).
#[tokio::test(start_paused = true)]
async fn the_delivery_deadline_includes_the_rebuild_lane_wait() {
    let config = config();
    let lane = config.rebuild_job_limit.clone();
    let held = lane
        .clone()
        .acquire_many_owned(lane.available_permits() as u32)
        .await
        .unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(SLOW_BUILD).await;
        drop(held);
    });
    let current = (PARENT.to_owned(), 7);
    let backend = StalledPersistence {
        published: Some(current.clone()),
        ..StalledPersistence::new(Duration::ZERO)
    };
    let (error, elapsed) = deliver(&backend, &config, Some(current)).await;
    assert_eq!(error.message, "job persistence timed out");
    assert_eq!(backend.persist_calls.load(Ordering::SeqCst), 1);
    assert_ended_at_the_deadline(elapsed);
}

/// A deadline beyond the clock's range, which the configuration accepts, is
/// taken as far in the future, as `tokio::time::timeout` takes it, rather
/// than panicking in every delivery.
#[tokio::test(start_paused = true)]
async fn a_deadline_beyond_the_clocks_range_is_far_in_the_future() {
    let unbounded = StratumConfig {
        initial_job_timeout_seconds: 1.5e19,
        ..config()
    };
    unbounded.validate().unwrap();
    let backend = StalledPersistence::new(SLOW_BUILD);
    assert!(
        timeout(
            Duration::from_secs(86_400),
            deliver(&backend, &unbounded, None)
        )
        .await
        .is_err(),
        "a delivery under a far-future deadline ended within a day"
    );
    assert_eq!(backend.persist_calls.load(Ordering::SeqCst), 1);
}

/// A build that finishes only as the deadline passes leaves no time to
/// persist, so persistence never starts: started, it would be polled once
/// and dropped at once, which can begin ledger work for nothing.
#[tokio::test(start_paused = true)]
async fn a_build_that_ends_at_the_deadline_starts_no_persistence() {
    let backend = StalledPersistence::new(DEADLINE);
    let (error, elapsed) = deliver(&backend, &config(), None).await;
    assert_eq!(error.message, "job persistence timed out");
    assert_eq!(
        backend.persist_calls.load(Ordering::SeqCst),
        0,
        "persistence was started with no time left"
    );
    assert_ended_at_the_deadline(elapsed);
}

/// What the deadline is for: a request the session holds for its delivery
/// (here `mining.suggest_difficulty`), and everything the miner sends after
/// it, waits at most the deadline from the delivery's start, through the real
/// session loop.
#[tokio::test(start_paused = true)]
async fn a_request_held_behind_a_stalled_delivery_is_answered_by_the_delivery_deadline() {
    let metrics = Arc::new(crate::metrics::Metrics::default());
    let (client, server) = tokio::io::duplex(64 * 1024);
    let (reader, writer) = tokio::io::split(server);
    let (_refresh, refresh) = watch::channel(0);
    let (_shutdown, shutdown) = watch::channel(false);
    let session = tokio::spawn(serve_connection(
        reader,
        writer,
        Arc::new(StalledPersistence::new(SLOW_BUILD)),
        config(),
        refresh,
        shutdown,
        metrics.clone(),
    ));
    let (client_reader, mut client_writer) = tokio::io::split(client);
    let mut lines = BufReader::new(client_reader).lines();
    client_writer
        .write_all(b"{\"id\":1,\"method\":\"mining.subscribe\",\"params\":[]}\n")
        .await
        .unwrap();
    assert!(answer(&mut lines, 1).await["error"].is_null());
    client_writer
        .write_all(b"{\"id\":2,\"method\":\"mining.authorize\",\"params\":[\"miner.rig\",\"x\"]}\n")
        .await
        .unwrap();
    assert_eq!(answer(&mut lines, 2).await["result"], true);
    // The session starts its first delivery once it has answered.
    let delivery_started = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(1)).await;
    client_writer
        .write_all(
            b"{\"id\":3,\"method\":\"mining.suggest_difficulty\",\"params\":[0.001]}\n\
              {\"id\":4,\"method\":\"mining.get_health\",\"params\":[]}\n",
        )
        .await
        .unwrap();
    assert_eq!(answer(&mut lines, 3).await["result"], true);
    let waited = delivery_started.elapsed();
    // Answered when the delivery failed at its deadline, not before.
    assert!(
        waited >= DEADLINE - Duration::from_millis(10)
            && waited <= DEADLINE + Duration::from_millis(10),
        "a held request was answered {waited:?} after its session's delivery started"
    );
    // The health probe sent after it was not read until it was answered.
    assert_eq!(answer(&mut lines, 4).await["result"]["ready"], true);
    let body = metrics.render();
    assert!(
        body.lines()
            .any(|line| line
                == "qbit_prism_stratum_request_delivery_wait_seconds_bucket{le=\"30\"} 1"),
        "the held request's wait was not recorded within the deadline:\n{}",
        body.lines()
            .filter(|line| line.contains("request_delivery_wait"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    drop((lines, client_writer));
    timeout(Duration::from_secs(5), session)
        .await
        .expect("the session outlived its peer")
        .unwrap()
        .unwrap();
}
