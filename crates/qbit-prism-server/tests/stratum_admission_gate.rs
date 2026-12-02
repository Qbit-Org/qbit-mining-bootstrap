//! 3.1 dual-writer Stratum gating (D4): a listener accepts connections only
//! while the frontend admits miners. A frontend that is not ready refuses
//! every connection at the socket, so no TCP check, balancer or miner can see
//! it as up; a withdrawal refuses again while established sessions carry on,
//! unless it rests on a definite fault, which closes them too, each after
//! the request in hand; and a decision the health publisher stops renewing
//! closes the listener by itself. A listener whose address cannot be bound
//! for want of descriptors keeps its sessions and binds it again later
//! (#916). No test reads environment input other than the marker the
//! out-of-descriptor tests set on the child process they run themselves in,
//! so none is gated.
use qbit_prism_server::{
    codec,
    ledger::SessionId,
    listen::reserve_address,
    metrics::Metrics,
    readiness::admission::{AdmissionSignal, AdmissionState, Withdrawal},
    stratum::{
        run_gated_listener, MiningBackend, MiningJob, StaleGrace, StratumConfig, StratumError,
        Worker,
    },
};
use serde_json::{json, Value};
use std::{
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::watch,
    task::JoinHandle,
    time::{timeout, Instant},
};

/// Allocates sessions and authorizes nobody: enough for a subscribe to prove
/// a session is being served.
#[derive(Default)]
struct NoWork(AtomicU32);

impl MiningBackend for NoWork {
    type Context = ();
    async fn new_session_id(&self) -> Result<SessionId, StratumError> {
        Ok((self.0.fetch_add(1, Ordering::Relaxed) + 1).into())
    }
    async fn authorize(&self, _username: &str) -> Result<Worker, StratumError> {
        Err(StratumError::new(
            20,
            "invalid payout",
            "unauthorized-worker",
        ))
    }
    async fn build_job(
        &self,
        _worker: &Worker,
        _extranonce1: &str,
        _difficulty: f64,
        _minimum_difficulty: f64,
    ) -> Result<MiningJob<()>, StratumError> {
        unreachable!("no worker is ever authorized")
    }
    async fn submit(
        &self,
        _worker: &Worker,
        _job: &MiningJob<()>,
        _submission: codec::Submission,
        _grace: StaleGrace,
    ) -> Result<(), StratumError> {
        unreachable!("no worker is ever authorized")
    }
}

/// Holds every authorize until the test releases it, so a session can have
/// a request in flight.
struct HeldAuthorize {
    sessions: AtomicU32,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

impl HeldAuthorize {
    fn new() -> Self {
        Self {
            sessions: AtomicU32::new(0),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

impl MiningBackend for HeldAuthorize {
    type Context = ();
    async fn new_session_id(&self) -> Result<SessionId, StratumError> {
        Ok((self.sessions.fetch_add(1, Ordering::Relaxed) + 1).into())
    }
    async fn authorize(&self, _username: &str) -> Result<Worker, StratumError> {
        self.entered.notify_one();
        let _permit = self.release.acquire().await;
        Err(StratumError::new(
            20,
            "invalid payout",
            "unauthorized-worker",
        ))
    }
    async fn build_job(
        &self,
        _worker: &Worker,
        _extranonce1: &str,
        _difficulty: f64,
        _minimum_difficulty: f64,
    ) -> Result<MiningJob<()>, StratumError> {
        unreachable!("no worker is ever authorized")
    }
    async fn submit(
        &self,
        _worker: &Worker,
        _job: &MiningJob<()>,
        _submission: codec::Submission,
        _grace: StaleGrace,
    ) -> Result<(), StratumError> {
        unreachable!("no worker is ever authorized")
    }
}

struct Gate {
    addr: SocketAddr,
    decide: watch::Sender<AdmissionSignal>,
    stop: watch::Sender<bool>,
    /// Held so sessions see a live work channel; a closed one ends them.
    _refresh: watch::Sender<u64>,
    metrics: Arc<Metrics>,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Gate {
    async fn start(stale_after: Duration) -> Self {
        Self::start_with(stale_after, Arc::new(NoWork::default())).await
    }

    async fn start_with<B: MiningBackend>(stale_after: Duration, backend: Arc<B>) -> Self {
        let address = reserve_address(("127.0.0.1", 0)).await.unwrap();
        let addr = address.local_addr();
        let (decide, admission) = watch::channel(AdmissionSignal::UNDECIDED);
        let (stop, shutdown) = watch::channel(false);
        let (refresh_sender, refresh) = watch::channel(0u64);
        let metrics = Arc::new(Metrics::default());
        let task = tokio::spawn(run_gated_listener(
            address,
            StratumConfig::default(),
            backend,
            refresh,
            shutdown,
            metrics.clone(),
            admission,
            stale_after,
        ));
        Self {
            addr,
            decide,
            stop,
            _refresh: refresh_sender,
            metrics,
            task,
        }
    }

    fn admit(&self, admits: bool) {
        self.decide
            .send_replace(AdmissionSignal::decided(admits, Instant::now()));
    }

    /// Withdraw for `reason`; `definite` as for a fault that forbids the
    /// node's shares, which closes the established sessions too.
    fn withdraw(&self, reason: Withdrawal, definite: bool) {
        self.decide.send_replace(AdmissionSignal::of(
            AdmissionState::Withdrawn { reason },
            definite,
            Instant::now(),
        ));
    }

    fn accepting_gauge(&self) -> String {
        self.metrics
            .render()
            .lines()
            .find(|line| line.starts_with("qbit_prism_stratum_listener_accepting{"))
            .unwrap_or_default()
            .to_owned()
    }

    async fn stop(self) {
        self.stop.send_replace(true);
        timeout(Duration::from_secs(15), self.task)
            .await
            .expect("the gated listener stops on shutdown")
            .unwrap()
            .unwrap();
    }
}

/// One connect: `Ok` when the handshake completed, `Err` with the error
/// otherwise. A connect that neither completes nor fails within two seconds
/// fails the test: a gated address must answer, by accepting or refusing.
async fn connect(addr: SocketAddr) -> io::Result<TcpStream> {
    timeout(Duration::from_secs(2), TcpStream::connect(addr))
        .await
        .expect("a connect to the gated address neither completed nor was refused")
}

fn refused(outcome: &io::Result<TcpStream>) -> bool {
    matches!(outcome, Err(error) if error.kind() == io::ErrorKind::ConnectionRefused)
}

/// Connect until the gate opens, within five seconds.
async fn connected(addr: SocketAddr) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match connect(addr).await {
            Ok(stream) => return stream,
            Err(error) if Instant::now() < deadline => {
                assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused, "{error}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => panic!("the gate never opened: {error}"),
        }
    }
}

/// Connect until connections are refused, within five seconds.
async fn refusing(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let outcome = connect(addr).await;
        if refused(&outcome) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the gate never closed: {outcome:?}"
        );
        drop(outcome);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Send one request on an established session and read its response.
async fn exchange(stream: &mut BufReader<TcpStream>, request: Value) -> Value {
    stream
        .get_mut()
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    let mut line = String::new();
    timeout(Duration::from_secs(5), stream.read_line(&mut line))
        .await
        .expect("the session answers")
        .unwrap();
    serde_json::from_str(&line).unwrap_or_else(|error| panic!("{request}: {error}: {line:?}"))
}

#[tokio::test]
async fn a_frontend_that_does_not_admit_refuses_connections_at_the_socket() {
    let gate = Gate::start(Duration::from_secs(15)).await;
    // Never admitted: every attempt is refused, none completes a handshake.
    for _ in 0..5 {
        let outcome = connect(gate.addr).await;
        assert!(
            refused(&outcome),
            "a not-ready frontend accepted: {outcome:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        gate.accepting_gauge(),
        "qbit_prism_stratum_listener_accepting{listener=\"default\"} 0"
    );
    // A decision that admits nothing keeps it refusing.
    gate.admit(false);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(refused(&connect(gate.addr).await));

    gate.admit(true);
    let mut session = BufReader::new(connected(gate.addr).await);
    let subscribed = exchange(
        &mut session,
        json!({"id":1,"method":"mining.subscribe","params":["gate-test"]}),
    )
    .await;
    assert_eq!(subscribed["id"], 1);
    assert!(subscribed["error"].is_null(), "{subscribed}");
    assert_eq!(
        gate.accepting_gauge(),
        "qbit_prism_stratum_listener_accepting{listener=\"default\"} 1"
    );

    // Withdrawn: new connections are refused again, on the same port, while
    // the established session is still served.
    gate.admit(false);
    refusing(gate.addr).await;
    let health = exchange(
        &mut session,
        json!({"id":2,"method":"mining.get_health","params":[]}),
    )
    .await;
    assert_eq!(health["id"], 2);
    assert!(health["error"].is_null(), "{health}");
    assert_eq!(
        gate.accepting_gauge(),
        "qbit_prism_stratum_listener_accepting{listener=\"default\"} 0"
    );

    // Readmitted on the same address.
    gate.admit(true);
    drop(connected(gate.addr).await);
    gate.stop().await;
}

/// Subscribe a new session on an admitting gate.
async fn subscribed(gate: &Gate) -> BufReader<TcpStream> {
    let mut session = BufReader::new(connected(gate.addr).await);
    let subscribed = exchange(
        &mut session,
        json!({"id":1,"method":"mining.subscribe","params":["gate-test"]}),
    )
    .await;
    assert!(subscribed["error"].is_null(), "{subscribed}");
    session
}

/// The session's next read finds it closed.
async fn closed(session: &mut BufReader<TcpStream>, what: &str) {
    let mut line = String::new();
    let read = timeout(Duration::from_secs(5), session.read_line(&mut line))
        .await
        .unwrap_or_else(|_| panic!("a session outlived {what}"));
    assert!(
        matches!(read, Ok(0) | Err(_)),
        "{what}: the session was still served: {read:?} {line:?}"
    );
}

/// A withdrawal on a definite fault, here a database that answered that it
/// is not this node's, closes the sessions already accepted as well as the
/// listener, so none of them writes another share there; also one a
/// not-ready withdrawal had left in place. A database that only stopped
/// answering withdraws the node without closing them.
#[tokio::test]
async fn a_definite_fault_closes_established_sessions_and_a_silent_database_does_not() {
    let gate = Gate::start(Duration::from_secs(15)).await;
    gate.admit(true);
    let mut session = subscribed(&gate).await;
    gate.withdraw(Withdrawal::WriterNotLocal, true);
    refusing(gate.addr).await;
    closed(&mut session, "a definite fault").await;

    gate.admit(true);
    let mut session = subscribed(&gate).await;
    gate.withdraw(Withdrawal::NotReady, false);
    refusing(gate.addr).await;
    let health = exchange(
        &mut session,
        json!({"id":2,"method":"mining.get_health","params":[]}),
    )
    .await;
    assert!(health["error"].is_null(), "{health}");
    gate.withdraw(Withdrawal::OwnLogBehind, true);
    closed(&mut session, "a later definite fault").await;

    // Unanswered for the writer probe's streak: withdrawn, sessions served.
    gate.admit(true);
    let mut session = subscribed(&gate).await;
    gate.withdraw(Withdrawal::WriterNotLocal, false);
    refusing(gate.addr).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let health = exchange(
        &mut session,
        json!({"id":3,"method":"mining.get_health","params":[]}),
    )
    .await;
    assert!(health["error"].is_null(), "{health}");
    gate.stop().await;
}

/// A session closed by a definite fault stops at a safe point: the request
/// in hand, here an authorize the backend holds, is answered first, so a
/// share being made durable is never cut off mid-flight.
#[tokio::test]
async fn a_closed_session_answers_the_request_in_hand_first() {
    let backend = Arc::new(HeldAuthorize::new());
    let gate = Gate::start_with(Duration::from_secs(15), backend.clone()).await;
    gate.admit(true);
    let mut session = subscribed(&gate).await;
    session
        .get_mut()
        .write_all(
            format!(
                "{}\n",
                json!({"id":2,"method":"mining.authorize","params":["gate.worker","x"]})
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    timeout(Duration::from_secs(5), backend.entered.notified())
        .await
        .expect("the authorize reached the backend");
    gate.withdraw(Withdrawal::WriterNotLocal, true);
    // The listener reads as closed only once it has told the closing
    // sessions to stop, so from here the session is stopping with its
    // request in hand.
    let deadline = Instant::now() + Duration::from_secs(5);
    while gate.accepting_gauge() != "qbit_prism_stratum_listener_accepting{listener=\"default\"} 0"
    {
        assert!(
            Instant::now() < deadline,
            "the listener never read as closed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Long enough for a drain without a bound to have aborted the session.
    tokio::time::sleep(Duration::from_millis(300)).await;
    // The closing session drains off the listener's loop: while its request
    // is still held, a new decision reopens the listener at once.
    gate.admit(true);
    let reopening = Instant::now();
    let fresh = connected(gate.addr).await;
    assert!(
        reopening.elapsed() < Duration::from_secs(1),
        "the listener waited for the drain: {:?}",
        reopening.elapsed()
    );
    backend.release.add_permits(1);
    let mut line = String::new();
    timeout(Duration::from_secs(5), session.read_line(&mut line))
        .await
        .expect("the request in hand was answered")
        .unwrap();
    let answer: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(answer["id"], 2, "{answer}");
    closed(&mut session, "a definite fault, after its answer").await;
    drop(fresh);
    gate.stop().await;
}

#[tokio::test]
async fn a_decision_the_publisher_stops_renewing_closes_the_listener() {
    let stale_after = Duration::from_millis(400);
    let gate = Gate::start(stale_after).await;
    let decided = Instant::now();
    gate.decide
        .send_replace(AdmissionSignal::decided(true, decided));
    drop(connected(gate.addr).await);
    // No further decision: the listener closes once the last one is stale.
    refusing(gate.addr).await;
    assert!(
        decided.elapsed() >= stale_after,
        "closed before the decision went stale"
    );
    // A decision already stale when it arrives admits nothing.
    gate.decide.send_replace(AdmissionSignal::decided(
        true,
        Instant::now() - stale_after - Duration::from_millis(1),
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(refused(&connect(gate.addr).await));
    // A fresh one opens it again.
    gate.admit(true);
    drop(connected(gate.addr).await);
    gate.stop().await;
}

/// A connection accepted on a decision that is no longer fresh is closed, never
/// served, whichever branch woke the listener: its select can pick a pending
/// connection in the same poll as the staleness timer or a withdrawal.
#[tokio::test]
async fn a_connection_accepted_on_a_stale_decision_is_closed_not_served() {
    let stale_after = Duration::from_secs(60);
    let gate = Gate::start(stale_after).await;
    gate.admit(true);
    // A session that answered: the listener has accepted it and is waiting
    // again, its timer set by the fresh decision. Held open, since a session
    // ending would wake the listener, which would then find the decision
    // stale by its timer before the next connection.
    let _first = subscribed(&gate).await;
    // The decision goes stale without waking the listener: its timer is a
    // minute away and no change is signalled, so only the accept can see it.
    gate.decide.send_if_modified(|signal| {
        *signal = AdmissionSignal::decided(
            true,
            Instant::now() - stale_after - Duration::from_millis(1),
        );
        false
    });
    let mut session = BufReader::new(
        connect(gate.addr)
            .await
            .expect("the listener is still open"),
    );
    let _ = session
        .get_mut()
        .write_all(b"{\"id\":1,\"method\":\"mining.subscribe\",\"params\":[\"gate-test\"]}\n")
        .await;
    closed(&mut session, "a decision gone stale").await;
    refusing(gate.addr).await;
    gate.stop().await;
}

#[tokio::test]
async fn shutdown_stops_a_listener_that_was_never_admitted() {
    let gate = Gate::start(Duration::from_secs(15)).await;
    assert!(refused(&connect(gate.addr).await));
    gate.stop().await;
}

/// Set, to the test's name, in the child process an out-of-descriptor test
/// runs itself as.
#[cfg(target_os = "linux")]
const DESCRIPTOR_CHILD: &str = "PRISM_TEST_ADMISSION_GATE_DESCRIPTOR_CHILD";
#[cfg(target_os = "linux")]
const DESCRIPTOR_CHILD_DONE: &str = "gated listener descriptor scenario passed";

/// The rate-limited line about a failed bind of a Stratum address (#916).
#[cfg(target_os = "linux")]
const NOT_BOUND: &str = "Stratum address could not be bound";
/// The line after a warned run of failed binds: a bind succeeded.
#[cfg(target_os = "linux")]
const BOUND_AGAIN: &str = "Stratum address bound again";
/// An admitted listener whose address is not bound says so once.
#[cfg(target_os = "linux")]
const CANNOT_LISTEN: &str = "Stratum listener cannot listen yet";

/// Run `scenario` in a child process, this test binary run again for `test`
/// alone: the scenario lowers its process's descriptor limit, which would
/// fail every test running beside it. The child is waited for with a
/// deadline, so a hung child fails the test with what it printed.
#[cfg(target_os = "linux")]
fn in_child<F: std::future::Future<Output = ()>>(test: &str, scenario: impl FnOnce() -> F) {
    if std::env::var_os(DESCRIPTOR_CHILD).is_some_and(|name| name == test) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(scenario());
        println!("{DESCRIPTOR_CHILD_DONE}");
        return;
    }
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture", "--test-threads=1"])
        .env(DESCRIPTOR_CHILD, test)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // Both pipes are read beside the wait, so a child that prints much (its
    // whole log, when it fails) never blocks on a full pipe.
    fn read_all(mut pipe: impl io::Read + Send + 'static) -> std::thread::JoinHandle<Vec<u8>> {
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let _ = pipe.read_to_end(&mut bytes);
            bytes
        })
    }
    let stdout = read_all(child.stdout.take().unwrap());
    let stderr = read_all(child.stderr.take().unwrap());
    // Waited for with a deadline: a hung child is killed and fails the test
    // with what it printed. Only this loop reaps the child, so the kill
    // cannot reach another process.
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            child.wait().unwrap();
            break None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let stdout = String::from_utf8_lossy(&stdout.join().unwrap()).into_owned();
    let stderr = String::from_utf8_lossy(&stderr.join().unwrap()).into_owned();
    let Some(status) = status else {
        panic!("the child hung and was killed:\n{stdout}\n{stderr}");
    };
    assert!(
        status.success() && stdout.contains(DESCRIPTOR_CHILD_DONE),
        "the child failed ({status}):\n{stdout}\n{stderr}"
    );
}

/// The child's log, as JSON lines kept in memory: a process with no
/// descriptor to spare cannot rely on writing anywhere else. Printed to
/// stderr, which the parent shows, if the child fails.
#[cfg(target_os = "linux")]
struct ChildLog(Arc<std::sync::Mutex<Vec<u8>>>);

#[cfg(target_os = "linux")]
struct ChildLogSink(Arc<std::sync::Mutex<Vec<u8>>>);

#[cfg(target_os = "linux")]
impl io::Write for ChildLogSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(target_os = "linux")]
impl ChildLog {
    fn install() -> Self {
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = log.clone();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .json()
                .with_max_level(tracing::Level::INFO)
                .with_writer(move || ChildLogSink(sink.clone()))
                .finish(),
        )
        .unwrap();
        Self(log)
    }

    /// Every line whose message starts with `message`; every line for "".
    fn lines(&self, message: &str) -> Vec<Value> {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|line| {
                line["fields"]["message"]
                    .as_str()
                    .is_some_and(|m| m.starts_with(message))
            })
            .collect()
    }

    /// The first line starting with `message`, within five seconds, while
    /// the listener still runs.
    async fn first(&self, gate: &mut Gate, message: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(line) = self.lines(message).into_iter().next() {
                return line;
            }
            running(gate).await;
            assert!(Instant::now() < deadline, "no line {message:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn errors(&self) -> Vec<Value> {
        self.lines("")
            .into_iter()
            .filter(|line| line["level"] == "ERROR")
            .collect()
    }
}

#[cfg(target_os = "linux")]
impl Drop for ChildLog {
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

/// Fails the test, with the listener's error, if the gated listener ended.
#[cfg(target_os = "linux")]
async fn running(gate: &mut Gate) {
    if gate.task.is_finished() {
        let ended = (&mut gate.task).await;
        panic!("the gated listener ended: {ended:?}");
    }
}

/// Lower this process's soft descriptor limit to 0: from here every new
/// descriptor fails with `EMFILE`, while those already open still work. The
/// hard limit is kept, so [`feed_descriptors`] can raise it back; the limit
/// to restore is returned.
#[cfg(target_os = "linux")]
fn starve_descriptors() -> libc::rlimit {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: both calls read or write only the rlimit passed by reference.
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
        let starved = libc::rlimit {
            rlim_cur: 0,
            rlim_max: limit.rlim_max,
        };
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &starved), 0);
    }
    assert_eq!(
        tokio::net::TcpSocket::new_v4().unwrap_err().raw_os_error(),
        Some(libc::EMFILE),
        "a socket was created under a zero descriptor limit"
    );
    limit
}

/// Restore the descriptor limit [`starve_descriptors`] returned.
#[cfg(target_os = "linux")]
fn feed_descriptors(limit: libc::rlimit) {
    // SAFETY: setrlimit reads only the rlimit passed by reference.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
}

/// The failed binds the lines starting with `NOT_BOUND` and `BOUND_AGAIN`
/// report: each counts the failures since the line before, so they add up.
#[cfg(target_os = "linux")]
fn failed_binds(log: &ChildLog) -> u64 {
    [NOT_BOUND, BOUND_AGAIN]
        .into_iter()
        .flat_map(|message| log.lines(message))
        .map(|line| line["fields"]["failed_binds"].as_u64().unwrap())
        .sum()
}

/// #916: a withdrawal closes the listener and binds its address again to
/// hold it, which takes a new descriptor. Out of descriptors (`EMFILE`),
/// that bind used to end the listener, abort its sessions without a drain
/// and stop the frontend. Now the address is left unheld, still refusing
/// connections, the listener keeps its sessions, and the bind is tried again
/// after each pause until one succeeds; an admission then listens as before.
#[cfg(target_os = "linux")]
#[test]
fn a_withdrawal_that_cannot_hold_its_address_for_want_of_a_descriptor_keeps_the_listener_and_holds_it_later(
) {
    in_child(
        "a_withdrawal_that_cannot_hold_its_address_for_want_of_a_descriptor_keeps_the_listener_and_holds_it_later",
        || async {
            let log = ChildLog::install();
            let mut gate = Gate::start(Duration::from_secs(15)).await;
            // A second reservation, taken while the gate only holds its
            // address, keeps the port bound while that address is unheld, so
            // no other zero-port bind is given it meanwhile; never listening,
            // it stands in the way of neither the gate's bind nor its listen.
            let _port = reserve_address(gate.addr).await.unwrap();
            gate.admit(true);
            let mut session = subscribed(&gate).await;

            let limit = starve_descriptors();
            let starved_at = Instant::now();
            gate.admit(false);
            let warning = log.first(&mut gate, NOT_BOUND).await;
            assert_eq!(warning["level"], "WARN", "{warning}");
            assert_eq!(warning["fields"]["kind"], "EMFILE", "{warning}");
            assert_eq!(warning["fields"]["bind"], "hold", "{warning}");
            // Ridden out: still running, its session still served, the
            // listener read as closed.
            tokio::time::sleep(qbit_prism_server::listen::ACCEPT_RETRY_PAUSE * 4).await;
            running(&mut gate).await;
            let health = exchange(
                &mut session,
                json!({"id":2,"method":"mining.get_health","params":[]}),
            )
            .await;
            assert!(health["error"].is_null(), "{health}");
            assert_eq!(
                gate.accepting_gauge(),
                "qbit_prism_stratum_listener_accepting{listener=\"default\"} 0"
            );
            assert!(
                log.lines(BOUND_AGAIN).is_empty(),
                "a bind succeeded with no descriptor free"
            );

            let window = starved_at.elapsed();
            feed_descriptors(limit);
            let recovered = log.first(&mut gate, BOUND_AGAIN).await;
            assert_eq!(recovered["level"], "INFO", "{recovered}");
            // Every retry waits out the pause, so the failures cannot
            // outnumber the pauses that fit in the window; at least one
            // retry failed after the first bind.
            let failures = failed_binds(&log);
            let pause = qbit_prism_server::listen::ACCEPT_RETRY_PAUSE;
            let pauses = (window.as_millis() / pause.as_millis()) as u64;
            assert!(
                (2..=pauses + 1).contains(&failures),
                "{failures} failed binds in {window:?}"
            );

            gate.admit(true);
            drop(connected(gate.addr).await);
            assert_eq!(
                gate.accepting_gauge(),
                "qbit_prism_stratum_listener_accepting{listener=\"default\"} 1"
            );
            let health = exchange(
                &mut session,
                json!({"id":3,"method":"mining.get_health","params":[]}),
            )
            .await;
            assert!(health["error"].is_null(), "{health}");
            assert_eq!(log.errors(), Vec::<Value>::new());
            gate.stop().await;
        },
    );
}

/// #916 at the next admission: an address left unheld must be bound before
/// it can listen, which takes a descriptor too. Out of descriptors, that
/// bind used to stop the frontend as well. Now the listener stays closed,
/// read as closed and refusing connections, while the bind is tried again
/// after each pause; it listens once a descriptor is free, and the next
/// withdrawal holds the address as usual.
#[cfg(target_os = "linux")]
#[test]
fn a_readmission_that_cannot_bind_its_address_waits_and_listens_once_a_descriptor_frees() {
    in_child(
        "a_readmission_that_cannot_bind_its_address_waits_and_listens_once_a_descriptor_frees",
        || async {
            let log = ChildLog::install();
            let mut gate = Gate::start(Duration::from_secs(15)).await;
            // A second reservation, taken while the gate only holds its
            // address, keeps the port bound while that address is unheld, so
            // no other zero-port bind is given it meanwhile; never listening,
            // it stands in the way of neither the gate's bind nor its listen.
            let _port = reserve_address(gate.addr).await.unwrap();
            gate.admit(true);
            let mut session = subscribed(&gate).await;
            // Made while descriptors are free: its connect needs none.
            let probe = tokio::net::TcpSocket::new_v4().unwrap();

            let limit = starve_descriptors();
            gate.admit(false);
            log.first(&mut gate, NOT_BOUND).await;
            gate.admit(true);
            let waiting = log.first(&mut gate, CANNOT_LISTEN).await;
            assert_eq!(waiting["level"], "WARN", "{waiting}");
            tokio::time::sleep(qbit_prism_server::listen::ACCEPT_RETRY_PAUSE * 4).await;
            running(&mut gate).await;
            assert_eq!(
                gate.accepting_gauge(),
                "qbit_prism_stratum_listener_accepting{listener=\"default\"} 0"
            );
            let refused_probe = timeout(Duration::from_secs(2), probe.connect(gate.addr))
                .await
                .expect("a connect to the unbound address neither completed nor was refused");
            assert!(refused(&refused_probe), "{refused_probe:?}");
            let health = exchange(
                &mut session,
                json!({"id":2,"method":"mining.get_health","params":[]}),
            )
            .await;
            assert!(health["error"].is_null(), "{health}");
            assert_eq!(log.lines(CANNOT_LISTEN).len(), 1, "said more than once");

            feed_descriptors(limit);
            drop(connected(gate.addr).await);
            assert_eq!(
                gate.accepting_gauge(),
                "qbit_prism_stratum_listener_accepting{listener=\"default\"} 1"
            );
            log.first(&mut gate, BOUND_AGAIN).await;

            // The listener bound at the admission is held at the next
            // withdrawal and listens at the next admission, as any other.
            gate.admit(false);
            refusing(gate.addr).await;
            gate.admit(true);
            drop(connected(gate.addr).await);
            assert_eq!(log.errors(), Vec::<Value>::new());
            gate.stop().await;
        },
    );
}
