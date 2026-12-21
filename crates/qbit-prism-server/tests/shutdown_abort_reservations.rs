//! The end of `server::run` after it aborted its tasks (#978), on disposable
//! PG16: the stopped marker waits, for a bounded time, for the runtime to
//! drop the session tasks the abort left behind, and the session
//! reservations are released only once it is written.
//!
//! Each test runs `server::end_tasks_and_report_stopped`, which is all `run`
//! does between its shutdown signal and closing its pools, over a task set
//! built here. The Stratum listener is one task of that set and owns its
//! sessions' tasks, as the real one does, and nothing but the listener's
//! future holds them.
//!
//! The race is forced, not timed. The session tasks live on a runtime of
//! their own that only the test drives. Aborting the listener aborts them,
//! but that runtime drops an aborted task's future only when the test lets
//! it, so every session is still counted when the shutdown has joined its
//! last task, for as long as the test wants.
use anyhow::{ensure, Context, Result};
use qbit_prism_server::{
    ledger::{Ledger, SessionId},
    peer_sync::FrontendStop,
    server,
};
use qbit_prism_test_gate as gate;
use sqlx::PgPool;
use std::{
    future::Future,
    io::Write,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    task::Poll,
    time::{Duration, Instant},
};
use tokio::{
    runtime::{Builder, Runtime},
    sync::{mpsc, watch},
    task::JoinSet,
};

#[allow(dead_code)]
#[path = "support/ledger_database.rs"]
mod ledger_database;
use ledger_database::FixtureDatabase;

/// The sessions each frontend here serves.
const SESSIONS: usize = 2;
/// What a shutdown may take beyond its bound on a slow host before the
/// bounded-wait test calls it unbounded.
const SLACK: Duration = Duration::from_secs(30);

type Shutdown<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

fn current_thread() -> Result<Runtime> {
    Ok(Builder::new_current_thread().enable_all().build()?)
}

fn mode(dual_writer: bool) -> &'static str {
    if dual_writer {
        "dual writer"
    } else {
        "single writer"
    }
}

/// A frontend's ledger, registered as `connect` registers one, and a second
/// pool the assertions read through.
struct Frontend {
    ledger: Ledger,
    side: PgPool,
    instance: String,
}

impl Frontend {
    async fn start(db: &FixtureDatabase, dual_writer: bool) -> Result<Self> {
        let instance = format!("shutdown-abort-{}", u8::from(dual_writer));
        let ledger = Ledger::connect(&db.url, instance.clone(), 4, true).await?;
        let side = PgPool::connect(&db.url).await?;
        let frontend = Self {
            ledger,
            side,
            instance,
        };
        ensure!(
            frontend.state().await? == "starting",
            "the frontend did not register as starting"
        );
        Ok(frontend)
    }

    /// One reservation per session, as each subscribed connection holds one.
    async fn subscribe(&self) -> Result<Vec<SessionId>> {
        let mut held = Vec::new();
        for _ in 0..SESSIONS {
            held.push(self.ledger.new_session_id().await?);
        }
        ensure!(
            self.reservations().await? == SESSIONS,
            "the sessions hold no reservations"
        );
        Ok(held)
    }

    /// The lifecycle state the instance row reads.
    async fn state(&self) -> Result<String> {
        Ok(sqlx::query_scalar(
            "SELECT status->>'state' FROM qbit_prism_instances WHERE instance_id=$1",
        )
        .bind(&self.instance)
        .fetch_one(&self.side)
        .await?)
    }

    /// The reservations this incarnation still holds.
    async fn reservations(&self) -> Result<usize> {
        let held: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM qbit_prism_session_reservations WHERE instance_id=$1",
        )
        .bind(&self.instance)
        .fetch_one(&self.side)
        .await?;
        Ok(usize::try_from(held)?)
    }

    async fn close(self) {
        self.ledger.pool.close().await;
        self.side.close().await;
    }
}

/// Says that the listener's future was dropped.
struct ListenerGone(Arc<AtomicBool>);

impl Drop for ListenerGone {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// The frontend's tasks: one Stratum listener on `server`, which ends only
/// when it is aborted and owns one task per session on `sessions`. Each
/// session task holds its reservation across the await it is parked in, and
/// has run to that await when this returns.
fn a_listener_that_must_be_aborted(
    server: &Runtime,
    sessions: &Runtime,
    held: Vec<SessionId>,
) -> Result<(JoinSet<Result<()>>, Arc<AtomicBool>)> {
    let mut connections = JoinSet::new();
    let (parked, mut parks) = mpsc::unbounded_channel();
    let count = held.len();
    for session in held {
        let parked = parked.clone();
        connections.spawn_on(
            async move {
                let _session = session;
                let _ = parked.send(());
                std::future::pending::<()>().await
            },
            sessions.handle(),
        );
    }
    sessions.block_on(async {
        for _ in 0..count {
            parks.recv().await.context("a session task ended")?;
        }
        anyhow::Ok(())
    })?;
    let gone = Arc::new(AtomicBool::new(false));
    let mut tasks = JoinSet::new();
    tasks.spawn_on(
        {
            let gone = ListenerGone(gone.clone());
            async move {
                let _connections = connections;
                let _gone = gone;
                std::future::pending::<Result<()>>().await
            }
        },
        server.handle(),
    );
    Ok((tasks, gone))
}

/// Polls `shutdown` until the first poll that began with the listener's
/// future dropped has returned. That poll joins the listener, the last task,
/// so a shutdown that asks for the stopped marker without waiting for the
/// sessions has asked by then: its outcome is returned. `None` is a shutdown
/// that is waiting instead. Nothing here sleeps or yields: the shutdown's
/// own wake-ups (its joins and its timers) bring the next poll.
async fn until_the_last_task_is_joined(
    shutdown: &mut Shutdown<'_>,
    listener_gone: &AtomicBool,
) -> Option<Result<()>> {
    std::future::poll_fn(|cx| {
        let gone = listener_gone.load(Ordering::SeqCst);
        match shutdown.as_mut().poll(cx) {
            Poll::Ready(outcome) => Poll::Ready(Some(outcome)),
            Poll::Pending if gone => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

/// How the frontend comes to abort its listener.
#[derive(Clone, Copy, Debug)]
enum Abort {
    /// A `FrontendStop` ended a task: every task is aborted at once.
    FrontendStop,
    /// A signal stopped the frontend and the listener outlasted the drain.
    DrainRanOut,
}

/// An aborted shutdown whose session tasks the runtime drops only after the
/// shutdown has joined its last task: the stopped marker is written and the
/// reservations are released, in both writer modes.
fn an_aborted_shutdown_reports_stopped(raw: &str, abort: Abort) -> Result<()> {
    let server = current_thread()?;
    let db = server.block_on(FixtureDatabase::open(raw, "prism_shutdown_abort_"))?;
    let result = [false, true].into_iter().try_for_each(|dual_writer| {
        let frontend = server.block_on(Frontend::start(&db, dual_writer))?;
        let held = server.block_on(frontend.subscribe())?;
        let sessions = current_thread()?;
        let (tasks, listener_gone) = a_listener_that_must_be_aborted(&server, &sessions, held)?;
        let failure = match abort {
            Abort::FrontendStop => Some(anyhow::Error::new(FrontendStop::OwnLogLost)),
            Abort::DrainRanOut => None,
        };
        let stopped_by_a_task = failure.is_some();
        // The drain's bound passes on a paused clock. Nothing reads the
        // database until the clock runs again: the shutdown only joins its
        // tasks and then waits for the sessions.
        if matches!(abort, Abort::DrainRanOut) {
            server.block_on(async { tokio::time::pause() });
        }
        let mut shutdown: Shutdown<'_> = Box::pin(server::end_tasks_and_report_stopped(
            tasks,
            &frontend.ledger,
            dual_writer,
            failure,
        ));
        let early = server.block_on(until_the_last_task_is_joined(&mut shutdown, &listener_gone));
        if matches!(abort, Abort::DrainRanOut) {
            server.block_on(async { tokio::time::resume() });
        }
        ensure!(
            early.is_none(),
            "{}, {abort:?}: the shutdown did not wait for its aborted sessions: {early:?}",
            mode(dual_writer)
        );
        ensure!(
            server.block_on(frontend.state())? == "starting",
            "{}, {abort:?}: the marker was written with sessions still counted",
            mode(dual_writer)
        );
        // The sessions' runtime drops the aborted tasks' futures now. It runs
        // no cleanup of theirs, so their reservation rows stay for the
        // shutdown to release.
        drop(sessions);
        let outcome = server.block_on(shutdown);
        match outcome {
            Err(error) if stopped_by_a_task => ensure!(
                error.downcast_ref::<FrontendStop>().is_some(),
                "{}, {abort:?}: the shutdown failed with {error:#}",
                mode(dual_writer)
            ),
            Err(error) => {
                return Err(error.context(format!("{}, {abort:?}", mode(dual_writer))));
            }
            Ok(()) => ensure!(
                !stopped_by_a_task,
                "{}, {abort:?}: the shutdown lost the failure that stopped the frontend",
                mode(dual_writer)
            ),
        }
        let (state, reservations) = server.block_on(async {
            anyhow::Ok((frontend.state().await?, frontend.reservations().await?))
        })?;
        ensure!(
            state == "stopped" && reservations == 0,
            "{}, {abort:?}: the instance row reads {state} and {reservations} reservations are left",
            mode(dual_writer)
        );
        server.block_on(frontend.close());
        Ok(())
    });
    server.block_on(db.close(result))
}

#[test]
fn an_aborted_shutdown_writes_the_stopped_marker_and_releases_its_reservations() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    an_aborted_shutdown_reports_stopped(&raw, Abort::FrontendStop)
}

#[test]
fn a_drain_that_ran_out_writes_the_stopped_marker_and_releases_its_reservations() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    an_aborted_shutdown_reports_stopped(&raw, Abort::DrainRanOut)
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logs {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

/// Session tasks the runtime never drops are counted as alive: the shutdown
/// waits its bound for them and no longer, writes no stopped marker, keeps
/// their reservations and says how many sessions it still counted.
#[test]
fn a_session_that_never_drops_does_not_hold_shutdown_open() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    let server = current_thread()?;
    let db = server.block_on(FixtureDatabase::open(&raw, "prism_shutdown_abort_"))?;
    let result = [false, true].into_iter().try_for_each(|dual_writer| {
        let frontend = server.block_on(Frontend::start(&db, dual_writer))?;
        let held = server.block_on(frontend.subscribe())?;
        let sessions = current_thread()?;
        let (tasks, _listener_gone) = a_listener_that_must_be_aborted(&server, &sessions, held)?;
        let logs = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer({
                let logs = logs.clone();
                move || logs.clone()
            })
            .with_ansi(false)
            .finish();
        let began = Instant::now();
        let outcome = {
            let _guard = tracing::subscriber::set_default(subscriber);
            server.block_on(async {
                tokio::time::timeout(
                    server::SESSION_DROP_WAIT + SLACK,
                    server::end_tasks_and_report_stopped(
                        tasks,
                        &frontend.ledger,
                        dual_writer,
                        Some(anyhow::Error::new(FrontendStop::OwnLogLost)),
                    ),
                )
                .await
            })
        };
        let took = began.elapsed();
        let error = outcome
            .with_context(|| {
                format!(
                    "{}: sessions that never drop held the shutdown open",
                    mode(dual_writer)
                )
            })?
            .err()
            .with_context(|| {
                format!(
                    "{}: the shutdown reported stopped with sessions still counted",
                    mode(dual_writer)
                )
            })?;
        let error = format!("{error:#}");
        ensure!(
            error.contains("shutdown marker failed")
                && error.contains("cannot report stopped with active or pending sessions"),
            "{}: the shutdown failed with {error}",
            mode(dual_writer)
        );
        ensure!(
            took >= server::SESSION_DROP_WAIT,
            "{}: the shutdown gave its sessions {took:?}, not its bound",
            mode(dual_writer)
        );
        let text = logs.text();
        ensure!(
            text.contains(&format!("sessions={SESSIONS}")),
            "{}: the log does not say how many sessions were still counted: {text}",
            mode(dual_writer)
        );
        let (state, reservations) = server.block_on(async {
            anyhow::Ok((frontend.state().await?, frontend.reservations().await?))
        })?;
        ensure!(
            state == "starting" && reservations == SESSIONS,
            "{}: the instance row reads {state} and {reservations} reservations are left",
            mode(dual_writer)
        );
        drop(sessions);
        server.block_on(frontend.close());
        Ok(())
    });
    server.block_on(db.close(result))
}

/// A shutdown that aborts nothing: the listener ends its sessions and then
/// itself. The marker is written and every reservation of this incarnation
/// is released, the one whose own cleanup never ran included.
#[test]
fn a_clean_shutdown_releases_its_reservations() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    let server = current_thread()?;
    let db = server.block_on(FixtureDatabase::open(&raw, "prism_shutdown_abort_"))?;
    let result = [false, true].into_iter().try_for_each(|dual_writer| {
        let frontend = server.block_on(Frontend::start(&db, dual_writer))?;
        let mut held = server.block_on(frontend.subscribe())?;
        // Dropped off every runtime, this guard starts no cleanup: its
        // session ended and its row stays, as after a cleanup that failed.
        drop(held.pop());
        let (stop, stopping) = watch::channel(false);
        let mut connections = JoinSet::new();
        for session in held {
            let mut stopping = stopping.clone();
            connections.spawn_on(
                async move {
                    let _session = session;
                    let _ = stopping.wait_for(|stop| *stop).await;
                },
                server.handle(),
            );
        }
        let mut tasks = JoinSet::new();
        tasks.spawn_on(
            {
                let mut stopping = stopping.clone();
                async move {
                    let _ = stopping.wait_for(|stop| *stop).await;
                    while connections.join_next().await.is_some() {}
                    Ok(())
                }
            },
            server.handle(),
        );
        ensure!(
            server.block_on(frontend.reservations())? == SESSIONS,
            "{}: a reservation was released before the shutdown",
            mode(dual_writer)
        );
        stop.send_replace(true);
        server
            .block_on(server::end_tasks_and_report_stopped(
                tasks,
                &frontend.ledger,
                dual_writer,
                None,
            ))
            .with_context(|| format!("{}: the clean shutdown failed", mode(dual_writer)))?;
        let (state, reservations) = server.block_on(async {
            anyhow::Ok((frontend.state().await?, frontend.reservations().await?))
        })?;
        ensure!(
            state == "stopped" && reservations == 0,
            "{}: the instance row reads {state} and {reservations} reservations are left",
            mode(dual_writer)
        );
        server.block_on(frontend.close());
        Ok(())
    });
    server.block_on(db.close(result))
}
