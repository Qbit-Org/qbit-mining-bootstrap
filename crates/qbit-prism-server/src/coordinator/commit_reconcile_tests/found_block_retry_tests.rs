//! A found block whose append fails before COMMIT for a passing reason is
//! run again while its job's parent is still the observed tip, through the
//! real [`Coordinator`] and the scripted node of the parent module.
//!
//! Contention comes from a second session holding `ORDER_LOCK` past the
//! ledger sessions' `lock_timeout`, never from load. The variable that sets
//! it, `PRISM_DATABASE_LOCK_TIMEOUT_MS`, is read by every ledger this test
//! binary opens, in parallel with these tests, so the timeout is lowered on
//! the coordinator's own pooled sessions instead ([`ledger_sessions`]), only
//! while the lock is held, and set back before any step that is not run
//! again: other modules of this binary take the same advisory locks in the
//! same database (every test schema lives in one) without this module's
//! serial lock. For the same reason a wait for
//! the append to queue behind the lock looks only at the coordinator's own
//! backends.
//!
//! Each deliberate refusal is shown to end the append at its first attempt,
//! on both the share-pass and the block-only path. The shutdown signal is
//! unset unless a test attaches one, as in tools and fixtures; then only the
//! other endings apply.
use super::*;

/// The ledger sessions' `lock_timeout` while `ORDER_LOCK` is held here, in
/// place of the 5 s default.
const LOCK_TIMEOUT: &str = "300ms";

/// The acknowledgement deadline of the tests that wait for the retry's 4 s
/// pause (about 5.5 s in), so the miner's answer is the retry's end.
const LONG_DEADLINE: Duration = Duration::from_secs(30);

/// The WARN each attempt that runs again logs.
const RAN_AGAIN: &str = "found block's append failed before COMMIT; appending it again";
/// The WARN a block recorded by a later attempt logs.
const RECORDED_LATER: &str = "found block recorded after its append was run again";
/// The ERROR a retry that ends with the block unrecorded logs.
const GAVE_UP: &str = "found block not recorded";

/// The coordinator's ledger sessions: their backend PIDs, and the
/// `lock_timeout` they ran with before this call.
struct LedgerSessions {
    pids: Vec<i32>,
    lock_timeout: String,
}

/// Fill the coordinator's ledger pool to its size, read each session's
/// backend PID, set its `lock_timeout` when one is given, and return them
/// all to the pool. The pool opens no other session while these live, and
/// none of these tests makes it retire one, so every statement the
/// coordinator sends runs on one of these backends.
async fn ledger_sessions(fixture: &Fixture, lock_timeout: Option<&str>) -> Result<LedgerSessions> {
    let pool = &fixture.coordinator.ledger.pool;
    let size = pool.options().get_max_connections();
    let mut held = Vec::new();
    let mut pids = Vec::new();
    let mut found = None;
    for _ in 0..size {
        let mut session = pool.acquire().await?;
        let (pid, current): (i32, String) =
            sqlx::query_as("SELECT pg_backend_pid(),current_setting('lock_timeout')")
                .fetch_one(&mut *session)
                .await?;
        if let Some(value) = lock_timeout {
            sqlx::query("SELECT set_config('lock_timeout',$1,false)")
                .bind(value)
                .execute(&mut *session)
                .await?;
        }
        found.get_or_insert(current);
        pids.push(pid);
        held.push(session);
    }
    ensure!(
        pool.size() == size,
        "the ledger pool holds {} sessions, not {size}",
        pool.size()
    );
    Ok(LedgerSessions {
        pids,
        lock_timeout: found.unwrap_or_default(),
    })
}

/// Set the ledger sessions' `lock_timeout` back to what [`ledger_sessions`]
/// found.
async fn restore_lock_timeout(fixture: &Fixture, sessions: &LedgerSessions) -> Result<()> {
    ledger_sessions(fixture, Some(&sessions.lock_timeout)).await?;
    Ok(())
}

/// Until one of the coordinator's own backends waits on `holder`'s lock.
async fn wait_for_our_append(fixture: &Fixture, holder: i32, ours: &LedgerSessions) -> Result<()> {
    until(
        "the coordinator's append to queue behind ORDER_LOCK",
        || async {
            Ok(fixture
                .blocked_by(holder)
                .await?
                .iter()
                .any(|pid| ours.pids.contains(pid)))
        },
    )
    .await
}

/// Whether any of the coordinator's own backends waits on `holder`'s lock.
async fn our_append_waits(fixture: &Fixture, holder: i32, ours: &LedgerSessions) -> Result<bool> {
    Ok(fixture
        .blocked_by(holder)
        .await?
        .iter()
        .any(|pid| ours.pids.contains(pid)))
}

async fn release_order_lock(holder: &mut sqlx::pool::PoolConnection<sqlx::Postgres>) -> Result<()> {
    sqlx::query(&format!("SELECT pg_advisory_unlock({ORDER_LOCK_KEY})"))
        .execute(&mut **holder)
        .await?;
    Ok(())
}

/// The node's chain moved on as far as this frontend can tell: the observed
/// tip is no longer the parent of any job built so far.
async fn move_the_observed_tip(fixture: &Fixture) {
    *fixture.coordinator.observed_tip.write().await = TipState::baseline("bb".repeat(32));
}

/// Attach a shutdown signal to the coordinator, as `server::run` does. The
/// sender must outlive the test's submissions: a dropped one reads as a
/// frontend that has stopped.
fn attach_shutdown_signal(fixture: &Fixture) -> Result<watch::Sender<bool>> {
    let (signal, receiver) = watch::channel(false);
    fixture
        .coordinator
        .shutdown_signal
        .set(receiver)
        .map_err(|_| anyhow::anyhow!("a shutdown signal is already attached"))?;
    Ok(signal)
}

async fn outbox_rows(fixture: &Fixture, block_hash: &str) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM qbit_block_candidate_outbox WHERE block_hash=$1")
            .bind(block_hash)
            .fetch_one(&fixture.side)
            .await?,
    )
}

/// The block was never recorded: no outbox row, no credited share, nothing
/// offered.
async fn ensure_unrecorded(fixture: &Fixture, proof_ids: (&str, &str)) -> Result<()> {
    let (share_id, block_hash) = proof_ids;
    ensure!(
        outbox_rows(fixture, block_hash).await? == 0,
        "the block has an outbox row"
    );
    ensure!(fixture.rows(share_id).await? == 0, "the share was credited");
    ensure!(
        fixture.submitblock_calls().await == 0,
        "the block was offered"
    );
    Ok(())
}

/// The append ended at its first attempt: it was not run again.
fn ensure_not_run_again(log: &SharedLog) -> Result<()> {
    let text = log.text();
    ensure!(
        !text.contains(RAN_AGAIN),
        "the append was run again:\n{text}"
    );
    Ok(())
}

/// What `qbit_prism_found_blocks_not_recorded_total` counts, by `stopped`
/// (#932). Each fixture has a registry of its own.
fn not_recorded(fixture: &Fixture) -> BTreeMap<String, u64> {
    fixture
        .coordinator
        .metrics
        .render()
        .lines()
        .filter_map(|line| {
            let (stopped, value) = line
                .strip_prefix("qbit_prism_found_blocks_not_recorded_total{stopped=\"")?
                .split_once("\"} ")?;
            Some((stopped.to_owned(), value.trim().parse::<f64>().ok()? as u64))
        })
        .collect()
}

/// The block ended unrecorded for `stopped`: logged once at ERROR with its
/// hash, and counted once, under that label and no other (#932).
fn ensure_counted(
    fixture: &Fixture,
    log: &SharedLog,
    block_hash: &str,
    stopped: &str,
) -> Result<()> {
    ensure_gave_up(log, block_hash, stopped)?;
    ensure!(
        log.text().matches(GAVE_UP).count() == 1,
        "the block's end was logged more than once:\n{}",
        log.text()
    );
    let counted = not_recorded(fixture);
    ensure!(
        counted.get(stopped) == Some(&1) && counted.values().sum::<u64>() == 1,
        "expected the block counted once as `{stopped}`: {counted:?}"
    );
    Ok(())
}

/// No block ended unrecorded: no ERROR, and every series reads a real zero
/// (#932).
fn ensure_nothing_counted(fixture: &Fixture, log: &SharedLog) -> Result<()> {
    ensure!(
        !log.text().contains(GAVE_UP),
        "a recorded block was logged as not recorded:\n{}",
        log.text()
    );
    let counted = not_recorded(fixture);
    ensure!(
        counted.len() == crate::metrics::FoundBlockStop::ALL.len()
            && counted.values().all(|counted| *counted == 0),
        "expected every series at zero: {counted:?}"
    );
    Ok(())
}

/// Check out every session of the coordinator's ledger pool and keep them,
/// so that its next acquire waits.
async fn hold_every_ledger_session(
    fixture: &Fixture,
) -> Result<Vec<sqlx::pool::PoolConnection<sqlx::Postgres>>> {
    let pool = &fixture.coordinator.ledger.pool;
    let mut held = Vec::new();
    for _ in 0..pool.options().get_max_connections() {
        held.push(pool.acquire().await?);
    }
    Ok(held)
}

/// Make every session of the coordinator's ledger pool read-only, or
/// writable again. A read-only session is no serving primary, so the submit
/// check's payout-revision read (`SERVING`) finds no row and fails.
async fn ledger_sessions_read_only(fixture: &Fixture, read_only: bool) -> Result<()> {
    let pool = &fixture.coordinator.ledger.pool;
    let mut held = Vec::new();
    for _ in 0..pool.options().get_max_connections() {
        let mut session = pool.acquire().await?;
        sqlx::query("SELECT set_config('default_transaction_read_only',$1,false)")
            .bind(if read_only { "on" } else { "off" })
            .execute(&mut *session)
            .await?;
        held.push(session);
    }
    Ok(())
}

/// Cancel a submission, as the end of a drain aborts its session's task, and
/// wait until its future has been dropped.
async fn cancel(submitted: AbortOnDropHandle<Answer>) -> Result<()> {
    submitted.abort();
    let joined = tokio::time::timeout(PATIENCE, submitted)
        .await
        .context("the cancelled submission was never dropped")?;
    ensure!(
        joined
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "the submission finished before it was cancelled: {:?}",
        joined.map(|answer| reason(&answer))
    );
    Ok(())
}

/// The retry ended for `stopped` with the block unrecorded, and said so at
/// ERROR with the block's hash.
fn ensure_gave_up(log: &SharedLog, block_hash: &str, stopped: &str) -> Result<()> {
    let text = log.text();
    let line = text
        .lines()
        .find(|line| line.contains(GAVE_UP))
        .with_context(|| format!("the retry's end was not logged:\n{text}"))?;
    ensure!(
        line.contains("ERROR")
            && line.contains(block_hash)
            && line.contains(&format!("stopped=\"{stopped}\"")),
        "the retry's end was not logged at ERROR with the block and `{stopped}`: {line}"
    );
    Ok(())
}

/// A proof for a job whose window holds a share that this primary no longer
/// holds as the window counted it (#619): a plain share is credited, a
/// refresh builds work over it, and then that row is stamped past the
/// window's anchor, as a promoted primary that reissued its number would
/// hold it. The immutability trigger is lifted for that one statement, in
/// this test's own schema.
async fn proof_over_a_window_not_held(fixture: &Fixture, block_only: bool) -> Result<Proof> {
    let (credited, _) = fixture.submit(fixture.proof(false).await?);
    let credited = answer(credited).await?;
    ensure!(
        credited.is_ok(),
        "the window's share was answered {:?}",
        reason(&credited)
    );
    fixture.coordinator.refresh_once().await?;
    let proof = if block_only {
        fixture.proof(true).await?
    } else {
        fixture.block_bearing_proof().await?
    };
    let range = proof
        .job
        .context
        .prepared
        .window
        .shares
        .context("the refreshed job's window holds no share")?;
    let mut tx = fixture.side.begin().await?;
    sqlx::query("ALTER TABLE qbit_share_ledger DISABLE TRIGGER qbit_prism_immutable_share_history")
        .execute(&mut *tx)
        .await?;
    let altered = sqlx::query(
        "UPDATE qbit_share_ledger SET accepted_at=accepted_at+interval '1 hour' WHERE share_seq=$1",
    )
    .bind(i64::try_from(range.last_share_seq)?)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    sqlx::query("ALTER TABLE qbit_share_ledger ENABLE TRIGGER qbit_prism_immutable_share_history")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    ensure!(altered == 1, "restamped {altered} rows, expected 1");
    Ok(proof)
}

/// A fingerprint that is not the one this frontend pinned: another
/// frontend's configuration, or a reset in flight.
async fn foreign_fingerprint(fixture: &Fixture) -> Result<()> {
    sqlx::query("UPDATE qbit_prism_cluster SET config_fingerprint=$1 WHERE singleton")
        .bind("ff".repeat(32))
        .execute(&fixture.side)
        .await?;
    Ok(())
}

/// A fixture whose miners are answered within 10 s, so a retried append is
/// answered by its outcome rather than as unknown.
async fn open(raw: &str, tune: impl FnOnce(&mut Config)) -> Result<Fixture> {
    Fixture::open(raw, |config| {
        config.share_commit_timeout = Duration::from_secs(10);
        tune(config);
    })
    .await
}

/// The longest pause, 4 s: the retry has failed five attempts against the
/// held lock and is waiting to run a sixth. Returns how many attempts have
/// run.
async fn wait_for_the_longest_pause(log: &SharedLog) -> Result<usize> {
    until("the retry's longest pause", || async {
        Ok(log
            .text()
            .lines()
            .any(|line| line.contains(RAN_AGAIN) && line.contains("backoff_ms=4000")))
    })
    .await?;
    Ok(log.text().matches(RAN_AGAIN).count())
}

/// Ended by `end` while it waited out a 4 s pause: the retry logs its end
/// well within that pause, after the `attempts` attempts that had already
/// run and no other.
async fn ensure_the_pause_woke(
    log: &SharedLog,
    block_hash: &str,
    end: &str,
    attempts: usize,
) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !log.text().contains(GAVE_UP) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("the retry slept out its pause instead of ending at once")?;
    ensure_gave_up(log, block_hash, end)?;
    let text = log.text();
    let line = text
        .lines()
        .find(|line| line.contains(GAVE_UP))
        .unwrap_or_default();
    ensure!(
        line.contains(&format!("attempts={attempts} ")),
        "another attempt started after the retry was ended (expected {attempts}): {line}"
    );
    ensure!(
        text.matches(RAN_AGAIN).count() == attempts,
        "another attempt was scheduled after the retry was ended"
    );
    Ok(())
}

/// The shutdown is signalled while the retry waits out its backoff, and
/// `ORDER_LOCK` is still held: the pause wakes, the retry ends with the
/// shutdown, starts no other attempt, and once the lock is released nothing
/// is written.
async fn shutdown_in_the_backoff_starts_no_attempt(fixture: &Fixture, proof: Proof) -> Result<()> {
    let signal = attach_shutdown_signal(fixture)?;
    let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
    let sessions = ledger_sessions(fixture, Some(LOCK_TIMEOUT)).await?;
    let (mut holder, holder_pid) = fixture.hold_order_lock().await?;
    let (submitted, log) = fixture.submit(proof);
    let attempts = wait_for_the_longest_pause(&log).await?;
    signal.send_replace(true);
    ensure_the_pause_woke(&log, &block_hash, "shutdown", attempts).await?;
    ensure!(
        !our_append_waits(fixture, holder_pid, &sessions).await?,
        "an attempt is waiting on ORDER_LOCK after the shutdown ended the retry"
    );
    let answer = answer(submitted).await?;
    ensure!(
        reason(&answer).as_deref() == Some("ledger-confirmation-failed"),
        "the unrecorded block's proof was answered {:?}",
        reason(&answer)
    );
    ensure_counted(fixture, &log, &block_hash, "shutdown")?;
    release_order_lock(&mut holder).await?;
    // Room for any attempt still to come to take the free lock and commit.
    tokio::time::sleep(Duration::from_secs(1)).await;
    ensure!(
        !log.text().contains(RECORDED_LATER),
        "an attempt recorded the block after the shutdown"
    );
    ensure_unrecorded(fixture, (&share_id, &block_hash)).await?;
    drop(holder);
    drop(signal);
    Ok(())
}

// ---------------------------------------------------------------------------
// Share-pass appends that carry a found block
// ---------------------------------------------------------------------------

/// The finding's case: `ORDER_LOCK` held past `lock_timeout` while a
/// block-bearing share is submitted. The append fails before COMMIT, runs
/// again, and once the lock is released records the share and its block
/// once; the block is offered once. No shutdown signal is attached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_held_past_its_lock_timeout_is_recorded_and_offered_once(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        let sessions = ledger_sessions(&fixture, Some(LOCK_TIMEOUT)).await?;
        let (mut holder, _) = fixture.hold_order_lock().await?;
        let (submitted, log) = fixture.submit(proof);
        until("the append to fail and run again", || async {
            Ok(log.text().contains(RAN_AGAIN))
        })
        .await?;
        ensure!(
            outbox_rows(&fixture, &block_hash).await? == 0,
            "a failed attempt left an outbox row"
        );
        release_order_lock(&mut holder).await?;
        let answer = answer(submitted).await?;
        ensure!(
            answer.is_ok(),
            "the block-bearing share was answered {:?}:\n{}",
            reason(&answer),
            log.text()
        );
        restore_lock_timeout(&fixture, &sessions).await?;
        let text = log.text();
        ensure!(
            text.contains(RECORDED_LATER) && text.contains(&block_hash) && !text.contains(GAVE_UP),
            "the recovered block was not logged with its hash:\n{text}"
        );
        ensure_nothing_counted(&fixture, &log)?;
        ensure!(
            outbox_rows(&fixture, &block_hash).await? == 1,
            "expected exactly one outbox row"
        );
        ensure!(
            fixture.rows(&share_id).await? == 1,
            "expected exactly one credit row"
        );
        fixture.drive_candidate().await?;
        ensure!(
            fixture
                .coordinator
                .ledger
                .claim_candidate(10)
                .await?
                .is_none(),
            "a candidate is still waiting"
        );
        ensure!(
            fixture.submitblock_calls().await == 1,
            "offered other than once"
        );
        ensure!(
            outbox_rows(&fixture, &block_hash).await? == 1,
            "expected exactly one outbox row after the offer"
        );
        drop(holder);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// The control: the lock is released only after the job's parent stopped
/// being the observed tip. The block can no longer extend the chain, so the
/// append is not run again, nothing is recorded, and the end is logged at
/// ERROR with the block's hash.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_stops_once_its_parent_is_no_longer_the_tip() -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        let sessions = ledger_sessions(&fixture, Some(LOCK_TIMEOUT)).await?;
        let (mut holder, holder_pid) = fixture.hold_order_lock().await?;
        let (submitted, log) = fixture.submit(proof);
        wait_for_our_append(&fixture, holder_pid, &sessions).await?;
        move_the_observed_tip(&fixture).await;
        until("the retry to end", || async {
            Ok(log.text().contains(GAVE_UP))
        })
        .await?;
        release_order_lock(&mut holder).await?;
        let answer = answer(submitted).await?;
        ensure!(
            reason(&answer).as_deref() == Some("ledger-confirmation-failed"),
            "the unrecorded block's share was answered {:?}",
            reason(&answer)
        );
        restore_lock_timeout(&fixture, &sessions).await?;
        ensure_counted(&fixture, &log, &block_hash, "parent-changed")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await?;
        ensure!(
            fixture
                .coordinator
                .ledger
                .claim_candidate(10)
                .await?
                .is_none(),
            "a candidate is waiting"
        );
        drop(holder);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// The shutdown is signalled during the backoff: no other attempt starts,
/// and nothing is written once the lock is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_starts_no_attempt_once_shutdown_is_signalled() -> Result<()>
{
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |config| config.share_commit_timeout = LONG_DEADLINE).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        shutdown_in_the_backoff_starts_no_attempt(&fixture, proof).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// The shutdown is signalled while an attempt waits on `ORDER_LOCK`: that
/// attempt finishes under its own database timeouts, and its result stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_in_flight_at_shutdown_stands() -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let signal = attach_shutdown_signal(&fixture)?;
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        // The default `lock_timeout`: the attempt waits out the hold.
        let sessions = ledger_sessions(&fixture, None).await?;
        let (mut holder, holder_pid) = fixture.hold_order_lock().await?;
        let (submitted, log) = fixture.submit(proof);
        wait_for_our_append(&fixture, holder_pid, &sessions).await?;
        signal.send_replace(true);
        release_order_lock(&mut holder).await?;
        let answer = answer(submitted).await?;
        ensure!(
            answer.is_ok(),
            "the append in flight at the shutdown was answered {:?}:\n{}",
            reason(&answer),
            log.text()
        );
        ensure_not_run_again(&log)?;
        ensure_nothing_counted(&fixture, &log)?;
        ensure!(
            outbox_rows(&fixture, &block_hash).await? == 1,
            "expected exactly one outbox row"
        );
        ensure!(
            fixture.rows(&share_id).await? == 1,
            "expected exactly one credit row"
        );
        drop(holder);
        drop(signal);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// The ledger pool closes, the last step of every shutdown, with no shutdown
/// signal attached: a retry still running ends with it, so it never outlives
/// the frontend.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_ends_when_the_ledger_pool_closes() -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |config| config.share_commit_timeout = LONG_DEADLINE).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        ledger_sessions(&fixture, Some(LOCK_TIMEOUT)).await?;
        let (mut holder, _) = fixture.hold_order_lock().await?;
        let (submitted, log) = fixture.submit(proof);
        let attempts = wait_for_the_longest_pause(&log).await?;
        tokio::time::timeout(PATIENCE, fixture.coordinator.ledger.pool.close())
            .await
            .context("the ledger pool did not close")?;
        ensure_the_pause_woke(&log, &block_hash, "shutdown", attempts).await?;
        let answer = answer(submitted).await?;
        ensure!(
            reason(&answer).as_deref() == Some("ledger-confirmation-failed"),
            "the unrecorded block's share was answered {:?}",
            reason(&answer)
        );
        ensure_counted(&fixture, &log, &block_hash, "shutdown")?;
        release_order_lock(&mut holder).await?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await?;
        drop(holder);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// A lost own log (D-8, D-9) refuses the append before any statement; it is
/// not run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_refused_for_a_lost_own_log_is_not_run_again() -> Result<()>
{
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        fixture.coordinator.ledger.set_own_log_lost(true);
        let (submitted, log) = fixture.submit(proof);
        let answer = answer(submitted).await;
        fixture.coordinator.ledger.set_own_log_lost(false);
        let answer = answer?;
        ensure!(
            reason(&answer).as_deref() == Some("ledger-confirmation-failed"),
            "a share refused for a lost own log was answered {:?}",
            reason(&answer)
        );
        ensure_not_run_again(&log)?;
        ensure_counted(&fixture, &log, &block_hash, "own-log")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// With capture off, the payout-revision fence refuses a block whose revision
/// moved before its commit; the refusal is not run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_refused_by_the_revision_fence_is_not_run_again(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |config| config.capture_overpay_ceiling_bps = 0).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        let sessions = ledger_sessions(&fixture, None).await?;
        let (mut holder, holder_pid) = fixture.hold_order_lock().await?;
        let (submitted, log) = fixture.submit(proof);
        wait_for_our_append(&fixture, holder_pid, &sessions).await?;
        fixture.bump_revision_and_release(&mut holder).await?;
        let answer = answer(submitted).await?;
        ensure!(
            reason(&answer).as_deref() == Some("stale-job"),
            "a share past its revision was answered {:?}",
            reason(&answer)
        );
        ensure!(
            log.text()
                .contains("found block refused at the payout-revision fence with capture off"),
            "the refusal was not the fence's:\n{}",
            log.text()
        );
        ensure_not_run_again(&log)?;
        ensure_counted(&fixture, &log, &block_hash, "refused")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await?;
        drop(holder);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// A block whose window this primary does not hold (#619) is refused before
/// its enqueue; the refusal is not run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_refused_for_a_window_not_held_is_not_run_again(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |config| config.snapshot_interval = Duration::ZERO).await?;
    let outcome = async {
        let proof = proof_over_a_window_not_held(&fixture, false).await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        let (submitted, log) = fixture.submit(proof);
        let answer = answer(submitted).await?;
        ensure!(
            reason(&answer).as_deref() == Some("stale-job"),
            "a block over a window not held was answered {:?}",
            reason(&answer)
        );
        ensure!(
            log.text().contains("#619"),
            "the refusal was not the window probe's:\n{}",
            log.text()
        );
        ensure_not_run_again(&log)?;
        ensure_counted(&fixture, &log, &block_hash, "refused")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// A cluster fingerprint that is not this frontend's refuses the candidate
/// at its writer fence; the refusal is not run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_refused_by_a_foreign_fingerprint_is_not_run_again(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        foreign_fingerprint(&fixture).await?;
        let (submitted, log) = fixture.submit(proof);
        let answer = answer(submitted).await?;
        ensure!(
            reason(&answer).as_deref() == Some("ledger-confirmation-failed"),
            "a block refused by the writer fence was answered {:?}",
            reason(&answer)
        );
        ensure!(
            log.text().contains("cluster configuration fingerprint"),
            "the refusal was not the writer fence's:\n{}",
            log.text()
        );
        ensure_not_run_again(&log)?;
        ensure_counted(&fixture, &log, &block_hash, "not-transient")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

// ---------------------------------------------------------------------------
// Block-only proofs: the duplicate probe and the candidate enqueue
// ---------------------------------------------------------------------------

/// The block-only enqueue waits on `ORDER_LOCK` past `lock_timeout`, fails
/// before COMMIT, runs again, and once the lock is released enqueues the
/// block once; the block is offered once and the proof credited once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_block_only_enqueue_held_past_its_lock_timeout_is_enqueued_and_offered_once(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.proof(true).await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        let sessions = ledger_sessions(&fixture, Some(LOCK_TIMEOUT)).await?;
        let (mut holder, _) = fixture.hold_order_lock().await?;
        let (submitted, log) = fixture.submit(proof);
        until("the enqueue to fail and run again", || async {
            Ok(log.text().contains(RAN_AGAIN))
        })
        .await?;
        ensure!(
            outbox_rows(&fixture, &block_hash).await? == 0,
            "a failed attempt left an outbox row"
        );
        release_order_lock(&mut holder).await?;
        until("the pending candidate", || async {
            Ok(fixture.outbox_state(&block_hash).await?.as_deref() == Some("pending"))
        })
        .await?;
        restore_lock_timeout(&fixture, &sessions).await?;
        ensure!(
            !submitted.is_finished(),
            "a block-only proof was answered before its candidate's disposition"
        );
        fixture.drive_candidate().await?;
        let answer = answer(submitted).await?;
        ensure!(
            answer.is_ok(),
            "a block-only proof enqueued on a later attempt was answered {:?}:\n{}",
            reason(&answer),
            log.text()
        );
        let text = log.text();
        ensure!(
            text.contains(RECORDED_LATER) && text.contains(&block_hash) && !text.contains(GAVE_UP),
            "the recovered block was not logged with its hash:\n{text}"
        );
        ensure_nothing_counted(&fixture, &log)?;
        ensure!(
            outbox_rows(&fixture, &block_hash).await? == 1,
            "expected exactly one outbox row"
        );
        ensure!(
            fixture.rows(&share_id).await? == 1,
            "expected exactly one credit row"
        );
        ensure!(
            fixture
                .coordinator
                .ledger
                .claim_candidate(10)
                .await?
                .is_none(),
            "a candidate is still waiting"
        );
        ensure!(
            fixture.submitblock_calls().await == 1,
            "offered other than once"
        );
        drop(holder);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// The control for the block-only path: the lock is released only after the
/// parent stopped being the observed tip, and nothing is enqueued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_block_only_enqueue_stops_once_its_parent_is_no_longer_the_tip(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.proof(true).await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        let sessions = ledger_sessions(&fixture, Some(LOCK_TIMEOUT)).await?;
        let (mut holder, holder_pid) = fixture.hold_order_lock().await?;
        let (submitted, log) = fixture.submit(proof);
        wait_for_our_append(&fixture, holder_pid, &sessions).await?;
        move_the_observed_tip(&fixture).await;
        until("the retry to end", || async {
            Ok(log.text().contains(GAVE_UP))
        })
        .await?;
        release_order_lock(&mut holder).await?;
        let answer = answer(submitted).await?;
        ensure!(
            reason(&answer).as_deref() == Some("ledger-confirmation-failed"),
            "the unrecorded block-only proof was answered {:?}",
            reason(&answer)
        );
        restore_lock_timeout(&fixture, &sessions).await?;
        ensure_counted(&fixture, &log, &block_hash, "parent-changed")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await?;
        drop(holder);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// The block-only enqueue does not itself refuse a lost own log, so the
/// retry does: a frontend whose own log is lost is stopping, and the enqueue
/// that failed before COMMIT is not run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_block_only_enqueue_is_not_run_again_once_the_own_log_is_lost(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.proof(true).await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        let sessions = ledger_sessions(&fixture, Some(LOCK_TIMEOUT)).await?;
        let (mut holder, holder_pid) = fixture.hold_order_lock().await?;
        let (submitted, log) = fixture.submit(proof);
        wait_for_our_append(&fixture, holder_pid, &sessions).await?;
        fixture.coordinator.ledger.set_own_log_lost(true);
        let ended = until("the retry to end", || async {
            Ok(log.text().contains(GAVE_UP))
        })
        .await;
        release_order_lock(&mut holder).await?;
        let answer = answer(submitted).await;
        fixture.coordinator.ledger.set_own_log_lost(false);
        ended?;
        let answer = answer?;
        ensure!(
            reason(&answer).as_deref() == Some("ledger-confirmation-failed"),
            "the unrecorded block-only proof was answered {:?}",
            reason(&answer)
        );
        restore_lock_timeout(&fixture, &sessions).await?;
        ensure_counted(&fixture, &log, &block_hash, "own-log")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await?;
        drop(holder);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// The shutdown is signalled during the block-only retry's backoff: no other
/// probe or enqueue starts, and nothing is written once the lock is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_block_only_enqueue_starts_no_attempt_once_shutdown_is_signalled(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |config| config.share_commit_timeout = LONG_DEADLINE).await?;
    let outcome = async {
        let proof = fixture.proof(true).await?;
        shutdown_in_the_backoff_starts_no_attempt(&fixture, proof).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// A block-only proof over a window this primary does not hold (#619) is
/// refused at its enqueue; the refusal is not run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_block_only_enqueue_refused_for_a_window_not_held_is_not_run_again(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |config| config.snapshot_interval = Duration::ZERO).await?;
    let outcome = async {
        let proof = proof_over_a_window_not_held(&fixture, true).await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        let (submitted, log) = fixture.submit(proof);
        let answer = answer(submitted).await?;
        ensure!(
            reason(&answer).as_deref() == Some("stale-job"),
            "a block-only proof over a window not held was answered {:?}",
            reason(&answer)
        );
        ensure!(
            log.text().contains("#619"),
            "the refusal was not the window probe's:\n{}",
            log.text()
        );
        ensure_not_run_again(&log)?;
        ensure_counted(&fixture, &log, &block_hash, "refused")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// A cluster fingerprint that is not this frontend's refuses the block-only
/// enqueue at its writer fence; the refusal is not run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_block_only_enqueue_refused_by_a_foreign_fingerprint_is_not_run_again(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.proof(true).await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        foreign_fingerprint(&fixture).await?;
        let (submitted, log) = fixture.submit(proof);
        let answer = answer(submitted).await?;
        ensure!(
            reason(&answer).as_deref() == Some("ledger-confirmation-failed"),
            "a block-only proof refused by the writer fence was answered {:?}",
            reason(&answer)
        );
        ensure!(
            log.text().contains("cluster configuration fingerprint"),
            "the refusal was not the writer fence's:\n{}",
            log.text()
        );
        ensure_not_run_again(&log)?;
        ensure_counted(&fixture, &log, &block_hash, "not-transient")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

// ---------------------------------------------------------------------------
// Found blocks that end before their append's task exists (#892, #932)
// ---------------------------------------------------------------------------

/// #892: every ledger session is held, so the submit check's payout-revision
/// read waits for a connection, and the submission is cancelled there, as
/// the end of a shutdown's or a withdrawal's drain aborts its session.
/// Nothing was written and nothing will offer the block, so it is logged at
/// ERROR with its hash and counted as `aborted`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_submission_cancelled_in_its_submit_checks_is_logged_and_counted(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        let held = hold_every_ledger_session(&fixture).await?;
        let (submitted, log) = fixture.submit(proof);
        // Room to reach the read; with every session held it cannot pass it.
        tokio::time::sleep(Duration::from_millis(500)).await;
        cancel(submitted).await?;
        drop(held);
        ensure_not_run_again(&log)?;
        ensure_counted(&fixture, &log, &block_hash, "aborted")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// The control: a submission cancelled once its found block's append is
/// queued on `ORDER_LOCK`, past the spawn of the append's task. That task
/// runs on, records the share and its block once, and nothing is logged or
/// counted as not recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_submission_cancelled_after_its_append_started_counts_nothing(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        // The default `lock_timeout`: the append waits out the hold.
        let sessions = ledger_sessions(&fixture, None).await?;
        let (mut holder, holder_pid) = fixture.hold_order_lock().await?;
        let (submitted, log) = fixture.submit(proof);
        wait_for_our_append(&fixture, holder_pid, &sessions).await?;
        cancel(submitted).await?;
        release_order_lock(&mut holder).await?;
        until("the found block's outbox row", || async {
            Ok(outbox_rows(&fixture, &block_hash).await? == 1)
        })
        .await?;
        ensure!(
            fixture.rows(&share_id).await? == 1,
            "expected exactly one credit row"
        );
        ensure_not_run_again(&log)?;
        ensure_nothing_counted(&fixture, &log)?;
        drop(holder);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// #932: the submit check cannot read the payout revision (every ledger
/// session is read-only, so no serving primary answers). A block-bearing
/// proof on the current tip is refused there, before its append exists, so
/// it is logged at ERROR with its hash and counted as `submit-check`. A plain
/// share refused the same way carries no block and counts nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_submission_whose_revision_read_fails_is_logged_and_counted() -> Result<()>
{
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        // Built while the ledger is writable: building a job persists it.
        let plain = fixture.proof(false).await?;
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        ledger_sessions_read_only(&fixture, true).await?;
        let refused = async {
            let (submitted, plain_log) = fixture.submit(plain);
            let plain_answer = answer(submitted).await?;
            ensure!(
                reason(&plain_answer).as_deref() == Some("backend-database-unavailable"),
                "a plain share whose revision read failed was answered {:?}",
                reason(&plain_answer)
            );
            ensure_nothing_counted(&fixture, &plain_log)?;
            let (submitted, log) = fixture.submit(proof);
            let block_answer = answer(submitted).await?;
            ensure!(
                reason(&block_answer).as_deref() == Some("backend-database-unavailable"),
                "a block-bearing proof whose revision read failed was answered {:?}",
                reason(&block_answer)
            );
            Ok::<_, anyhow::Error>(log)
        }
        .await;
        ledger_sessions_read_only(&fixture, false).await?;
        let log = refused?;
        ensure_counted(&fixture, &log, &block_hash, "submit-check")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// #932: the chain state is revoked, so the submit checks refuse the proof
/// `backend-rpc-unavailable` before the payout-revision read. A
/// block-bearing proof refused for a dependency the checks could not reach
/// is logged and counted as `submit-check`; a plain share is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_submission_refused_without_chain_state_is_logged_and_counted(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let plain = fixture.proof(false).await?;
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        fixture.coordinator.invalidate_readiness().await;
        let (submitted, plain_log) = fixture.submit(plain);
        let plain_answer = answer(submitted).await?;
        ensure!(
            reason(&plain_answer).as_deref() == Some("backend-rpc-unavailable"),
            "a plain share without chain state was answered {:?}",
            reason(&plain_answer)
        );
        ensure_nothing_counted(&fixture, &plain_log)?;
        let (submitted, log) = fixture.submit(proof);
        let block_answer = answer(submitted).await?;
        ensure!(
            reason(&block_answer).as_deref() == Some("backend-rpc-unavailable"),
            "a block-bearing proof without chain state was answered {:?}",
            reason(&block_answer)
        );
        ensure_counted(&fixture, &log, &block_hash, "submit-check")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// #932: with capture off, a settlement moved the payout revision after the
/// job was issued, so the submit check refuses the block-bearing proof
/// `stale-job`, as before #478, and nothing offers its block: it is logged
/// and counted as `refused`. A plain share refused the same way counts
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_submission_refused_with_capture_off_is_logged_and_counted() -> Result<()>
{
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |config| config.capture_overpay_ceiling_bps = 0).await?;
    let outcome = async {
        let plain = fixture.proof(false).await?;
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        sqlx::query(
            "UPDATE qbit_prism_cluster SET payout_revision=payout_revision+1,updated_at=clock_timestamp() WHERE singleton",
        )
        .execute(&fixture.side)
        .await?;
        let (submitted, plain_log) = fixture.submit(plain);
        let plain_answer = answer(submitted).await?;
        ensure!(
            reason(&plain_answer).as_deref() == Some("stale-job"),
            "a plain share past its revision was answered {:?}",
            reason(&plain_answer)
        );
        ensure_nothing_counted(&fixture, &plain_log)?;
        let (submitted, log) = fixture.submit(proof);
        let block_answer = answer(submitted).await?;
        ensure!(
            reason(&block_answer).as_deref() == Some("stale-job"),
            "a block-bearing proof past its revision was answered {:?}",
            reason(&block_answer)
        );
        ensure_counted(&fixture, &log, &block_hash, "refused")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// #932: the server refuses the found block's COMMIT with a severity-ERROR
/// reply, which proves the rollback. The append is not run again (its gate
/// is spent), and the block is logged and counted as `not-transient`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_share_append_whose_commit_is_refused_is_logged_and_counted() -> Result<()>
{
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        let (share_id, block_hash) = (proof.share_id.clone(), proof.block_hash.clone());
        fixture
            .hold_commit("RAISE EXCEPTION 'commit refused by the test trigger'")
            .await?;
        let (submitted, log) = fixture.submit(proof);
        let answer = answer(submitted).await?;
        ensure!(
            reason(&answer).as_deref() == Some("ledger-confirmation-failed"),
            "a found block whose COMMIT was refused was answered {:?}",
            reason(&answer)
        );
        ensure!(
            log.text().contains("commit refused by the test trigger"),
            "the refusal did not come from COMMIT:\n{}",
            log.text()
        );
        ensure_not_run_again(&log)?;
        ensure_counted(&fixture, &log, &block_hash, "not-transient")?;
        ensure_unrecorded(&fixture, (&share_id, &block_hash)).await
    }
    .await;
    settle(outcome, fixture.close().await)
}

/// The control for `submit-check`: the observed tip has moved past the
/// proof's parent, so its block could no longer extend the chain. Refused by
/// the submit checks for a revoked chain state, it counts nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn found_block_retry_submission_past_its_tip_refused_by_its_submit_checks_counts_nothing(
) -> Result<()> {
    let Some(raw) = database_url()? else {
        return Ok(());
    };
    let _serial = TEST_LOCK.lock().await;
    let fixture = open(&raw, |_| {}).await?;
    let outcome = async {
        let proof = fixture.block_bearing_proof().await?;
        move_the_observed_tip(&fixture).await;
        fixture.coordinator.invalidate_readiness().await;
        let (submitted, log) = fixture.submit(proof);
        let block_answer = answer(submitted).await?;
        ensure!(
            reason(&block_answer).as_deref() == Some("backend-rpc-unavailable"),
            "a block-bearing proof past its tip was answered {:?}",
            reason(&block_answer)
        );
        ensure_nothing_counted(&fixture, &log)
    }
    .await;
    settle(outcome, fixture.close().await)
}
