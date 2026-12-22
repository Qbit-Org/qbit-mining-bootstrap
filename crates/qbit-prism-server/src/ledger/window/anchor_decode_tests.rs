//! The snapshot anchor decodes its prior balances after its COMMIT, outside
//! `SETTLEMENT_LOCK` and `ORDER_LOCK`, from the rows it read under them
//! (#968). Real PostgreSQL; each test owns a disposable database.
use super::*;
use crate::ledger_test_database as database;
use crate::metrics::Metrics;
use futures_util::future::LocalBoxFuture;
use qbit_prism_test_gate as gate;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tokio_util::task::AbortOnDropHandle;

/// How long a statement that must not wait for the anchor is given. The
/// ledger's own lock timeout is five seconds, so a wait ends here first.
const BOUND: Duration = Duration::from_secs(3);

async fn with_anchor_ledger(
    site: gate::Site,
    body: impl for<'a> FnOnce(&'a Ledger) -> LocalBoxFuture<'a, Result<()>>,
) -> Result<()> {
    let Some(raw) = gate::database_url(site)? else {
        return Ok(());
    };
    on_anchor_ledger(&raw, body).await
}

/// [`with_anchor_ledger`] on the server at `raw`, for a test that has
/// already asked its gate.
async fn on_anchor_ledger(
    raw: &str,
    body: impl for<'a> FnOnce(&'a Ledger) -> LocalBoxFuture<'a, Result<()>>,
) -> Result<()> {
    let fixture = database::FixtureDatabase::open(raw, "anchor_decode_").await?;
    let ledger = match Ledger::connect(&fixture.url, "anchor-decode".into(), 4, true).await {
        Ok(ledger) => ledger,
        Err(error) => return Err(fixture.abandon(error).await),
    };
    let result = body(&ledger).await;
    ledger.pool.close().await;
    fixture.close(result).await
}

/// The balance decode, stopped on its blocking thread by
/// `snapshot_decode_hook` until released. Dropping it releases too, so a
/// failed test never leaves the runtime waiting for that thread.
struct HeldDecode(Arc<DecodeGate>);

#[derive(Default)]
struct DecodeGate {
    entered: tokio::sync::Notify,
    open: Mutex<bool>,
    opened: Condvar,
}

impl HeldDecode {
    fn install(ledger: &Ledger) -> Self {
        let gate = Arc::new(DecodeGate::default());
        let held = gate.clone();
        *ledger.snapshot_decode_hook.lock().unwrap() = Some(Arc::new(move |phase| {
            if phase != "balances" {
                return;
            }
            held.entered.notify_one();
            let mut open = held.open.lock().unwrap();
            while !*open {
                open = held.opened.wait(open).unwrap();
            }
        }));
        Self(gate)
    }

    async fn entered(&self) -> Result<()> {
        timeout(Duration::from_secs(5), self.0.entered.notified())
            .await
            .context("the snapshot never reached its balance decode")
    }

    fn release(&self) {
        *self.0.open.lock().unwrap() = true;
        self.0.opened.notify_all();
    }
}

impl Drop for HeldDecode {
    fn drop(&mut self) {
        self.release();
    }
}

/// A key no ledger lock uses, for [`HeldCommit`].
const COMMIT_GATE: i64 = 0x616e_6368_6f72;

/// The anchor, stopped inside its COMMIT with both advisory locks and the
/// cluster row still held. A deferred constraint trigger on the cluster row,
/// which the anchor's clock UPDATE queues, waits at COMMIT for an advisory
/// lock this holds. Whatever a test commits while the anchor waits there is
/// visible before the COMMIT returns, so to every statement that could
/// follow it, wherever that statement is placed.
struct HeldCommit(Transaction<'static, Postgres>);

impl HeldCommit {
    async fn install(pool: &PgPool) -> Result<Self> {
        let mut gate = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(COMMIT_GATE)
            .execute(&mut *gate)
            .await?;
        sqlx::raw_sql(&format!(
            "CREATE FUNCTION hold_anchor_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock_shared({COMMIT_GATE}); RETURN NULL; END $$; \
             CREATE CONSTRAINT TRIGGER hold_anchor_commit AFTER UPDATE ON qbit_prism_cluster \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_anchor_commit();"
        ))
        .execute(pool)
        .await?;
        Ok(Self(gate))
    }

    /// Whether a backend of `pool`'s own database waits for the gate inside
    /// a COMMIT while it holds `ORDER_LOCK`: the anchor, with its balance
    /// rows already read. `pg_locks` and `pg_stat_activity` list the whole
    /// server, and the tests of this file run at the same time in a database
    /// each, so the lock rows and the session are those of this database
    /// only: another test's anchor, held in its own COMMIT, is not this one.
    /// The gate needs no such care. An advisory lock belongs to the database
    /// it is taken in, so one key is a separate lock in each.
    async fn committing(pool: &PgPool) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_locks gate JOIN pg_locks held USING (pid) JOIN pg_stat_activity activity USING (pid) \
             WHERE gate.database=(SELECT oid FROM pg_database WHERE datname=current_database()) \
             AND held.database=gate.database AND activity.datid=gate.database \
             AND gate.locktype='advisory' AND NOT gate.granted AND (gate.classid::bigint<<32)|gate.objid::bigint=$1 \
             AND held.locktype='advisory' AND held.granted AND (held.classid::bigint<<32)|held.objid::bigint=$2 \
             AND upper(btrim(activity.query))='COMMIT')",
        )
        .bind(COMMIT_GATE)
        .bind(ORDER_LOCK)
        .fetch_one(pool)
        .await?)
    }

    /// Returns once [`Self::committing`] holds in `pool`'s database.
    async fn entered(&self, pool: &PgPool) -> Result<()> {
        timeout(Duration::from_secs(5), async {
            while !Self::committing(pool).await? {
                sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("the anchor never waited inside its COMMIT")?
    }

    async fn release(self) -> Result<()> {
        self.0.rollback().await?;
        Ok(())
    }
}

fn anchor_share(id: &str) -> AcceptedShare {
    AcceptedShare {
        share_seq: 0,
        share_id: id.into(),
        miner_id: "miner".into(),
        order_key: "miner".into(),
        p2mr_program_hex: "11".repeat(32),
        share_difficulty: 1,
        network_difficulty: 100,
        template_height: 100,
        job_id: "anchor-job".into(),
        job_issued_at_ms: 1,
        accepted_at_ms: 0,
        ntime: 1_800_000_000,
        credit_policy: None,
    }
}

fn prior(balance_sats: i128) -> CarryForwardBalance {
    CarryForwardBalance {
        recipient_id: "prior".into(),
        order_key: "prior".into(),
        p2mr_program_hex: "22".repeat(32),
        balance_sats,
    }
}

/// The account [`seed_owing`] adds, which sorts before [`prior`].
fn owing(debt_sats: i128) -> CarryForwardBalance {
    CarryForwardBalance {
        recipient_id: "owing".into(),
        order_key: "owing".into(),
        p2mr_program_hex: "33".repeat(32),
        balance_sats: -debt_sats,
    }
}

async fn seed_owing(pool: &PgPool, debt_sats: &str) -> Result<()> {
    sqlx::query("INSERT INTO qbit_payout_carry_forward_current(miner_id,payout_order_key,p2mr_program,balance_sats,active_row_count) VALUES('owing','owing',decode(repeat('33',32),'hex'),-$1::numeric,1)")
        .bind(debt_sats)
        .execute(pool)
        .await?;
    Ok(())
}

/// A copy of `ledger` that records to `metrics`, and what its carry-forward
/// debt gauge reads: -1 until something sets it.
fn with_metrics(ledger: &Ledger) -> (Ledger, Arc<Metrics>) {
    let metrics = Arc::new(Metrics::default());
    let mut source = ledger.clone();
    source.metrics = Some(metrics.clone());
    (source, metrics)
}

fn debt_gauge(metrics: &Metrics) -> Result<f64> {
    Ok(metrics
        .render()
        .lines()
        .find_map(|line| line.strip_prefix("qbit_prism_carry_forward_debt_sats "))
        .context("the carry-forward debt gauge is not rendered")?
        .parse()?)
}

async fn seed_prior(pool: &PgPool, balance: &str) -> Result<()> {
    sqlx::query("INSERT INTO qbit_payout_carry_forward_current(miner_id,payout_order_key,p2mr_program,balance_sats,active_row_count) VALUES('prior','prior',decode(repeat('22',32),'hex'),$1::numeric,1)")
        .bind(balance)
        .execute(pool)
        .await?;
    Ok(())
}

/// Whether both of the anchor's advisory locks can be taken right now.
async fn anchor_locks_free(pool: &PgPool) -> Result<[bool; 2]> {
    let mut probe = pool.begin().await?;
    let mut free = [false; 2];
    for (free, lock) in free.iter_mut().zip([SETTLEMENT_LOCK, ORDER_LOCK]) {
        *free = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(lock)
            .fetch_one(&mut *probe)
            .await?;
    }
    probe.rollback().await?;
    Ok(free)
}

/// Waits until both of the anchor's advisory locks can be taken, in the
/// ledger's order and for at most [`BOUND`] each. For a snapshot that failed
/// before its COMMIT: dropping its transaction only queues the ROLLBACK,
/// which sqlx sends from a task of its own, so `snapshot` can return while
/// the anchor's backend still holds both locks, and one try straight after
/// it can find them held. This releases nothing itself: it returns only if
/// that ROLLBACK, and nothing else, has let the locks go.
async fn anchor_locks_released(pool: &PgPool) -> Result<()> {
    let mut probe = pool.begin().await?;
    sqlx::query("SELECT set_config('lock_timeout',$1,true)")
        .bind(BOUND.as_millis().to_string())
        .execute(&mut *probe)
        .await?;
    for (name, lock) in [
        ("SETTLEMENT_LOCK", SETTLEMENT_LOCK),
        ("ORDER_LOCK", ORDER_LOCK),
    ] {
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(lock)
            .execute(&mut *probe)
            .await
            .with_context(|| format!("the failed snapshot still held {name} after {BOUND:?}"))?;
    }
    probe.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn the_anchor_releases_order_lock_before_decoding_prior_balances() -> Result<()> {
    with_anchor_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            seed_prior(&ledger.pool, "12345").await?;
            ledger.append(anchor_share("before"), None).await?;
            let held = HeldDecode::install(ledger);
            let source = ledger.clone();
            let snapshot =
                AbortOnDropHandle::new(tokio::spawn(async move { source.snapshot(100).await }));
            held.entered().await?;
            let [settlement, order] = anchor_locks_free(&ledger.pool).await?;
            ensure!(
                order,
                "the anchor still held ORDER_LOCK while its prior balances were decoded"
            );
            ensure!(
                settlement,
                "the anchor still held SETTLEMENT_LOCK while its prior balances were decoded"
            );
            let during = timeout(BOUND, ledger.append(anchor_share("during"), None))
                .await
                .context(
                    "a share append waited for the anchor while its prior balances were decoded",
                )??;
            ensure!(during.inserted);
            held.release();
            let snapshot = timeout(BOUND, snapshot).await???;
            // The share committed during the decode is after the anchor: it
            // is stamped above it and belongs to the next window.
            let ids: Vec<&str> = snapshot
                .shares
                .iter()
                .map(|share| share.share_id.as_str())
                .collect();
            ensure!(ids == ["before"], "{ids:?}");
            ensure!(
                snapshot.share_seq < during.share.share_seq
                    && snapshot.anchor_ms < during.share.accepted_at_ms,
                "anchor {} at share {} against a later share {} stamped {}",
                snapshot.anchor_ms,
                snapshot.share_seq,
                during.share.share_seq,
                during.share.accepted_at_ms
            );
            ensure!(snapshot.prior_balances == vec![prior(12345)]);
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn a_commit_held_in_another_database_is_not_this_databases_anchor() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    // A second database on the same server, in which no anchor ever runs.
    let other = database::FixtureDatabase::open(&raw, "anchor_decode_").await?;
    let elsewhere = match PgPool::connect(&other.url).await {
        Ok(pool) => pool,
        Err(error) => return Err(other.abandon(error.into()).await),
    };
    let bystander = elsewhere.clone();
    let result = on_anchor_ledger(&raw, move |ledger| {
        Box::pin(async move {
            let current = "SELECT current_database()";
            let here: String = sqlx::query_scalar(current).fetch_one(&ledger.pool).await?;
            let there: String = sqlx::query_scalar(current).fetch_one(&bystander).await?;
            ensure!(here != there, "both pools are on database {here}");
            seed_prior(&ledger.pool, "12345").await?;
            let commit = HeldCommit::install(&ledger.pool).await?;
            let source = ledger.clone();
            let snapshot =
                AbortOnDropHandle::new(tokio::spawn(async move { source.snapshot(100).await }));
            commit.entered(&ledger.pool).await?;
            // The anchor is inside its COMMIT here, and stays there until
            // the gate is released. The other database's poll must not take
            // it for an anchor of its own: it would return before its own
            // anchor had read anything.
            ensure!(HeldCommit::committing(&ledger.pool).await?);
            ensure!(
                !HeldCommit::committing(&bystander).await?,
                "a poll on database {there} saw the anchor held in the COMMIT of database {here}"
            );
            // The gate's key is another lock there: free, while this
            // database's gate holds it.
            let mut probe = bystander.begin().await?;
            let free: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                .bind(COMMIT_GATE)
                .fetch_one(&mut *probe)
                .await?;
            probe.rollback().await?;
            ensure!(
                free,
                "the gate held on database {here} is held on database {there} too"
            );
            commit.release().await?;
            let snapshot = timeout(BOUND, snapshot).await???;
            ensure!(snapshot.prior_balances == vec![prior(12345)]);
            Ok(())
        })
    })
    .await;
    elsewhere.close().await;
    other.close(result).await
}

#[tokio::test]
async fn the_decoded_balances_are_those_read_under_the_anchor() -> Result<()> {
    with_anchor_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            seed_prior(&ledger.pool, "12345").await?;
            let revision = ledger.payout_revision().await?;
            let commit = HeldCommit::install(&ledger.pool).await?;
            let decode = HeldDecode::install(ledger);
            let source = ledger.clone();
            let snapshot = AbortOnDropHandle::new(tokio::spawn(async move {
                source.snapshot(100).await
            }));
            commit.entered(&ledger.pool).await?;
            // Other balances, committed while the anchor is inside its
            // COMMIT: a second read of the balances, anywhere after that
            // COMMIT, returns these and not the anchor's. No landing can
            // commit here, since the anchor holds SETTLEMENT_LOCK; the
            // balance table itself is under none of the anchor's locks.
            timeout(
                BOUND,
                sqlx::query("UPDATE qbit_payout_carry_forward_current SET balance_sats=67890")
                    .execute(&ledger.pool),
            )
            .await
            .context("a balance change waited for the anchor inside its COMMIT")??;
            commit.release().await?;
            decode.entered().await?;
            // The rest of what a landing commits, between the anchor and its
            // decode: the next revision, which the anchor's lock on the
            // cluster row kept out until its COMMIT returned.
            timeout(
                BOUND,
                sqlx::query(
                    "UPDATE qbit_prism_cluster SET payout_revision=payout_revision+1 WHERE singleton",
                )
                .execute(&ledger.pool),
            )
            .await
            .context("a revision change waited for the anchor while its prior balances were decoded")??;
            decode.release();
            let snapshot = timeout(BOUND, snapshot).await???;
            ensure!(
                snapshot.payout_revision == revision
                    && snapshot.prior_balances == vec![prior(12345)],
                "the snapshot carries revision {} and {:?}, not its anchor's",
                snapshot.payout_revision,
                snapshot.prior_balances
            );
            let next = ledger.snapshot(100).await?;
            ensure!(
                next.payout_revision == revision + 1
                    && next.prior_balances == vec![prior(67890)]
                    && next.anchor_ms > snapshot.anchor_ms
            );
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn the_debt_gauge_is_set_before_the_anchor_releases_its_locks() -> Result<()> {
    with_anchor_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            seed_prior(&ledger.pool, "12345").await?;
            seed_owing(&ledger.pool, "700").await?;
            let (source, metrics) = with_metrics(ledger);
            ensure!(debt_gauge(&metrics)? == -1.);
            let commit = HeldCommit::install(&ledger.pool).await?;
            let decode = HeldDecode::install(ledger);
            let snapshot =
                AbortOnDropHandle::new(tokio::spawn(async move { source.snapshot(100).await }));
            commit.entered(&ledger.pool).await?;
            // Inside the COMMIT every lock is still held and nothing is
            // decoded, and the gauge already reads the debt of the rows read
            // under those locks.
            let under_locks = debt_gauge(&metrics)?;
            ensure!(
                under_locks == 700.,
                "the debt gauge read {under_locks} while the anchor still held its locks"
            );
            commit.release().await?;
            decode.entered().await?;
            // What a confirmation that commits during the decode sets
            // (`divergence.rs`): the anchor's older debt must not replace it.
            metrics.record_carry_forward_debt(900);
            decode.release();
            let snapshot = timeout(BOUND, snapshot).await???;
            ensure!(
                snapshot.prior_balances == vec![owing(700), prior(12345)],
                "{:?}",
                snapshot.prior_balances
            );
            let after = debt_gauge(&metrics)?;
            ensure!(
                after == 900.,
                "the debt gauge read {after} after the decode, not the newer debt set during it"
            );
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn a_failed_decode_leaves_the_debt_gauge_at_its_anchors_debt() -> Result<()> {
    with_anchor_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            // One account owes; the other's balance is read and is more than
            // an i128 holds, so the decode after the COMMIT fails.
            seed_owing(&ledger.pool, "700").await?;
            seed_prior(&ledger.pool, "10000000000000000000000000000000000000000").await?;
            let (source, metrics) = with_metrics(ledger);
            ensure!(source.snapshot(100).await.is_err());
            // As after an anchor whose window read then failed: the anchor
            // committed, and the gauge reads the debt it read.
            let failed = debt_gauge(&metrics)?;
            ensure!(
                failed == 700.,
                "the debt gauge read {failed} after a failed decode"
            );
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn a_debt_that_does_not_parse_fails_the_snapshot_before_the_anchor_commits() -> Result<()> {
    with_anchor_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            // More debt than an i128 holds. The debt is summed under the
            // anchor's locks, so this balance fails there and not in the
            // decode that follows the COMMIT.
            seed_owing(&ledger.pool, "10000000000000000000000000000000000000000").await?;
            let (source, metrics) = with_metrics(ledger);
            let clock = "SELECT ledger_clock_ms FROM qbit_prism_cluster WHERE singleton";
            let before: i64 = sqlx::query_scalar(clock).fetch_one(&ledger.pool).await?;
            ensure!(source.snapshot(100).await.is_err());
            // The failed snapshot lets both locks go with no more than the
            // ROLLBACK of the transaction it dropped, which may still be on
            // its way here.
            anchor_locks_released(&ledger.pool).await?;
            // Nothing of the anchor is committed: its advance of the ledger
            // clock rolled back, and the gauge was never set.
            let failed: i64 = sqlx::query_scalar(clock).fetch_one(&ledger.pool).await?;
            ensure!(
                failed == before,
                "the anchor committed although its debt did not parse: ledger clock {before} then {failed}"
            );
            let gauge = debt_gauge(&metrics)?;
            ensure!(
                gauge == -1.,
                "the debt gauge read {gauge} after a debt that does not parse"
            );
            // With a debt that parses, the same ledger anchors and reports it.
            sqlx::query("UPDATE qbit_payout_carry_forward_current SET balance_sats=-700")
                .execute(&ledger.pool)
                .await?;
            let snapshot = source.snapshot(100).await?;
            let gauge = debt_gauge(&metrics)?;
            ensure!(
                snapshot.prior_balances == vec![owing(700)] && gauge == 700.,
                "{:?} with the debt gauge at {gauge}",
                snapshot.prior_balances
            );
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn a_failed_decode_fails_the_snapshot_and_leaves_only_the_ledger_clock_advanced() -> Result<()>
{
    with_anchor_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            // More than an i128 holds: the row is read, and its decode fails.
            seed_prior(&ledger.pool, "10000000000000000000000000000000000000000").await?;
            let clock = "SELECT ledger_clock_ms FROM qbit_prism_cluster WHERE singleton";
            let before: i64 = sqlx::query_scalar(clock).fetch_one(&ledger.pool).await?;
            ensure!(ledger.snapshot(100).await.is_err());
            // The anchor's transaction committed before the decode, so its
            // advance of the ledger clock stays, and nothing else does.
            let failed: i64 = sqlx::query_scalar(clock).fetch_one(&ledger.pool).await?;
            ensure!(failed > before, "ledger clock {before} then {failed}");
            ensure!(anchor_locks_free(&ledger.pool).await? == [true, true]);
            // An anchor no snapshot used is only a floor: the next share is
            // stamped at or above it, and the next anchor above that share.
            sqlx::query("UPDATE qbit_payout_carry_forward_current SET balance_sats=12345")
                .execute(&ledger.pool)
                .await?;
            let share = ledger.append(anchor_share("after"), None).await?.share;
            ensure!(
                share.accepted_at_ms >= failed,
                "a share stamped {} under the ledger clock {failed}",
                share.accepted_at_ms
            );
            let snapshot = ledger.snapshot(100).await?;
            ensure!(
                snapshot.anchor_ms >= share.accepted_at_ms
                    && snapshot.shares.len() == 1
                    && snapshot.prior_balances == vec![prior(12345)],
                "anchor {} after a share stamped {}",
                snapshot.anchor_ms,
                share.accepted_at_ms
            );
            Ok(())
        })
    })
    .await
}
