//! The snapshot anchor decodes its prior balances after its COMMIT, outside
//! `SETTLEMENT_LOCK` and `ORDER_LOCK`, from the rows it read under them
//! (#968). Real PostgreSQL; each test owns a disposable database.
use super::*;
use crate::ledger_test_database as database;
use futures_util::future::LocalBoxFuture;
use qbit_prism_test_gate as gate;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::time::timeout;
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
    let fixture = database::FixtureDatabase::open(&raw, "anchor_decode_").await?;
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
async fn the_decoded_balances_are_those_read_under_the_anchor() -> Result<()> {
    with_anchor_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            seed_prior(&ledger.pool, "12345").await?;
            let revision = ledger.payout_revision().await?;
            let held = HeldDecode::install(ledger);
            let source = ledger.clone();
            let snapshot = AbortOnDropHandle::new(tokio::spawn(async move {
                source.snapshot(100).await
            }));
            held.entered().await?;
            // What a landing commits, between the anchor and its decode:
            // other balances and the next revision.
            timeout(BOUND, async {
                let mut landing = ledger.pool.begin().await?;
                sqlx::query("UPDATE qbit_payout_carry_forward_current SET balance_sats=67890")
                    .execute(&mut *landing)
                    .await?;
                sqlx::query(
                    "UPDATE qbit_prism_cluster SET payout_revision=payout_revision+1 WHERE singleton",
                )
                .execute(&mut *landing)
                .await?;
                landing.commit().await?;
                Ok::<_, anyhow::Error>(())
            })
            .await
            .context("a balance change waited for the anchor while its prior balances were decoded")??;
            held.release();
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
