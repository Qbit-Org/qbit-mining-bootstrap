//! Which lock a chain observation takes on the cluster row. The accepted tip
//! observed again writes nothing and takes none, so it never stands between a
//! share append and its `FOR SHARE` read; anything else takes the row
//! `FOR UPDATE` before a check is made or a column written. Each test owns a
//! disposable database.
use anyhow::{ensure, Context, Result};
use futures_util::future::LocalBoxFuture;
use qbit_prism_server::ledger::Ledger;
use qbit_prism_test_gate as gate;
use std::time::Duration;
use tokio::time::timeout;

#[path = "support/ledger_database.rs"]
#[allow(dead_code)]
mod ledger_database;

const ORDER_LOCK: i64 = 0x505249534d000002;
/// How long an observation that must not wait is given. The ledger's own
/// lock timeout is five seconds, so a wait ends here first.
const BOUND: Duration = Duration::from_secs(3);

async fn with_ledger(
    site: gate::Site,
    body: impl for<'a> FnOnce(&'a Ledger) -> LocalBoxFuture<'a, Result<()>>,
) -> Result<()> {
    let Some(raw) = gate::database_url(site)? else {
        return Ok(());
    };
    let db = ledger_database::FixtureDatabase::open(&raw, "observation_row_").await?;
    let ledger = match Ledger::connect(&db.url, "observation-row".into(), 4, true).await {
        Ok(ledger) => ledger,
        Err(error) => return Err(db.abandon(error).await),
    };
    let result = body(&ledger).await;
    ledger.pool.close().await;
    db.close(result).await
}

/// The backend `blocker` holds up in a statement starting with `prefix`.
async fn held_up_by(ledger: &Ledger, blocker: i32, prefix: &str) -> Result<i32> {
    timeout(Duration::from_secs(5), async {
        loop {
            let pid: Option<i32> = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity WHERE datname=current_database() \
                 AND $1=ANY(pg_blocking_pids(pid)) AND query LIKE $2 ORDER BY pid LIMIT 1",
            )
            .bind(blocker)
            .bind(format!("{prefix}%"))
            .fetch_optional(&ledger.pool)
            .await?;
            if let Some(pid) = pid {
                return Ok::<_, anyhow::Error>(pid);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .with_context(|| format!("nothing waited for backend {blocker} in {prefix}"))?
}

#[tokio::test]
async fn an_unchanged_tip_is_observed_while_an_append_holds_the_cluster_row() -> Result<()> {
    with_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            let tip = "ab".repeat(32);
            let accepted = ledger.observe_chain_view(&tip, 100, "100").await?;
            // A fenced share append, stopped after its revision read: it
            // holds ORDER_LOCK and the cluster row FOR SHARE (migration 032).
            let mut append = ledger.pool.begin().await?;
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(ORDER_LOCK)
                .execute(&mut *append)
                .await?;
            sqlx::query(
                "SELECT c.payout_revision FROM qbit_prism_cluster c WHERE c.singleton FOR SHARE OF c",
            )
            .execute(&mut *append)
            .await?;
            for work in ["100", "0100"] {
                let observed = timeout(BOUND, ledger.observe_chain_view(&tip, 100, work))
                    .await
                    .context(
                        "an observation of the accepted tip waited for the cluster row's lock \
                         while a share append held the row FOR SHARE",
                    )??;
                ensure!(
                    observed == accepted,
                    "an unchanged tip moved the revision from {accepted} to {observed}"
                );
            }
            append.rollback().await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn a_changed_tip_still_waits_for_a_job_cohort() -> Result<()> {
    with_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            let accepted = ledger
                .observe_chain_view(&"ab".repeat(32), 100, "100")
                .await?;
            let before = ledger.chain_observation_state().await?;
            // An issued-job cohort, stopped before its commit: it fences
            // every authority writer with FOR KEY SHARE on the cluster row,
            // which a bare UPDATE of the tip and the revision would pass.
            let mut cohort = ledger.pool.begin().await?;
            sqlx::query("SELECT singleton FROM qbit_prism_cluster WHERE singleton FOR KEY SHARE")
                .execute(&mut *cohort)
                .await?;
            let cohort_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *cohort)
                .await?;
            let next_tip = "cd".repeat(32);
            let observer = ledger.clone();
            let observed_tip = next_tip.clone();
            let pending = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                observer.observe_chain_view(&observed_tip, 101, "101").await
            }));
            held_up_by(ledger, cohort_pid, "SELECT payout_revision,chain_epoch").await?;
            let waiting = ledger.chain_observation_state().await?;
            ensure!(
                waiting.payout_revision == before.payout_revision
                    && waiting.chain_epoch == before.chain_epoch
                    && waiting.best_tip_hash == before.best_tip_hash,
                "a changed tip was written past a job cohort's fence: {waiting:?}"
            );
            cohort.commit().await?;
            let observed = timeout(BOUND, pending).await???;
            let after = ledger.chain_observation_state().await?;
            ensure!(
                observed == accepted + 1
                    && after.payout_revision == observed
                    && after.chain_epoch == before.chain_epoch + 1
                    && after.best_tip_hash.as_deref() == Some(next_tip.as_str()),
                "{after:?} after revision {accepted}"
            );
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn an_equal_work_tip_at_another_height_is_still_refused() -> Result<()> {
    with_ledger(gate::site!(), |ledger| {
        Box::pin(async move {
            let tip = "ab".repeat(32);
            let accepted = ledger.observe_chain_view(&tip, 100, "100").await?;
            let before = ledger.chain_observation_state().await?;
            // The accepted tip's hash is not enough to pass without the row
            // lock: its height and its work are compared too.
            for (hash, height, work, refusal) in [
                (&tip, 101, "100", "conflicting equal-work chain tip"),
                (&tip, 99, "100", "conflicting equal-work chain tip"),
                (
                    &"cd".repeat(32),
                    100,
                    "100",
                    "conflicting equal-work chain tip",
                ),
                (&tip, 100, "ff", "behind the cluster's cumulative chainwork"),
            ] {
                let error = ledger
                    .observe_chain_view(hash, height, work)
                    .await
                    .err()
                    .with_context(|| {
                        format!("{hash} at height {height} with work {work} was accepted")
                    })?;
                ensure!(
                    format!("{error:#}").contains(refusal),
                    "{hash} at height {height} with work {work}: {error:#}"
                );
            }
            let unchanged = ledger.chain_observation_state().await?;
            ensure!(
                unchanged.payout_revision == before.payout_revision
                    && unchanged.chain_epoch == before.chain_epoch
                    && unchanged.best_tip_hash == before.best_tip_hash,
                "a refused observation wrote: {unchanged:?}"
            );
            // More work on the accepted tip is a change: it is written.
            let heavier = ledger.observe_chain_view(&tip, 100, "101").await?;
            ensure!(
                heavier == accepted + 1,
                "more work left the revision at {heavier}"
            );
            ensure!(ledger.observe_chain_view(&tip, 100, "101").await? == heavier);
            Ok(())
        })
    })
    .await
}
