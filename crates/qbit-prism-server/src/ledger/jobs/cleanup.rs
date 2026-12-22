//! Bounded collection of immutable prepared templates and shared balances.
use super::*;
use tokio::time::{timeout_at, Instant};

const BLOB_PAGE: i64 = 256;

/// One page of keys from each blob table past the cursor, with the write
/// guard's columns, in one statement and so one snapshot. `$1` and `$2` are
/// the cursor's keys and `$3` the page size. The keys are bounded BEFORE any
/// reference filtering. Sent twice: without locks by the pre-scan, and under
/// the cluster fence, in a statement of its own after the fence's, by the
/// sweep.
static BLOB_PAGE_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "SELECT {WRITABLE_COLUMNS},\
         ARRAY(SELECT template_sha256 FROM qbit_prism_templates WHERE template_sha256 > $1 ORDER BY template_sha256 LIMIT $3) AS templates,\
         ARRAY(SELECT prior_balances_digest FROM qbit_prism_balance_snapshots WHERE prior_balances_digest > $2 ORDER BY prior_balances_digest LIMIT $3) AS balances \
         FROM qbit_prism_cluster c WHERE c.singleton"
    )
});

/// A template of the page, bound as `$page`, that no job names. OFFSET 0 is
/// a planner fence that preserves correlated indexed probes; PostgreSQL may
/// choose the same bounded plan without this insurance.
macro_rules! unreferenced_template {
    ($page:literal) => {
        concat!(
            "qbit_prism_templates t WHERE t.template_sha256 = ANY(",
            $page,
            ") AND NOT EXISTS (SELECT 1 FROM qbit_prism_jobs j WHERE j.template_sha256=t.template_sha256 OFFSET 0)"
        )
    };
}

/// A balance snapshot of the page, bound as `$page`, that no job and no
/// candidate names.
macro_rules! unreferenced_balance {
    ($page:literal) => {
        concat!(
            "qbit_prism_balance_snapshots b WHERE b.prior_balances_digest = ANY(",
            $page,
            ") AND NOT EXISTS (SELECT 1 FROM qbit_prism_jobs j WHERE j.window_prior_balances_sha256=b.prior_balances_digest OFFSET 0) AND NOT EXISTS (SELECT 1 FROM qbit_block_candidate_outbox c WHERE c.window_prior_balances_sha256=b.prior_balances_digest OFFSET 0)"
        )
    };
}

/// The pre-scan's question, asked with the predicates of the two DELETEs:
/// does either page hold a key those would remove?
const BLOB_ORPHAN_SQL: &str = concat!(
    "SELECT EXISTS(SELECT 1 FROM ",
    unreferenced_template!("$1"),
    "),EXISTS(SELECT 1 FROM ",
    unreferenced_balance!("$2"),
    ")"
);

/// One pruner's in-memory progress, safe to reset on restart. Advance past
/// retained keys too, so a live prefix cannot starve later orphaned blobs.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BlobPruneCursor {
    template: String,
    balance: String,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct BlobPruneResult {
    pub templates: u64,
    pub balances: u64,
}

/// The keys one sweep inspects.
struct BlobPage {
    templates: Vec<String>,
    balances: Vec<String>,
}

impl BlobPage {
    /// Past every key of this page, retained ones too; back to the start
    /// after an empty page.
    fn cursor_after(&self) -> BlobPruneCursor {
        BlobPruneCursor {
            template: self.templates.last().cloned().unwrap_or_default(),
            balance: self.balances.last().cloned().unwrap_or_default(),
        }
    }
}

/// Read the page past `cursor` and refuse a cluster that is not writable,
/// as [`writable`] does, from the same row.
async fn read_blob_page(
    tx: &mut Transaction<'_, Postgres>,
    cursor: &BlobPruneCursor,
) -> Result<BlobPage> {
    let row = sqlx::query(&BLOB_PAGE_SQL)
        .bind(&cursor.template)
        .bind(&cursor.balance)
        .bind(BLOB_PAGE)
        .fetch_one(&mut **tx)
        .await?;
    check_writable(&row)?;
    Ok(BlobPage {
        templates: row.try_get("templates")?,
        balances: row.try_get("balances")?,
    })
}

impl Ledger {
    /// Inspect at most 256 keys in EACH blob table, including when no job
    /// expired. Never reads blob payloads. Run job expiry separately before
    /// starting this deadline: its larger DELETE must not hold advisory locks.
    ///
    /// First read the page and look for an unreferenced key WITHOUT any lock.
    /// A page with none is passed: the cursor advances as after a sweep that
    /// deleted nothing, and no lock is taken. That verdict only ever decides
    /// to do nothing; it grants no delete. A page with one is swept:
    ///
    /// Acquire SETTLEMENT -> ORDER -> cluster FOR UPDATE before fresh reference
    /// scans. Compact writers hold cluster FOR KEY SHARE through commit; ORDER
    /// must precede the row fence because candidate writers take it first.
    /// Settlement still excludes legacy writers. Keep every job reference (even
    /// an expired row awaiting the next batch) and every candidate reference.
    /// Terminal candidate writes detach references atomically; a claim's lease
    /// expiry is irrelevant, and unexpected surviving references fail closed.
    /// The sweep reads its page again under the fence and each DELETE decides
    /// from its own scan there, whatever the pre-scan saw.
    ///
    /// One caller-supplied deadline covers acquisition, the pre-scan, locks,
    /// scans and commit. Each statement also gets the remaining budget:
    /// dropping an SQLx future queues rollback but does not cancel the
    /// in-flight PostgreSQL statement. A statement can outlive the deadline on
    /// the server only by the time between reading its budget here and its
    /// arrival there: the budget statement's round trip and its own trip out.
    /// Cancellation rolls back blob deletes, not already committed job expiry.
    /// A failed/unknown commit leaves cursor progress unchanged; replaying the
    /// same page is safe.
    pub async fn prune_unreferenced_blobs(
        &self,
        cursor: &mut BlobPruneCursor,
        deadline: Instant,
    ) -> Result<BlobPruneResult> {
        let (result, next) = timeout_at(deadline, self.sweep_blobs(cursor, deadline))
            .await
            .context("blob cleanup deadline elapsed")??;
        *cursor = next;
        Ok(result)
    }

    /// The cursor past this page when none of its keys is unreferenced, read
    /// in a transaction of its own that takes no advisory or row lock and has
    /// ended, with its table locks, before the sweep waits for any. `None`
    /// sends the page to the sweep, which trusts nothing read here.
    async fn blob_page_without_orphan(
        &self,
        cursor: &BlobPruneCursor,
        deadline: Instant,
    ) -> Result<Option<BlobPruneCursor>> {
        let mut tx = BlobTransaction {
            tx: self.begin().await?,
            deadline,
        };
        let page = read_blob_page(tx.statement().await?, cursor).await?;
        let orphan = if page.templates.is_empty() && page.balances.is_empty() {
            false
        } else {
            let (template, balance): (bool, bool) = sqlx::query_as(BLOB_ORPHAN_SQL)
                .bind(&page.templates)
                .bind(&page.balances)
                .fetch_one(&mut **tx.statement().await?)
                .await?;
            template || balance
        };
        // Nothing was written and nothing here can wait: the ROLLBACK runs
        // under the budget of the statement before it.
        tx.tx.rollback().await?;
        Ok((!orphan).then(|| page.cursor_after()))
    }

    async fn sweep_blobs(
        &self,
        cursor: &BlobPruneCursor,
        deadline: Instant,
    ) -> Result<(BlobPruneResult, BlobPruneCursor)> {
        if let Some(next) = self.blob_page_without_orphan(cursor, deadline).await? {
            return Ok((BlobPruneResult::default(), next));
        }
        let mut tx = BlobTransaction {
            tx: self.begin().await?,
            deadline,
        };
        self.lock(tx.statement().await?, SETTLEMENT_LOCK).await?;
        let _order = self
            .lock_order(
                tx.statement().await?,
                crate::metrics::OrderLockHolder::Cleanup,
            )
            .await?;
        // A separate statement AFTER acquiring this fence gets a fresh snapshot
        // of any repair that committed while we waited. Blob row locks alone
        // cannot protect an absent prepared reference or refresh a DELETE's
        // earlier NOT EXISTS snapshot. Keep this wait inside the same deadline.
        sqlx::query("SELECT singleton FROM qbit_prism_cluster WHERE singleton FOR UPDATE")
            .fetch_one(&mut **tx.statement().await?)
            .await?;
        // Five statements hold ORDER_LOCK, each after its budget statement:
        // the fence, this page (with the write guard), the two DELETEs and
        // COMMIT. The page is read again here: the pre-scan's keys and its
        // verdict are not used.
        let page = read_blob_page(tx.statement().await?, cursor).await?;
        let removed_templates = sqlx::query(concat!("DELETE FROM ", unreferenced_template!("$1")))
            .bind(&page.templates)
            .execute(&mut **tx.statement().await?)
            .await?
            .rows_affected();
        let removed_balances = sqlx::query(concat!("DELETE FROM ", unreferenced_balance!("$1")))
            .bind(&page.balances)
            .execute(&mut **tx.statement().await?)
            .await?
            .rows_affected();
        let next = page.cursor_after();
        tx.commit().await?;
        Ok((
            BlobPruneResult {
                templates: removed_templates,
                balances: removed_balances,
            },
            next,
        ))
    }
}

/// Apply the remaining deadline whenever a statement obtains the transaction,
/// including advisory locks, the write fence and commit. Keep Ledger::lock so
/// lock-wait observations continue through the shared timing API.
struct BlobTransaction<'a> {
    tx: Transaction<'a, Postgres>,
    deadline: Instant,
}

impl<'a> BlobTransaction<'a> {
    async fn statement(&mut self) -> Result<&mut Transaction<'a, Postgres>> {
        let remaining = self
            .deadline
            .saturating_duration_since(Instant::now())
            .as_millis();
        ensure!(remaining > 0, "blob cleanup deadline elapsed");
        let millis = remaining.min(i32::MAX as u128) as i64;
        // SET LOCAL is reverted with this transaction; preserve a stricter
        // configured statement timeout and the existing lock_timeout unchanged.
        // PostgreSQL LEAST ignores NULL: timeout 0 (disabled) uses our budget.
        sqlx::query("SELECT set_config('statement_timeout', LEAST(NULLIF(EXTRACT(EPOCH FROM current_setting('statement_timeout')::interval)*1000,0),$1::bigint)::bigint::text,true)")
        .bind(millis).execute(&mut *self.tx).await?;
        Ok(&mut self.tx)
    }

    async fn commit(mut self) -> Result<()> {
        self.statement().await?;
        self.tx.commit().await?;
        Ok(())
    }
}

// The stable cutoff permits an expiry-index range scan even with zero expired
// jobs. A bounded array initplan keeps DELETE on selected primary keys instead
// of a hash semi-join scanning every live job. Preserve the outer expiry recheck
// after a concurrent renewal's row-lock wait; selection grants no delete right.
pub(super) const EXPIRED_JOBS: &str = "DELETE FROM qbit_prism_jobs WHERE job_id = ANY(ARRAY(SELECT job_id FROM qbit_prism_jobs WHERE expires_at < statement_timestamp() ORDER BY expires_at LIMIT 4096)) AND expires_at < clock_timestamp()";

/// [`EXPIRED_JOBS`] in dual-writer mode (D-3): the peer's prepared records,
/// copied by peer sync with the peer's own short expiry, stay until 24 hours
/// after it, so this node can still adopt a block found on them after the
/// peer died (S8; `coordinator/adoption.rs`). The templates and balance
/// snapshots they reference stay with them, because the blob pruner keeps
/// every referenced blob. `$1` is this node's `origin_node` and `$2` the
/// peer's. Each node's rows are selected by their own range of the
/// `(origin_node, expires_at)` order, so retained peer rows never starve
/// this node's expired ones of the batch, and with an index on those columns
/// neither side scans the other's rows.
pub(super) const EXPIRED_JOBS_DUAL_WRITER: &str = "DELETE FROM qbit_prism_jobs WHERE job_id = ANY(ARRAY(SELECT job_id FROM (SELECT job_id FROM qbit_prism_jobs WHERE origin_node = $1 AND expires_at < statement_timestamp() ORDER BY expires_at LIMIT 4096) own UNION ALL SELECT job_id FROM (SELECT job_id FROM qbit_prism_jobs WHERE origin_node = $2 AND expires_at < statement_timestamp() - interval '24 hours' ORDER BY expires_at LIMIT 4096) peer)) AND expires_at < clock_timestamp() - CASE WHEN origin_node = $1 THEN interval '0' ELSE interval '24 hours' END";
