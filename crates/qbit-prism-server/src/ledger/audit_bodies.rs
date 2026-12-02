//! `qbit-prism-server audit-bodies` (#913): what the stored canonical audit
//! bodies cost, whether every one still serves, and the conversion of the
//! existing rows between raw bytes and zstd envelopes (`audit_body.rs`).
//!
//! Every command walks `qbit_pool_audit_bundles` by `block_hash`, a page of
//! row headers per statement and one body per statement, on one connection
//! of its own whose statement timeout is lifted: a legacy body is hundreds of
//! megabytes. Nothing here holds a snapshot across more than one page.
//!
//! **Telling the representations apart cheaply.** `pg_column_size` and
//! `octet_length` both come from a value's header without reading it, and a
//! value PostgreSQL stores compressed is smaller than its length. The first
//! bytes of a value stored uncompressed cost one TOAST chunk, so those are
//! read for the magic; the first bytes of a compressed one cost the whole
//! value. An envelope is high-entropy and PostgreSQL keeps it as it is, so a
//! compressed value is a raw body: `status` counts it as one unless `--exact`
//! reads it, `compress` reads it whole anyway and classifies the bytes it
//! read, and `decompress`, which must find every envelope before a rollback,
//! always reads the first bytes of every value.
//!
//! **Converting one row (EP-STATE, EP-ERRORS).** The row is read with its
//! `xmin`; the body is checked against the row's `audit_bundle_sha256` and
//! the new value made and decoded again with the readers' decoder before any
//! write. One short transaction then replaces the value only if the row is
//! still the version that was read (`xmin`) and still advertises the digest,
//! reads the stored value back, checks it again, and commits. A row that
//! changed in between is read again. A crash, a stop or a refused check
//! leaves every row either as it was or converted and verified, never torn,
//! and a rerun skips what is done because it classifies each row by its own
//! bytes: the conversion is its own progress record. A raw row whose bytes
//! do not match its digest stops the run without being touched. Seal and
//! import write only rows whose bytes are NULL and a conversion only rows
//! whose bytes are not, so neither can overwrite the other.
//!
//! One session advisory lock admits one conversion per database at a time.
use super::audit_body::{self, AuditBodyCodec, Representation, ENVELOPE_HEADER_LEN};
use super::*;
use sqlx::{Connection as _, PgConnection};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

/// One `compress` or `decompress` at a time per database.
pub const AUDIT_BODIES_LOCK: i64 = 0x505249534d000009;

/// Row headers per page.
const PAGE_ROWS: i64 = 100;
/// A row that keeps changing under a conversion is left for the next run
/// after this many reads.
const ROW_ATTEMPTS: u32 = 3;
/// The conversion's own write waits this long for a row lock, then reads the
/// row again: it never queues behind a landing.
const WRITE_LOCK_TIMEOUT: &str = "5s";
/// A write and its read-back, as a whole legacy body may take.
const WRITE_STATEMENT_TIMEOUT: &str = "600s";
/// How often a paused conversion reads the backlog again.
const BACKLOG_POLL: Duration = Duration::from_secs(5);
/// How often a paused conversion says so.
const PAUSE_REPORT: Duration = Duration::from_secs(30);

/// Whether a value is stored compressed by PostgreSQL, and the first bytes
/// of every value that is not, or of every value with `$2`.
const PAGE_SQL: &str = "SELECT block_hash,\
     canonical_audit_bytes IS NOT NULL AS stored,\
     pg_column_size(canonical_audit_bytes)::bigint AS stored_bytes,\
     octet_length(canonical_audit_bytes)::bigint AS value_bytes,\
     COALESCE(pg_column_size(canonical_audit_bytes)<octet_length(canonical_audit_bytes),false) AS toast_compressed,\
     CASE WHEN $2 OR pg_column_size(canonical_audit_bytes)>=octet_length(canonical_audit_bytes) \
          THEN substring(canonical_audit_bytes FROM 1 FOR 48) END AS head \
     FROM qbit_pool_audit_bundles WHERE block_hash>$1 ORDER BY block_hash LIMIT $3";

/// One row's header, as [`PAGE_SQL`] reads it.
struct RowHead {
    block_hash: String,
    stored: bool,
    stored_bytes: i64,
    value_bytes: i64,
    toast_compressed: bool,
    head: Option<Vec<u8>>,
}

async fn page(connection: &mut PgConnection, after: &str, exact: bool) -> Result<Vec<RowHead>> {
    let rows = sqlx::query(PAGE_SQL)
        .bind(after)
        .bind(exact)
        .bind(PAGE_ROWS)
        .fetch_all(&mut *connection)
        .await?;
    rows.iter()
        .map(|row| {
            Ok(RowHead {
                block_hash: row.try_get("block_hash")?,
                stored: row.try_get("stored")?,
                stored_bytes: row.try_get::<Option<i64>, _>("stored_bytes")?.unwrap_or(0),
                value_bytes: row.try_get::<Option<i64>, _>("value_bytes")?.unwrap_or(0),
                toast_compressed: row.try_get("toast_compressed")?,
                head: row.try_get("head")?,
            })
        })
        .collect()
}

/// A connection of its own, never returned to the pool, with no statement
/// or lock timeout and no idle-session limit: dropping it ends the session
/// and releases the session lock even on an error or a cancellation.
async fn own_connection(ledger: &Ledger) -> Result<PgConnection> {
    let mut connection = ledger.acquire().await?.detach();
    sqlx::query("SELECT set_config('statement_timeout','0',false),set_config('lock_timeout','0',false),set_config('idle_session_timeout','0',false),set_config('idle_in_transaction_session_timeout','0',false)")
        .execute(&mut connection)
        .await?;
    Ok(connection)
}

#[derive(Default, Serialize)]
struct Tally {
    rows: u64,
    /// Decoded bytes: a raw value's length, an envelope's declared length.
    bytes: u64,
    /// What the values occupy in the table, as `pg_column_size` reports.
    stored_bytes: u64,
}

impl Tally {
    fn add(&mut self, bytes: i64, stored: i64) {
        self.rows += 1;
        self.bytes += u64::try_from(bytes).unwrap_or(0);
        self.stored_bytes += u64::try_from(stored).unwrap_or(0);
    }
}

/// `qbit_pool_audit_bundles`' own sizes, from the catalog.
async fn relation_sizes(connection: &mut PgConnection) -> Result<Value> {
    let row = sqlx::query(
        "SELECT pg_relation_size(c.oid)::bigint AS heap,\
         COALESCE(pg_relation_size(NULLIF(c.reltoastrelid,0)),0)::bigint AS toast,\
         COALESCE((SELECT sum(pg_relation_size(i.indexrelid)) FROM pg_index i \
             WHERE i.indrelid=NULLIF(c.reltoastrelid,0)),0)::bigint AS toast_index,\
         pg_indexes_size(c.oid)::bigint AS indexes,\
         pg_total_relation_size(c.oid)::bigint AS total \
         FROM pg_class c WHERE c.oid='qbit_pool_audit_bundles'::regclass",
    )
    .fetch_one(&mut *connection)
    .await?;
    Ok(json!({
        "heap_bytes": row.try_get::<i64, _>("heap")?,
        "toast_bytes": row.try_get::<i64, _>("toast")?,
        "toast_index_bytes": row.try_get::<i64, _>("toast_index")?,
        "index_bytes": row.try_get::<i64, _>("indexes")?,
        "total_bytes": row.try_get::<i64, _>("total")?,
    }))
}

/// `audit-bodies status`: every stored body counted by representation, with
/// its decoded and stored bytes, and the table's sizes. Reads one TOAST chunk
/// per value PostgreSQL stores uncompressed, and with `exact` the whole of
/// every value it stores compressed too.
pub async fn status(ledger: &Ledger, exact: bool) -> Result<Value> {
    let mut connection = own_connection(ledger).await?;
    let mut absent = 0u64;
    let mut raw = Tally::default();
    let mut raw_toast_compressed = 0u64;
    let mut envelope = Tally::default();
    let mut codecs: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut unreadable = Vec::new();
    let mut unreadable_rows = 0u64;
    let mut cursor = String::new();
    loop {
        let rows = page(&mut connection, &cursor, exact).await?;
        let Some(last) = rows.last() else { break };
        cursor = last.block_hash.clone();
        for row in rows {
            if !row.stored {
                absent += 1;
                continue;
            }
            match row.head.as_deref() {
                Some(head) if Representation::of(head) == Representation::Envelope => {
                    match audit_body::parse_header(head) {
                        Ok(header) => {
                            envelope.add(i64::try_from(header.decoded_len)?, row.stored_bytes);
                            *codecs.entry(header.codec.name()).or_default() += 1;
                        }
                        Err(error) => {
                            unreadable_rows += 1;
                            if unreadable.len() < 20 {
                                unreadable.push(json!({
                                    "block_hash": row.block_hash,
                                    "error": format!("{error:#}"),
                                }));
                            }
                        }
                    }
                }
                _ => {
                    raw.add(row.value_bytes, row.stored_bytes);
                    if row.toast_compressed {
                        raw_toast_compressed += 1;
                    }
                }
            }
        }
    }
    let relation = relation_sizes(&mut connection).await?;
    let observed_at: String = sqlx::query_scalar("SELECT clock_timestamp()::text")
        .fetch_one(&mut connection)
        .await?;
    let _ = connection.close().await;
    let ratio = |tally: &Tally| {
        (tally.stored_bytes > 0).then(|| tally.bytes as f64 / tally.stored_bytes as f64)
    };
    Ok(json!({
        "schema": "qbit.prism.audit-bodies-status.v1",
        "observed_at": observed_at,
        "classified_by": if exact {
            "the first bytes of every stored value"
        } else {
            "the first bytes of every value PostgreSQL stores uncompressed; a value it stores compressed is counted as raw without being read (an envelope does not compress further), and --exact reads those too"
        },
        "rows": absent + raw.rows + envelope.rows + unreadable_rows,
        "absent": {"rows": absent},
        "raw": {
            "rows": raw.rows,
            "bytes": raw.bytes,
            "stored_bytes": raw.stored_bytes,
            "ratio": ratio(&raw),
            "toast_compressed_rows": raw_toast_compressed,
        },
        "envelope": {
            "rows": envelope.rows,
            "bytes": envelope.bytes,
            "stored_bytes": envelope.stored_bytes,
            "ratio": ratio(&envelope),
            "by_codec": codecs,
        },
        "unreadable_envelopes": {"rows": unreadable_rows, "examples": unreadable},
        "relation": relation,
    }))
}

/// One stored body: its digest, its bytes, and the row version they were
/// read at.
struct StoredRow {
    version: String,
    digest: String,
    bytes: Option<Vec<u8>>,
}

async fn read_row(connection: &mut PgConnection, block_hash: &str) -> Result<Option<StoredRow>> {
    let row = sqlx::query(
        "SELECT xmin::text AS version,audit_bundle_sha256,canonical_audit_bytes \
         FROM qbit_pool_audit_bundles WHERE block_hash=$1",
    )
    .bind(block_hash)
    .fetch_optional(&mut *connection)
    .await?;
    row.map(|row| {
        Ok(StoredRow {
            version: row.try_get("version")?,
            digest: row.try_get("audit_bundle_sha256")?,
            bytes: row.try_get("canonical_audit_bytes")?,
        })
    })
    .transpose()
}

/// The checks the public reader makes of canonical bytes, without building
/// the document: a JSON object, well formed.
fn check_canonical_json(canonical: &[u8]) -> Result<()> {
    ensure!(
        canonical.first() == Some(&b'{'),
        "canonical audit bytes do not begin a JSON object"
    );
    serde_json::from_slice::<serde::de::IgnoredAny>(canonical)
        .context("canonical audit bytes are not well-formed JSON")?;
    Ok(())
}

/// `audit-bodies verify`: decode every stored body, or every envelope with
/// `envelopes_only`, as the readers do, and check it against its row's
/// digest and as JSON. Changes nothing; `report` is called with each
/// failure as it is found.
pub async fn verify(
    ledger: &Ledger,
    envelopes_only: bool,
    mut audit_bodies_progress: impl FnMut(&Value),
) -> Result<Value> {
    let mut connection = own_connection(ledger).await?;
    let mut checked: BTreeMap<&'static str, Tally> = BTreeMap::new();
    let mut failures = Vec::new();
    let mut failed = 0u64;
    let mut cursor = String::new();
    loop {
        let rows = page(&mut connection, &cursor, false).await?;
        let Some(last) = rows.last() else { break };
        cursor = last.block_hash.clone();
        for head in rows {
            if !head.stored {
                continue;
            }
            let envelope = head
                .head
                .as_deref()
                .is_some_and(|head| Representation::of(head) == Representation::Envelope);
            if envelopes_only && !envelope {
                continue;
            }
            let Some(row) = read_row(&mut connection, &head.block_hash).await? else {
                continue;
            };
            let Some(bytes) = row.bytes else { continue };
            let representation = Representation::of(&bytes);
            let digest = row.digest;
            let outcome = tokio::task::spawn_blocking(move || -> Result<usize> {
                let canonical = audit_body::canonical_from_stored(bytes, &digest)?;
                check_canonical_json(&canonical)?;
                Ok(canonical.len())
            })
            .await?;
            match outcome {
                Ok(len) => checked
                    .entry(representation.name())
                    .or_default()
                    .add(i64::try_from(len)?, head.stored_bytes),
                Err(error) => {
                    failed += 1;
                    let failure = json!({
                        "block_hash": head.block_hash,
                        "representation": representation.name(),
                        "error": format!("{error:#}"),
                    });
                    audit_bodies_progress(&failure);
                    if failures.len() < 100 {
                        failures.push(failure);
                    }
                }
            }
        }
    }
    let _ = connection.close().await;
    Ok(json!({
        "schema": "qbit.prism.audit-bodies-verify.v1",
        "envelopes_only": envelopes_only,
        "verified": checked,
        "failed": failed,
        "failures": failures,
    }))
}

/// What a conversion reads of the standbys, the replication slots and the
/// WAL archive before each row.
#[derive(Clone, Debug, PartialEq)]
pub enum WalBacklog {
    /// The most WAL any of them has still to take, in bytes.
    Known(u64),
    /// Not readable: a standby whose position this role may not see, or an
    /// archive status this role may not list. Never read as zero.
    Unknown(String),
}

/// WAL written on this primary that a connected standby has not replayed,
/// that a replication slot still retains, or that is waiting to be archived,
/// whichever is most.
pub async fn wal_backlog(connection: &mut PgConnection) -> WalBacklog {
    let read = sqlx::query_as::<_, (i64, i64, i64, i64)>(
        "SELECT (SELECT count(*) FROM pg_stat_replication WHERE replay_lsn IS NULL)::bigint,\
         COALESCE((SELECT max(pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn)) FROM pg_stat_replication),0)::bigint,\
         COALESCE((SELECT max(pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)) FROM pg_replication_slots WHERE restart_lsn IS NOT NULL),0)::bigint,\
         ((SELECT count(*) FROM pg_ls_archive_statusdir() WHERE name LIKE '%.ready')\
             *pg_size_bytes(current_setting('wal_segment_size')))::bigint",
    )
    .fetch_one(&mut *connection)
    .await;
    match read {
        Err(error) => WalBacklog::Unknown(format!(
            "the replication and archive backlog could not be read ({error}); the role needs pg_monitor"
        )),
        Ok((unreadable, _, _, _)) if unreadable > 0 => WalBacklog::Unknown(format!(
            "{unreadable} standby position(s) are not visible to this role; it needs pg_monitor or pg_read_all_stats"
        )),
        Ok((_, replay, slots, archive)) => {
            WalBacklog::Known(u64::try_from(replay.max(slots).max(archive)).unwrap_or(0))
        }
    }
}

/// How a conversion runs.
#[derive(Clone, Debug)]
pub struct ConvertOptions {
    /// `Zstd` rewrites raw rows as envelopes (`compress`); `Raw` rewrites
    /// envelopes as raw bytes (`decompress`).
    pub to: AuditBodyCodec,
    /// Stop after this many rows.
    pub max_rows: Option<u64>,
    /// Stop once the rows rewritten held this many stored bytes before.
    pub max_stored_bytes: Option<u64>,
    /// The share of the time rows may take: after a row that took t, rest
    /// t * (1 - duty_cycle) / duty_cycle. From 0.01 to 1.
    pub duty_cycle: f64,
    /// Pause before a row while the WAL backlog ([`wal_backlog`]) is above
    /// this many bytes or cannot be read; 0 never reads it.
    pub max_wal_backlog_bytes: u64,
    /// Reads `true` to stop before the next row.
    pub stop: Option<tokio::sync::watch::Receiver<bool>>,
}

impl ConvertOptions {
    pub const DEFAULT_DUTY_CYCLE: f64 = 0.5;
    pub const DEFAULT_MAX_WAL_BACKLOG_BYTES: u64 = 1 << 30;

    pub fn check_duty_cycle(duty_cycle: f64) -> Result<f64> {
        ensure!(
            duty_cycle.is_finite() && (0.01..=1.0).contains(&duty_cycle),
            "--duty-cycle must be from 0.01 to 1, not {duty_cycle}"
        );
        Ok(duty_cycle)
    }
}

fn stopped(stop: &Option<tokio::sync::watch::Receiver<bool>>) -> bool {
    stop.as_ref().is_some_and(|stop| *stop.borrow())
}

/// Sleep, or return `false` at once when `stop` fires.
async fn rest(stop: &mut Option<tokio::sync::watch::Receiver<bool>>, duration: Duration) -> bool {
    if duration.is_zero() {
        return !stopped(stop);
    }
    match stop {
        Some(stop) => {
            let stopping = async {
                while !*stop.borrow() {
                    if stop.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            };
            tokio::select! {
                () = tokio::time::sleep(duration) => true,
                () = stopping => false,
            }
        }
        None => {
            tokio::time::sleep(duration).await;
            true
        }
    }
}

/// What happened to one row.
enum Converted {
    /// Rewritten and verified: the stored bytes before and after.
    Done {
        decoded: u64,
        before: u64,
        after: u64,
    },
    /// Already in the target representation, or no longer stored.
    Skipped,
    /// Changed under the conversion on every attempt; the next run takes it.
    Busy,
}

/// The value one row should hold, from the bytes it holds now: `None` when it
/// already holds the target representation. Refuses bytes that do not match
/// the row's digest.
fn target_value(
    bytes: Vec<u8>,
    digest: &str,
    to: AuditBodyCodec,
) -> Result<Option<(Vec<u8>, u64)>> {
    let representation = Representation::of(&bytes);
    let already = match to {
        AuditBodyCodec::Zstd => representation == Representation::Envelope,
        AuditBodyCodec::Raw => representation == Representation::Raw,
    };
    if already {
        return Ok(None);
    }
    let canonical = audit_body::canonical_from_stored(bytes, digest)?;
    let decoded = u64::try_from(canonical.len())?;
    Ok(Some((to.store(canonical)?, decoded)))
}

/// Read, rewrite and verify one row, in one short transaction.
async fn convert_row(
    connection: &mut PgConnection,
    block_hash: &str,
    to: AuditBodyCodec,
) -> Result<Converted> {
    for _ in 0..ROW_ATTEMPTS {
        let Some(row) = read_row(connection, block_hash).await? else {
            return Ok(Converted::Skipped);
        };
        let Some(bytes) = row.bytes else {
            return Ok(Converted::Skipped);
        };
        let before = u64::try_from(bytes.len())?;
        let digest = row.digest.clone();
        let prepared = tokio::task::spawn_blocking(move || target_value(bytes, &digest, to))
            .await?
            .with_context(|| {
                format!(
                    "block {block_hash}'s stored canonical audit failed its check against its digest {}; it was not converted, and the run stops here",
                    row.digest
                )
            })?;
        let Some((value, decoded)) = prepared else {
            return Ok(Converted::Skipped);
        };
        let after = u64::try_from(value.len())?;
        let mut tx = connection.begin().await?;
        sqlx::query(
            "SELECT set_config('lock_timeout',$1,true),set_config('statement_timeout',$2,true)",
        )
        .bind(WRITE_LOCK_TIMEOUT)
        .bind(WRITE_STATEMENT_TIMEOUT)
        .execute(&mut *tx)
        .await?;
        let updated = sqlx::query(
            "UPDATE qbit_pool_audit_bundles SET canonical_audit_bytes=$4 \
             WHERE block_hash=$1 AND xmin=$2::text::xid AND audit_bundle_sha256=$3",
        )
        .bind(block_hash)
        .bind(&row.version)
        .bind(&row.digest)
        .bind(value)
        .execute(&mut *tx)
        .await;
        let updated = match updated {
            Ok(done) => done.rows_affected(),
            // Another session holds the row: leave it to them and read it
            // again.
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03") => 0,
            Err(error) => return Err(error.into()),
        };
        if updated == 0 {
            tx.rollback().await?;
            continue;
        }
        // Read back what the database now holds, in the same transaction,
        // and check it as the readers will before it becomes visible.
        match to {
            AuditBodyCodec::Zstd => {
                let stored: Vec<u8> = sqlx::query_scalar(
                    "SELECT canonical_audit_bytes FROM qbit_pool_audit_bundles WHERE block_hash=$1",
                )
                .bind(block_hash)
                .fetch_one(&mut *tx)
                .await?;
                let digest = row.digest.clone();
                tokio::task::spawn_blocking(move || {
                    audit_body::canonical_from_stored(stored, &digest).map(drop)
                })
                .await?
                .with_context(|| {
                    format!("block {block_hash}'s envelope did not read back; rolled back")
                })?;
            }
            AuditBodyCodec::Raw => {
                let (digest, length): (String, i64) = sqlx::query_as(
                    "SELECT encode(sha256(canonical_audit_bytes),'hex'),octet_length(canonical_audit_bytes)::bigint \
                     FROM qbit_pool_audit_bundles WHERE block_hash=$1",
                )
                .bind(block_hash)
                .fetch_one(&mut *tx)
                .await?;
                ensure!(
                    digest == row.digest && u64::try_from(length)? == decoded,
                    "block {block_hash}'s raw bytes did not read back; rolled back"
                );
            }
        }
        tx.commit().await?;
        return Ok(Converted::Done {
            decoded,
            before,
            after,
        });
    }
    Ok(Converted::Busy)
}

/// Whether a row header is a candidate for `to`, from its first bytes where
/// they were read. A raw candidate whose first bytes were not read (a value
/// PostgreSQL compressed) is read whole by [`convert_row`], which decides.
fn candidate(head: &RowHead, to: AuditBodyCodec) -> bool {
    if !head.stored {
        return false;
    }
    let envelope = head
        .head
        .as_deref()
        .is_some_and(|head| Representation::of(head) == Representation::Envelope);
    match to {
        AuditBodyCodec::Zstd => !envelope,
        AuditBodyCodec::Raw => envelope,
    }
}

/// `audit-bodies compress` (`to` zstd) and `audit-bodies decompress` (`to`
/// raw): rewrite every row not yet in the target representation, one row per
/// transaction, as the module documentation describes. `report` is called
/// with each row done and each pause. The run's own refusals (a raw row whose
/// bytes do not match its digest, a value that does not read back) stop it
/// with an error; every row before it stays converted.
pub async fn convert(
    ledger: &Ledger,
    options: &ConvertOptions,
    mut audit_bodies_progress: impl FnMut(&Value),
) -> Result<Value> {
    ConvertOptions::check_duty_cycle(options.duty_cycle)?;
    let to = options.to;
    let mut stop = options.stop.clone();
    let mut connection = own_connection(ledger).await?;
    let standby: bool = sqlx::query_scalar("SELECT pg_is_in_recovery()")
        .fetch_one(&mut connection)
        .await?;
    ensure!(
        !standby,
        "this database is a standby; run audit-bodies against the primary"
    );
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(AUDIT_BODIES_LOCK)
        .fetch_one(&mut connection)
        .await?;
    ensure!(
        locked,
        "another audit-bodies compress or decompress is running against this database"
    );
    let started = Instant::now();
    let mut converted = 0u64;
    let mut decoded_bytes = 0u64;
    let mut stored_before = 0u64;
    let mut stored_after = 0u64;
    let mut skipped = 0u64;
    let mut busy = Vec::new();
    let mut paused = Duration::ZERO;
    let mut cursor = String::new();
    let mut outcome = "complete";
    // `decompress` must find every envelope, so it reads the first bytes of
    // compressed values too (see the module documentation).
    let exact = to == AuditBodyCodec::Raw;
    'rows: loop {
        let rows = page(&mut connection, &cursor, exact).await?;
        let Some(last) = rows.last() else { break };
        cursor = last.block_hash.clone();
        for head in rows.iter().filter(|head| candidate(head, to)) {
            if options.max_rows.is_some_and(|max| converted >= max)
                || options
                    .max_stored_bytes
                    .is_some_and(|max| stored_before >= max)
            {
                outcome = "limit";
                break 'rows;
            }
            if options.max_wal_backlog_bytes > 0 {
                let mut last_report: Option<Instant> = None;
                let mut last_state: Option<WalBacklog> = None;
                loop {
                    if stopped(&stop) {
                        outcome = "stopped";
                        break 'rows;
                    }
                    let backlog = wal_backlog(&mut connection).await;
                    if matches!(backlog, WalBacklog::Known(bytes) if bytes <= options.max_wal_backlog_bytes)
                    {
                        break;
                    }
                    let changed = last_state.as_ref() != Some(&backlog);
                    if changed || last_report.is_none_or(|at| at.elapsed() >= PAUSE_REPORT) {
                        audit_bodies_progress(&match &backlog {
                            WalBacklog::Known(bytes) => json!({
                                "paused": "wal_backlog",
                                "backlog_bytes": bytes,
                                "max_wal_backlog_bytes": options.max_wal_backlog_bytes,
                            }),
                            WalBacklog::Unknown(reason) => json!({
                                "paused": "wal_backlog_unknown",
                                "reason": reason,
                            }),
                        });
                        last_report = Some(Instant::now());
                    }
                    last_state = Some(backlog);
                    let waited = Instant::now();
                    let resting = rest(&mut stop, BACKLOG_POLL).await;
                    paused += waited.elapsed();
                    if !resting {
                        outcome = "stopped";
                        break 'rows;
                    }
                }
            }
            if stopped(&stop) {
                outcome = "stopped";
                break 'rows;
            }
            let row_started = Instant::now();
            match convert_row(&mut connection, &head.block_hash, to).await? {
                Converted::Done {
                    decoded,
                    before,
                    after,
                } => {
                    converted += 1;
                    decoded_bytes += decoded;
                    stored_before += u64::try_from(head.stored_bytes).unwrap_or(before);
                    stored_after += after;
                    audit_bodies_progress(&json!({
                        "block_hash": head.block_hash,
                        "to": to.name(),
                        "decoded_bytes": decoded,
                        "stored_bytes_before": head.stored_bytes,
                        "value_bytes_after": after,
                        "elapsed_ms": u64::try_from(row_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    }));
                }
                Converted::Skipped => skipped += 1,
                Converted::Busy => {
                    if busy.len() < 100 {
                        busy.push(head.block_hash.clone());
                    }
                }
            }
            let took = row_started.elapsed();
            let rest_for = took.mul_f64((1.0 - options.duty_cycle) / options.duty_cycle);
            if !rest(&mut stop, rest_for).await {
                outcome = "stopped";
                break 'rows;
            }
        }
    }
    let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(AUDIT_BODIES_LOCK)
        .execute(&mut connection)
        .await;
    let _ = connection.close().await;
    Ok(json!({
        "schema": "qbit.prism.audit-bodies-convert.v1",
        "to": to.name(),
        "outcome": outcome,
        "converted": converted,
        "decoded_bytes": decoded_bytes,
        "stored_bytes_before": stored_before,
        "value_bytes_after": stored_after,
        "skipped": skipped,
        "busy": busy,
        "paused_seconds": paused.as_secs_f64(),
        "elapsed_seconds": started.elapsed().as_secs_f64(),
    }))
}

/// gzip at level 9, the representation the legacy sidecars use, measured
/// beside the envelope.
fn gzip(canonical: &[u8]) -> Result<Vec<u8>> {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(
        Vec::with_capacity(canonical.len() / 4),
        flate2::Compression::best(),
    );
    encoder.write_all(canonical)?;
    Ok(encoder.finish()?)
}

fn gunzip(compressed: &[u8], len: usize) -> Result<Vec<u8>> {
    use std::io::Read as _;
    let mut decoded = Vec::with_capacity(len);
    flate2::read::GzDecoder::new(compressed)
        .take(len as u64 + 1)
        .read_to_end(&mut decoded)?;
    ensure!(decoded.len() == len, "gzip round trip changed the length");
    Ok(decoded)
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

/// The process's peak resident memory, where Linux reports it.
fn peak_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let kilobytes: u64 = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    Some(kilobytes * 1024)
}

/// One sampled body, measured.
fn measure(canonical: &[u8], digest: &str) -> Result<Value> {
    let len = canonical.len();
    let started = Instant::now();
    let envelope = audit_body::encode(canonical)?;
    let zstd_encode = started.elapsed();
    let started = Instant::now();
    let decoded = audit_body::canonical_from_stored(envelope.clone(), digest)?;
    let zstd_read = started.elapsed();
    ensure!(decoded == canonical, "the envelope did not round-trip");
    drop(decoded);
    let started = Instant::now();
    let gzipped = gzip(canonical)?;
    let gzip_encode = started.elapsed();
    let started = Instant::now();
    let decoded = gunzip(&gzipped, len)?;
    ensure!(
        hex::encode(Sha256::digest(&decoded)) == digest,
        "the gzip stream did not round-trip"
    );
    let gzip_read = started.elapsed();
    drop(decoded);
    let started = Instant::now();
    ensure!(hex::encode(Sha256::digest(canonical)) == digest);
    let raw_read = started.elapsed();
    Ok(json!({
        "decoded_bytes": len,
        "zstd_envelope": {
            "bytes": envelope.len(),
            "ratio": len as f64 / envelope.len() as f64,
            "encode_ms": millis(zstd_encode),
            "decode_and_digest_ms": millis(zstd_read),
        },
        "gzip_9": {
            "bytes": gzipped.len(),
            "ratio": len as f64 / gzipped.len() as f64,
            "encode_ms": millis(gzip_encode),
            "decode_and_digest_ms": millis(gzip_read),
        },
        "raw_digest_ms": millis(raw_read),
    }))
}

/// `audit-bodies benchmark`: measure the zstd envelope and gzip -9 against
/// what the table holds now, on `sample` stored bodies spread over the size
/// range (the smallest, the median and the largest among them), and project
/// the envelope's ratio onto every stored body. Changes nothing; one body in
/// memory at a time, about three times its size at the peak.
pub async fn benchmark(ledger: &Ledger, sample: usize) -> Result<Value> {
    ensure!(
        (1..=256).contains(&sample),
        "--sample must be from 1 to 256, not {sample}"
    );
    let mut connection = own_connection(ledger).await?;
    let sizes: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT block_hash,octet_length(canonical_audit_bytes)::bigint,pg_column_size(canonical_audit_bytes)::bigint \
         FROM qbit_pool_audit_bundles WHERE canonical_audit_bytes IS NOT NULL \
         ORDER BY octet_length(canonical_audit_bytes),block_hash",
    )
    .fetch_all(&mut connection)
    .await?;
    ensure!(!sizes.is_empty(), "no audit row stores canonical bytes");
    let mut picks: BTreeSet<usize> = (0..sample)
        .map(|k| {
            if sample == 1 {
                sizes.len() - 1
            } else {
                k * (sizes.len() - 1) / (sample - 1)
            }
        })
        .collect();
    picks.insert(sizes.len() / 2);
    picks.insert(sizes.len() - 1);
    let mut measured = Vec::new();
    let (mut sum_decoded, mut sum_stored, mut sum_zstd, mut sum_gzip) = (0u64, 0u64, 0u64, 0u64);
    for index in picks {
        let (block_hash, _, stored_bytes) = &sizes[index];
        let started = Instant::now();
        let Some(row) = read_row(&mut connection, block_hash).await? else {
            continue;
        };
        let fetch = started.elapsed();
        let Some(bytes) = row.bytes else { continue };
        let representation = Representation::of(&bytes);
        let digest = row.digest;
        let stored_bytes = *stored_bytes;
        let mut entry = tokio::task::spawn_blocking(move || -> Result<Value> {
            let started = Instant::now();
            let canonical = audit_body::canonical_from_stored(bytes, &digest)?;
            let current_read = started.elapsed();
            let mut entry = measure(&canonical, &digest)?;
            entry["current_decode_and_digest_ms"] = json!(millis(current_read));
            Ok(entry)
        })
        .await?
        .with_context(|| format!("measuring block {block_hash}"))?;
        entry["block_hash"] = json!(block_hash);
        entry["size_rank"] = json!(index + 1);
        entry["representation"] = json!(representation.name());
        entry["stored_bytes"] = json!(stored_bytes);
        entry["fetch_ms"] = json!(millis(fetch));
        sum_decoded += entry["decoded_bytes"].as_u64().unwrap_or(0);
        sum_stored += u64::try_from(stored_bytes).unwrap_or(0);
        sum_zstd += entry["zstd_envelope"]["bytes"].as_u64().unwrap_or(0);
        sum_gzip += entry["gzip_9"]["bytes"].as_u64().unwrap_or(0);
        measured.push(entry);
    }
    let corpus: (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*)::bigint,COALESCE(sum(octet_length(canonical_audit_bytes)),0)::bigint,\
         COALESCE(sum(pg_column_size(canonical_audit_bytes)),0)::bigint \
         FROM qbit_pool_audit_bundles WHERE canonical_audit_bytes IS NOT NULL",
    )
    .fetch_one(&mut connection)
    .await?;
    let relation = relation_sizes(&mut connection).await?;
    let _ = connection.close().await;
    let share = |part: u64| (sum_decoded > 0).then(|| part as f64 / sum_decoded as f64);
    Ok(json!({
        "schema": "qbit.prism.audit-bodies-benchmark.v1",
        "zstd_level": audit_body::ZSTD_LEVEL,
        "envelope_header_bytes": ENVELOPE_HEADER_LEN,
        "sample": measured,
        "sample_totals": {
            "rows": measured.len(),
            "decoded_bytes": sum_decoded,
            "stored_bytes": sum_stored,
            "zstd_envelope_bytes": sum_zstd,
            "gzip_9_bytes": sum_gzip,
            "zstd_per_decoded_byte": share(sum_zstd),
            "gzip_per_decoded_byte": share(sum_gzip),
            "stored_per_decoded_byte": share(sum_stored),
        },
        "corpus": {
            "rows": corpus.0,
            "value_bytes": corpus.1,
            "stored_bytes": corpus.2,
            "projection": "value_bytes times the sample's bytes per decoded byte; value_bytes is an envelope's own length where a row already holds one, so convert first or read the projection for raw rows only",
            "projected_zstd_envelope_bytes": share(sum_zstd).map(|share| (corpus.1 as f64 * share).round()),
            "projected_gzip_9_bytes": share(sum_gzip).map(|share| (corpus.1 as f64 * share).round()),
        },
        "relation": relation,
        "peak_rss_bytes": peak_rss_bytes(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duty_cycle_is_bounded() {
        assert!(ConvertOptions::check_duty_cycle(0.5).is_ok());
        assert!(ConvertOptions::check_duty_cycle(1.0).is_ok());
        assert!(ConvertOptions::check_duty_cycle(0.01).is_ok());
        for refused in [0.0, 0.009, 1.01, f64::NAN, f64::INFINITY, -0.5] {
            assert!(
                ConvertOptions::check_duty_cycle(refused).is_err(),
                "{refused}"
            );
        }
    }

    #[test]
    fn a_rows_target_value_is_decided_by_its_own_bytes() {
        let canonical = br#"{"schema":"qbit.prism.audit-bundle.v1","shares":[]}"#.to_vec();
        let digest = hex::encode(Sha256::digest(&canonical));
        let envelope = audit_body::encode_verified(&canonical).unwrap();
        // Already there: nothing to write.
        assert!(
            target_value(envelope.clone(), &digest, AuditBodyCodec::Zstd)
                .unwrap()
                .is_none()
        );
        assert!(
            target_value(canonical.clone(), &digest, AuditBodyCodec::Raw)
                .unwrap()
                .is_none()
        );
        let (value, decoded) = target_value(canonical.clone(), &digest, AuditBodyCodec::Zstd)
            .unwrap()
            .unwrap();
        assert_eq!(decoded, canonical.len() as u64);
        assert_eq!(
            audit_body::canonical_from_stored(value, &digest).unwrap(),
            canonical
        );
        let (value, _) = target_value(envelope, &digest, AuditBodyCodec::Raw)
            .unwrap()
            .unwrap();
        assert_eq!(value, canonical);
        // A raw body that does not match its digest is refused, never
        // converted.
        let mut corrupt = canonical.clone();
        corrupt[3] ^= 1;
        assert!(target_value(corrupt, &digest, AuditBodyCodec::Zstd).is_err());
    }

    #[test]
    fn canonical_json_is_checked_without_building_it() {
        assert!(check_canonical_json(br#"{"a":[1,2,{"b":null}]}"#).is_ok());
        for refused in [&b""[..], b" {}", b"[]", b"{", b"{}x"] {
            assert!(check_canonical_json(refused).is_err(), "{refused:?}");
        }
    }

    #[test]
    fn a_header_decides_a_candidate() {
        let head = |stored: bool, head: Option<&[u8]>| RowHead {
            block_hash: String::new(),
            stored,
            stored_bytes: 0,
            value_bytes: 0,
            toast_compressed: head.is_none(),
            head: head.map(<[u8]>::to_vec),
        };
        let envelope = head(true, Some(b"\0QAB\x01\x01"));
        let raw = head(true, Some(b"{\"schema\""));
        let unread = head(true, None);
        let absent = head(false, None);
        assert!(candidate(&raw, AuditBodyCodec::Zstd));
        assert!(candidate(&unread, AuditBodyCodec::Zstd));
        assert!(!candidate(&envelope, AuditBodyCodec::Zstd));
        assert!(!candidate(&absent, AuditBodyCodec::Zstd));
        assert!(candidate(&envelope, AuditBodyCodec::Raw));
        assert!(!candidate(&raw, AuditBodyCodec::Raw));
        assert!(!candidate(&absent, AuditBodyCodec::Raw));
    }
}
