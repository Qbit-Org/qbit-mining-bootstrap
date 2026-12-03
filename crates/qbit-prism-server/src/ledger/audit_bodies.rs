//! `qbit-prism-server audit-bodies` (#913): what the stored canonical audit
//! bodies cost, whether every one still serves, and the conversion of the
//! existing rows between raw bytes and zstd envelopes (`audit_body.rs`).
//!
//! Every command walks `qbit_pool_audit_bundles` by `block_hash`, a page of
//! row headers per statement and one body per statement, on one connection
//! of its own whose statement timeout is lifted: a legacy body is hundreds of
//! megabytes. Nothing here holds a snapshot across more than one page.
//!
//! **Classifying a value.** A value is raw or an envelope by its own first
//! bytes, and by nothing else: PostgreSQL may compress either (an envelope of
//! a repetitive body compresses well). Reading the first bytes of a value
//! PostgreSQL stores uncompressed costs one TOAST chunk; of a compressed one,
//! the whole stored value. A page therefore reads the first bytes of every
//! value stored uncompressed or in at most [`CHEAP_HEAD_BYTES`], and of every
//! value with `exact`; any other value is *unclassified*, never counted as
//! either. `status` reports unclassified rows as such, `verify` reads them
//! whole, `compress` reads them whole and classifies the bytes it read, and
//! `decompress`, which must find every envelope before a rollback, reads the
//! first bytes of every value.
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
//! do not match its digest stops `compress` without being touched, unless
//! `--skip-damaged` lists it and goes on; a damaged envelope is listed and
//! skipped by `decompress`. Either then converts every other row and fails.
//! An error that is not a failed check of the value (no memory for a decode,
//! a failed encoder) stops either direction at that row. Seal and import
//! write only rows whose bytes are NULL and a conversion only rows whose
//! bytes are not, so neither can overwrite the other. `decompress` then looks again, from the rows' headers alone, for
//! rows written since it began that it did not handle, and converts the
//! envelopes among them. What it cannot see is an envelope committed after
//! its last look, by a transaction that was still open while it ran: its
//! `complete` means "no envelope visible to this run", and
//! `audit-bodies status --exact` afterwards, with the codec removed from
//! every environment first, is the proof that none is left.
//!
//! One session advisory lock admits one conversion per database at a time.
use super::audit_body::{self, AuditBodyCodec, Representation, ENVELOPE_HEADER_LEN};
use super::*;
use sqlx::{Connection as _, PgConnection};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::{Duration, Instant};

/// The `schema` of `verify`'s summary, which the command reads to decide
/// whether it failed.
pub const VERIFY_SCHEMA: &str = "qbit.prism.audit-bodies-verify.v2";
/// The `schema` of a conversion's summary, read the same way.
pub const CONVERT_SCHEMA: &str = "qbit.prism.audit-bodies-convert.v2";

/// One `compress` or `decompress` at a time per database.
pub const AUDIT_BODIES_LOCK: i64 = 0x505249534d000009;

/// Row headers per page.
const PAGE_ROWS: i64 = 100;
/// The largest stored value whose first bytes a page reads although
/// PostgreSQL compressed it: fetching it whole costs at most this much.
pub const CHEAP_HEAD_BYTES: i64 = 1 << 20;
/// A row that keeps changing under a conversion is left for the next run
/// after this many reads.
const ROW_ATTEMPTS: u32 = 3;
/// How many times `decompress` looks again for rows written behind its
/// cursor during the run.
const SWEEPS: u32 = 3;
/// The conversion's own write waits this long for a row lock, then reads the
/// row again: it never queues behind a landing.
const WRITE_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
/// A write and its read-back, as a whole legacy body may take.
const WRITE_STATEMENT_TIMEOUT: Duration = Duration::from_secs(600);
/// The write transaction's `idle_in_transaction_session_timeout`: how long
/// the server waits on this client between the transaction's statements.
/// That covers receiving the UPDATE with its new value (a whole body for
/// `decompress`), before any row lock is held, and then, while the UPDATE's
/// row lock is held until `COMMIT`, the client's decode and check of the
/// read-back (seconds for the largest body). A client that hangs or loses
/// its network there has its session ended within this long, and with it
/// the row lock and the advisory lock.
const WRITE_IDLE_TIMEOUT: Duration = Duration::from_secs(600);
/// How long a conversion waits for each database reply before it gives its
/// connection up (#913). The ledger's connections have no TCP keepalive or
/// user timeout (#886 is the general fix), so a primary powered off or
/// partitioned away mid-statement sends no reset, and a wait without a
/// bound would never return. Each bound is one that a statement of its kind
/// reaches only when no reply is coming, or when it waits behind another
/// session's lock on the table (a `VACUUM FULL`, say), which ends the run
/// the same way; past it the run ends with [`NoReply`] and its
/// summary, as on any other lost connection, and the connection is dropped
/// without being used again: a row whose write was abandoned was never
/// committed and is as it was, unless the reply lost was its `COMMIT`'s,
/// when a rerun classifies the row by its bytes. `Default` is the
/// production bounds; tests shorten them to see one pass.
#[derive(Clone, Copy, Debug)]
pub struct ReplyBounds {
    /// A statement that reads no whole value but one of at most 1 MiB, only
    /// first bytes, or a few rows of catalog: opening the run's session, the standby
    /// check, the advisory lock and its release, the oldest-transaction
    /// read, the WAL backlog read, a look's page of headers and its
    /// first-bytes read, `compress`'s page of headers (first bytes only of
    /// values stored uncompressed or in at most 1 MiB), and the write
    /// transaction's `BEGIN`, settings and `ROLLBACK`. Seconds at most: 120 s.
    pub small: Duration,
    /// `decompress`'s page of headers, which reads the first bytes of every
    /// value and so fetches whole each one PostgreSQL compressed: up to 100
    /// values of up to 1 GiB. 3600 s, 36 s a value (1 GiB at about 30 MB/s).
    pub exact_page: Duration,
    /// A statement that carries one body: reading a row's value (up to
    /// 1 GiB, this session has no statement timeout), the write's `UPDATE`
    /// (which sends the new value), its read-back and its `COMMIT`. The
    /// server ends a write statement within [`WRITE_STATEMENT_TIMEOUT`] and a
    /// wait on this client within [`WRITE_IDLE_TIMEOUT`]; this is both and a
    /// minute more, 1260 s, and a body read gets as long as a body sent.
    pub body: Duration,
}

impl Default for ReplyBounds {
    fn default() -> Self {
        Self {
            small: Duration::from_secs(120),
            exact_page: Duration::from_secs(3600),
            body: WRITE_STATEMENT_TIMEOUT + WRITE_IDLE_TIMEOUT + Duration::from_secs(60),
        }
    }
}

/// A database reply that did not come within its [`ReplyBounds`].
#[derive(Debug)]
pub struct NoReply {
    pub waiting_for: &'static str,
    pub bound: Duration,
}

impl std::fmt::Display for NoReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "no reply from the database within {} s while {}; the connection may be gone (a host powered off or partitioned away sends no reset, #886) or the statement may be waiting on a lock, so the run gave the connection up without using it again",
            self.bound.as_secs(),
            self.waiting_for
        )
    }
}

impl std::error::Error for NoReply {}

/// `future`, given up after `bound` with [`NoReply`].
async fn replied<F: std::future::Future>(
    bound: Duration,
    waiting_for: &'static str,
    future: F,
) -> Result<F::Output> {
    tokio::time::timeout(bound, future)
        .await
        .map_err(|_| NoReply { waiting_for, bound }.into())
}

/// How often a paused conversion reads the backlog again.
const BACKLOG_POLL: Duration = Duration::from_secs(5);
/// How often a paused conversion says so.
const PAUSE_REPORT: Duration = Duration::from_secs(30);
/// Listed rows in a summary; the counts beside them are never capped.
const LISTED: usize = 100;

/// Every row's sizes, and its first bytes where reading them is cheap or
/// `$2` asks for every value (see the module documentation).
const PAGE_SQL: &str = "SELECT block_hash,\
     canonical_audit_bytes IS NOT NULL AS stored,\
     pg_column_size(canonical_audit_bytes)::bigint AS stored_bytes,\
     octet_length(canonical_audit_bytes)::bigint AS value_bytes,\
     CASE WHEN $2 OR pg_column_size(canonical_audit_bytes)>=octet_length(canonical_audit_bytes) \
               OR pg_column_size(canonical_audit_bytes)<=$4 \
          THEN substring(canonical_audit_bytes FROM 1 FOR 48) END AS head \
     FROM qbit_pool_audit_bundles WHERE block_hash>$1 ORDER BY block_hash LIMIT $3";

/// One row's header, as [`PAGE_SQL`] reads it.
struct RowHead {
    block_hash: String,
    stored: bool,
    stored_bytes: i64,
    value_bytes: i64,
    head: Option<Vec<u8>>,
}

/// What a row header says the row holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Absent,
    Raw,
    Envelope,
    /// Stored, but its first bytes were not read.
    Unclassified,
}

impl RowHead {
    fn kind(&self) -> Kind {
        if !self.stored {
            return Kind::Absent;
        }
        match self.head.as_deref() {
            Some(head) if Representation::of(head) == Representation::Envelope => Kind::Envelope,
            Some(_) => Kind::Raw,
            None => Kind::Unclassified,
        }
    }
}

async fn page(connection: &mut PgConnection, after: &str, exact: bool) -> Result<Vec<RowHead>> {
    let rows = sqlx::query(PAGE_SQL)
        .bind(after)
        .bind(exact)
        .bind(PAGE_ROWS)
        .bind(CHEAP_HEAD_BYTES)
        .fetch_all(&mut *connection)
        .await?;
    rows.iter()
        .map(|row| {
            Ok(RowHead {
                block_hash: row.try_get("block_hash")?,
                stored: row.try_get("stored")?,
                stored_bytes: row.try_get::<Option<i64>, _>("stored_bytes")?.unwrap_or(0),
                value_bytes: row.try_get::<Option<i64>, _>("value_bytes")?.unwrap_or(0),
                head: row.try_get("head")?,
            })
        })
        .collect()
}

/// How often the server checks, while one of this session's statements runs
/// (a page waiting behind a table lock, say), that the client is still
/// there.
const CONNECTION_CHECK: Duration = Duration::from_secs(10);

/// A connection of its own, never returned to the pool, with no statement
/// or lock timeout and no idle-session limit (a conversion's write
/// transaction sets its own, [`WRITE_IDLE_TIMEOUT`]). Dropping it closes the
/// client's end; the server ends the session, and with it the session lock,
/// when it sees that. So that it sees it in minutes, the session also asks
/// for TCP keepalives (a probe after 60 s idle, every 10 s, 6 unanswered
/// ones end it) and a TCP user timeout of 120 s for data it sent that is
/// never acknowledged: a client that vanished without closing is noticed
/// within about 2 minutes. While a statement runs, the server checks every
/// [`CONNECTION_CHECK`] that the client is there, so a statement abandoned
/// behind a lock ends within that long of the close, or of those 2 minutes.
/// The TCP settings do nothing over a Unix socket, where a close is always
/// seen. The check is best effort: a server before PostgreSQL 14, or off
/// Linux, refuses it, and a statement abandoned behind a lock then runs
/// until the lock is released.
async fn own_connection(ledger: &Ledger) -> Result<PgConnection> {
    let mut connection = ledger.acquire().await?.detach();
    sqlx::query("SELECT set_config('statement_timeout','0',false),set_config('lock_timeout','0',false),set_config('idle_session_timeout','0',false),set_config('idle_in_transaction_session_timeout','0',false),\
         set_config('tcp_keepalives_idle','60',false),set_config('tcp_keepalives_interval','10',false),set_config('tcp_keepalives_count','6',false),set_config('tcp_user_timeout','120000',false)")
        .execute(&mut connection)
        .await?;
    let _ = sqlx::query("SELECT set_config('client_connection_check_interval',$1,false)")
        .bind(CONNECTION_CHECK.as_millis().to_string())
        .execute(&mut connection)
        .await;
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
/// its decoded and stored bytes, and the table's sizes. Reads the first bytes
/// of every value whose head is cheap to read (see the module documentation)
/// and reports the rest as unclassified; `exact` reads every value's.
pub async fn status(ledger: &Ledger, exact: bool) -> Result<Value> {
    let mut connection = own_connection(ledger).await?;
    let mut absent = 0u64;
    let mut raw = Tally::default();
    let mut envelope = Tally::default();
    let mut unclassified = Tally::default();
    let mut codecs: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut unreadable = Vec::new();
    let mut unreadable_rows = 0u64;
    let mut cursor = String::new();
    loop {
        let rows = page(&mut connection, &cursor, exact).await?;
        let Some(last) = rows.last() else { break };
        cursor = last.block_hash.clone();
        for row in rows {
            match row.kind() {
                Kind::Absent => absent += 1,
                Kind::Raw => raw.add(row.value_bytes, row.stored_bytes),
                // The value's own length, not a decoded one: unknown here.
                Kind::Unclassified => unclassified.add(row.value_bytes, row.stored_bytes),
                Kind::Envelope => {
                    match audit_body::parse_header(row.head.as_deref().unwrap_or_default()) {
                        Ok(header) => {
                            envelope.add(i64::try_from(header.decoded_len)?, row.stored_bytes);
                            *codecs.entry(header.codec.name()).or_default() += 1;
                        }
                        Err(error) => {
                            unreadable_rows += 1;
                            if unreadable.len() < LISTED {
                                unreadable.push(json!({
                                    "block_hash": row.block_hash,
                                    "error": format!("{error:#}"),
                                }));
                            }
                        }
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
        "schema": "qbit.prism.audit-bodies-status.v2",
        "observed_at": observed_at,
        "classified_by": if exact {
            "the first bytes of every stored value"
        } else {
            "the first bytes of every value PostgreSQL stores uncompressed or in at most 1 MiB; every other value is unclassified, and --exact reads those too, at the cost of fetching each whole"
        },
        "rows": absent + raw.rows + envelope.rows + unclassified.rows + unreadable_rows,
        "absent": {"rows": absent},
        "raw": {
            "rows": raw.rows,
            "bytes": raw.bytes,
            "stored_bytes": raw.stored_bytes,
            "ratio": ratio(&raw),
        },
        "envelope": {
            "rows": envelope.rows,
            "bytes": envelope.bytes,
            "stored_bytes": envelope.stored_bytes,
            "ratio": ratio(&envelope),
            "by_codec": codecs,
        },
        "unclassified": {
            "rows": unclassified.rows,
            "value_bytes": unclassified.bytes,
            "stored_bytes": unclassified.stored_bytes,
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

/// The non-share metadata `import-audits` and landing store beside a body,
/// as the row holds them.
#[derive(Clone, Debug, Default)]
pub struct StoredMetadata {
    pub schema_version: Option<String>,
    pub network_difficulty: Option<String>,
    pub coinbase_value_sats: Option<String>,
    pub audit_commitment_leaves_hex: Option<Value>,
    pub witness_merkle_leaves_hex: Option<Value>,
}

#[derive(Deserialize)]
struct BodyFoundBlock {
    network_difficulty: serde_json::Number,
    coinbase_value_sats: serde_json::Number,
}

/// The fields of a canonical body the metadata columns are derived from.
/// Every other field, the share windows included, is skipped unread.
#[derive(Deserialize)]
struct BodyMetadata {
    schema: String,
    found_block: BodyFoundBlock,
    #[serde(default)]
    audit_commitment_leaves_hex: Option<Value>,
    #[serde(default)]
    witness_merkle_leaves_hex: Option<Value>,
}

/// The checks the public reader makes of canonical bytes, without building
/// the document (a well-formed JSON object), and the check the recovery
/// evidence export makes of a raw row's metadata, for either representation:
/// the stored columns equal what the body says, an absent leaf array being
/// `[]`. EP-COMPAT: the export cannot decode an envelope, so this is where
/// an envelope row's metadata is checked against its body.
pub fn check_canonical_body(canonical: &[u8], stored: &StoredMetadata) -> Result<()> {
    ensure!(
        canonical.first() == Some(&b'{'),
        "canonical audit bytes do not begin a JSON object"
    );
    let body: BodyMetadata = serde_json::from_slice(canonical)
        .context("canonical audit bytes are not a well-formed audit bundle")?;
    let empty = || Value::Array(Vec::new());
    let mut differing = Vec::new();
    if stored.schema_version.as_deref() != Some(body.schema.as_str()) {
        differing.push("schema_version");
    }
    if stored.network_difficulty.as_deref()
        != Some(body.found_block.network_difficulty.to_string().as_str())
    {
        differing.push("found_block_network_difficulty");
    }
    if stored.coinbase_value_sats.as_deref()
        != Some(body.found_block.coinbase_value_sats.to_string().as_str())
    {
        differing.push("found_block_coinbase_value_sats");
    }
    if stored.audit_commitment_leaves_hex.as_ref()
        != Some(&body.audit_commitment_leaves_hex.unwrap_or_else(empty))
    {
        differing.push("audit_commitment_leaves_hex");
    }
    if stored.witness_merkle_leaves_hex.as_ref()
        != Some(&body.witness_merkle_leaves_hex.unwrap_or_else(empty))
    {
        differing.push("witness_merkle_leaves_hex");
    }
    ensure!(
        differing.is_empty(),
        "the row's metadata columns disagree with its body: {}",
        differing.join(", ")
    );
    Ok(())
}

/// `audit-bodies verify`: decode every stored body as the readers do, check
/// it against its row's digest, as JSON and against the row's metadata
/// columns. With `envelopes_only`, raw rows are not checked; a row whose
/// first bytes were not cheap to read is read whole to know which it is, so
/// every stored value is classified and none is passed over unread. A row
/// whose check could not run (no memory or decoder for its decode) is
/// counted as `unchecked`, apart from the damaged ones. Changes nothing;
/// `audit_bodies_progress` is called with each failure and each unchecked
/// row as it is found.
pub async fn verify(
    ledger: &Ledger,
    envelopes_only: bool,
    mut audit_bodies_progress: impl FnMut(&Value),
) -> Result<Value> {
    let mut connection = own_connection(ledger).await?;
    let mut checked: BTreeMap<&'static str, Tally> = BTreeMap::new();
    let mut raw_not_checked = 0u64;
    let mut failures = Vec::new();
    let mut failed = 0u64;
    let mut unchecked_rows = Vec::new();
    let mut unchecked = 0u64;
    let mut cursor = String::new();
    loop {
        let rows = page(&mut connection, &cursor, false).await?;
        let Some(last) = rows.last() else { break };
        cursor = last.block_hash.clone();
        for head in rows {
            match head.kind() {
                Kind::Absent => continue,
                Kind::Raw if envelopes_only => {
                    raw_not_checked += 1;
                    continue;
                }
                _ => {}
            }
            let row = sqlx::query(
                "SELECT audit_bundle_sha256,canonical_audit_bytes,schema_version,\
                 found_block_network_difficulty::text AS network_difficulty,\
                 found_block_coinbase_value_sats::text AS coinbase_value_sats,\
                 audit_commitment_leaves_hex,witness_merkle_leaves_hex \
                 FROM qbit_pool_audit_bundles WHERE block_hash=$1",
            )
            .bind(&head.block_hash)
            .fetch_optional(&mut connection)
            .await?;
            let Some(row) = row else { continue };
            let Some(bytes): Option<Vec<u8>> = row.try_get("canonical_audit_bytes")? else {
                continue;
            };
            let representation = Representation::of(&bytes);
            if envelopes_only && representation == Representation::Raw {
                raw_not_checked += 1;
                continue;
            }
            let digest: String = row.try_get("audit_bundle_sha256")?;
            let metadata = StoredMetadata {
                schema_version: row.try_get("schema_version")?,
                network_difficulty: row.try_get("network_difficulty")?,
                coinbase_value_sats: row.try_get("coinbase_value_sats")?,
                audit_commitment_leaves_hex: row.try_get("audit_commitment_leaves_hex")?,
                witness_merkle_leaves_hex: row.try_get("witness_merkle_leaves_hex")?,
            };
            drop(row);
            let outcome = tokio::task::spawn_blocking(move || -> Result<usize> {
                let canonical = audit_body::canonical_from_stored(bytes, &digest)?;
                check_canonical_body(&canonical, &metadata)?;
                Ok(canonical.len())
            })
            .await?;
            match outcome {
                Ok(len) => checked
                    .entry(representation.name())
                    .or_default()
                    .add(i64::try_from(len)?, head.stored_bytes),
                // Not the value's fault: it could not be checked.
                Err(error) if error.is::<audit_body::DecoderResources>() => {
                    unchecked += 1;
                    let row = json!({
                        "block_hash": head.block_hash,
                        "representation": representation.name(),
                        "reason": format!("{error:#}"),
                    });
                    audit_bodies_progress(&row);
                    if unchecked_rows.len() < LISTED {
                        unchecked_rows.push(row);
                    }
                }
                Err(error) => {
                    failed += 1;
                    let failure = json!({
                        "block_hash": head.block_hash,
                        "representation": representation.name(),
                        "error": format!("{error:#}"),
                    });
                    audit_bodies_progress(&failure);
                    if failures.len() < LISTED {
                        failures.push(failure);
                    }
                }
            }
        }
    }
    let _ = connection.close().await;
    Ok(json!({
        "schema": VERIFY_SCHEMA,
        "envelopes_only": envelopes_only,
        "verified": checked,
        "raw_not_checked": raw_not_checked,
        "failed": failed,
        "failures": failures,
        // Rows whose check could not run (no memory or decoder for the
        // decode): neither verified nor damaged.
        "unchecked": unchecked,
        "unchecked_rows": unchecked_rows,
    }))
}

/// What a conversion reads of the standbys, the replication slots and the
/// WAL archive before each row.
#[derive(Clone, Debug, PartialEq)]
pub enum WalBacklog {
    /// The most WAL any of them has still to take, in bytes.
    Known(u64),
    /// Not readable now: a standby whose position this role may not see, one
    /// that reports no position yet, or an archive status this role may not
    /// list. Never read as zero.
    Unknown(String),
}

/// One `pg_stat_replication` row, as this role sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StandbyPosition {
    pub application_name: String,
    /// NULL for a role that may not see the walsender's details: every
    /// column but the process is hidden from it, `state` included.
    pub state: Option<String>,
    /// Bytes behind the primary's current WAL position at each of the
    /// standby's reported positions.
    pub replay_behind: Option<i64>,
    pub flush_behind: Option<i64>,
    pub write_behind: Option<i64>,
}

/// The most WAL any standby still has to take, or why that is unknown.
///
/// A hot standby reports where it has replayed to; a receiver that only
/// stores WAL (`pg_receivewal`) never reports a replay position, so its
/// flushed, and failing that written, position is what it still has to take.
/// A walsender of a base backup (`backup`) streams no WAL position and is not
/// counted. A standby with no position at all yet, and one whose details this
/// role may not see, make the reading unknown.
pub fn standby_backlog(standbys: &[StandbyPosition]) -> std::result::Result<u64, String> {
    let mut behind = 0i64;
    for standby in standbys {
        let Some(state) = standby.state.as_deref() else {
            return Err(format!(
                "the position of standby {:?} is not visible to this role; it needs pg_monitor or pg_read_all_stats",
                standby.application_name
            ));
        };
        if state == "backup" {
            continue;
        }
        let position = standby
            .replay_behind
            .or(standby.flush_behind)
            .or(standby.write_behind)
            .ok_or_else(|| {
                format!(
                    "standby {:?} ({state}) reports no WAL position yet",
                    standby.application_name
                )
            })?;
        behind = behind.max(position);
    }
    Ok(u64::try_from(behind).unwrap_or(0))
}

/// A `pg_stat_replication` row as [`wal_backlog`] reads it: the name, the
/// state, and the bytes behind at replay, flush and write.
type StandbyRow = (
    String,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
);

/// Whether an error means this role may not read something, which leaves the
/// backlog unknown, as opposed to anything else, such as a lost connection,
/// which ends the run.
fn privilege_refusal(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(error) if error.code().as_deref() == Some("42501"))
}

/// WAL written on this primary that a connected standby has not taken, that
/// a replication slot still retains, or that is waiting to be archived,
/// whichever is most. An error other than a refused privilege is returned,
/// not turned into an unknown reading: a connection that has gone, after a
/// backend was terminated or the primary restarted, must end the run.
pub async fn wal_backlog(connection: &mut PgConnection) -> Result<WalBacklog> {
    let reading = async {
        let standbys: Vec<StandbyRow> = sqlx::query_as(
            "SELECT COALESCE(application_name,''),state,\
                 pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn)::bigint,\
                 pg_wal_lsn_diff(pg_current_wal_lsn(),flush_lsn)::bigint,\
                 pg_wal_lsn_diff(pg_current_wal_lsn(),write_lsn)::bigint \
                 FROM pg_stat_replication",
        )
        .fetch_all(&mut *connection)
        .await?;
        let slots: i64 = sqlx::query_scalar(
            "SELECT COALESCE(max(pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)),0)::bigint \
             FROM pg_replication_slots WHERE restart_lsn IS NOT NULL",
        )
        .fetch_one(&mut *connection)
        .await?;
        let archive: std::result::Result<i64, sqlx::Error> = sqlx::query_scalar(
            "SELECT (count(*) FILTER (WHERE name LIKE '%.ready')\
             *pg_size_bytes(current_setting('wal_segment_size')))::bigint \
             FROM pg_ls_archive_statusdir()",
        )
        .fetch_one(&mut *connection)
        .await;
        std::result::Result::<_, sqlx::Error>::Ok((standbys, slots, archive))
    }
    .await;
    let (standbys, slots, archive) = match reading {
        Ok(reading) => reading,
        Err(error) if privilege_refusal(&error) => {
            return Ok(WalBacklog::Unknown(format!(
                "the replication backlog could not be read ({error}); the role needs pg_monitor"
            )))
        }
        Err(error) => {
            return Err(anyhow::Error::new(error).context(
                "reading the WAL backlog failed, so the connection may be gone (a terminated backend, a restart or a failover); rows converted before this point stay converted, and a rerun continues",
            ))
        }
    };
    let archive = match archive {
        Ok(archive) => archive,
        Err(error) if privilege_refusal(&error) => {
            return Ok(WalBacklog::Unknown(format!(
                "the WAL archive's status could not be listed ({error}); the role needs pg_monitor"
            )))
        }
        Err(error) => {
            return Err(anyhow::Error::new(error).context(
                "reading the WAL archive's status failed, so the connection may be gone; rows converted before this point stay converted, and a rerun continues",
            ))
        }
    };
    let standbys: Vec<StandbyPosition> = standbys
        .into_iter()
        .map(
            |(application_name, state, replay_behind, flush_behind, write_behind)| {
                StandbyPosition {
                    application_name,
                    state,
                    replay_behind,
                    flush_behind,
                    write_behind,
                }
            },
        )
        .collect();
    Ok(match standby_backlog(&standbys) {
        Err(reason) => WalBacklog::Unknown(reason),
        Ok(standbys) => {
            WalBacklog::Known(standbys.max(u64::try_from(slots.max(archive)).unwrap_or(0)))
        }
    })
}

/// How a conversion runs.
#[derive(Clone, Debug)]
pub struct ConvertOptions {
    /// `Zstd` rewrites raw rows as envelopes (`compress`); `Raw` rewrites
    /// envelopes as raw bytes (`decompress`).
    pub to: AuditBodyCodec,
    /// Stop after this many rows.
    pub max_rows: Option<u64>,
    /// Stop once the values this run has written occupy this many bytes in
    /// the table (`pg_column_size`, read back), whichever way it converts:
    /// the new space a batch can take before `VACUUM` makes the old space
    /// reusable. The row that reaches it is finished, so a batch can exceed it
    /// by one row.
    pub max_new_stored_bytes: Option<u64>,
    /// The share of the time rows may take: after a row that took t, rest
    /// t * (1 - duty_cycle) / duty_cycle. From 0.01 to 1.
    pub duty_cycle: f64,
    /// Pause before a row while the WAL backlog ([`wal_backlog`]) is more
    /// than this many bytes or cannot be read; 0 never reads it.
    pub max_wal_backlog_bytes: u64,
    /// Reads `true` to stop before the next row or page of row headers.
    pub stop: Option<tokio::sync::watch::Receiver<bool>>,
    /// `compress` only: list, count and leave a raw row whose bytes do not
    /// match its digest, convert every other row, and fail at the end,
    /// instead of stopping at it. `decompress` always does this with a
    /// damaged envelope.
    pub skip_damaged: bool,
    /// How long each database reply may take ([`ReplyBounds`]).
    pub reply_bounds: ReplyBounds,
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

/// Whether a row may go ahead under `max` (more than 0): only a known backlog
/// of at most `max` bytes lets it; more, or unknown, pauses.
fn backlog_allows(backlog: &WalBacklog, max: u64) -> bool {
    matches!(backlog, WalBacklog::Known(bytes) if *bytes <= max)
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
    /// Rewritten and verified: its decoded length and what the new value
    /// occupies in the table.
    Done { decoded: u64, new_stored: u64 },
    /// Already in the target representation, or no longer stored.
    Skipped,
    /// Changed under the conversion on every attempt; the next run takes it.
    Busy,
    /// A value that failed its check against its row's digest: an envelope
    /// (`decompress`), or a raw row (`compress` with `skip_damaged`). Left as
    /// it is.
    Damaged(String),
}

/// A stored value that failed a check of the value itself against its row's
/// digest: raw bytes with another digest, or an envelope that does not decode
/// to the row's bytes. Any other error of a conversion is not this.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct DamagedValue(String);

/// The value one row should hold, from the bytes it holds now: `None` when it
/// already holds the target representation. Bytes that do not match the
/// row's digest are refused as a [`DamagedValue`]; a decoder that could not
/// get its memory, or an encoder that failed, is another error.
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
    let canonical = audit_body::canonical_from_stored(bytes, digest).map_err(|error| {
        if error.is::<audit_body::DecoderResources>() {
            error
        } else {
            DamagedValue(format!("{error:#}")).into()
        }
    })?;
    let decoded = u64::try_from(canonical.len())?;
    Ok(Some((to.store(canonical)?, decoded)))
}

/// What a row whose new value could not be made becomes. A damaged envelope
/// answers 500 on every release: `decompress` leaves it, lists it and
/// converts every other row, and `compress` does so with a raw row only when
/// asked (`skip_damaged`). Any other error (no memory or decoder for the
/// decode, a failed encoder) is not the row's fault and ends the run in
/// either direction, whatever `skip_damaged` says.
fn refused_row(
    error: anyhow::Error,
    to: AuditBodyCodec,
    skip_damaged: bool,
    block_hash: &str,
    digest: &str,
) -> Result<Converted> {
    if error.is::<DamagedValue>() {
        if to == AuditBodyCodec::Raw || skip_damaged {
            return Ok(Converted::Damaged(format!("{error:#}")));
        }
        return Err(error.context(format!(
            "block {block_hash}'s stored canonical audit failed its check against its digest {digest}; it was not converted, and the run stops here (--skip-damaged lists such rows and continues)"
        )));
    }
    Err(error.context(format!(
        "converting block {block_hash} failed; it was not converted, and the run stops here, as every rerun will until the cause is dealt with"
    )))
}

/// Read, rewrite and verify one row, in one short transaction.
async fn convert_row(
    connection: &mut PgConnection,
    block_hash: &str,
    to: AuditBodyCodec,
    skip_damaged: bool,
    bounds: &ReplyBounds,
) -> Result<Converted> {
    for _ in 0..ROW_ATTEMPTS {
        let Some(row) = replied(
            bounds.body,
            "reading a row",
            read_row(connection, block_hash),
        )
        .await??
        else {
            return Ok(Converted::Skipped);
        };
        let Some(bytes) = row.bytes else {
            return Ok(Converted::Skipped);
        };
        let digest = row.digest.clone();
        let prepared =
            tokio::task::spawn_blocking(move || target_value(bytes, &digest, to)).await?;
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                return refused_row(error, to, skip_damaged, block_hash, &row.digest);
            }
        };
        let Some((value, decoded)) = prepared else {
            return Ok(Converted::Skipped);
        };
        let mut tx = replied(bounds.small, "beginning a row's write", connection.begin()).await??;
        replied(
            bounds.small,
            "setting a row's write limits",
            sqlx::query(
                "SELECT set_config('lock_timeout',$1,true),set_config('statement_timeout',$2,true),\
                 set_config('idle_in_transaction_session_timeout',$3,true)",
            )
            .bind(WRITE_LOCK_TIMEOUT.as_millis().to_string())
            .bind(WRITE_STATEMENT_TIMEOUT.as_millis().to_string())
            .bind(WRITE_IDLE_TIMEOUT.as_millis().to_string())
            .execute(&mut *tx),
        )
        .await??;
        let updated = replied(
            bounds.body,
            "writing a row",
            sqlx::query(
                "UPDATE qbit_pool_audit_bundles SET canonical_audit_bytes=$4 \
                 WHERE block_hash=$1 AND xmin=$2::text::xid AND audit_bundle_sha256=$3",
            )
            .bind(block_hash)
            .bind(&row.version)
            .bind(&row.digest)
            .bind(value)
            .execute(&mut *tx),
        )
        .await?;
        let updated = match updated {
            Ok(done) => done.rows_affected(),
            // Another session holds the row: leave it to them and read it
            // again.
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03") => 0,
            Err(error) => return Err(error.into()),
        };
        if updated == 0 {
            replied(bounds.small, "rolling a row's write back", tx.rollback()).await??;
            continue;
        }
        // Read back what the database now holds, in the same transaction,
        // and check it as the readers will before it becomes visible.
        let new_stored = match to {
            AuditBodyCodec::Zstd => {
                let (stored, new_stored): (Vec<u8>, i64) = replied(
                    bounds.body,
                    "reading a row's write back",
                    sqlx::query_as(
                        "SELECT canonical_audit_bytes,pg_column_size(canonical_audit_bytes)::bigint \
                         FROM qbit_pool_audit_bundles WHERE block_hash=$1",
                    )
                    .bind(block_hash)
                    .fetch_one(&mut *tx),
                )
                .await??;
                let digest = row.digest.clone();
                tokio::task::spawn_blocking(move || {
                    audit_body::canonical_from_stored(stored, &digest).map(drop)
                })
                .await?
                .map_err(|error| {
                    let what = if error.is::<audit_body::DecoderResources>() {
                        "could not be checked as read back (no memory or decoder for its decode)"
                    } else {
                        "did not read back"
                    };
                    error.context(format!("block {block_hash}'s envelope {what}; rolled back"))
                })?;
                new_stored
            }
            AuditBodyCodec::Raw => {
                let (digest, length, new_stored): (String, i64, i64) = replied(
                    bounds.body,
                    "reading a row's write back",
                    sqlx::query_as(
                        "SELECT encode(sha256(canonical_audit_bytes),'hex'),octet_length(canonical_audit_bytes)::bigint,\
                         pg_column_size(canonical_audit_bytes)::bigint \
                         FROM qbit_pool_audit_bundles WHERE block_hash=$1",
                    )
                    .bind(block_hash)
                    .fetch_one(&mut *tx),
                )
                .await??;
                ensure!(
                    digest == row.digest && u64::try_from(length)? == decoded,
                    "block {block_hash}'s raw bytes did not read back; rolled back"
                );
                new_stored
            }
        };
        replied(bounds.body, "committing a row's write", tx.commit())
            .await
            .and_then(|committed| committed.map_err(Into::into))
            .with_context(|| {
                format!(
                    "block {block_hash}'s write may or may not have committed; a rerun classifies it by its bytes"
                )
            })?;
        return Ok(Converted::Done {
            decoded,
            new_stored: u64::try_from(new_stored).unwrap_or(0),
        });
    }
    Ok(Converted::Busy)
}

/// Whether a row header is a candidate for `to`. `compress` takes every
/// stored row not known to be an envelope, an unclassified one included, and
/// [`convert_row`] decides from the bytes it reads; `decompress` reads every
/// value's first bytes, so it takes exactly the envelopes.
fn candidate(head: &RowHead, to: AuditBodyCodec) -> bool {
    match (head.kind(), to) {
        (Kind::Absent, _) => false,
        (Kind::Envelope, AuditBodyCodec::Zstd) => false,
        (_, AuditBodyCodec::Zstd) => true,
        (kind, AuditBodyCodec::Raw) => kind == Kind::Envelope,
    }
}

/// The running totals of one conversion.
#[derive(Default)]
struct Totals {
    converted: u64,
    decoded_bytes: u64,
    stored_bytes_before: u64,
    new_stored_bytes: u64,
    skipped: u64,
    busy: u64,
    busy_rows: Vec<String>,
    damaged: u64,
    damaged_rows: Vec<Value>,
    /// Every row this run has handled, so its own writes are not mistaken
    /// for another writer's when `decompress` looks again.
    handled: HashSet<String>,
    paused: Duration,
}

/// Why a conversion stopped before its end.
#[derive(Debug, PartialEq, Eq)]
enum Halt {
    Limit,
    Stopped,
}

/// The conversion's per-row work: the limits, the backlog pause, the row,
/// its report and the duty-cycle rest. `Some` when the run must stop.
#[allow(clippy::too_many_arguments)]
async fn process_row(
    connection: &mut PgConnection,
    block_hash: &str,
    stored_bytes_before: i64,
    options: &ConvertOptions,
    stop: &mut Option<tokio::sync::watch::Receiver<bool>>,
    totals: &mut Totals,
    audit_bodies_progress: &mut impl FnMut(&Value),
) -> Result<Option<Halt>> {
    let to = options.to;
    if limit_reached(options, totals) {
        return Ok(Some(Halt::Limit));
    }
    if options.max_wal_backlog_bytes > 0 {
        let mut last_report: Option<Instant> = None;
        let mut last_state: Option<WalBacklog> = None;
        loop {
            if stopped(stop) {
                return Ok(Some(Halt::Stopped));
            }
            let backlog = replied(
                options.reply_bounds.small,
                "reading the WAL backlog",
                wal_backlog(connection),
            )
            .await??;
            if backlog_allows(&backlog, options.max_wal_backlog_bytes) {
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
            let resting = rest(stop, BACKLOG_POLL).await;
            totals.paused += waited.elapsed();
            if !resting {
                return Ok(Some(Halt::Stopped));
            }
        }
    }
    if stopped(stop) {
        return Ok(Some(Halt::Stopped));
    }
    let row_started = Instant::now();
    totals.handled.insert(block_hash.to_owned());
    match convert_row(
        connection,
        block_hash,
        to,
        options.skip_damaged,
        &options.reply_bounds,
    )
    .await?
    {
        Converted::Done {
            decoded,
            new_stored,
        } => {
            totals.converted += 1;
            totals.decoded_bytes += decoded;
            totals.stored_bytes_before += u64::try_from(stored_bytes_before).unwrap_or(0);
            totals.new_stored_bytes += new_stored;
            audit_bodies_progress(&json!({
                "block_hash": block_hash,
                "to": to.name(),
                "decoded_bytes": decoded,
                "stored_bytes_before": stored_bytes_before,
                "stored_bytes_after": new_stored,
                "elapsed_ms": u64::try_from(row_started.elapsed().as_millis()).unwrap_or(u64::MAX),
            }));
        }
        Converted::Skipped => totals.skipped += 1,
        Converted::Busy => {
            totals.busy += 1;
            if totals.busy_rows.len() < LISTED {
                totals.busy_rows.push(block_hash.to_owned());
            }
            audit_bodies_progress(&json!({"block_hash": block_hash, "busy": true}));
        }
        Converted::Damaged(error) => {
            totals.damaged += 1;
            let damaged = json!({"block_hash": block_hash, "error": error});
            audit_bodies_progress(&json!({"damaged": damaged}));
            if totals.damaged_rows.len() < LISTED {
                totals.damaged_rows.push(damaged);
            }
        }
    }
    // The batch is done: no rest holding the lock and the connection; the
    // next candidate ends the run at its limit, or the walk ends.
    if limit_reached(options, totals) {
        return Ok(None);
    }
    let took = row_started.elapsed();
    let rest_for = took.mul_f64((1.0 - options.duty_cycle) / options.duty_cycle);
    if !rest(stop, rest_for).await {
        return Ok(Some(stopped_halt(options, totals)));
    }
    Ok(None)
}

/// Whether the run has done the batch it was asked for.
fn limit_reached(options: &ConvertOptions, totals: &Totals) -> bool {
    options.max_rows.is_some_and(|max| totals.converted >= max)
        || options
            .max_new_stored_bytes
            .is_some_and(|max| totals.new_stored_bytes >= max)
}

/// How a stop ends the run: at its batch limit if the batch was already
/// done, so the outcome does not depend on where the stop found the run.
fn stopped_halt(options: &ConvertOptions, totals: &Totals) -> Halt {
    if limit_reached(options, totals) {
        Halt::Limit
    } else {
        Halt::Stopped
    }
}

/// The stop check before every page of a walk: a walk over rows that are
/// not candidates (a raw table for `decompress`, a converted one for
/// `compress`) meets no row to stop before. Only a stop ends the run here;
/// the batch limit alone is checked before a row ([`process_row`]), so a
/// batch that reached its limit on the last candidate still finishes the
/// walk, and `decompress` its looks behind the cursor.
fn page_halt(
    options: &ConvertOptions,
    totals: &Totals,
    stop: &Option<tokio::sync::watch::Receiver<bool>>,
) -> Option<Halt> {
    stopped(stop).then(|| stopped_halt(options, totals))
}

/// One page of `decompress`'s look for rows written behind its cursor:
/// each row's key, its stored size and whether it was written since `$2`, all
/// from the row itself, never its value. `$2` is the oldest transaction
/// running as the run began; a row written by it or anything later has an
/// `xmin` at least as new, so the look also sees rows written shortly before
/// the run by a transaction still open when it began.
///
/// `age(xmin)` counts back from now, so a row frozen more than 2^31
/// transactions ago, whose raw `xmin` the column still shows, would wrap to a
/// negative age and look new; `BETWEEN 0` leaves it out, and an `xmin` that is
/// not a normal transaction ID has the largest age and is left out too. Only
/// the rows this run did not handle itself are then looked at, one at a time
/// ([`SWEEP_HEAD_SQL`]).
pub const SWEEP_PAGE_SQL: &str = "SELECT block_hash,\
     pg_column_size(canonical_audit_bytes)::bigint AS stored_bytes,\
     (canonical_audit_bytes IS NOT NULL AND age(xmin) BETWEEN 0 AND age($2::text::xid)) AS written \
     FROM qbit_pool_audit_bundles WHERE block_hash>$1 ORDER BY block_hash LIMIT $3";

/// The first bytes of one row the look found, where they are cheap to read
/// (as [`PAGE_SQL`] decides): a value whose first bytes say it is raw is not
/// read further.
const SWEEP_HEAD_SQL: &str =
    "SELECT CASE WHEN pg_column_size(canonical_audit_bytes)>=octet_length(canonical_audit_bytes) \
         OR pg_column_size(canonical_audit_bytes)<=$2 \
     THEN substring(canonical_audit_bytes FROM 1 FOR 48) END \
     FROM qbit_pool_audit_bundles WHERE block_hash=$1 AND canonical_audit_bytes IS NOT NULL";

/// The rows written since `since`, one page at a time; no statement reads a
/// value or spans more than one page.
async fn sweep_page(
    connection: &mut PgConnection,
    after: &str,
    since: &str,
) -> Result<(Option<String>, Vec<(String, i64)>)> {
    let rows: Vec<(String, Option<i64>, bool)> = sqlx::query_as(SWEEP_PAGE_SQL)
        .bind(after)
        .bind(since)
        .bind(PAGE_ROWS)
        .fetch_all(&mut *connection)
        .await?;
    let last = rows.last().map(|row| row.0.clone());
    Ok((
        last,
        rows.into_iter()
            .filter(|(_, _, written)| *written)
            .map(|(block_hash, stored_bytes, _)| (block_hash, stored_bytes.unwrap_or(0)))
            .collect(),
    ))
}

/// What a look knows of one row from its cheap first bytes.
enum SweepHead {
    /// Raw by its own first bytes: nothing to convert, nothing more to read.
    Raw,
    /// An envelope, or a value too costly to classify here; the row is read
    /// whole like any other.
    Read,
    /// No longer stored.
    Gone,
}

async fn sweep_head(connection: &mut PgConnection, block_hash: &str) -> Result<SweepHead> {
    let head: Option<Option<Vec<u8>>> = sqlx::query_scalar(SWEEP_HEAD_SQL)
        .bind(block_hash)
        .bind(CHEAP_HEAD_BYTES)
        .fetch_optional(&mut *connection)
        .await?;
    Ok(match head {
        None => SweepHead::Gone,
        Some(Some(head)) if Representation::of(&head) == Representation::Raw => SweepHead::Raw,
        Some(_) => SweepHead::Read,
    })
}

/// Everything `convert` tells of a run, whichever way it ended.
struct Run {
    totals: Totals,
    halt: Option<Halt>,
    sweeps: u32,
    sweep_rows_read: u64,
    left_behind: u64,
}

/// The main walk and the looks behind the cursor, on the run's connection.
/// An error leaves `run` holding what was done before it.
async fn run_conversion(
    connection: &mut PgConnection,
    options: &ConvertOptions,
    since: &str,
    stop: &mut Option<tokio::sync::watch::Receiver<bool>>,
    run: &mut Run,
    audit_bodies_progress: &mut impl FnMut(&Value),
) -> Result<()> {
    let to = options.to;
    // `decompress` must find every envelope, so it reads the first bytes of
    // every value (see the module documentation).
    let exact = to == AuditBodyCodec::Raw;
    let mut cursor = String::new();
    loop {
        run.halt = page_halt(options, &run.totals, stop);
        if run.halt.is_some() {
            return Ok(());
        }
        let rows = if exact {
            replied(
                options.reply_bounds.exact_page,
                "reading a page of row headers",
                page(connection, &cursor, true),
            )
            .await??
        } else {
            replied(
                options.reply_bounds.small,
                "reading a page of row headers",
                page(connection, &cursor, false),
            )
            .await??
        };
        let Some(last) = rows.last() else { break };
        cursor = last.block_hash.clone();
        for head in rows.iter().filter(|head| candidate(head, to)) {
            run.halt = process_row(
                connection,
                &head.block_hash,
                head.stored_bytes,
                options,
                stop,
                &mut run.totals,
                audit_bodies_progress,
            )
            .await?;
            if run.halt.is_some() {
                return Ok(());
            }
        }
    }
    if to != AuditBodyCodec::Raw {
        return Ok(());
    }
    // `decompress` then looks again for envelopes a seal or an import wrote
    // behind its cursor: rows written since `since` that it did not handle,
    // found from their headers. A row whose cheap first bytes say raw is set
    // aside; any other is read and converted like any other row. A look that
    // finds none ends it; after the last allowed look, rows still found are
    // counted, not read.
    loop {
        let counting = run.sweeps == SWEEPS;
        let mut found = 0u64;
        let mut after = String::new();
        loop {
            run.halt = page_halt(options, &run.totals, stop);
            if run.halt.is_some() {
                return Ok(());
            }
            let (last, written) = replied(
                options.reply_bounds.small,
                "reading a page of headers behind the cursor",
                sweep_page(connection, &after, since),
            )
            .await??;
            let Some(last) = last else { break };
            after = last;
            for (block_hash, stored_bytes) in written {
                if run.totals.handled.contains(&block_hash) {
                    continue;
                }
                match replied(
                    options.reply_bounds.small,
                    "reading a row's first bytes behind the cursor",
                    sweep_head(connection, &block_hash),
                )
                .await??
                {
                    SweepHead::Gone => continue,
                    SweepHead::Raw => {
                        run.totals.handled.insert(block_hash);
                        continue;
                    }
                    SweepHead::Read => {}
                }
                found += 1;
                if counting {
                    continue;
                }
                let halt = process_row(
                    connection,
                    &block_hash,
                    stored_bytes,
                    options,
                    stop,
                    &mut run.totals,
                    audit_bodies_progress,
                )
                .await;
                // Counted only once read: a limit or a stop returns before.
                if run.totals.handled.contains(&block_hash) {
                    run.sweep_rows_read += 1;
                }
                run.halt = halt?;
                if run.halt.is_some() {
                    return Ok(());
                }
            }
        }
        if found == 0 {
            return Ok(());
        }
        if counting {
            run.left_behind = found;
            return Ok(());
        }
        run.sweeps += 1;
    }
}

/// A conversion that ended in an error, with the summary of what it did
/// before the error, which the operator plans the next batch and the vacuum
/// from. Its message is the error's.
#[derive(Debug)]
pub struct ConvertFailed {
    pub summary: Value,
    message: String,
}

impl std::fmt::Display for ConvertFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConvertFailed {}

/// `audit-bodies compress` (`to` zstd) and `audit-bodies decompress` (`to`
/// raw): rewrite every row not yet in the target representation, one row per
/// transaction, as the module documentation describes. `audit_bodies_progress`
/// is called with each row done, busy or damaged and each pause. The summary's
/// `outcome` is `complete` only when nothing visible to the run is left
/// unconverted (not a proof that nothing is: see the module documentation);
/// [`convert_refusal`] says when a summary must fail the command. A raw row
/// whose bytes do not match its digest (unless `skip_damaged`), a decoder that
/// could not get the memory or decoder it needed, a failed encoder, a value
/// that does not read back, a lost connection and a reply that does not come
/// within its [`ReplyBounds`] ([`NoReply`]) end the run with an error, a
/// [`ConvertFailed`] carrying the summary of what was done before it; every
/// row before it stays converted.
pub async fn convert(
    ledger: &Ledger,
    options: &ConvertOptions,
    mut audit_bodies_progress: impl FnMut(&Value),
) -> Result<Value> {
    ConvertOptions::check_duty_cycle(options.duty_cycle)?;
    let to = options.to;
    let mut stop = options.stop.clone();
    let small = options.reply_bounds.small;
    let mut connection =
        replied(small, "opening the run's session", own_connection(ledger)).await??;
    let standby: bool = replied(
        small,
        "checking for a standby",
        sqlx::query_scalar("SELECT pg_is_in_recovery()").fetch_one(&mut connection),
    )
    .await??;
    ensure!(
        !standby,
        "this database is a standby; run audit-bodies against the primary"
    );
    let locked: bool = replied(
        small,
        "taking the conversion lock",
        sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(AUDIT_BODIES_LOCK)
            .fetch_one(&mut connection),
    )
    .await??;
    ensure!(
        locked,
        "another audit-bodies compress or decompress is running against this database, or the session of an earlier run that gave its connection up after no reply still holds the lock: the server ends such a session within about 2 minutes of losing its client, or, before PostgreSQL 14 or off Linux, once a table lock it waits behind is released; rerun then"
    );
    // The oldest transaction still running as the run begins: every row a
    // seal or an import writes from here on has a version at least this new.
    let since: String = replied(
        small,
        "reading the oldest running transaction",
        sqlx::query_scalar(
            "SELECT (pg_snapshot_xmin(pg_current_snapshot())::text::numeric%4294967296)::bigint::text",
        )
        .fetch_one(&mut connection),
    )
    .await??;
    let started = Instant::now();
    let mut run = Run {
        totals: Totals::default(),
        halt: None,
        sweeps: 0,
        sweep_rows_read: 0,
        left_behind: 0,
    };
    let ended = run_conversion(
        &mut connection,
        options,
        &since,
        &mut stop,
        &mut run,
        &mut audit_bodies_progress,
    )
    .await;
    let abandoned = ended
        .as_ref()
        .err()
        .is_some_and(|error| error.chain().any(|cause| cause.is::<NoReply>()));
    if abandoned {
        // A statement may still be in flight on it: never used again. Its
        // session ends when the server sees it closed or ends it itself,
        // and with it the transaction and the advisory lock.
        drop(connection);
    } else {
        let unlocked = replied(
            small,
            "releasing the conversion lock",
            sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(AUDIT_BODIES_LOCK)
                .execute(&mut connection),
        )
        .await;
        match unlocked {
            Err(no_reply) => {
                // Never used again either; the lock goes with the session
                // (see own_connection).
                audit_bodies_progress(&json!({
                    "lock": "not released",
                    "error": format!("{no_reply:#}"),
                    "note": "the server releases it when it ends this run's session, within about 2 minutes",
                }));
                drop(connection);
            }
            Ok(_) => {
                let _ = replied(small, "closing the run's session", connection.close()).await;
            }
        }
    }
    let totals = &run.totals;
    let outcome = match (&ended, &run.halt) {
        (Err(_), _) => "failed",
        (_, Some(Halt::Limit)) => "limit",
        (_, Some(Halt::Stopped)) => "stopped",
        _ if totals.busy + totals.damaged + run.left_behind > 0 => "incomplete",
        _ => "complete",
    };
    let mut summary = json!({
        "schema": CONVERT_SCHEMA,
        "to": to.name(),
        "outcome": outcome,
        "converted": totals.converted,
        "decoded_bytes": totals.decoded_bytes,
        "stored_bytes_before": totals.stored_bytes_before,
        "stored_bytes_after": totals.new_stored_bytes,
        "skipped": totals.skipped,
        "written_behind_sweeps": run.sweeps,
        // Rows the looks behind the cursor read whole: only rows written
        // since the run began that it did not handle and whose cheap first
        // bytes did not show them raw, never one this run converted.
        "written_behind_rows_read": run.sweep_rows_read,
        "remaining": {
            "busy": totals.busy,
            "damaged": totals.damaged,
            // Found by the last, counting-only look: counted, not read.
            "written_behind": run.left_behind,
        },
        "busy": totals.busy_rows,
        "damaged": totals.damaged_rows,
        "paused_seconds": totals.paused.as_secs_f64(),
        "elapsed_seconds": started.elapsed().as_secs_f64(),
    });
    match ended {
        Ok(()) => Ok(summary),
        Err(error) => {
            let message = format!("{error:#}");
            summary["error"] = json!(message);
            Err(ConvertFailed { summary, message }.into())
        }
    }
}

/// Why a conversion's summary must fail the command, if it must. A
/// `compress` stopped by its batch limit has done what was asked and left
/// only raw rows, which every release reads. Anything else short of
/// `complete` fails: `decompress` before a rollback must leave no envelope,
/// so a batch limit fails it too, and a stop or a busy or damaged row fails
/// either.
pub fn convert_refusal(summary: &Value) -> Option<String> {
    let outcome = summary["outcome"].as_str().unwrap_or("unknown");
    let decompress = summary["to"] == "raw";
    let remaining = &summary["remaining"];
    let count = |name: &str| remaining[name].as_u64().unwrap_or(0);
    let left = count("busy") + count("damaged") + count("written_behind");
    if outcome == "failed" {
        return Some(format!(
            "the run ended in an error after converting {} row(s): {}",
            summary["converted"],
            summary["error"].as_str().unwrap_or("unknown")
        ));
    }
    // Rows left behind fail the run whatever else ended it: a batch limit or
    // a stop does not excuse a damaged row the run skipped.
    if left > 0 {
        let ended = match outcome {
            "limit" => "; it also stopped at its batch limit",
            "stopped" => "; it was also stopped before it finished",
            _ => "",
        };
        // What a rerun does here, and nothing it would not.
        let mut does = Vec::new();
        if count("busy") > 0 {
            does.push("converts the busy rows");
        }
        if decompress && count("written_behind") > 0 {
            does.push("reads the counted rows");
        }
        if matches!(outcome, "limit" | "stopped") {
            does.push("carries on with the rows this run did not reach");
        }
        let rerun = match (does.is_empty(), !decompress && count("damaged") > 0) {
            (true, _) => String::new(),
            (false, true) => format!(
                " A rerun with --skip-damaged {} (a plain rerun stops at the first row that fails its digest).",
                does.join(" and ")
            ),
            (false, false) => format!(" A rerun {}.", does.join(" and ")),
        };
        return Some(if decompress {
            let damaged = if count("damaged") > 0 {
                " A damaged envelope stays, answering 500, until it is repaired or restored; one with a version or codec this release does not read is listed as damaged too, and was either written by a later release, whose decompress converts it, or has a damaged header."
            } else {
                ""
            };
            format!(
                "the run left {} busy row(s) and {} damaged envelope(s) unconverted (listed above), and counted {} row(s) written during the run that it did not read, which may be raw{ended}.{rerun}{damaged} Then confirm with audit-bodies status --exact",
                count("busy"),
                count("damaged"),
                count("written_behind")
            )
        } else {
            let damaged = if count("damaged") > 0 {
                " A row that fails its digest stays raw, answering 500, until it is repaired."
            } else {
                ""
            };
            format!(
                "the run left {} busy row(s) and {} raw row(s) that failed their digest unconverted (listed above){ended}.{rerun}{damaged}",
                count("busy"),
                count("damaged")
            )
        });
    }
    match outcome {
        "complete" => None,
        "limit" if !decompress => None,
        "limit" => Some(
            "decompress stopped at its batch limit, so envelopes may remain; rerun it until it reports complete"
                .to_owned(),
        ),
        "stopped" => Some("the run was stopped before it finished; rerun it to continue".to_owned()),
        other => Some(format!("the run ended {other}; rerun it")),
    }
}

/// Why a `verify` summary must fail the command, if it must: any damaged row,
/// and any row whose check could not run, named only when there is one.
pub fn verify_refusal(summary: &Value) -> Option<String> {
    let failed = summary["failed"].as_u64().unwrap_or(0);
    let unchecked = summary["unchecked"].as_u64().unwrap_or(0);
    let mut parts = Vec::new();
    if failed > 0 {
        parts.push(format!(
            "{failed} stored audit bodies failed verification (listed as failures)"
        ));
    }
    if unchecked > 0 {
        parts.push(format!(
            "{unchecked} stored audit bodies could not be checked (listed as unchecked_rows)"
        ));
    }
    (!parts.is_empty()).then(|| parts.join(" and "))
}

/// The most bytes `compress` can write for `rows` bodies of `bytes` in all:
/// the sum of [`audit_body::envelope_bound`] over any split of `bytes`
/// among `rows`, since each envelope takes at most its body, a 256th of it,
/// its header and 64 bytes of zstd's own small-input margin. An envelope is
/// written even when it is larger than its body.
pub fn compress_bound(bytes: u64, rows: u64) -> u64 {
    bytes + bytes / 256 + rows * (ENVELOPE_HEADER_LEN as u64 + 64)
}

/// What `compress` or `decompress` would do, for its dry run: the status
/// (exact for `decompress`, which must find every envelope) and the new
/// space the conversion's values can take: for `compress` an upper bound on
/// the values, [`compress_bound`] of the rows not known to be envelopes; for
/// `decompress` an estimate, the decoded bytes of every envelope, which
/// PostgreSQL usually compresses as it stores them, back to about what the
/// raw rows took before they were compressed, and which leaves out
/// PostgreSQL's per-value and per-chunk storage when it cannot.
pub async fn plan(ledger: &Ledger, to: AuditBodyCodec) -> Result<Value> {
    let exact = to == AuditBodyCodec::Raw;
    let status = status(ledger, exact).await?;
    let mut plan = json!({
        "schema": "qbit.prism.audit-bodies-plan.v1",
        "to": to.name(),
        "status": status,
    });
    match to {
        AuditBodyCodec::Zstd => {
            plan["new_value_bytes_upper_bound"] = json!(compress_bound(
                plan["status"]["raw"]["bytes"].as_u64().unwrap_or(0)
                    + plan["status"]["unclassified"]["value_bytes"]
                        .as_u64()
                        .unwrap_or(0),
                plan["status"]["raw"]["rows"].as_u64().unwrap_or(0)
                    + plan["status"]["unclassified"]["rows"].as_u64().unwrap_or(0),
            ));
            plan["new_space"] = json!("the envelopes take at most new_value_bytes_upper_bound per physical copy, about a sixteenth of it on synthetic bodies (audit-bodies benchmark projects it for this corpus); add PostgreSQL's per-value and per-chunk storage, a few percent; the old values' space becomes reusable after VACUUM");
        }
        AuditBodyCodec::Raw => {
            plan["new_value_bytes_estimate"] =
                json!(plan["status"]["envelope"]["bytes"].as_u64().unwrap_or(0));
            plan["new_space"] = json!("an estimate, not a bound: new_value_bytes_estimate is the decoded size of every envelope. PostgreSQL usually compresses raw values as it writes them, to about the stored size they had before compress; a value it cannot compress takes its decoded size plus its per-value and per-chunk storage and its TOAST index entries, a few percent more. Count it per physical copy (twice on a volume holding a primary and its replica); the envelopes' space becomes reusable after VACUUM, which is too small to absorb it");
        }
    }
    Ok(plan)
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
/// the envelope's ratio onto every stored body. Changes nothing. It holds one
/// body at a time: the fetched value (while fetching, the database driver's
/// copy of it too), a second, decoded copy during each round-trip check, and
/// the compressor's tables while it encodes. Plan for about four times the
/// largest sampled body, what `compress`, which holds the same copies,
/// measured (1.2 GB for a 303 MB body); the summary reports `peak_rss_bytes`.
pub async fn benchmark(ledger: &Ledger, sample: usize) -> Result<Value> {
    ensure!(
        (1..=256).contains(&sample),
        "--sample must be from 1 to 256, not {sample}"
    );
    let mut connection = own_connection(ledger).await?;
    // Ranked by decoded length: a raw value's own length, an envelope's
    // declared length. A value whose first bytes were not cheap to read
    // (stored compressed in more than 1 MiB) is ranked by its own length,
    // which is its decoded length when it is raw; the measurement itself
    // decodes whichever it is.
    let mut sizes: Vec<(String, i64, i64)> = Vec::new();
    let mut cursor = String::new();
    loop {
        let rows = page(&mut connection, &cursor, false).await?;
        let Some(last) = rows.last() else { break };
        cursor = last.block_hash.clone();
        for row in rows {
            let decoded = match row.kind() {
                Kind::Absent => continue,
                Kind::Envelope => audit_body::parse_header(row.head.as_deref().unwrap_or_default())
                    .ok()
                    .and_then(|header| i64::try_from(header.decoded_len).ok())
                    .unwrap_or(row.value_bytes),
                Kind::Raw | Kind::Unclassified => row.value_bytes,
            };
            sizes.push((row.block_hash, decoded, row.stored_bytes));
        }
    }
    sizes.sort_by(|a, b| (a.1, &a.0).cmp(&(b.1, &b.0)));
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
        "ranked_by": "decoded length; a value stored compressed in more than 1 MiB by its own length",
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

    /// A stop ends a run at its batch limit once the batch is done, before a
    /// page as after a row, so where the stop finds the run does not change
    /// its outcome; without a stop the page check never ends the run, so a
    /// batch that reached its limit on the last candidate finishes its walk.
    #[test]
    fn a_stop_after_the_batch_is_done_ends_the_run_at_its_limit() {
        let options = |max_rows, max_new_stored_bytes| ConvertOptions {
            to: AuditBodyCodec::Zstd,
            max_rows,
            max_new_stored_bytes,
            duty_cycle: 1.0,
            max_wal_backlog_bytes: 0,
            stop: None,
            skip_damaged: false,
            reply_bounds: ReplyBounds::default(),
        };
        let (_stop, stopping) = tokio::sync::watch::channel(true);
        let stopping = Some(stopping);
        let (_idle, running) = tokio::sync::watch::channel(false);
        let running = Some(running);
        let done = Totals {
            converted: 2,
            new_stored_bytes: 500,
            ..Totals::default()
        };
        let partway = Totals {
            converted: 1,
            new_stored_bytes: 100,
            ..Totals::default()
        };
        for limits in [(Some(2), None), (None, Some(500)), (Some(2), Some(10_000))] {
            let options = options(limits.0, limits.1);
            assert_eq!(page_halt(&options, &done, &stopping), Some(Halt::Limit));
            assert_eq!(page_halt(&options, &done, &running), None);
            assert_eq!(page_halt(&options, &done, &None), None);
            assert_eq!(stopped_halt(&options, &done), Halt::Limit);
            assert_eq!(
                page_halt(&options, &partway, &stopping),
                Some(Halt::Stopped)
            );
            assert_eq!(page_halt(&options, &partway, &running), None);
            assert_eq!(stopped_halt(&options, &partway), Halt::Stopped);
        }
        let unbounded = options(None, None);
        assert_eq!(page_halt(&unbounded, &done, &stopping), Some(Halt::Stopped));
        assert_eq!(page_halt(&unbounded, &done, &running), None);
        assert_eq!(stopped_halt(&unbounded, &done), Halt::Stopped);
    }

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

    fn metadata(body: &Value) -> StoredMetadata {
        StoredMetadata {
            schema_version: body["schema"].as_str().map(str::to_owned),
            network_difficulty: Some(body["found_block"]["network_difficulty"].to_string()),
            coinbase_value_sats: Some(body["found_block"]["coinbase_value_sats"].to_string()),
            audit_commitment_leaves_hex: Some(
                body.get("audit_commitment_leaves_hex")
                    .cloned()
                    .unwrap_or_else(|| json!([])),
            ),
            witness_merkle_leaves_hex: Some(
                body.get("witness_merkle_leaves_hex")
                    .cloned()
                    .unwrap_or_else(|| json!([])),
            ),
        }
    }

    #[test]
    fn a_body_is_checked_as_json_and_against_its_metadata_without_building_it() {
        let body = json!({
            "schema": "qbit.prism.audit-bundle.v1",
            "shares": [{"share_seq": 1}],
            "found_block": {"block_height": 2, "coinbase_value_sats": 500000000u64,
                "network_difficulty": 123456789012345678901234567890u128},
            "witness_merkle_leaves_hex": ["ab"],
        });
        let canonical = serde_json::to_vec(&body).unwrap();
        let stored = metadata(&body);
        assert_eq!(stored.audit_commitment_leaves_hex, Some(json!([])));
        check_canonical_body(&canonical, &stored).unwrap();
        for (field, change) in [
            (
                "schema_version",
                &(|m: &mut StoredMetadata| m.schema_version = Some("v1.1".into()))
                    as &dyn Fn(&mut StoredMetadata),
            ),
            (
                "found_block_network_difficulty",
                &|m: &mut StoredMetadata| m.network_difficulty = Some("1".into()),
            ),
            (
                "found_block_coinbase_value_sats",
                &|m: &mut StoredMetadata| m.coinbase_value_sats = None,
            ),
            ("audit_commitment_leaves_hex", &|m: &mut StoredMetadata| {
                m.audit_commitment_leaves_hex = Some(json!(["00"]))
            }),
            ("witness_merkle_leaves_hex", &|m: &mut StoredMetadata| {
                m.witness_merkle_leaves_hex = None
            }),
        ] {
            let mut changed = stored.clone();
            change(&mut changed);
            let message = format!(
                "{:#}",
                check_canonical_body(&canonical, &changed).unwrap_err()
            );
            assert!(message.contains(field), "{message}");
        }
        for refused in [&b""[..], b" {}", b"[]", b"{", b"{}x", br#"{"schema":"x"}"#] {
            assert!(
                check_canonical_body(refused, &stored).is_err(),
                "{refused:?}"
            );
        }
    }

    fn standby(
        state: Option<&str>,
        replay: Option<i64>,
        flush: Option<i64>,
        write: Option<i64>,
    ) -> StandbyPosition {
        StandbyPosition {
            application_name: "standby".into(),
            state: state.map(str::to_owned),
            replay_behind: replay,
            flush_behind: flush,
            write_behind: write,
        }
    }

    #[test]
    fn a_standby_backlog_tells_a_hidden_position_from_a_receiver_without_replay() {
        assert_eq!(standby_backlog(&[]), Ok(0));
        // A hot standby: its replay position.
        assert_eq!(
            standby_backlog(&[standby(Some("streaming"), Some(70), Some(10), Some(5))]),
            Ok(70)
        );
        // A WAL receiver never replays: its flushed, else written, position.
        assert_eq!(
            standby_backlog(&[standby(Some("streaming"), None, Some(40), Some(30))]),
            Ok(40)
        );
        assert_eq!(
            standby_backlog(&[standby(Some("streaming"), None, None, Some(30))]),
            Ok(30)
        );
        // The most behind of several; a base backup's walsender is not one.
        assert_eq!(
            standby_backlog(&[
                standby(Some("streaming"), Some(5), Some(5), Some(5)),
                standby(Some("streaming"), None, Some(90), Some(90)),
                standby(Some("backup"), None, None, None),
            ]),
            Ok(90)
        );
        // Hidden from this role: every detail is NULL, state included.
        let hidden = standby_backlog(&[standby(None, None, None, None)]).unwrap_err();
        assert!(hidden.contains("pg_monitor"), "{hidden}");
        // Visible, but no position yet: unknown for another reason.
        let starting = standby_backlog(&[standby(Some("startup"), None, None, None)]).unwrap_err();
        assert!(
            starting.contains("no WAL position yet") && !starting.contains("pg_monitor"),
            "{starting}"
        );
    }

    #[test]
    fn only_a_complete_run_or_a_compress_batch_succeeds() {
        let summary = |to: &str, outcome: &str, busy: u64, damaged: u64| {
            json!({"to": to, "outcome": outcome,
                "remaining": {"busy": busy, "damaged": damaged, "written_behind": 0}})
        };
        assert_eq!(convert_refusal(&summary("zstd", "complete", 0, 0)), None);
        assert_eq!(convert_refusal(&summary("raw", "complete", 0, 0)), None);
        assert_eq!(convert_refusal(&summary("zstd", "limit", 0, 0)), None);
        assert!(convert_refusal(&summary("raw", "limit", 0, 0))
            .unwrap()
            .contains("envelopes may remain"));
        for to in ["zstd", "raw"] {
            assert!(convert_refusal(&summary(to, "stopped", 0, 0)).is_some());
            // Rows left behind fail the run whatever else ended it, a batch
            // limit and a stop included.
            for outcome in ["incomplete", "limit", "stopped"] {
                let refusal = convert_refusal(&summary(to, outcome, 1, 2))
                    .unwrap_or_else(|| panic!("{to} {outcome} with rows left succeeded"));
                if to == "raw" {
                    assert!(
                        refusal.contains("1 busy row(s) and 2 damaged envelope(s)")
                            && refusal.contains(
                                "counted 0 row(s) written during the run that it did not read"
                            )
                            && refusal.contains("status --exact"),
                        "{refusal}"
                    );
                } else {
                    assert!(
                        refusal.contains("1 busy row(s) and 2 raw row(s) that failed their digest")
                            && !refusal.contains("written during the run")
                            && !refusal.contains("status --exact")
                            && refusal.contains("until it is repaired"),
                        "{refusal}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_compress_left_with_damaged_rows_says_to_rerun_with_the_flag() {
        let summary = |busy: u64, damaged: u64| {
            json!({"to": "zstd", "outcome": "incomplete",
                "remaining": {"busy": busy, "damaged": damaged, "written_behind": 0}})
        };
        let refusal = convert_refusal(&summary(1, 1)).unwrap();
        assert!(refusal.contains("A rerun with --skip-damaged"), "{refusal}");
        let refusal = convert_refusal(&summary(1, 0)).unwrap();
        assert!(
            refusal.contains("A rerun converts the busy rows")
                && !refusal.contains("--skip-damaged")
                && !refusal.contains("until it is repaired"),
            "{refusal}"
        );
        // Only damaged rows left, the walk finished: a rerun does nothing new.
        let refusal = convert_refusal(&summary(0, 1)).unwrap();
        assert!(
            !refusal.contains("A rerun") && refusal.contains("until it is repaired"),
            "{refusal}"
        );
        // Stopped at a batch limit: a rerun also carries on.
        let mut limited = summary(1, 0);
        limited["outcome"] = json!("limit");
        let refusal = convert_refusal(&limited).unwrap();
        assert!(
            refusal.contains(
                "converts the busy rows and carries on with the rows this run did not reach"
            ),
            "{refusal}"
        );
        // decompress: the later-release note only when a damaged envelope
        // was left.
        let busy_only = json!({"to": "raw", "outcome": "incomplete",
            "remaining": {"busy": 1, "damaged": 0, "written_behind": 0}});
        let refusal = convert_refusal(&busy_only).unwrap();
        assert!(!refusal.contains("later release"), "{refusal}");
    }

    #[test]
    fn verify_fails_on_a_damaged_or_an_unchecked_row_and_names_only_those() {
        let summary =
            |failed: u64, unchecked: u64| json!({"failed": failed, "unchecked": unchecked});
        assert_eq!(verify_refusal(&summary(0, 0)), None);
        let refusal = verify_refusal(&summary(2, 0)).unwrap();
        assert!(
            refusal.contains("2 stored audit bodies failed") && !refusal.contains("unchecked"),
            "{refusal}"
        );
        let refusal = verify_refusal(&summary(0, 3)).unwrap();
        assert!(
            refusal.contains("3 stored audit bodies could not be checked")
                && !refusal.contains("failed"),
            "{refusal}"
        );
        let refusal = verify_refusal(&summary(2, 3)).unwrap();
        assert!(
            refusal.contains("2 stored") && refusal.contains("3 stored audit bodies could not"),
            "{refusal}"
        );
    }

    #[test]
    fn the_compress_bound_covers_any_split_of_the_bodies() {
        for lens in [
            vec![1u64],
            vec![1, 1, 1],
            vec![1000, 130_000, 7],
            vec![300_000_000, 5],
        ] {
            let bytes: u64 = lens.iter().sum();
            let each: u64 = lens
                .iter()
                .map(|len| audit_body::envelope_bound(*len))
                .sum();
            assert!(
                each <= compress_bound(bytes, lens.len() as u64),
                "{lens:?}: {each} > {}",
                compress_bound(bytes, lens.len() as u64)
            );
        }
        assert_eq!(compress_bound(0, 0), 0);
    }

    #[test]
    fn the_backlog_gate_lets_a_row_through_only_at_or_under_its_limit() {
        assert!(backlog_allows(&WalBacklog::Known(0), 100));
        assert!(backlog_allows(&WalBacklog::Known(100), 100));
        assert!(!backlog_allows(&WalBacklog::Known(101), 100));
        assert!(!backlog_allows(&WalBacklog::Unknown("hidden".into()), 100));
    }

    #[test]
    fn only_a_check_of_the_value_is_a_damaged_value() {
        let canonical = br#"{"schema":"qbit.prism.audit-bundle.v1","shares":[]}"#.to_vec();
        let digest = hex::encode(Sha256::digest(&canonical));
        let mut corrupt = canonical.clone();
        corrupt[3] ^= 1;
        let error = target_value(corrupt, &digest, AuditBodyCodec::Zstd).unwrap_err();
        assert!(error.is::<DamagedValue>(), "{error:#}");
        let mut envelope = audit_body::encode_verified(&canonical).unwrap();
        let last = envelope.len() - 1;
        envelope[last] ^= 1;
        let error = target_value(envelope, &digest, AuditBodyCodec::Raw).unwrap_err();
        assert!(error.is::<DamagedValue>(), "{error:#}");
        // Listed and passed over, as the direction and flag allow.
        assert!(matches!(
            refused_row(error, AuditBodyCodec::Raw, false, "b", &digest),
            Ok(Converted::Damaged(_))
        ));
        // compress: a raw row that fails its digest stops the run, unless
        // `skip_damaged` lists it.
        let mut corrupt = canonical.clone();
        corrupt[5] ^= 1;
        let error = target_value(corrupt.clone(), &digest, AuditBodyCodec::Zstd).unwrap_err();
        let message = match refused_row(error, AuditBodyCodec::Zstd, false, "b", &digest) {
            Err(error) => format!("{error:#}"),
            Ok(_) => panic!("compress passed over a damaged row without the flag"),
        };
        assert!(
            message.contains("failed its check against its digest"),
            "{message}"
        );
        let error = target_value(corrupt, &digest, AuditBodyCodec::Zstd).unwrap_err();
        assert!(matches!(
            refused_row(error, AuditBodyCodec::Zstd, true, "b", &digest),
            Ok(Converted::Damaged(_))
        ));
        // A decoder that could not get its memory is no damaged value, and
        // ends the run in both directions, whatever `skip_damaged` says.
        for (to, skip_damaged) in [
            (AuditBodyCodec::Raw, false),
            (AuditBodyCodec::Zstd, true),
            (AuditBodyCodec::Zstd, false),
        ] {
            let error: anyhow::Error =
                audit_body::DecoderResources("allocating an audit body's declared length".into())
                    .into();
            assert!(!error.is::<DamagedValue>());
            let refused = refused_row(error, to, skip_damaged, "b", &digest);
            let message = match refused {
                Err(error) => format!("{error:#}"),
                Ok(_) => panic!("{to:?} {skip_damaged}: a resource error was listed as damaged"),
            };
            assert!(
                message.contains("converting block b failed") && !message.contains("digest"),
                "{message}"
            );
        }
    }

    #[test]
    fn a_header_decides_a_candidate() {
        let head = |stored: bool, head: Option<&[u8]>| RowHead {
            block_hash: String::new(),
            stored,
            stored_bytes: 0,
            value_bytes: 0,
            head: head.map(<[u8]>::to_vec),
        };
        let envelope = head(true, Some(b"\0QAB\x01\x01"));
        let raw = head(true, Some(b"{\"schema\""));
        let unread = head(true, None);
        let absent = head(false, None);
        assert_eq!(unread.kind(), Kind::Unclassified);
        assert_eq!(raw.kind(), Kind::Raw);
        assert_eq!(envelope.kind(), Kind::Envelope);
        assert_eq!(absent.kind(), Kind::Absent);
        assert!(candidate(&raw, AuditBodyCodec::Zstd));
        assert!(candidate(&unread, AuditBodyCodec::Zstd));
        assert!(!candidate(&envelope, AuditBodyCodec::Zstd));
        assert!(!candidate(&absent, AuditBodyCodec::Zstd));
        assert!(candidate(&envelope, AuditBodyCodec::Raw));
        assert!(!candidate(&raw, AuditBodyCodec::Raw));
        assert!(!candidate(&absent, AuditBodyCodec::Raw));
    }
}
