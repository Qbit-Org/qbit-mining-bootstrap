//! Share ledger retention (#144): seal, archive, verify, detach, drop and
//! restore a partition, and serve an archived block from its stored bytes.
//!
//! ```text
//! PRISM_TEST_DATABASE_URL=postgresql://user@127.0.0.1:5432/postgres \
//!   cargo test --locked -p qbit-prism-server --test share_archive -- --test-threads=4
//! ```
//!
//! The partition grid is the shipped one (2^24 rows per cell), so these tests
//! place rows by explicit `share_seq` instead of writing 16 million of them:
//! the online horizon is moved by inserting a later partition's rows and
//! advancing the sequence, exactly as an operator's ledger reaches the next
//! cell on its own.
use anyhow::{ensure, Context, Result};
use axum::http::StatusCode;
use qbit_pool_builder::ManifestSigningKey;
use qbit_prism::{
    build_audit_bundle, canonical_audit_bundle_bytes, verify_audit_bundle_with_ledger_public_key,
    AcceptedShare, AuditBundle, FoundBlock, PayoutPolicy,
};
use qbit_prism_server::{
    api::{router, ApiConfig, ApiState},
    ledger::{
        archive, audit_canonical_bytes, audit_completeness, BlockObservation, Candidate,
        CandidateClaim, Ledger, SignerKeys, WindowRef,
    },
};
use qbit_prism_test_gate as gate;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use std::io::Read;
use std::path::PathBuf;
use uuid::Uuid;

const P0: &str = "qbit_share_ledger_p0";
const P1: &str = "qbit_share_ledger_p1";
const P2: &str = "qbit_share_ledger_p2";

// ---------------------------------------------------------------------------
// Per-test schema, the fixture of tests/audit_body_normalization.rs
// ---------------------------------------------------------------------------

struct Database {
    admin: PgPool,
    schema: String,
    url: String,
}

impl Database {
    async fn open() -> Result<Option<Self>> {
        let Some(raw) = gate::database_url(gate::site!())? else {
            return Ok(None);
        };
        let admin = PgPool::connect(&raw).await?;
        let schema = format!("prism_share_archive_{}", Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await?;
        let mut url = url::Url::parse(&raw)?;
        url.query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        Ok(Some(Self {
            admin,
            schema,
            url: url.to_string(),
        }))
    }

    async fn ledger(&self, id: &str) -> Result<Ledger> {
        Ledger::connect(&self.url, id.to_owned(), 8, true).await
    }

    /// EP-ERRORS: the schema goes away on success and on failure alike.
    async fn close(self, ledgers: Vec<Ledger>) -> Result<()> {
        for ledger in ledgers {
            ledger.pool.close().await;
        }
        sqlx::query(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .execute(&self.admin)
            .await?;
        self.admin.close().await;
        Ok(())
    }
}

fn keys() -> (ManifestSigningKey, ManifestSigningKey) {
    (
        ManifestSigningKey::from_seed_hex(&"42".repeat(32)).unwrap(),
        ManifestSigningKey::from_seed_hex(&"43".repeat(32)).unwrap(),
    )
}

fn ledger_public_key() -> String {
    keys().1.public_key_hex()
}

// ---------------------------------------------------------------------------
// Ledger rows placed by share_seq
// ---------------------------------------------------------------------------

/// Write `[first, last]` directly, with the shape a native append produces and
/// deliberate variety in every column the archive encodes: a non-ASCII
/// `share_id`, a `credit_policy` on some rows, a rejected row with a
/// `reject_reason` on others, and microsecond-resolution timestamps.
async fn insert_shares(
    pool: &PgPool,
    first: i64,
    last: i64,
    difficulty: i64,
    writer: &str,
    age_seconds: f64,
) -> Result<()> {
    insert_shares_into(
        pool,
        "qbit_share_ledger",
        first,
        last,
        difficulty,
        writer,
        age_seconds,
    )
    .await
}

/// The same rows written into one relation by name: a detached partition,
/// which the parent no longer routes to.
async fn insert_shares_into(
    pool: &PgPool,
    table: &str,
    first: i64,
    last: i64,
    difficulty: i64,
    writer: &str,
    age_seconds: f64,
) -> Result<()> {
    sqlx::query(&format!(
        "INSERT INTO {table}(share_seq,share_id,miner_id,payout_order_key,p2mr_program,\
         share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,\
         accepted,reject_reason,credit_policy,writer_id,writer_epoch) \
         SELECT i,'miner-'||(i%5)::text||':é'||lpad(i::text,16,'0'),'m'||(i%5)::text,'k',\
         decode(repeat(lpad(to_hex(170+(i%5)::int),2,'0'),32),'hex'),\
         $3::text::numeric,1000,100,'job-a',\
         statement_timestamp()-make_interval(secs=>$5+($2-i)::double precision/1000),\
         1700000000,\
         statement_timestamp()-make_interval(secs=>$5+($2-i)::double precision/1000),\
         i%11<>0,CASE WHEN i%11=0 THEN 'stale-job' END,\
         CASE WHEN i%7=0 THEN 'stale-grace' END,$4,0 \
         FROM generate_series($1::bigint,$2::bigint) AS g(i)"
    ))
    .bind(first)
    .bind(last)
    .bind(difficulty.to_string())
    .bind(writer)
    .bind(age_seconds)
    .execute(pool)
    .await
    .with_context(|| format!("inserting shares {first}..={last}"))?;
    Ok(())
}

/// Move the share sequence, as the ledger does by handing out values, so the
/// next append lands in the partition the fixture just wrote into.
async fn set_sequence(pool: &PgPool, value: i64) -> Result<()> {
    sqlx::query("SELECT setval(pg_get_serial_sequence('qbit_share_ledger','share_seq'),$1)")
        .bind(value)
        .execute(pool)
        .await?;
    Ok(())
}

/// Whether `pg_inherits` holds the partition with the mark an interrupted
/// `DETACH PARTITION ... CONCURRENTLY` leaves behind.
async fn detach_pending(pool: &PgPool, partition: &str) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT COALESCE((SELECT i.inhdetachpending FROM pg_inherits i WHERE i.inhrelid=to_regclass($1) AND i.inhparent=to_regclass('qbit_share_ledger')),false)",
    )
    .bind(partition)
    .fetch_one(pool)
    .await?)
}

async fn bounds(pool: &PgPool, partition: &str) -> Result<(Option<i64>, i64)> {
    let row = sqlx::query(
        "SELECT lower_seq,upper_seq FROM qbit_prism_share_partitions WHERE partition_name=$1",
    )
    .bind(partition)
    .fetch_one(pool)
    .await?;
    Ok((row.try_get("lower_seq")?, row.try_get("upper_seq")?))
}

/// Fold every share into the permanent rollup tables, which is the third
/// condition of the online horizon.
async fn advance_rollups(pool: &PgPool) -> Result<i64> {
    loop {
        let progress = qbit_prism_server::rollups::advance(pool, 50_000).await?;
        if progress.scanned == 0 {
            return Ok(progress.last_share_seq);
        }
    }
}

/// Put the newest history, and with it the payout window, in `p1`, and leave
/// the rollup watermark past `p0`. `difficulty` must exceed the requested
/// window weight so the window stops inside `p1`.
async fn move_horizon_past_p0(pool: &PgPool) -> Result<i64> {
    let (_, p0_upper) = bounds(pool, P0).await?;
    insert_shares(pool, p0_upper, p0_upper + 4, 1_000_000, "server-b", 1.0).await?;
    set_sequence(pool, p0_upper + 4).await?;
    advance_rollups(pool).await
}

fn retention(days: i64) -> archive::PlanOptions {
    archive::PlanOptions {
        network_difficulty: "1".into(),
        retention_days: days,
        window_multiple: 4,
        check_duplicates: false,
    }
}

// ---------------------------------------------------------------------------
// Landing one block through the production path
// ---------------------------------------------------------------------------

fn share(id: u64) -> AcceptedShare {
    AcceptedShare {
        share_seq: 0,
        share_id: format!("worker:{id:064x}"),
        miner_id: "miner".into(),
        order_key: "miner".into(),
        p2mr_program_hex: "11".repeat(32),
        share_difficulty: 1,
        network_difficulty: 100,
        template_height: 100,
        job_id: "job".into(),
        job_issued_at_ms: 1,
        accepted_at_ms: 0,
        ntime: 1_800_000_000,
        credit_policy: None,
    }
}

/// The `candidate_with_bundle` recipe of `tests/audit_body_normalization.rs`.
fn candidate_with_bundle(
    bundle: &AuditBundle,
    window: WindowRef,
    payout_revision: i64,
    nonce: u32,
) -> Result<Candidate> {
    let report = verify_audit_bundle_with_ledger_public_key(bundle, &ledger_public_key())?;
    let mut block = vec![0u8; 80];
    block[..4].copy_from_slice(&0x2000_0000u32.to_le_bytes());
    block[4..36].fill(0x22);
    let mut txid = hex::decode(&report.coinbase_txid)?;
    txid.reverse();
    block[36..68].copy_from_slice(&txid);
    block[68..72].copy_from_slice(&1_800_000_000u32.to_le_bytes());
    block[72..76].copy_from_slice(&0x207f_ffffu32.to_le_bytes());
    block[76..80].copy_from_slice(&nonce.to_le_bytes());
    let mut hash = Sha256::digest(Sha256::digest(&block)).to_vec();
    hash.reverse();
    block.push(1);
    block.extend(hex::decode(&report.coinbase_tx_hex)?);
    let (coinbase_key, ledger_key) = keys();
    Ok(Candidate {
        block_hash: hex::encode(hash),
        block_sha256: Candidate::block_digest_hex(&block),
        job_id: "share-archive-job".into(),
        payout_revision,
        window,
        bootstrap_share: None,
        found_block: bundle.found_block.clone(),
        payout_policy: bundle.payout_policy.clone(),
        ctv: None,
        audit_builder_version: qbit_prism::AUDIT_BUILDER_VERSION,
        signer_keys: SignerKeys::of(&coinbase_key, &ledger_key),
        leased: false,
        coinbase_suffix_hex: bundle
            .coinbase_script_sig_suffix_hex
            .clone()
            .unwrap_or_else(|| "00".repeat(12)),
        deferred_share: None,
        block_bytes: block,
        as_issued_balances: Vec::new(),
    })
}

/// One landed block and the artifact it was landed from.
struct Landed {
    block_hash: String,
    audit_bundle_sha256: String,
    canonical: Vec<u8>,
    logical: Value,
}

/// Append two shares into the first partition, land a block on the window
/// they form, and return the artifact the block committed to.
async fn land_block(ledger: &Ledger, nonce: u32) -> Result<Landed> {
    ledger.append(share(1), None).await?;
    let snapshot = ledger.snapshot(100).await?;
    let (coinbase_key, ledger_key) = keys();
    let bundle = build_audit_bundle(
        snapshot.shares.clone(),
        FoundBlock {
            block_height: 101,
            coinbase_value_sats: 500_000_000,
            network_difficulty: 100,
            anchor_job_issued_at_ms: snapshot.anchor_ms,
        },
        snapshot.prior_balances.clone(),
        PayoutPolicy::day_one_default(),
        &coinbase_key,
        &ledger_key,
    )?;
    let canonical = canonical_audit_bundle_bytes(&bundle)?;
    let audit_bundle_sha256 = hex::encode(Sha256::digest(&canonical));
    let logical = serde_json::to_value(&bundle)?;
    let candidate = candidate_with_bundle(
        &bundle,
        WindowRef::from_snapshot(&snapshot)?,
        snapshot.payout_revision,
        nonce,
    )?;
    let block_hash = candidate.block_hash.clone();
    ledger.enqueue_candidate(candidate).await?;
    let claim: CandidateClaim = ledger
        .claim_candidate(60)
        .await?
        .context("no pending candidate to claim")?;
    let claim = claim.with_bundle(bundle);
    ledger.land_candidate(&claim, &ledger_public_key()).await?;
    ledger.finish_candidate(&claim, true, None).await?;
    ledger.append(share(2), None).await?;
    Ok(Landed {
        block_hash,
        audit_bundle_sha256,
        canonical,
        logical,
    })
}

// ---------------------------------------------------------------------------
// A block whose solving share is deferred
// ---------------------------------------------------------------------------

/// Enqueue and claim a block found at `height` on the window the ledger
/// holds now, its solving share deferred: a share of `miner` whose ID ends
/// in the block's hash, as a solving share's does, written to
/// `qbit_prism_deferred_shares` with the candidate, as the below-target and
/// capture paths write it, and credited only when the block confirms.
/// Returns the claim with its parts, the bundle, for a later claim of the
/// same row, and the solving share.
async fn claim_deferred_share_block(
    ledger: &Ledger,
    miner: &str,
    height: u64,
    nonce: u32,
) -> Result<(CandidateClaim, AuditBundle, AcceptedShare)> {
    let snapshot = ledger.snapshot(100).await?;
    let (coinbase_key, ledger_key) = keys();
    let bundle = build_audit_bundle(
        snapshot.shares.clone(),
        FoundBlock {
            block_height: height,
            coinbase_value_sats: 500_000_000,
            network_difficulty: 100,
            anchor_job_issued_at_ms: snapshot.anchor_ms,
        },
        snapshot.prior_balances.clone(),
        PayoutPolicy::day_one_default(),
        &coinbase_key,
        &ledger_key,
    )?;
    let mut candidate = candidate_with_bundle(
        &bundle,
        WindowRef::from_snapshot(&snapshot)?,
        snapshot.payout_revision,
        nonce,
    )?;
    let block_hash = candidate.block_hash.clone();
    let solver = AcceptedShare {
        share_id: format!("worker:{block_hash}"),
        miner_id: miner.to_owned(),
        order_key: miner.to_owned(),
        ..share(0)
    };
    candidate.deferred_share = Some(solver.clone());
    ledger.enqueue_candidate(candidate).await?;
    let claim = ledger
        .claim_candidate(60)
        .await?
        .context("no pending candidate to claim")?;
    ensure!(
        claim.candidate.block_hash == block_hash,
        "claimed {} instead of the deferred-share block {block_hash}",
        claim.candidate.block_hash
    );
    Ok((claim.with_bundle(bundle.clone()), bundle, solver))
}

/// One reconciler pass that observed `block_hash` at `tip`.
async fn reconcile_deferred_share_block(
    ledger: &Ledger,
    block_hash: &str,
    active: bool,
    tip: u64,
) -> Result<()> {
    ledger
        .reconcile_blocks(
            &[BlockObservation {
                block_hash: block_hash.to_owned(),
                active,
            }],
            tip,
        )
        .await?;
    Ok(())
}

/// The block's `(chain_state, maturity_state)` on this node.
async fn deferred_share_block_state(pool: &PgPool, block_hash: &str) -> Result<(String, String)> {
    Ok(sqlx::query_as(
        "SELECT chain_state,maturity_state FROM qbit_pool_blocks WHERE block_hash=$1",
    )
    .bind(block_hash)
    .fetch_one(pool)
    .await?)
}

/// How many rows the parent shows for `share_id`: a credit counts once.
async fn deferred_share_ledger_rows(pool: &PgPool, share_id: &str) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM qbit_share_ledger WHERE share_id=$1")
            .bind(share_id)
            .fetch_one(pool)
            .await?,
    )
}

/// The outbox state of the block's candidate.
async fn deferred_share_candidate_state(pool: &PgPool, block_hash: &str) -> Result<String> {
    Ok(
        sqlx::query_scalar("SELECT state FROM qbit_block_candidate_outbox WHERE block_hash=$1")
            .bind(block_hash)
            .fetch_one(pool)
            .await?,
    )
}

/// What the four dashboard read models say of `block_hash`'s solver: the
/// recipient on the blocks page and on the pool snapshot's latest block, and
/// the blocks found that the three-hour and the reward leaderboards count
/// for `miner`. The queries are the API's own files.
async fn deferred_share_solver_dashboards(
    pool: &PgPool,
    block_hash: &str,
    miner: &str,
) -> Result<[Value; 4]> {
    let blocks: Value = sqlx::query_scalar(include_str!("../src/api/queries/dashboard_blocks.sql"))
        .bind(50i64)
        .bind(0i64)
        .bind("all")
        .fetch_one(pool)
        .await?;
    let row = blocks["rows"]
        .as_array()
        .context("the blocks page has no rows array")?
        .iter()
        .find(|row| row["hash"] == block_hash)
        .context("the block is absent from the blocks page")?
        .clone();
    let snapshot: Value = sqlx::query_scalar(include_str!(
        "../src/api/queries/dashboard_pool_snapshot.sql"
    ))
    .bind("100")
    .fetch_one(pool)
    .await?;
    let three_hour: Value =
        sqlx::query_scalar(include_str!("../src/api/queries/dashboard_leaderboard.sql"))
            .bind(None::<String>)
            .bind(50i64)
            .bind(0i64)
            .fetch_one(pool)
            .await?;
    let reward: Value = sqlx::query_scalar(include_str!(
        "../src/api/queries/dashboard_reward_leaderboard.sql"
    ))
    .bind("100")
    .bind(None::<String>)
    .bind(None::<String>)
    .bind(50i64)
    .bind(0i64)
    .fetch_one(pool)
    .await?;
    let found = |board: &Value, field: &str| {
        board["rows"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["recipient_id"] == miner))
            .map_or(Value::Null, |row| row[field].clone())
    };
    Ok([
        row["solver_recipient_id"].clone(),
        snapshot["latest_block"]["solver_recipient_id"].clone(),
        found(&three_hour, "blocks_found"),
        found(&reward, "blocks_found_total"),
    ])
}

/// What [`deferred_share_solver_dashboards`] reads when the solver is `miner`
/// and the block is its one find.
fn deferred_share_solver_seen(miner: &str) -> [Value; 4] {
    [
        Value::from(miner),
        Value::from(miner),
        Value::from(1),
        Value::from(1),
    ]
}

/// The block's stored solver miner, NULL while none is stored.
async fn deferred_share_stored_solver(pool: &PgPool, block_hash: &str) -> Result<Option<String>> {
    Ok(
        sqlx::query_scalar("SELECT solver_miner_id FROM qbit_pool_blocks WHERE block_hash=$1")
            .bind(block_hash)
            .fetch_one(pool)
            .await?,
    )
}

// ---------------------------------------------------------------------------
// Reading the archive back independently of the module that wrote it
// ---------------------------------------------------------------------------

struct ArchiveOnDisk {
    manifest: archive::ArchiveManifest,
    manifest_sha256: String,
    rows_gz_sha256: String,
    rows_sha256: String,
    lines: Vec<String>,
}

async fn read_archive(ledger: &Ledger, partition: &str) -> Result<ArchiveOnDisk> {
    let path = PathBuf::from(
        catalog(&ledger.pool, partition)
            .await?
            .try_get::<String, _>("archive_uri")?,
    );
    let directory = path.parent().context("archive has no directory")?;
    let manifest_bytes = std::fs::read(directory.join("manifest.json"))?;
    let manifest: archive::ArchiveManifest = serde_json::from_slice(&manifest_bytes)?;
    let gz = std::fs::read(directory.join("rows.ndjson.gz"))?;
    let mut rows = Vec::new();
    flate2::read::MultiGzDecoder::new(gz.as_slice()).read_to_end(&mut rows)?;
    Ok(ArchiveOnDisk {
        manifest,
        manifest_sha256: hex::encode(Sha256::digest(&manifest_bytes)),
        rows_gz_sha256: hex::encode(Sha256::digest(&gz)),
        rows_sha256: hex::encode(Sha256::digest(&rows)),
        lines: String::from_utf8(rows)?
            .lines()
            .map(str::to_owned)
            .collect(),
    })
}

fn condition<'a>(plan: &'a archive::PartitionPlan, name: &str) -> &'a archive::Condition {
    plan.conditions
        .iter()
        .find(|condition| condition.name == name)
        .unwrap_or_else(|| panic!("plan has no {name} condition: {:?}", plan.conditions))
}

fn entry<'a>(report: &'a archive::PlanReport, partition: &str) -> &'a archive::PartitionPlan {
    report
        .partitions
        .iter()
        .find(|entry| entry.record.partition_name == partition)
        .unwrap_or_else(|| panic!("plan has no {partition} entry"))
}

async fn catalog(pool: &PgPool, partition: &str) -> Result<sqlx::postgres::PgRow> {
    Ok(sqlx::query(
        "SELECT state,sealed_at,archived_at,archive_verified_at,detached_at,dropped_at,archive_uri,archive_rows,archive_rows_sha256,archive_manifest_sha256 FROM qbit_prism_share_partitions WHERE partition_name=$1",
    )
    .bind(partition)
    .fetch_one(pool)
    .await?)
}

async fn verified_at(
    pool: &PgPool,
    partition: &str,
) -> Result<Option<chrono::DateTime<chrono::Utc>>> {
    Ok(catalog(pool, partition)
        .await?
        .try_get("archive_verified_at")?)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Archive format v1, round trip: the manifest's fields and both digests are
/// what the files on disk actually hold, the second archive chains to the
/// first, and a single flipped byte in `rows.ndjson.gz` fails `verify` by
/// name instead of being decompressed into something plausible.
#[tokio::test]
async fn archive_and_verify_round_trip_chain_and_tamper_detection() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("archive-a").await?;
        let root = tempfile::tempdir()?;
        let (p0_lower, p0_upper) = bounds(&ledger.pool, P0).await?;
        let (p1_lower, p1_upper) = bounds(&ledger.pool, P1).await?;
        let (p2_lower, p2_upper) = bounds(&ledger.pool, P2).await?;
        ensure!(p0_lower.is_none(), "the first partition is not MINVALUE");
        ensure!(
            p1_lower == Some(p0_upper) && p2_lower == Some(p1_upper),
            "the grid is not contiguous: {p1_lower:?} after {p0_upper}, {p2_lower:?} after {p1_upper}"
        );
        insert_shares(&ledger.pool, 1, 300, 7, "server-a", 3600.0).await?;
        insert_shares(&ledger.pool, p0_upper, p0_upper + 9, 5, "server-b", 60.0).await?;
        set_sequence(&ledger.pool, p0_upper + 9).await?;

        let written =
            archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        let disk = read_archive(&ledger, P0).await?;
        ensure!(
            disk.manifest.schema == archive::ARCHIVE_SCHEMA_V1,
            "unexpected archive schema {}",
            disk.manifest.schema
        );
        ensure!(
            disk.manifest.partition_name == P0
                && disk.manifest.lower_seq.is_none()
                && disk.manifest.upper_seq == p0_upper,
            "manifest bounds differ from the catalog: {:?}",
            disk.manifest
        );
        ensure!(
            disk.manifest.row_count == 300
                && disk.lines.len() == 300
                && disk.manifest.first_share_seq == Some(1)
                && disk.manifest.last_share_seq == Some(300),
            "manifest counts differ from the file: {:?}",
            disk.manifest
        );
        ensure!(
            disk.manifest.rows_sha256 == disk.rows_sha256
                && disk.manifest.rows_gz_sha256 == disk.rows_gz_sha256,
            "manifest digests differ from the file"
        );
        ensure!(
            disk.manifest.previous_manifest_sha256.is_none()
                && disk.manifest.previous_upper_seq.is_none(),
            "the first archived partition must not chain to anything"
        );
        ensure!(
            disk.manifest.schema_versions.contains(&16),
            "the manifest does not record the schema it was taken at: {:?}",
            disk.manifest.schema_versions
        );
        ensure!(
            written["archive_manifest_sha256"] == serde_json::json!(disk.manifest_sha256),
            "the recorded manifest digest is not the file's"
        );
        // The line is the design record's row, byte for byte: every column in
        // the record's key order, microsecond timestamps, difficulties as
        // decimal strings, the program as hex, and the exact values the ledger
        // holds. The expected text is built from the row read straight out of
        // PostgreSQL, so nothing here is copied from the encoder.
        let expected = sqlx::query(
            "SELECT share_id,miner_id,payout_order_key,encode(p2mr_program,'hex') AS program,\
             share_difficulty::text AS difficulty,network_difficulty::text AS network,\
             template_height,job_id,\
             floor(extract(epoch FROM job_issued_at)*1000000)::bigint AS issued_us,\
             floor(extract(epoch FROM accepted_at)*1000000)::bigint AS accepted_us,\
             ntime,accepted,writer_id,writer_epoch \
             FROM qbit_share_ledger WHERE share_seq=1",
        )
        .fetch_one(&ledger.pool)
        .await?;
        let expected_line = format!(
            "{{\"share_seq\":1,\"share_id\":{},\"miner_id\":{},\"payout_order_key\":{},\"p2mr_program_hex\":{},\"share_difficulty\":{},\"network_difficulty\":{},\"template_height\":{},\"job_id\":{},\"job_issued_at_us\":{},\"accepted_at_us\":{},\"ntime\":{},\"accepted\":{},\"reject_reason\":null,\"credit_policy\":null,\"writer_id\":{},\"writer_epoch\":{}}}",
            serde_json::to_string(&expected.try_get::<String, _>("share_id")?)?,
            serde_json::to_string(&expected.try_get::<String, _>("miner_id")?)?,
            serde_json::to_string(&expected.try_get::<String, _>("payout_order_key")?)?,
            serde_json::to_string(&expected.try_get::<String, _>("program")?)?,
            serde_json::to_string(&expected.try_get::<String, _>("difficulty")?)?,
            serde_json::to_string(&expected.try_get::<String, _>("network")?)?,
            expected.try_get::<i64, _>("template_height")?,
            serde_json::to_string(&expected.try_get::<String, _>("job_id")?)?,
            expected.try_get::<i64, _>("issued_us")?,
            expected.try_get::<i64, _>("accepted_us")?,
            expected.try_get::<i64, _>("ntime")?,
            expected.try_get::<bool, _>("accepted")?,
            serde_json::to_string(&expected.try_get::<String, _>("writer_id")?)?,
            expected.try_get::<i64, _>("writer_epoch")?,
        );
        ensure!(
            disk.lines[0] == expected_line,
            "the archived row is not the v1 encoding of the ledger row:\n{}\n{expected_line}",
            disk.lines[0]
        );
        // Both nullable columns appear on every row, as null or as a value.
        ensure!(
            disk.lines
                .iter()
                .filter(|line| line.contains("\"accepted\":false,\"reject_reason\":\"stale-job\""))
                .count()
                == 27,
            "the archive did not carry every rejected share with its reason"
        );
        ensure!(
            disk.lines.iter().any(|line| line.contains("\"credit_policy\":\"stale-grace\""))
                && disk.lines.iter().any(|line| line.contains("\"credit_policy\":null")),
            "the archive did not carry both credit_policy shapes"
        );

        let verified = archive::verify(&ledger, P0, root.path()).await?;
        ensure!(
            verified["live_rows_compared"] == true
                && verified["live"]["rows_sha256"] == serde_json::json!(disk.rows_sha256)
                && verified["chain_previous_upper_seq"].is_null(),
            "verify did not compare the live rows: {verified}"
        );
        let row = catalog(&ledger.pool, P0).await?;
        ensure!(
            row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("archive_verified_at")?
                .is_some()
                && row.try_get::<Option<i64>, _>("archive_rows")? == Some(300)
                && row.try_get::<Option<String>, _>("archive_rows_sha256")?
                    == Some(disk.rows_sha256.clone()),
            "the catalog did not record the verified archive"
        );

        // A partition the sequence has not passed can still receive rows, so
        // neither an archive nor a verification of it can be complete.
        let error = archive::archive(&ledger, P1, root.path(), false, "operator-a")
            .await
            .expect_err("archived a partition the sequence is still inside")
            .to_string();
        ensure!(
            error.contains("share sequence stands at") && error.contains("still land in it"),
            "{error}"
        );
        set_sequence(&ledger.pool, p2_upper - 1).await?;

        // The chain stays contiguous: a partition whose nearest archived
        // predecessor does not end where it starts is refused until the
        // partitions between them are archived.
        let error = archive::archive(&ledger, P2, root.path(), false, "operator-a")
            .await
            .expect_err("archived past a partition that is not archived")
            .to_string();
        ensure!(
            error.contains("would not be adjacent")
                && error.contains(P0)
                && error.contains(&format!("ends at {p0_upper}"))
                && error.contains(&format!("starts at {p1_upper}")),
            "{error}"
        );

        // The chain: the second archive links to the first by manifest digest
        // and starts exactly where it ended.
        archive::archive(&ledger, P1, root.path(), false, "operator-a").await?;
        let next = read_archive(&ledger, P1).await?;
        ensure!(
            next.manifest.previous_manifest_sha256 == Some(disk.manifest_sha256.clone())
                && next.manifest.previous_upper_seq == Some(p0_upper)
                && next.manifest.lower_seq == Some(p0_upper)
                && next.manifest.upper_seq == p1_upper
                && next.manifest.row_count == 10,
            "the second archive does not chain to the first: {:?}",
            next.manifest
        );
        ensure!(
            archive::chain_is_adjacent(next.manifest.previous_upper_seq, next.manifest.lower_seq),
            "the chain link is not adjacent"
        );
        let verified = archive::verify(&ledger, P1, root.path()).await?;
        ensure!(
            verified["chain_previous_upper_seq"] == serde_json::json!(p0_upper),
            "{verified}"
        );
        // A verification is refused the same way whenever the sequence is
        // found below the partition, whatever put it there.
        set_sequence(&ledger.pool, p0_upper + 9).await?;
        let error = archive::verify(&ledger, P1, root.path())
            .await
            .expect_err("verified a partition the sequence is inside")
            .to_string();
        ensure!(error.contains("share sequence stands at"), "{error}");
        set_sequence(&ledger.pool, p2_upper - 1).await?;

        // Re-archiving is refused without --force, and --force clears the
        // recorded verification: a new archive has not been verified.
        let error = archive::archive(&ledger, P0, root.path(), false, "operator-a")
            .await
            .expect_err("re-archived without --force")
            .to_string();
        ensure!(error.contains("--force"), "{error}");
        let rewritten = archive::archive(&ledger, P0, root.path(), true, "operator-a").await?;
        ensure!(
            catalog(&ledger.pool, P0)
                .await?
                .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("archive_verified_at")?
                .is_none(),
            "--force kept the verification of the archive it replaced"
        );
        // The second manifest links to the digest that was just replaced, so
        // its verification goes with the first's, and it cannot be certified
        // again until it is written again.
        ensure!(
            rewritten["verification_cleared"] == serde_json::json!([P1]),
            "{rewritten}"
        );
        ensure!(
            catalog(&ledger.pool, P1)
                .await?
                .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("archive_verified_at")?
                .is_none(),
            "--force kept the verification of an archive chained to the one it replaced"
        );
        let error = archive::verify(&ledger, P1, root.path())
            .await
            .expect_err("certified a manifest chained to a replaced one")
            .to_string();
        ensure!(error.contains("chains to"), "{error}");
        archive::verify(&ledger, P0, root.path()).await?;
        // Written again in order, the chain is whole again.
        archive::archive(&ledger, P1, root.path(), true, "operator-a").await?;
        ensure!(
            read_archive(&ledger, P1).await?.manifest.previous_manifest_sha256
                == Some(read_archive(&ledger, P0).await?.manifest_sha256),
            "the second archive was not relinked to the rewritten first"
        );
        archive::verify(&ledger, P1, root.path()).await?;
        // Once a later archive has left the ledger it cannot be written again
        // to follow a new manifest, so the manifest it chains to is fixed.
        // A detach run by hand still needs the seal and the online horizon
        // clear before the catalog may record it.
        insert_shares(&ledger.pool, p1_upper, p1_upper + 4, 1_000_000, "server-c", 1.0).await?;
        advance_rollups(&ledger.pool).await?;
        archive::seal(&ledger, P1).await?;
        sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {P1} CONCURRENTLY"
        ))
        .execute(&ledger.pool)
        .await?;
        let reconciled = archive::detach(&ledger, P1, &retention(0)).await?;
        ensure!(reconciled["action"] == "reconciled", "{reconciled}");
        let error = archive::archive(&ledger, P0, root.path(), true, "operator-a")
            .await
            .expect_err("rewrote a manifest a detached partition chains to")
            .to_string();
        ensure!(
            error.contains("have left the ledger") && error.contains(P1),
            "{error}"
        );
        ensure!(
            catalog(&ledger.pool, P0)
                .await?
                .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("archive_verified_at")?
                .is_some(),
            "the refused rewrite cleared the verification it left in place"
        );

        // Tamper: one byte of the compressed file.
        let manifest_path = PathBuf::from(catalog(&ledger.pool, P0).await?.try_get::<String, _>("archive_uri")?);
        let rows_path = manifest_path.parent().unwrap().join("rows.ndjson.gz");
        let mut bytes = std::fs::read(&rows_path)?;
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0x40;
        std::fs::write(&rows_path, &bytes)?;
        let error = archive::verify(&ledger, P0, root.path())
            .await
            .expect_err("verify accepted a tampered archive")
            .to_string();
        ensure!(
            error.contains("rows_gz_sha256") && error.contains("altered"),
            "verify did not name the digest that differed: {error}"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// A rewrite invalidates every later archive, and the repair has to proceed
/// from the rewritten partition up: a manifest is neither written over, nor
/// certified over, a predecessor whose own verification is not standing. With
/// three archives, rewriting the first leaves the middle one linked to the
/// replaced digest while the last one's link to the middle is unchanged, so a
/// one-hop check would let the last be written and certified against a chain
/// broken below it and leave the ledger on it, after which the middle one
/// could never be written again.
#[tokio::test]
async fn chain_repairs_are_written_and_certified_in_order() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("chain-order").await?;
        let root = tempfile::tempdir()?;
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        let (_, p1_upper) = bounds(&ledger.pool, P1).await?;
        let (_, p2_upper) = bounds(&ledger.pool, P2).await?;
        insert_shares(&ledger.pool, 1, 20, 7, "server-a", 3600.0).await?;
        insert_shares(&ledger.pool, p0_upper, p0_upper + 9, 5, "server-a", 3600.0).await?;
        insert_shares(&ledger.pool, p1_upper, p1_upper + 4, 5, "server-a", 3600.0).await?;
        set_sequence(&ledger.pool, p2_upper).await?;

        // A manifest chains only to a verified one, so the three are archived
        // and verified in turn.
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        let error = archive::archive(&ledger, P1, root.path(), false, "operator-a")
            .await
            .expect_err("archived over an unverified predecessor")
            .to_string();
        ensure!(
            error.contains("no recorded verification") && error.contains(P0),
            "{error}"
        );
        archive::verify(&ledger, P0, root.path()).await?;
        for partition in [P1, P2] {
            archive::archive(&ledger, partition, root.path(), false, "operator-a").await?;
            archive::verify(&ledger, partition, root.path()).await?;
        }
        let middle_digest = read_archive(&ledger, P1).await?.manifest_sha256;

        // Rewriting the first clears both later verifications. The middle
        // manifest now links to a replaced digest; the last still links to
        // the middle's unchanged one.
        let rewritten = archive::archive(&ledger, P0, root.path(), true, "operator-a").await?;
        ensure!(
            rewritten["verification_cleared"] == serde_json::json!([P1, P2]),
            "{rewritten}"
        );
        ensure!(
            read_archive(&ledger, P2)
                .await?
                .manifest
                .previous_manifest_sha256
                == Some(middle_digest.clone()),
            "the rewrite of the first archive changed the last one's link"
        );
        // The last is neither written again nor certified over the unverified
        // middle, although its own link to the middle is intact.
        let error = archive::archive(&ledger, P2, root.path(), true, "operator-a")
            .await
            .expect_err("rewrote the last archive over an unverified middle one")
            .to_string();
        ensure!(
            error.contains("no recorded verification") && error.contains(P1),
            "{error}"
        );
        let error = archive::verify(&ledger, P2, root.path())
            .await
            .expect_err("certified a link to an unverified manifest")
            .to_string();
        ensure!(
            error.contains("no recorded verification") && error.contains(P1),
            "{error}"
        );
        ensure!(
            verified_at(&ledger.pool, P2).await?.is_none(),
            "a refused verification was recorded"
        );
        // Nor is the middle written again before the first is verified.
        let error = archive::archive(&ledger, P1, root.path(), true, "operator-a")
            .await
            .expect_err("rewrote the middle archive over the unverified first")
            .to_string();
        ensure!(
            error.contains("no recorded verification") && error.contains(P0),
            "{error}"
        );

        // In order, from the rewritten partition up, the chain is whole again.
        archive::verify(&ledger, P0, root.path()).await?;
        for partition in [P1, P2] {
            archive::archive(&ledger, partition, root.path(), true, "operator-a").await?;
            archive::verify(&ledger, partition, root.path()).await?;
        }
        let (first, middle, last) = (
            read_archive(&ledger, P0).await?,
            read_archive(&ledger, P1).await?,
            read_archive(&ledger, P2).await?,
        );
        ensure!(
            middle.manifest.previous_manifest_sha256.as_deref()
                == Some(first.manifest_sha256.as_str())
                && last.manifest.previous_manifest_sha256.as_deref()
                    == Some(middle.manifest_sha256.as_str())
                && middle.manifest_sha256 != middle_digest,
            "the repaired chain does not link each manifest to the current one below it"
        );
        for partition in [P0, P1, P2] {
            ensure!(
                verified_at(&ledger.pool, partition).await?.is_some(),
                "{partition} is not verified after the repair"
            );
        }
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// `plan` names every blocker of decision D6, and distinguishes an input it
/// does not have from a condition that is clear.
#[tokio::test]
async fn plan_names_each_blocker_and_separates_unknown_from_clear() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("plan-a").await?;
        let landed = land_block(&ledger, 1441).await?;
        insert_shares(&ledger.pool, 3, 120, 7, "server-a", 30.0).await?;
        set_sequence(&ledger.pool, 120).await?;

        // No rollup sweep has ever run: the watermark is unknown, not clear.
        let report = archive::plan(&ledger, &retention(30)).await?;
        let p0 = entry(&report, P0);
        ensure!(
            report
                .unknowns
                .iter()
                .any(|line| line.contains("qbit_hashrate_rollup_progress")),
            "a missing rollup watermark was not reported: {:?}",
            report.unknowns
        );
        let rollup = condition(p0, "rollup_watermark");
        ensure!(
            rollup.status == "unknown" && rollup.detail.contains("never run"),
            "a missing watermark was not unknown: {rollup:?}"
        );
        ensure!(report.rollup_last_share_seq.is_none(), "{report:?}");
        ensure!(!p0.eligible && report.eligible.is_empty(), "{p0:?}");
        ensure!(
            p0.live_rows == Some(120) && p0.newest_accepted_at.is_some(),
            "plan did not count the live rows: {p0:?}"
        );
        ensure!(
            report.attached_count == 5 && report.lead_rows_ahead.is_some(),
            "plan did not report the attached set and the lead: {report:?}"
        );
        // The command prints this report, so the JSON encoding is part of the
        // contract: one object per partition plus the summary, scriptable.
        let encoded = serde_json::to_string(&report)?;
        ensure!(
            !encoded.contains("serde_json::private"),
            "the plan report does not encode as plain JSON: {encoded}"
        );
        let printed: Value = serde_json::from_str(&encoded)?;
        let object = &printed["partitions"][0];
        ensure!(
            printed["schema"] == "qbit.prism.share-archive-plan.v1"
                && printed["partitions"].as_array().map(Vec::len) == Some(5)
                && object["partition_name"].is_string()
                && object["upper_seq"].is_number()
                && object["attached"] == true
                && object["conditions"].as_array().map(Vec::len) == Some(5)
                && object["conditions"][0]["status"].is_string(),
            "the printed plan is not one object per partition plus a summary: {printed}"
        );

        let window = condition(p0, "payout_window");
        ensure!(
            window.status == "blocked" && window.detail.contains("still reaches share_seq"),
            "the window floor was not a blocker: {window:?}"
        );
        let age = condition(p0, "retention_age");
        ensure!(
            age.status == "blocked" && age.detail.contains("inside the 30 day retention age"),
            "the retention age was not a blocker: {age:?}"
        );
        let sealed = condition(p0, "audits_sealed");
        ensure!(
            sealed.status == "blocked"
                && sealed.detail.contains("canonical_audit_bytes")
                && sealed.detail.contains("share-archive seal"),
            "the unsealed audit was not a blocker: {sealed:?}"
        );
        let references = condition(p0, "pending_references");
        ensure!(
            references.status == "clear",
            "the landed block's outbox row is terminal and must not block: {references:?}"
        );

        // A watermark that exists but has not reached the partition is a
        // blocker with its position named, not an unknown.
        sqlx::query(
            "INSERT INTO qbit_hashrate_rollup_progress(singleton,last_share_seq) VALUES(true,5)",
        )
        .execute(&ledger.pool)
        .await?;
        let report = archive::plan(&ledger, &retention(30)).await?;
        let rollup = condition(entry(&report, P0), "rollup_watermark");
        ensure!(
            rollup.status == "blocked" && rollup.detail.contains("folded share_seq up to 5"),
            "a watermark behind the partition was not a blocker: {rollup:?}"
        );

        // An unfinished block candidate that names a share in the partition
        // pins it. The solve path writes share_id with the candidate; this
        // fixture enqueues a block-only candidate and attaches the share_id
        // the same row would carry.
        let snapshot = ledger.snapshot(100).await?;
        let (coinbase_key, ledger_key) = keys();
        let bundle = build_audit_bundle(
            snapshot.shares.clone(),
            FoundBlock {
                block_height: 102,
                coinbase_value_sats: 500_000_000,
                network_difficulty: 100,
                anchor_job_issued_at_ms: snapshot.anchor_ms,
            },
            snapshot.prior_balances.clone(),
            PayoutPolicy::day_one_default(),
            &coinbase_key,
            &ledger_key,
        )?;
        let pending = candidate_with_bundle(
            &bundle,
            WindowRef::from_snapshot(&snapshot)?,
            snapshot.payout_revision,
            1442,
        )?;
        let pending_hash = pending.block_hash.clone();
        ledger.enqueue_candidate(pending).await?;
        let share_id: String =
            sqlx::query_scalar("SELECT share_id FROM qbit_share_ledger WHERE share_seq=60")
                .fetch_one(&ledger.pool)
                .await?;
        sqlx::query("UPDATE qbit_block_candidate_outbox SET share_id=$2 WHERE block_hash=$1")
            .bind(&pending_hash)
            .bind(&share_id)
            .execute(&ledger.pool)
            .await?;
        let report = archive::plan(&ledger, &retention(30)).await?;
        let references = condition(entry(&report, P0), "pending_references");
        ensure!(
            references.status == "blocked"
                && references.detail.contains("1 unfinished block candidate"),
            "an unfinished outbox row did not pin the partition: {references:?}"
        );

        // Sealing clears exactly one of the five and leaves the rest.
        archive::seal(&ledger, P0).await?;
        let report = archive::plan(&ledger, &retention(30)).await?;
        let p0 = entry(&report, P0);
        ensure!(
            condition(p0, "audits_sealed").status == "clear",
            "sealing did not clear the audit condition: {p0:?}"
        );
        ensure!(
            p0.blockers.len() == 4 && !p0.eligible,
            "sealing cleared more or fewer conditions than its own: {:?}",
            p0.blockers
        );
        ensure!(
            landed.audit_bundle_sha256.len() == 64,
            "the landed artifact has no digest"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

#[tokio::test]
async fn unfinished_candidate_window_pins_an_earlier_partition() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("window-pin-a").await?;
        insert_shares(&ledger.pool, 1, 120, 7, "server-a", 7200.0).await?;
        set_sequence(&ledger.pool, 120).await?;
        let snapshot = ledger.snapshot(100).await?;
        let (coinbase_key, ledger_key) = keys();
        let bundle = build_audit_bundle(
            snapshot.shares.clone(),
            FoundBlock {
                block_height: 102,
                coinbase_value_sats: 500_000_000,
                network_difficulty: 100,
                anchor_job_issued_at_ms: snapshot.anchor_ms,
            },
            snapshot.prior_balances.clone(),
            PayoutPolicy::day_one_default(),
            &coinbase_key,
            &ledger_key,
        )?;
        let pending = candidate_with_bundle(
            &bundle,
            WindowRef::from_snapshot(&snapshot)?,
            snapshot.payout_revision,
            1443,
        )?;
        let pending_hash = pending.block_hash.clone();
        ledger.enqueue_candidate(pending).await?;
        move_horizon_past_p0(&ledger.pool).await?;
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        // The solving share belongs to p1, but recovery still reads the
        // persisted payout window from p0 after the online horizon moves on.
        sqlx::query("UPDATE qbit_block_candidate_outbox SET share_id=(SELECT share_id FROM qbit_share_ledger WHERE share_seq=$2) WHERE block_hash=$1")
            .bind(&pending_hash)
            .bind(p0_upper)
            .execute(&ledger.pool)
            .await?;
        let report = archive::plan(&ledger, &retention(0)).await?;
        let p0 = entry(&report, P0);
        let references = condition(p0, "pending_references");
        ensure!(
            references.status == "blocked"
                && references.detail.contains("1 unfinished block candidate")
                && p0.blockers.len() == 1,
            "the candidate's earlier payout window did not pin p0: {p0:?}"
        );

        // Move the whole window without changing its count. With neither
        // the solving share nor the window in p0, this candidate releases it.
        sqlx::query("UPDATE qbit_block_candidate_outbox SET window_first_share_seq=window_first_share_seq+$2,window_last_share_seq=window_last_share_seq+$2 WHERE block_hash=$1")
            .bind(&pending_hash)
            .bind(p0_upper)
            .execute(&ledger.pool)
            .await?;
        let report = archive::plan(&ledger, &retention(0)).await?;
        let p0 = entry(&report, P0);
        ensure!(
            condition(p0, "pending_references").status == "clear" && p0.eligible,
            "a non-overlapping candidate window still pinned p0: {p0:?}"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// A credited deferred share pins its partition while its block can still be
/// confirmed again, and only then. A reorganisation takes the immature block
/// out and brings it back while the partition is online: the return credits
/// the share again, recognised as the exact replay it is, so it is credited
/// once. Once the block is mature and its candidate submitted, nothing can
/// credit it again and the partition retires like any other; after the drop
/// the reconciler's passes, the carry-forward integrity report `self-check`
/// asserts, and `restore --attach` all still succeed.
#[tokio::test]
async fn a_deferred_share_pins_its_partition_until_its_block_is_mature() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("deferred-mature-a").await?;
        let root = tempfile::tempdir()?;
        ledger.append(share(1), None).await?;
        let (claim, _, solver) = claim_deferred_share_block(&ledger, "m1", 101, 1460).await?;
        let block = claim.candidate.block_hash.clone();
        ledger.land_candidate(&claim, &ledger_public_key()).await?;
        ledger.finish_candidate(&claim, true, None).await?;
        ensure!(
            deferred_share_ledger_rows(&ledger.pool, &solver.share_id).await? == 1,
            "the confirmation did not credit the deferred share"
        );
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        let credited_at: i64 =
            sqlx::query_scalar("SELECT share_seq FROM qbit_share_ledger WHERE share_id=$1")
                .bind(&solver.share_id)
                .fetch_one(&ledger.pool)
                .await?;
        ensure!(
            credited_at < p0_upper,
            "the deferred share was credited outside {P0}"
        );
        move_horizon_past_p0(&ledger.pool).await?;
        // The solver's newest share, heavy enough to be the whole reward
        // window, so both leaderboards list its miner.
        ledger
            .append(
                AcceptedShare {
                    share_id: format!("worker:{:064x}", 77),
                    miner_id: "m1".into(),
                    order_key: "m1".into(),
                    share_difficulty: 1000,
                    ..share(0)
                },
                None,
            )
            .await?;
        // The block landed before its share was credited, so no solver is
        // stored on it, and the dashboards read it from this partition.
        ensure!(
            deferred_share_stored_solver(&ledger.pool, &block).await?.is_none(),
            "the deferred-share block landed with a solver"
        );
        let report = archive::plan(&ledger, &retention(0)).await?;
        let references = condition(entry(&report, P0), "pending_references");
        ensure!(
            references.status == "blocked"
                && references.detail.contains(&format!(
                    "1 pool block(s) have no solver stored, and their solving share is in this partition ({block})"
                ))
                && references.detail.contains("run share-archive seal qbit_share_ledger_p0"),
            "a block whose solver is only in {P0} did not pin it by name: {references:?}"
        );
        // Sealed, archived and verified up front, so the detach below is
        // refused for this condition alone and not for a missing step. The
        // archive stays current: the reorganisation's repeat credit below
        // writes no row. The seal stores the solver.
        let sealed = archive::seal(&ledger, P0).await?;
        ensure!(sealed["solvers_attributed"] == 1, "{sealed}");
        ensure!(
            deferred_share_stored_solver(&ledger.pool, &block).await?.as_deref() == Some("m1"),
            "the seal did not store the block's solver"
        );
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;

        // Confirmed and immature: a reorganisation can still credit it again.
        let report = archive::plan(&ledger, &retention(0)).await?;
        let p0 = entry(&report, P0);
        let references = condition(p0, "pending_references");
        ensure!(
            references.status == "blocked"
                && references
                    .detail
                    .contains("1 deferred share(s) belong to blocks that are not yet mature")
                && references.detail.contains(&block)
                && !references.detail.contains("unfinished block candidate")
                && p0.blockers.len() == 1,
            "an immature block's deferred share did not pin {P0} by name: {p0:?}"
        );
        let error = archive::detach(&ledger, P0, &retention(0))
            .await
            .expect_err("detached a partition holding an immature block's deferred share")
            .to_string();
        ensure!(
            error.contains("pending_references") && error.contains(&block),
            "{error}"
        );

        // The reorganisation, out and back, while the partition is online.
        reconcile_deferred_share_block(&ledger, &block, false, 150).await?;
        ensure!(
            deferred_share_block_state(&ledger.pool, &block).await?
                == ("inactive".to_owned(), "immature".to_owned()),
            "the reconciler did not take the block out"
        );
        let report = archive::plan(&ledger, &retention(0)).await?;
        let references = condition(entry(&report, P0), "pending_references");
        ensure!(
            references.status == "blocked"
                && references.detail.contains(
                    "1 deferred share(s) belong to immature blocks that are off the active chain"
                )
                && references.detail.contains(&block),
            "a deactivated block's deferred share did not pin {P0} by name: {references:?}"
        );
        reconcile_deferred_share_block(&ledger, &block, true, 150).await?;
        ensure!(
            deferred_share_block_state(&ledger.pool, &block).await?
                == ("confirmed".to_owned(), "immature".to_owned()),
            "the reconciler did not bring the block back"
        );
        ensure!(
            deferred_share_ledger_rows(&ledger.pool, &solver.share_id).await? == 1,
            "the block's return credited its deferred share a second time"
        );
        let report = archive::plan(&ledger, &retention(0)).await?;
        ensure!(
            condition(entry(&report, P0), "pending_references").status == "blocked",
            "a returned, still immature block's deferred share released {P0}"
        );

        // Mature, its candidate submitted: nothing can credit it again.
        reconcile_deferred_share_block(&ledger, &block, true, 1101).await?;
        ensure!(
            deferred_share_block_state(&ledger.pool, &block).await?
                == ("confirmed".to_owned(), "mature".to_owned()),
            "the block did not mature"
        );
        ensure!(deferred_share_candidate_state(&ledger.pool, &block).await? == "submitted");
        let report = archive::plan(&ledger, &retention(0)).await?;
        let p0 = entry(&report, P0);
        let references = condition(p0, "pending_references");
        ensure!(
            references.status == "clear"
                && references.detail.contains(
                    "1 deferred share(s) in it belong to mature blocks whose candidates are settled"
                )
                && p0.eligible,
            "a mature block's deferred share still pinned {P0}: {p0:?}"
        );
        let dashboards = deferred_share_solver_dashboards(&ledger.pool, &block, "m1").await?;
        ensure!(
            dashboards == deferred_share_solver_seen("m1"),
            "the dashboards do not show the block's solver before the detach: {dashboards:?}"
        );
        // A block whose solving share entered the partition after its seal
        // has no solver stored either: the detach refuses by name until a
        // second seal stores it.
        sqlx::query("UPDATE qbit_pool_blocks SET solver_miner_id=NULL,solver_share_id=NULL,solver_share_difficulty=NULL,solver_network_difficulty=NULL WHERE block_hash=$1")
            .bind(&block)
            .execute(&ledger.pool)
            .await?;
        let error = archive::detach(&ledger, P0, &retention(0))
            .await
            .expect_err("detached a partition holding a block's only record of its solver")
            .to_string();
        ensure!(
            error.contains("pending_references")
                && error.contains("1 pool block(s) have no solver stored")
                && error.contains(&block),
            "{error}"
        );
        let sealed = archive::seal(&ledger, P0).await?;
        ensure!(sealed["solvers_attributed"] == 1, "{sealed}");
        let detached = archive::detach(&ledger, P0, &retention(0)).await?;
        ensure!(detached["action"] == "detached", "{detached}");
        archive::drop_partition(&ledger, P0, root.path()).await?;
        ensure!(
            deferred_share_ledger_rows(&ledger.pool, &solver.share_id).await? == 0,
            "the deferred share's row is still online after the drop"
        );
        // The four dashboards still name the solver and count the find.
        let dashboards = deferred_share_solver_dashboards(&ledger.pool, &block, "m1").await?;
        ensure!(
            dashboards == deferred_share_solver_seen("m1"),
            "the dashboards lost the block's solver with its partition: {dashboards:?}"
        );

        // After the drop: the reconciler passes over the mature block, the
        // settled candidate is never claimed again, and the carry-forward
        // integrity report self-check asserts is clean.
        for tip in [1102, 1200] {
            reconcile_deferred_share_block(&ledger, &block, true, tip).await?;
        }
        ensure!(
            deferred_share_block_state(&ledger.pool, &block).await?
                == ("confirmed".to_owned(), "mature".to_owned()),
            "the reconciler moved the mature block after its share's partition left"
        );
        ensure!(
            ledger.claim_candidate(60).await?.is_none(),
            "a settled candidate was claimed again"
        );
        let mut tx = ledger.pool.begin().await?;
        sqlx::query("SET TRANSACTION READ ONLY")
            .execute(&mut *tx)
            .await?;
        let integrity = qbit_prism_server::ledger::integrity_report_bounded(
            &mut tx,
            std::time::Duration::from_secs(30),
        )
        .await?;
        tx.rollback().await?;
        for field in ["mismatch_count", "current_drift_count"] {
            ensure!(
                integrity[field].as_u64() == Some(0),
                "carry-forward integrity failure in {field}: {integrity}"
            );
        }

        // restore --attach brings the row back once, and the reconciler
        // still passes.
        let manifest_path = PathBuf::from(
            catalog(&ledger.pool, P0)
                .await?
                .try_get::<String, _>("archive_uri")?,
        );
        let restored = archive::restore(&ledger, &manifest_path, root.path(), true).await?;
        ensure!(restored["attached"] == true, "{restored}");
        ensure!(
            deferred_share_ledger_rows(&ledger.pool, &solver.share_id).await? == 1,
            "the restore did not bring the deferred share's row back once"
        );
        reconcile_deferred_share_block(&ledger, &block, true, 1201).await?;
        ensure!(
            deferred_share_ledger_rows(&ledger.pool, &solver.share_id).await? == 1,
            "a reconciler pass after the restore credited the deferred share again"
        );
        let report = archive::plan(&ledger, &retention(0)).await?;
        ensure!(
            condition(entry(&report, P0), "pending_references").status == "clear",
            "the restored partition is pinned again: {:?}",
            entry(&report, P0)
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// A finish of an unfinished candidate credits its deferred share again
/// whatever the block's maturity (it needs only a live claim on the row), so
/// a mature block's deferred share keeps its partition online until the
/// candidate is settled. The outbox half of the condition does not stand in
/// for it: a deferred candidate names no share_id, and the share is credited
/// at confirmation, after the window, here in the next partition. With the
/// partition online the late finish is the exact replay it must be: the
/// share is credited once and the row finishes, and only then does the
/// partition clear.
#[tokio::test]
async fn an_unfinished_candidate_keeps_its_mature_blocks_deferred_share_pinned() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("deferred-unfinished-a").await?;
        ledger.append(share(1), None).await?;
        let (claim, bundle, solver) =
            claim_deferred_share_block(&ledger, "m1", 101, 1461).await?;
        let block = claim.candidate.block_hash.clone();
        // Offered and landed, then kept for reconciliation, as a post-offer
        // processing failure after the landing leaves it.
        ledger.reserve_offer(&claim).await?;
        ledger.land_candidate(&claim, &ledger_public_key()).await?;
        ledger
            .reconcile_candidate(&claim, "post-offer processing failed (test)")
            .await?;
        ensure!(deferred_share_candidate_state(&ledger.pool, &block).await? == "reconciliation");
        // The reorg reconciler confirms the block and credits the share,
        // past the first partition's bound, and the block then matures.
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        set_sequence(&ledger.pool, p0_upper).await?;
        reconcile_deferred_share_block(&ledger, &block, true, 101).await?;
        let credited_at: i64 =
            sqlx::query_scalar("SELECT share_seq FROM qbit_share_ledger WHERE share_id=$1")
                .bind(&solver.share_id)
                .fetch_one(&ledger.pool)
                .await?;
        ensure!(credited_at >= p0_upper, "the deferred share was credited in {P0}");
        reconcile_deferred_share_block(&ledger, &block, true, 1101).await?;
        ensure!(
            deferred_share_block_state(&ledger.pool, &block).await?
                == ("confirmed".to_owned(), "mature".to_owned()),
            "the block did not mature"
        );
        ensure!(deferred_share_candidate_state(&ledger.pool, &block).await? == "reconciliation");

        let report = archive::plan(&ledger, &retention(0)).await?;
        let references = condition(entry(&report, P1), "pending_references");
        ensure!(
            references.status == "blocked"
                && references.detail.contains(
                    "1 deferred share(s) belong to block candidates that are still unfinished"
                )
                && references.detail.contains(&block)
                && !references.detail.contains("unfinished block candidate(s) name"),
            "an unfinished candidate's deferred share did not pin {P1} by name: {references:?}"
        );

        // The late finish, as the reconciliation lane runs it once the row
        // is due again.
        sqlx::query(
            "UPDATE qbit_block_candidate_outbox SET next_attempt_at=clock_timestamp() WHERE block_hash=$1",
        )
        .bind(&block)
        .execute(&ledger.pool)
        .await?;
        let again = ledger
            .claim_candidate(60)
            .await?
            .context("the reconciliation row was not claimed again")?;
        ensure!(again.candidate.block_hash == block, "claimed another candidate");
        let again = again.with_bundle(bundle);
        ledger.land_candidate(&again, &ledger_public_key()).await?;
        ledger.finish_candidate(&again, true, None).await?;
        ensure!(
            deferred_share_ledger_rows(&ledger.pool, &solver.share_id).await? == 1,
            "the late finish credited the deferred share a second time"
        );
        ensure!(deferred_share_candidate_state(&ledger.pool, &block).await? == "submitted");
        // The block landed before its share was credited: the seal stores
        // its solver, which is in this partition.
        let sealed = archive::seal(&ledger, P1).await?;
        ensure!(sealed["solvers_attributed"] == 1, "{sealed}");
        let report = archive::plan(&ledger, &retention(0)).await?;
        let references = condition(entry(&report, P1), "pending_references");
        ensure!(
            references.status == "clear"
                && references.detail.contains(
                    "1 deferred share(s) in it belong to mature blocks whose candidates are settled"
                ),
            "a settled candidate's mature deferred share still pinned {P1}: {references:?}"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// The open case: a credited deferred share whose block left the active
/// chain and never returns. Its share cannot be credited again unless the
/// block comes back, and nothing here proves that it never will: an
/// inactive block never matures, so the share stays pinned however deep the
/// chain grows, and the refusal names the block and says that no command
/// releases it.
#[tokio::test]
async fn a_deferred_share_of_a_block_that_stays_inactive_keeps_its_partition() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("deferred-inactive-a").await?;
        ledger.append(share(1), None).await?;
        let (claim, ..) = claim_deferred_share_block(&ledger, "m1", 101, 1462).await?;
        let block = claim.candidate.block_hash.clone();
        ledger.land_candidate(&claim, &ledger_public_key()).await?;
        ledger.finish_candidate(&claim, true, None).await?;
        reconcile_deferred_share_block(&ledger, &block, false, 150).await?;
        // Far past the depth at which an active block would have matured.
        reconcile_deferred_share_block(&ledger, &block, false, 101 + 5000).await?;
        ensure!(
            deferred_share_block_state(&ledger.pool, &block).await?
                == ("inactive".to_owned(), "immature".to_owned()),
            "the inactive block changed state"
        );
        let report = archive::plan(&ledger, &retention(0)).await?;
        let references = condition(entry(&report, P0), "pending_references");
        ensure!(
            references.status == "blocked"
                && references.detail.contains(
                    "1 deferred share(s) belong to immature blocks that are off the active chain"
                )
                && references.detail.contains(&block)
                && references.detail.contains("no command releases it"),
            "a block that stays inactive released its deferred share's partition: {references:?}"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// EP-OBSERVABILITY: a deferred share whose block has no `qbit_pool_blocks`
/// row on this node has no state to judge it by. Its candidate is settled
/// (abandoned before any offer), but a later adoption could still land the
/// block and the reconciler credit the share, so the condition is
/// `unknown`, names the block, and keeps the partition, never `clear`.
#[tokio::test]
async fn a_deferred_share_whose_block_never_landed_is_unknown_not_clear() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("deferred-unknown-a").await?;
        ledger.append(share(1), None).await?;
        let (claim, _, solver) = claim_deferred_share_block(&ledger, "m1", 101, 1463).await?;
        let block = claim.candidate.block_hash.clone();
        // The share is in the partition, which a deferred share otherwise
        // only reaches once its block has confirmed.
        ledger.append(solver, None).await?;
        ledger
            .finish_candidate(&claim, false, Some("never offered (test)"))
            .await?;
        ensure!(deferred_share_candidate_state(&ledger.pool, &block).await? == "abandoned");
        let landed: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM qbit_pool_blocks WHERE block_hash=$1)")
                .bind(&block)
                .fetch_one(&ledger.pool)
                .await?;
        ensure!(!landed, "the abandoned block has a pool-block row");
        let report = archive::plan(&ledger, &retention(0)).await?;
        let p0 = entry(&report, P0);
        let references = condition(p0, "pending_references");
        ensure!(
            references.status == "unknown"
                && references
                    .detail
                    .contains("belong to blocks with no qbit_pool_blocks row on this node")
                && references.detail.contains(&block)
                && !p0.eligible,
            "a deferred share with no readable block state was not unknown: {references:?}"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

#[tokio::test]
async fn verification_refuses_a_concurrent_archive_rewrite() -> Result<()> {
    // Replacing either the predecessor or the archive being verified must
    // keep the stale verifier from restoring the invalidated timestamp.
    for rewritten in [P0, P1] {
        let Some(db) = Database::open().await? else {
            return Ok(());
        };
        let result = async {
            let ledger = db.ledger("verify-race-a").await?;
            let verifier = db.ledger("verify-race-b").await?;
            let root = tempfile::tempdir()?;
            insert_shares(&ledger.pool, 1, 250, 7, "server-a", 7200.0).await?;
            let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
            let (_, p1_upper) = bounds(&ledger.pool, P1).await?;
            insert_shares(&ledger.pool, p0_upper, p0_upper + 4, 7, "server-a", 7200.0)
                .await?;
            set_sequence(&ledger.pool, p1_upper).await?;
            for partition in [P0, P1] {
                archive::archive(&ledger, partition, root.path(), false, "operator-a").await?;
                archive::verify(&ledger, partition, root.path()).await?;
            }

            // Hold the catalog changes an archive rewrite makes uncommitted,
            // so the verifier first reads the old manifest and chain link.
            let mut writer = ledger.pool.begin().await?;
            let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *writer)
                .await?;
            sqlx::query("UPDATE qbit_prism_share_partitions SET archive_manifest_sha256=$2 WHERE partition_name=$1")
                .bind(rewritten)
                .bind("ab".repeat(32))
                .execute(&mut *writer)
                .await?;
            sqlx::query("UPDATE qbit_prism_share_partitions SET archive_verified_at=NULL WHERE partition_name=$1")
                .bind(P1)
                .execute(&mut *writer)
                .await?;
            let verification = tokio::spawn({
                let root = root.path().to_path_buf();
                async move {
                    let result = archive::verify(&verifier, P1, &root).await;
                    (verifier, result)
                }
            });
            // Observe the actual lock wait instead of relying on scheduling
            // the verifier within an arbitrary sleep.
            let waiting = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let blocked: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))")
                        .bind(writer_pid)
                        .fetch_one(&db.admin)
                        .await?;
                    if blocked {
                        return Ok::<(), anyhow::Error>(());
                    }
                    ensure!(!verification.is_finished(), "verification did not wait for the rewrite of {rewritten}");
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await;
            writer.commit().await?;
            let (verifier, verified) = verification.await?;
            waiting.context("verification never waited for the catalog rewrite")??;
            let error = verified
                .expect_err("a stale verification survived an archive rewrite")
                .to_string();
            ensure!(error.contains("rewritten during verification"), "{error}");
            ensure!(
                catalog(&ledger.pool, P1)
                    .await?
                    .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("archive_verified_at")?
                    .is_none(),
                "verification restored the timestamp invalidated by rewriting {rewritten}"
            );
            Ok(vec![ledger, verifier])
        }
        .await;
        match result {
            Ok(ledgers) => db.close(ledgers).await?,
            Err(error) => {
                db.close(Vec::new()).await?;
                return Err(error);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn plan_keeps_candidate_and_audit_blockers_in_one_snapshot() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("plan-race-a").await?;
        land_block(&ledger, 1447).await?;
        archive::seal(&ledger, P0).await?;
        let snapshot = ledger.snapshot(100).await?;
        let (coinbase_key, ledger_key) = keys();
        let bundle = build_audit_bundle(
            snapshot.shares.clone(),
            FoundBlock {
                block_height: 102,
                coinbase_value_sats: 500_000_000,
                network_difficulty: 100,
                anchor_job_issued_at_ms: snapshot.anchor_ms,
            },
            snapshot.prior_balances.clone(),
            PayoutPolicy::day_one_default(),
            &coinbase_key,
            &ledger_key,
        )?;
        let pending = candidate_with_bundle(
            &bundle,
            WindowRef::from_snapshot(&snapshot)?,
            snapshot.payout_revision,
            1448,
        )?;
        ledger.enqueue_candidate(pending).await?;
        let claim = ledger.claim_candidate(60).await?.context("no candidate")?.with_bundle(bundle);
        // The horizon helper dates its new rows one second ago. Keep them
        // after this candidate's anchor so its old snapshot remains valid.
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        move_horizon_past_p0(&ledger.pool).await?;
        let mut url = url::Url::parse(&db.url)?;
        url.query_pairs_mut().append_pair("application_name", "archive-plan-race");
        let planner = Ledger::connect_tool(url.as_str(), "plan-race-b".into(), 2, false, None).await?;
        // An updatable view pauses only the planner's audit read after that
        // statement has taken its snapshot. The real landing/finishing APIs
        // can still publish a new audit and finish the pending candidate.
        sqlx::raw_sql(
            "CREATE FUNCTION archive_test_gate() RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
               BEGIN
                 IF current_setting('application_name')='archive-plan-race' THEN
                   PERFORM pg_advisory_xact_lock(430419);
                 END IF;
                 RETURN true;
               END $$;
             ALTER TABLE qbit_pool_audit_bundles RENAME TO archive_test_audits;
             CREATE VIEW qbit_pool_audit_bundles AS SELECT * FROM archive_test_audits WHERE archive_test_gate()",
        )
        .execute(&ledger.pool)
        .await?;
        let mut blocker = db.admin.begin().await?;
        let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker)
            .await?;
        sqlx::query("SELECT pg_advisory_xact_lock(430419)")
            .execute(&mut *blocker)
            .await?;
        let planning = tokio::spawn(async move {
            let result = archive::plan(&planner, &retention(0)).await;
            (planner, result)
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let blocked: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))")
                    .bind(blocker_pid)
                    .fetch_one(&db.admin)
                    .await?;
                if blocked {
                    return Ok::<(), anyhow::Error>(());
                }
                ensure!(!planning.is_finished(), "plan never paused in its audit read");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .context("plan did not reach its audit read")??;
        ledger.land_candidate(&claim, &ledger_public_key()).await?;
        ledger.finish_candidate(&claim, true, None).await?;
        blocker.commit().await?;
        let (planner, report) = planning.await?;
        let report = report?;
        let p0 = entry(&report, P0);
        ensure!(
            !p0.eligible && condition(p0, "pending_references").status == "blocked",
            "plan missed both the unfinished candidate and its new unsealed audit: {p0:?}"
        );
        let after = archive::plan(&ledger, &retention(0)).await?;
        ensure!(
            condition(entry(&after, P0), "audits_sealed").status == "blocked",
            "a subsequent snapshot did not see the new unsealed audit"
        );
        Ok(vec![ledger, planner])
    }
    .await;
    match result {
        Ok(ledgers) => db.close(ledgers).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn archive_requires_durable_parent_directories_before_recording() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("archive-sync-a").await?;
        insert_shares(&ledger.pool, 1, 250, 7, "server-a", 7200.0).await?;
        move_horizon_past_p0(&ledger.pool).await?;
        let temporary = tempfile::tempdir()?;
        let parent = temporary.path().join("parent");
        std::fs::create_dir(&parent)?;
        let root = parent.join("new-root");
        let permissions = std::fs::metadata(&parent)?.permissions();
        // Write/search permission still permits creation and promotion of
        // the archive. Without read permission this ancestor cannot be
        // opened for fsync, so certifying its new directory entries must fail.
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o300))?;
        let archived = archive::archive(&ledger, P0, &root, false, "operator-a").await;
        std::fs::set_permissions(&parent, permissions)?;
        let error = archived
            .err()
            .context("recorded an archive without syncing its parent directory")?
            .to_string();
        ensure!(error.contains("syncing archive directory"), "{error}");
        let directory = root.join("qbit_share_ledger").join(P0);
        ensure!(
            std::fs::read_dir(&directory)?
                .filter_map(Result::ok)
                .any(|entry| {
                    entry.path().join("manifest.json").is_file()
                        && entry.path().join("rows.ndjson.gz").is_file()
                }),
            "the failure did not follow both file promotions"
        );
        let row = catalog(&ledger.pool, P0).await?;
        ensure!(
            row.try_get::<Option<String>, _>("archive_manifest_sha256")?
                .is_none()
                && row
                    .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("archived_at")?
                    .is_none(),
            "the catalog certified an archive whose directory could not be synced"
        );
        // A retry must sync even the directories left by the failed attempt,
        // then the archive can be verified and used as the copy of record.
        archive::archive(&ledger, P0, &root, false, "operator-a").await?;
        archive::verify(&ledger, P0, &root).await?;
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

#[tokio::test]
async fn failed_forced_archive_preserves_the_recorded_files() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("archive-version-a").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 1, 40, 7, "server-a", 7200.0).await?;
        move_horizon_past_p0(&ledger.pool).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        archive::seal(&ledger, P0).await?;
        let before = catalog(&ledger.pool, P0).await?;
        let original = PathBuf::from(before.try_get::<String, _>("archive_uri")?);
        let original_rows = original.parent().unwrap().join("rows.ndjson.gz");
        let manifest_bytes = std::fs::read(&original)?;
        let rows_bytes = std::fs::read(&original_rows)?;
        sqlx::raw_sql("CREATE FUNCTION refuse_archive_record() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected archive catalog failure'; END $$; CREATE TRIGGER refuse_archive_record BEFORE UPDATE OF archive_uri ON qbit_prism_share_partitions FOR EACH ROW EXECUTE FUNCTION refuse_archive_record()")
            .execute(&ledger.pool).await?;
        let error = archive::archive(&ledger, P0, root.path(), true, "operator-b")
            .await.expect_err("the catalog failure did not stop archive recording").to_string();
        ensure!(error.contains("injected archive catalog failure"), "{error}");
        ensure!(std::fs::read(&original)? == manifest_bytes
            && std::fs::read(&original_rows)? == rows_bytes,
            "a failed forced archive replaced the verified files");
        let after = catalog(&ledger.pool, P0).await?;
        for field in ["archive_uri", "archive_manifest_sha256"] {
            ensure!(before.try_get::<String, _>(field)? == after.try_get::<String, _>(field)?,
                "failed rewrite changed {field}");
        }
        ensure!(before.try_get::<chrono::DateTime<chrono::Utc>, _>("archive_verified_at")?
            == after.try_get::<chrono::DateTime<chrono::Utc>, _>("archive_verified_at")?,
            "failed rewrite changed verification");
        archive::verify(&ledger, P0, root.path()).await?;
        sqlx::raw_sql("DROP TRIGGER refuse_archive_record ON qbit_prism_share_partitions; DROP FUNCTION refuse_archive_record()")
            .execute(&ledger.pool).await?;
        let replacement = archive::archive(&ledger, P0, root.path(), true, "operator-b").await?;
        let replacement = PathBuf::from(replacement["archive_uri"].as_str().unwrap());
        ensure!(replacement != original && std::fs::read(&original)? == manifest_bytes
            && std::fs::read(&original_rows)? == rows_bytes,
            "a successful rewrite did not preserve the prior version");
        archive::verify(&ledger, P0, root.path()).await?;
        // A copied v1 archive in the original, unversioned layout remains readable.
        let legacy = tempfile::tempdir()?;
        let directory = legacy.path().join("qbit_share_ledger").join(P0);
        std::fs::create_dir_all(&directory)?;
        std::fs::copy(&replacement, directory.join("manifest.json"))?;
        std::fs::copy(replacement.parent().unwrap().join("rows.ndjson.gz"), directory.join("rows.ndjson.gz"))?;
        archive::verify(&ledger, P0, legacy.path()).await?;
        archive::detach(&ledger, P0, &retention(0)).await?;
        archive::drop_partition(&ledger, P0, root.path()).await?;
        archive::restore(&ledger, &replacement, root.path(), true).await?;
        Ok(ledger)
    }.await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

#[tokio::test]
async fn plan_allows_long_maintenance_reads_without_changing_pool_timeouts() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("plan-timeout-a").await?;
        insert_shares(&ledger.pool, 1, 120, 7, "server-a", 7200.0).await?;
        move_horizon_past_p0(&ledger.pool).await?;
        let planner =
            Ledger::connect_tool(&db.url, "plan-timeout-b".into(), 2, false, None).await?;
        let mut first = planner.pool.acquire().await?;
        let mut second = planner.pool.acquire().await?;
        for connection in [&mut *first, &mut *second] {
            sqlx::query("SET statement_timeout='100ms'")
                .execute(connection)
                .await?;
        }
        drop(first);
        drop(second);
        let returns: String = sqlx::query_scalar("SELECT pg_get_function_result('qbit_prism_window(timestamptz,numeric)'::regprocedure)")
            .fetch_one(&ledger.pool)
            .await?;
        // Keep the real window calculation, with a deterministic delay that
        // models a maintenance read exceeding the request statement budget.
        sqlx::raw_sql(&format!(
            "ALTER FUNCTION qbit_prism_window(timestamptz,numeric) RENAME TO archive_test_window;
             CREATE FUNCTION qbit_prism_window(timestamptz,numeric) RETURNS {returns} LANGUAGE plpgsql AS $$
             BEGIN PERFORM pg_sleep(0.3); RETURN QUERY SELECT * FROM archive_test_window($1,$2); END $$"
        ))
        .execute(&ledger.pool)
        .await?;
        let report = archive::plan(&planner, &retention(0)).await?;
        ensure!(
            entry(&report, P0).eligible,
            "maintenance plan did not finish"
        );
        let timeout: String = sqlx::query_scalar("SHOW statement_timeout")
            .fetch_one(&planner.pool)
            .await?;
        ensure!(
            timeout == "100ms",
            "plan leaked its maintenance timeout into the pool: {timeout}"
        );
        Ok(vec![ledger, planner])
    }
    .await;
    match result {
        Ok(ledgers) => db.close(ledgers).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// The seal's rebuild and write are window-sized, hundreds of megabytes for a
/// production block, far past the request statement budget the pool sets.
/// Both run on a maintenance connection the pool never sees again, so a seal
/// the pool's timeout would cut short still stores the artifact, and the
/// pool keeps its own timeout afterwards.
#[tokio::test]
async fn seal_stores_a_slow_artifact_without_changing_pool_timeouts() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("seal-timeout-a").await?;
        let landed = land_block(&ledger, 1449).await?;
        let sealer = Ledger::connect_tool(&db.url, "seal-timeout-b".into(), 2, false, None).await?;
        let mut first = sealer.pool.acquire().await?;
        let mut second = sealer.pool.acquire().await?;
        for connection in [&mut *first, &mut *second] {
            sqlx::query("SET statement_timeout='300ms'")
                .execute(connection)
                .await?;
        }
        drop(first);
        drop(second);
        // A deterministic delay on the artifact's write that models a
        // production-sized TOAST write exceeding the request statement budget.
        sqlx::raw_sql(
            "CREATE FUNCTION archive_test_slow_seal() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM pg_sleep(0.6); RETURN NEW; END $$;
             CREATE TRIGGER archive_test_slow_seal BEFORE UPDATE OF canonical_audit_bytes
             ON qbit_pool_audit_bundles FOR EACH ROW EXECUTE FUNCTION archive_test_slow_seal()",
        )
        .execute(&ledger.pool)
        .await?;
        let sealed = archive::seal(&sealer, P0).await?;
        ensure!(
            sealed["sealed_now"] == 1
                && sealed["unsealed_remaining"] == 0
                && sealed["sealed_at"].is_string(),
            "the seal did not store the artifact: {sealed}"
        );
        let served = audit_canonical_bytes(&ledger.pool, &landed.block_hash)
            .await?
            .context("the sealed block serves no canonical bytes")?;
        ensure!(
            served == landed.canonical,
            "the stored canonical bytes differ from the artifact the block committed to"
        );
        let mut first = sealer.pool.acquire().await?;
        let mut second = sealer.pool.acquire().await?;
        for connection in [&mut *first, &mut *second] {
            let timeout: String = sqlx::query_scalar("SHOW statement_timeout")
                .fetch_one(connection)
                .await?;
            ensure!(
                timeout != "0",
                "the seal leaked its maintenance timeout into the pool: {timeout}"
            );
        }
        drop(first);
        drop(second);
        Ok(vec![ledger, sealer])
    }
    .await;
    match result {
        Ok(ledgers) => db.close(ledgers).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// Acceptance criterion 5 of #144: a block whose payout window lay inside a
/// partition keeps serving its advertised artifact after that partition has
/// been sealed, archived, verified, detached and dropped. Nothing can rebuild
/// it from the ledger any more; the stored canonical bytes are what is served,
/// through the ledger API, the operator tool and the public artifact route.
#[tokio::test]
async fn an_archived_blocks_audit_is_served_from_its_sealed_bytes() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("sealed-a").await?;
        let root = tempfile::tempdir()?;
        let landed = land_block(&ledger, 1445).await?;
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        let watermark = move_horizon_past_p0(&ledger.pool).await?;
        ensure!(watermark >= p0_upper - 1, "the rollup sweep stopped at {watermark}");

        // Everything but the seal is clear, and the seal is named.
        let report = archive::plan(&ledger, &retention(0)).await?;
        let p0 = entry(&report, P0);
        ensure!(
            p0.blockers.len() == 1 && condition(p0, "audits_sealed").status == "blocked",
            "unexpected blockers before the seal: {:?}",
            p0.blockers
        );
        let error = archive::detach(&ledger, P0, &retention(0))
            .await
            .expect_err("detached an unsealed partition")
            .to_string();
        ensure!(error.contains("seal"), "{error}");

        let sealed = archive::seal(&ledger, P0).await?;
        ensure!(
            sealed["sealed_now"] == 1
                && sealed["unsealed_remaining"] == 0
                && sealed["sealed_bytes"].as_i64().unwrap_or(0) > 0,
            "the seal did not store the artifact: {sealed}"
        );
        let report = archive::plan(&ledger, &retention(0)).await?;
        ensure!(
            report.eligible.contains(&P0.to_owned()),
            "the partition is still blocked: {:?}",
            entry(&report, P0)
        );

        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        let detached = archive::detach(&ledger, P0, &retention(0)).await?;
        ensure!(detached["action"] == "detached", "{detached}");
        let attached: Vec<String> = sqlx::query_scalar(
            "SELECT c.relname::text FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid WHERE i.inhparent=to_regclass('qbit_share_ledger') ORDER BY 1",
        )
        .fetch_all(&ledger.pool)
        .await?;
        ensure!(!attached.contains(&P0.to_owned()), "{P0} is still attached");
        let dropped = archive::drop_partition(&ledger, P0, root.path()).await?;
        ensure!(dropped["relation_dropped"] == true, "{dropped}");
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(P0)
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(!present, "{P0} still exists after the drop");
        let row = catalog(&ledger.pool, P0).await?;
        ensure!(
            row.try_get::<String, _>("state")? == "dropped"
                && row
                    .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("dropped_at")?
                    .is_some(),
            "the catalog does not record the drop"
        );

        // The shares the block paid on are gone; the snapshot metadata stays.
        let remaining: i64 =
            sqlx::query_scalar("SELECT count(*) FROM qbit_share_ledger WHERE share_seq<$1")
                .bind(p0_upper)
                .fetch_one(&ledger.pool)
                .await?;
        ensure!(remaining == 0, "{remaining} archived shares are still online");
        let snapshots: i64 =
            sqlx::query_scalar("SELECT count(*) FROM qbit_prism_audit_snapshots")
                .fetch_one(&ledger.pool)
                .await?;
        ensure!(snapshots >= 1, "the snapshot metadata row was removed");

        // Every reader still serves the block, with its advertised digest.
        let served = audit_canonical_bytes(&ledger.pool, &landed.block_hash)
            .await?
            .context("the archived block serves no canonical bytes")?;
        ensure!(
            served == landed.canonical,
            "the served canonical bytes differ from the artifact the block committed to"
        );
        ensure!(
            hex::encode(Sha256::digest(&served)) == landed.audit_bundle_sha256,
            "the served bytes do not hash to the advertised audit_bundle_sha256"
        );
        let hydrated = ledger
            .audit_bundle(&landed.block_hash)
            .await?
            .context("the archived block serves no logical body")?;
        ensure!(
            hydrated == landed.logical,
            "the hydrated body differs from the artifact the block committed to"
        );
        audit_completeness(&ledger.pool).await?.require_complete()?;

        // The public API: the artifact route serves the exact bytes and the
        // bundle route serves the same body.
        let (app, rpc) = api(&ledger.pool).await?;
        let (status, bytes) = raw(
            &app,
            &format!("/public/v1/artifacts/{}", landed.audit_bundle_sha256),
        )
        .await;
        ensure!(status == StatusCode::OK, "artifact route: {status}");
        ensure!(
            bytes == landed.canonical,
            "the artifact route served {} bytes, not the {} the block committed to",
            bytes.len(),
            landed.canonical.len()
        );
        let (status, bundle) = json(
            &app,
            &format!("/audit/blocks/{}/bundle", landed.block_hash),
        )
        .await;
        ensure!(status == StatusCode::OK, "bundle route: {status} {bundle}");
        ensure!(
            bundle["audit_bundle"] == landed.logical
                && bundle["audit_bundle_sha256"] == serde_json::json!(landed.audit_bundle_sha256),
            "the bundle route served a different body"
        );
        rpc.abort();
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// A restore rebuilds the partition byte for byte, with the shape the ledger
/// would have created, and `--attach` puts it back in front of every reader.
#[tokio::test]
async fn restore_rebuilds_the_partition_and_attach_returns_it_to_the_parent() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("restore-a").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 1, 250, 7, "server-a", 7200.0).await?;
        move_horizon_past_p0(&ledger.pool).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        archive::seal(&ledger, P0).await?;
        // EP-ERRORS: a run whose DETACH succeeded and whose catalog update did
        // not is repaired by the next run, which reads pg_inherits as the
        // truth rather than detaching a second time.
        sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0} CONCURRENTLY"
        ))
        .execute(&ledger.pool)
        .await?;
        let reconciled = archive::detach(&ledger, P0, &retention(0)).await?;
        ensure!(
            reconciled["action"] == "reconciled",
            "an interrupted detach was not reconciled: {reconciled}"
        );
        ensure!(
            catalog(&ledger.pool, P0).await?.try_get::<String, _>("state")? == "detached",
            "the catalog was not brought in line with pg_inherits"
        );
        archive::drop_partition(&ledger, P0, root.path()).await?;
        let disk = read_archive(&ledger, P0).await?;
        let manifest_path = PathBuf::from(catalog(&ledger.pool, P0).await?.try_get::<String, _>("archive_uri")?);
        // Every row node A's: the archive is 3.0's v1, byte for byte.
        ensure!(manifest_schema(&manifest_path)? == archive::ARCHIVE_SCHEMA_V1);

        // Restored, not attached: the same rows, the same digest, the shape
        // qbit_prism_share_partition_create builds.
        let restored = archive::restore(&ledger, &manifest_path, root.path(), false).await?;
        ensure!(
            restored["row_count"] == 250
                && restored["rows_sha256"] == serde_json::json!(disk.rows_sha256),
            "the restored partition does not re-stream to the archived digest: {restored}"
        );
        let shape = sqlx::query(
            "SELECT (SELECT count(*) FROM pg_index WHERE indrelid=to_regclass($1))::bigint AS indexes,\
             (SELECT count(*) FROM pg_trigger WHERE tgrelid=to_regclass($1) AND NOT tgisinternal)::bigint AS triggers,\
             (SELECT count(*) FROM pg_constraint WHERE conrelid=to_regclass($1) AND conname=$1||'_bound')::bigint AS bound,\
             (SELECT count(*) FROM pg_constraint WHERE conrelid=to_regclass($1) AND conname=$1||'_share_id_key')::bigint AS unique_share_id,\
             (SELECT count(*) FROM pg_inherits WHERE inhrelid=to_regclass($1))::bigint AS parents",
        )
        .bind(P0)
        .fetch_one(&ledger.pool)
        .await?;
        ensure!(
            shape.try_get::<i64, _>("indexes")? == 7,
            "the restored partition has {} indexes, not the release set of six and 031's",
            shape.try_get::<i64, _>("indexes")?
        );
        ensure!(
            shape.try_get::<i64, _>("triggers")? == 1
                && shape.try_get::<i64, _>("bound")? == 1
                && shape.try_get::<i64, _>("unique_share_id")? == 1,
            "the restored partition is missing its trigger, bound or share_id uniqueness"
        );
        ensure!(
            shape.try_get::<i64, _>("parents")? == 0,
            "the restore attached the partition without being asked to"
        );
        // Nothing that lives in the parent sees it yet.
        let online: i64 =
            sqlx::query_scalar("SELECT count(*) FROM qbit_share_ledger WHERE share_seq<=250")
                .fetch_one(&ledger.pool)
                .await?;
        ensure!(online == 0, "an unattached restore is visible through the parent");
        // The immutability trigger is live on the restored table.
        let error = sqlx::query(&format!("DELETE FROM {P0} WHERE share_seq=1"))
            .execute(&ledger.pool)
            .await
            .expect_err("the restored partition accepted a DELETE")
            .to_string();
        ensure!(error.contains("immutable"), "{error}");
        // A second restore refuses rather than adopting the relation.
        let error = archive::restore(&ledger, &manifest_path, root.path(), false)
            .await
            .expect_err("restored over an existing relation")
            .to_string();
        ensure!(error.contains("already holds that name"), "{error}");

        sqlx::raw_sql(&format!("DROP TABLE {P0}"))
            .execute(&ledger.pool)
            .await?;
        // A self-consistent archive with matching bounds is not sufficient:
        // only the catalog's copy of record may return a departed partition.
        sqlx::query("UPDATE qbit_prism_share_partitions SET archive_manifest_sha256=$2 WHERE partition_name=$1")
            .bind(P0)
            .bind("ab".repeat(32))
            .execute(&ledger.pool)
            .await?;
        let error = archive::restore(&ledger, &manifest_path, root.path(), true)
            .await
            .expect_err("re-attached an archive other than the catalog's copy of record")
            .to_string();
        ensure!(error.contains("catalog records another archive as the copy of record"), "{error}");
        let absent: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NULL")
            .bind(P0)
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(absent, "a refused re-attach did not roll back the restored table");
        let row = catalog(&ledger.pool, P0).await?;
        ensure!(
            row.try_get::<String, _>("state")? == "dropped"
                && row.try_get::<String, _>("archive_manifest_sha256")? == "ab".repeat(32),
            "a refused re-attach changed the catalog"
        );
        sqlx::query("UPDATE qbit_prism_share_partitions SET archive_manifest_sha256=$2 WHERE partition_name=$1")
            .bind(P0)
            .bind(&disk.manifest_sha256)
            .execute(&ledger.pool)
            .await?;
        let restored = archive::restore(&ledger, &manifest_path, root.path(), true).await?;
        ensure!(restored["attached"] == true, "{restored}");
        let online: i64 =
            sqlx::query_scalar("SELECT count(*) FROM qbit_share_ledger WHERE share_seq<=250")
                .fetch_one(&ledger.pool)
                .await?;
        ensure!(online == 250, "the re-attached partition holds {online} rows, not 250");
        let oldest: Option<i64> = sqlx::query_scalar(
            "SELECT min(share_seq) FROM qbit_prism_window(clock_timestamp(),1000000000::numeric)",
        )
        .fetch_one(&ledger.pool)
        .await?;
        ensure!(
            oldest == Some(1),
            "the payout window does not reach the re-attached rows: {oldest:?}"
        );
        let range: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM qbit_share_ledger WHERE share_seq BETWEEN 100 AND 200",
        )
        .fetch_one(&ledger.pool)
        .await?;
        ensure!(range == 101, "a range read returned {range} rows, not 101");
        let row = catalog(&ledger.pool, P0).await?;
        ensure!(
            row.try_get::<String, _>("state")? == "attached"
                && row
                    .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("detached_at")?
                    .is_none()
                && row
                    .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("dropped_at")?
                    .is_none(),
            "the catalog was not returned to the attached state"
        );
        // The restore never moves the sequence live appends draw from.
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        let next: i64 = sqlx::query_scalar("SELECT qbit_prism_share_next_seq()")
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(
            next == p0_upper + 5,
            "the restore moved the share sequence to {next}"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

fn manifest_schema(path: &std::path::Path) -> Result<String> {
    let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(path)?)?;
    manifest["schema"]
        .as_str()
        .map(str::to_owned)
        .context("the manifest names no schema")
}

/// A partition holding a dual writer's peer rows (migration 027's
/// `origin_node`) archives as v2, which carries each row's origin, and
/// restores every row under the node that originated it, not the restoring
/// database's own: standalone, and imported with its header mappings into a
/// database personalised as the other node.
#[tokio::test]
async fn a_v2_archive_restores_each_rows_origin() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("restore-origin").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 1, 200, 7, "server-a", 7200.0).await?;
        sqlx::query(
            "INSERT INTO qbit_share_ledger(share_seq,share_id,miner_id,payout_order_key,p2mr_program,\
             share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,\
             accepted,writer_id,writer_epoch,origin_node) \
             SELECT i,'peer:'||i::text,'m','k',decode(repeat('ab',32),'hex'),7,1000,100,'job-b',\
             statement_timestamp()-interval '2 hours',1700000000,statement_timestamp()-interval '2 hours',\
             true,'node-b',0,1 FROM generate_series(201::bigint,250::bigint) AS g(i)",
        )
        .execute(&ledger.pool)
        .await?;
        move_horizon_past_p0(&ledger.pool).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        archive::seal(&ledger, P0).await?;
        archive::detach(&ledger, P0, &retention(0)).await?;
        archive::drop_partition(&ledger, P0, root.path()).await?;
        let manifest_path = PathBuf::from(catalog(&ledger.pool, P0).await?.try_get::<String, _>("archive_uri")?);
        ensure!(manifest_schema(&manifest_path)? == archive::ARCHIVE_SCHEMA_V2);
        let restored = archive::restore(&ledger, &manifest_path, root.path(), false).await?;
        ensure!(restored["row_count"] == 250, "{restored}");
        let origins: Vec<(i16, i64)> = sqlx::query_as(&format!(
            "SELECT origin_node,count(*) FROM {P0} GROUP BY origin_node ORDER BY origin_node"
        ))
        .fetch_all(&ledger.pool)
        .await?;
        ensure!(origins == [(0, 200), (1, 50)], "restored origins: {origins:?}");

        // Imported, attached, into a database personalised as node B: every
        // row and every rebuilt header mapping keeps its own origin, not the
        // destination's default.
        sqlx::raw_sql(&format!(
            "DROP TABLE {P0}; DELETE FROM qbit_prism_share_partitions WHERE partition_name='{P0}'; \
             DELETE FROM qbit_prism_share_hashes; DELETE FROM qbit_prism_rejected_share_ids; \
             UPDATE qbit_hashrate_rollup_progress SET last_share_seq=0; \
             ALTER TABLE qbit_share_ledger ALTER COLUMN origin_node SET DEFAULT 1; \
             ALTER TABLE qbit_prism_share_hashes ALTER COLUMN origin_node SET DEFAULT 1"
        ))
        .execute(&ledger.pool)
        .await?;
        let imported = archive::restore(&ledger, &manifest_path, root.path(), true).await?;
        ensure!(imported["attached"] == true, "{imported}");
        let origins: Vec<(i16, i64)> = sqlx::query_as(
            "SELECT origin_node,count(*) FROM qbit_share_ledger WHERE share_seq<=250 GROUP BY origin_node ORDER BY origin_node",
        )
        .fetch_all(&ledger.pool)
        .await?;
        ensure!(origins == [(0, 200), (1, 50)], "imported origins: {origins:?}");
        let (mismatched, peer_mappings): (i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE h.origin_node<>l.origin_node),count(*) FILTER (WHERE h.origin_node=1) \
             FROM qbit_prism_share_hashes h JOIN qbit_share_ledger l USING (share_id)",
        )
        .fetch_one(&ledger.pool)
        .await?;
        ensure!(
            mismatched == 0 && peer_mappings == 50,
            "{mismatched} mappings differ from their share's origin; {peer_mappings} are node B's"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// A lost, never-archived partition has a catalog row but no proof that an
/// external archive is its history. It must not bypass the import safeguards.
#[tokio::test]
async fn restore_refuses_reattachment_without_a_recorded_manifest() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("restore-untrusted-catalog").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 10, 12, 7, "archive-history", 7200.0).await?;
        let (_, upper) = bounds(&ledger.pool, P0).await?;
        set_sequence(&ledger.pool, upper - 1).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        let manifest_path = PathBuf::from(
            catalog(&ledger.pool, P0).await?.try_get::<String, _>("archive_uri")?,
        );
        // Model the destination's lost partition with its original, never-
        // archived catalog entry and a sequence behind the external archive.
        sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0}; DROP TABLE {P0}; \
             DELETE FROM qbit_prism_share_partitions WHERE partition_name='{P0}'"
        ))
        .execute(&ledger.pool)
        .await?;
        sqlx::query("INSERT INTO qbit_prism_share_partitions(partition_name,lower_seq,upper_seq) VALUES($1,NULL,$2)")
            .bind(P0).bind(upper).execute(&ledger.pool).await?;
        set_sequence(&ledger.pool, 1).await?;
        let error = archive::restore(&ledger, &manifest_path, root.path(), true)
            .await
            .expect_err("re-attached an archive without a recorded manifest digest")
            .to_string();
        ensure!(error.contains("catalog has no recorded archive manifest digest") && error.contains("without --attach"), "{error}");
        let unchanged: bool = sqlx::query_scalar(
            "SELECT to_regclass($1) IS NULL \
             AND EXISTS(SELECT 1 FROM qbit_prism_share_partitions \
                        WHERE partition_name=$1 AND state='attached' AND archive_manifest_sha256 IS NULL) \
             AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_hashes) \
             AND qbit_prism_share_next_seq()=2",
        )
        .bind(P0).fetch_one(&ledger.pool).await?;
        ensure!(unchanged, "refused untrusted re-attachment changed the destination");
        let inspected = archive::restore(&ledger, &manifest_path, root.path(), false).await?;
        ensure!(inspected["attached"] == false && inspected["row_count"] == 3, "{inspected}");
        Ok(ledger)
    }.await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// Importing history also imports its global replay protection; conflicting
/// destination mappings must leave both the archive and that protection intact.
#[tokio::test]
async fn restore_import_rebuilds_hashes_and_rejects_conflicting_credits() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("restore-import").await?;
        let root = tempfile::tempdir()?;
        let original = ledger.append(share(10), None).await?.share;
        // More than one restore batch: a conflict in the later batch must
        // roll back earlier mappings, and a later legacy duplicate must reuse
        // the first batch's canonical mapping.
        insert_shares(&ledger.pool, 20, 600, 1, "archive-history", 7200.0).await?;
        set_sequence(&ledger.pool, 600).await?;
        let mut uppercase = share(11);
        uppercase.share_id = uppercase.share_id.to_uppercase();
        let uppercase = ledger.append(uppercase, None).await?.share;
        let mut fallback = share(12);
        fallback.share_id = "legacy-worker:é-without-a-header".into();
        let fallback = ledger.append(fallback, None).await?.share;
        // A legacy archive can contain two worker-scoped IDs for one header.
        // Both rows must survive, with just one global mapping for the header.
        let mut legacy = original.clone();
        legacy.share_id = format!("legacy-worker:{:064x}", 10);
        legacy.share_seq = 1000;
        sqlx::query(
            "INSERT INTO qbit_share_ledger(share_seq,share_id,miner_id,payout_order_key,\
             p2mr_program,share_difficulty,network_difficulty,template_height,job_id,\
             job_issued_at,ntime,accepted_at,accepted,reject_reason,credit_policy,writer_id,writer_epoch) \
             SELECT 1000,$1,miner_id,payout_order_key,p2mr_program,share_difficulty,network_difficulty,\
             template_height,job_id,job_issued_at,ntime,accepted_at,accepted,reject_reason,\
             credit_policy,writer_id,writer_epoch FROM qbit_share_ledger WHERE share_seq=$2",
        )
        .bind(&legacy.share_id)
        .bind(i64::try_from(original.share_seq)?)
        .execute(&ledger.pool)
        .await?;
        // The fixture's eleventh row is rejected and must not reserve a hash.
        insert_shares(&ledger.pool, 11, 11, 1, "rejected", 7200.0).await?;
        let (_, upper) = bounds(&ledger.pool, P0).await?;
        set_sequence(&ledger.pool, upper - 1).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        let manifest_path = PathBuf::from(
            catalog(&ledger.pool, P0).await?.try_get::<String, _>("archive_uri")?,
        );
        // Remove the source partition and its metadata to exercise an import
        // with no catalog entry, rather than a restore of recorded history.
        sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0}; DROP TABLE {P0}; \
             DELETE FROM qbit_prism_share_partitions WHERE partition_name='{P0}'; \
             DELETE FROM qbit_prism_share_hashes"
        ))
        .execute(&ledger.pool)
        .await?;

        archive::restore(&ledger, &manifest_path, root.path(), false).await?;
        let hashes: i64 = sqlx::query_scalar("SELECT count(*) FROM qbit_prism_share_hashes")
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(hashes == 0, "a standalone restore reserved global hashes");
        sqlx::raw_sql(&format!("DROP TABLE {P0}"))
            .execute(&ledger.pool)
            .await?;

        let header = format!("{:064x}", 11);
        let conflict = format!("another-worker:{header}");
        let mut writer = ledger.pool.begin().await?;
        let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *writer)
            .await?;
        sqlx::query("INSERT INTO qbit_prism_share_hashes(header_hash,share_id) VALUES($1,$2)")
            .bind(&header)
            .bind(&conflict)
            .execute(&mut *writer)
            .await?;
        // Observe the unique-index wait, then let the competing credit commit.
        // A preflight query followed by ON CONFLICT DO NOTHING would miss it.
        let (imported, written) = tokio::join!(
            archive::restore(&ledger, &manifest_path, root.path(), true),
            async {
                let waiting = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        let blocked: bool = sqlx::query_scalar(
                            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))",
                        )
                        .bind(writer_pid)
                        .fetch_one(&db.admin)
                        .await?;
                        if blocked {
                            return Ok::<(), anyhow::Error>(());
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await;
                writer.commit().await?;
                waiting.context("the import never waited for the competing credit")??;
                Ok::<(), anyhow::Error>(())
            }
        );
        written?;
        let error = imported
            .expect_err("imported an archive whose header was credited to another worker")
            .to_string();
        ensure!(error.contains("global share hash conflict"), "{error}");
        let absent: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NULL")
            .bind(P0)
            .fetch_one(&ledger.pool)
            .await?;
        let catalog_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM qbit_prism_share_partitions WHERE partition_name=$1",
        )
        .bind(P0)
        .fetch_one(&ledger.pool)
        .await?;
        let mappings: Vec<(String, String)> =
            sqlx::query_as("SELECT header_hash,share_id FROM qbit_prism_share_hashes")
                .fetch_all(&ledger.pool)
                .await?;
        ensure!(
            absent && catalog_rows == 0 && mappings == vec![(header.clone(), conflict)],
            "the refused import did not roll back its table, catalog and hash changes"
        );
        let rejected_ids: i64 = sqlx::query_scalar("SELECT count(*) FROM qbit_prism_rejected_share_ids")
            .fetch_one(&ledger.pool).await?;
        ensure!(rejected_ids == 0, "the refused import retained rejected IDs");

        sqlx::query("UPDATE qbit_prism_share_hashes SET share_id=$2 WHERE header_hash=$1")
            .bind(&header)
            .bind(&uppercase.share_id)
            .execute(&ledger.pool)
            .await?;
        let error = archive::restore(&ledger, &manifest_path, root.path(), true).await
            .expect_err("imported an archive whose share ID was already credited").to_string();
        ensure!(error.contains("global share ID conflict"), "{error}");
        // Only a fresh import with no prior credit can rebuild its mappings.
        sqlx::query("DELETE FROM qbit_prism_share_hashes WHERE header_hash=$1")
            .bind(&header).execute(&ledger.pool).await?;
        let restored = archive::restore(&ledger, &manifest_path, root.path(), true).await?;
        ensure!(restored["attached"] == true && restored["row_count"] == 586, "{restored}");
        let mut expected = vec![
            (format!("{:064x}", 10), original.share_id.clone()),
            (header, uppercase.share_id.clone()),
            (hex::encode(Sha256::digest(fallback.share_id.as_bytes())), fallback.share_id.clone()),
        ];
        expected.sort();
        let mappings: Vec<(String, String)> = sqlx::query_as(
            "SELECT header_hash,share_id FROM qbit_prism_share_hashes \
             WHERE header_hash=ANY($1) ORDER BY header_hash",
        )
        .bind(expected.iter().map(|(hash, _)| hash.clone()).collect::<Vec<_>>())
        .fetch_all(&ledger.pool)
        .await?;
        ensure!(mappings == expected, "imported hash mappings differ: {mappings:?}");
        let hashes: i64 = sqlx::query_scalar("SELECT count(*) FROM qbit_prism_share_hashes")
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(hashes == 531, "expected one mapping per accepted header, got {hashes}");
        for replay in [original.clone(), uppercase, fallback, legacy] {
            let replayed = ledger.append(replay.clone(), None).await?;
            ensure!(!replayed.inserted && replayed.share == replay, "replay changed {replay:?}");
        }
        let mut duplicate = original;
        duplicate.share_id = format!("new-worker:{:064x}", 10);
        let error = ledger.append(duplicate, None).await
            .expect_err("credited an imported header under a new worker")
            .to_string();
        ensure!(error.contains("duplicate-share"), "{error}");
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// Empty imports still reserve a range in the archive chain. A renamed or
/// narrower archive cannot occupy the bounds of detached or dropped history.
#[tokio::test]
async fn restore_import_rejects_overlapping_cataloged_bounds() -> Result<()> {
    for (partition, state) in [
        (P0, "detached"),
        (P0, "dropped"),
        (P1, "detached"),
        (P1, "dropped"),
    ] {
        let Some(db) = Database::open().await? else {
            return Ok(());
        };
        let result = async {
            let ledger = db.ledger("restore-overlapping-bounds").await?;
            let root = tempfile::tempdir()?;
            let (lower, upper) = bounds(&ledger.pool, partition).await?;
            set_sequence(&ledger.pool, upper - 1).await?;
            for name in if partition == P0 { vec![P0] } else { vec![P0, P1] } {
                archive::archive(&ledger, name, root.path(), false, "operator-a").await?;
                archive::verify(&ledger, name, root.path()).await?;
            }
            let recorded = catalog(&ledger.pool, partition).await?;
            let manifest_path = PathBuf::from(recorded.try_get::<String, _>("archive_uri")?);
            let manifest: archive::ArchiveManifest = serde_json::from_slice(&std::fs::read(&manifest_path)?)?;
            sqlx::raw_sql(&format!("ALTER TABLE qbit_share_ledger DETACH PARTITION {partition}"))
                .execute(&ledger.pool).await?;
            if state == "dropped" {
                sqlx::raw_sql(&format!("DROP TABLE {partition}"))
                    .execute(&ledger.pool).await?;
            }
            sqlx::query("UPDATE qbit_prism_share_partitions SET state=$1,detached_at=clock_timestamp(),dropped_at=CASE WHEN $1='dropped' THEN clock_timestamp() END WHERE partition_name=$2")
                .bind(state).bind(partition).execute(&ledger.pool).await?;
            let imported_name = "qbit_share_ledger_p99";
            let import_path = manifest_path.with_file_name("import-manifest.json");
            for (import_lower, import_upper) in [(lower, upper), (Some(lower.unwrap_or(0) + 1), upper - 1)] {
                let mut imported = manifest.clone();
                imported.partition_name = imported_name.into();
                imported.lower_seq = import_lower;
                imported.upper_seq = import_upper;
                imported.previous_upper_seq = import_lower;
                std::fs::write(&import_path, imported.canonical()?.0)?;
                let error = archive::restore(&ledger, &import_path, root.path(), true).await
                    .expect_err("imported a range reserved by departed catalog history").to_string();
                ensure!(error.contains("overlap cataloged partition") && error.contains(partition), "{error}");
                let unchanged: bool = sqlx::query_scalar(
                    "SELECT to_regclass($1) IS NULL \
                     AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_partitions WHERE partition_name=$1) \
                     AND EXISTS(SELECT 1 FROM qbit_prism_share_partitions \
                                WHERE partition_name=$2 AND state=$3 AND archive_manifest_sha256=$4) \
                     AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_hashes) \
                     AND qbit_prism_share_next_seq()=$5",
                )
                .bind(imported_name).bind(partition).bind(state)
                .bind(recorded.try_get::<String, _>("archive_manifest_sha256")?).bind(upper)
                .fetch_one(&ledger.pool).await?;
                ensure!(unchanged, "refused overlapping import changed the destination");
            }
            let inspected = archive::restore(&ledger, &import_path, root.path(), false).await?;
            ensure!(inspected["attached"] == false && inspected["row_count"] == 0, "{inspected}");
            if state == "dropped" {
                let restored = archive::restore(&ledger, &manifest_path, root.path(), true).await?;
                ensure!(restored["attached"] == true, "recorded reattachment was refused: {restored}");
            }
            Ok(ledger)
        }.await;
        match result {
            Ok(ledger) => db.close(vec![ledger]).await?,
            Err(error) => {
                db.close(Vec::new()).await?;
                return Err(error);
            }
        }
    }
    Ok(())
}

/// Verification cannot publish permission to detach while an append still
/// relies on a registry lookup made before the rejected IDs were retained.
#[tokio::test]
async fn verification_drains_appends_after_retaining_rejected_ids() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("registry-fence-a").await?;
        let verifier = db.ledger("registry-fence-b").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 11, 11, 1, "legacy", 7200.0).await?;
        let (_, upper) = bounds(&ledger.pool, P0).await?;
        set_sequence(&ledger.pool, upper - 1).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        // Pause after verify's initial append drain and live comparison, but
        // before its registry insert can become visible to another session.
        sqlx::raw_sql(
            "CREATE FUNCTION pause_rejected_registry() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM pg_advisory_xact_lock(4194039967); RETURN NEW; END $$;
             CREATE TRIGGER pause_rejected_registry BEFORE INSERT ON qbit_prism_rejected_share_ids
             FOR EACH ROW EXECUTE FUNCTION pause_rejected_registry()",
        ).execute(&ledger.pool).await?;
        let mut blocker = db.admin.begin().await?;
        let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker).await?;
        sqlx::query("SELECT pg_advisory_xact_lock(4194039967)")
            .execute(&mut *blocker).await?;
        let verifying = tokio::spawn(async move {
            let result = archive::verify(&verifier, P0, root.path()).await;
            (verifier, result)
        });
        let verifier_pid = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let pid: Option<i32> = sqlx::query_scalar(
                    "SELECT pid FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)) LIMIT 1",
                ).bind(blocker_pid).fetch_optional(&db.admin).await?;
                if let Some(pid) = pid {
                    return Ok::<_, anyhow::Error>(pid);
                }
                ensure!(!verifying.is_finished(), "verify never reached ID retention");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.context("verify did not pause before retaining IDs")??;
        let mut writer = ledger.pool.begin().await?;
        let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *writer).await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(0x505249534d000002_i64).execute(&mut *writer).await?;
        let absent: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM qbit_prism_rejected_share_ids)")
            .fetch_one(&mut *writer).await?;
        ensure!(absent, "the simulated append already saw the rejected ID");
        blocker.commit().await?;
        let waiting = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let blocked: bool = sqlx::query_scalar("SELECT $1=ANY(pg_blocking_pids($2))")
                    .bind(writer_pid).bind(verifier_pid).fetch_one(&db.admin).await?;
                if blocked {
                    return Ok::<_, anyhow::Error>(());
                }
                ensure!(!verifying.is_finished(), "verification published before the old registry reader finished");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await;
        writer.commit().await?;
        let (verifier, verified) = verifying.await?;
        waiting.context("verification never fenced the old registry reader")??;
        verified?;
        let retained: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM qbit_prism_rejected_share_ids WHERE share_seq=11) \
             AND (SELECT archive_verified_at IS NOT NULL FROM qbit_prism_share_partitions WHERE partition_name=$1)",
        ).bind(P0).fetch_one(&ledger.pool).await?;
        ensure!(retained, "verification and rejected ID retention did not commit together");
        Ok(vec![ledger, verifier])
    }.await;
    match result {
        Ok(ledgers) => db.close(ledgers).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// Rejected IDs survive retention without reserving their header as credited.
/// Imported rejected rows can live beyond the release partition's bounds.
#[tokio::test]
async fn rejected_share_ids_survive_detach_drop_and_restore() -> Result<()> {
    for imported in [false, true] {
        let Some(db) = Database::open().await? else {
            return Ok(());
        };
        let result = async {
            let ledger = db.ledger("rejected-retention").await?;
            let root = tempfile::tempdir()?;
            let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
            let partition = if imported { P1 } else { P0 };
            if imported {
                set_sequence(&ledger.pool, p0_upper - 1).await?;
                archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
                archive::verify(&ledger, P0, root.path()).await?;
            }
            let original = share(11);
            let seq = if imported { p0_upper } else { 1 };
            sqlx::query(
                "INSERT INTO qbit_share_ledger(share_seq,share_id,miner_id,payout_order_key,\
                 p2mr_program,share_difficulty,network_difficulty,template_height,job_id,\
                 job_issued_at,ntime,accepted_at,accepted,reject_reason,writer_id,writer_epoch) \
                 VALUES($1,$2,'miner','miner',decode(repeat('11',32),'hex'),1,100,100,'job',\
                 to_timestamp(0.001),1800000000,to_timestamp(1),false,'stale-job','legacy',0)",
            )
            .bind(seq).bind(&original.share_id).execute(&ledger.pool).await?;
            let rejected_row: Value = sqlx::query_scalar("SELECT to_jsonb(s) FROM qbit_share_ledger s WHERE share_id=$1")
                .bind(&original.share_id).fetch_one(&ledger.pool).await?;
            let (_, upper) = bounds(&ledger.pool, partition).await?;
            set_sequence(&ledger.pool, upper - 1).await?;
            archive::archive(&ledger, partition, root.path(), false, "operator-a").await?;
            let manifest_path = PathBuf::from(
                catalog(&ledger.pool, partition).await?.try_get::<String, _>("archive_uri")?,
            );
            if imported {
                // Simulate an external archive: no earlier verification or ID
                // registration exists in the destination.
                sqlx::raw_sql(&format!(
                    "ALTER TABLE qbit_share_ledger DETACH PARTITION {partition}; \
                     DROP TABLE {partition}; \
                     DELETE FROM qbit_prism_share_partitions WHERE partition_name='{partition}'"
                )).execute(&ledger.pool).await?;
                archive::restore(&ledger, &manifest_path, root.path(), true).await?;
                // Move the bounded probe beyond this nonlegacy import.
                set_sequence(&ledger.pool, upper + 3 * p0_upper).await?;
                qbit_prism_server::partitions::ensure(&ledger.pool).await?;
                ensure!(!ledger.append(original.clone(), None).await?.inserted,
                    "credited an imported rejected ID below the probe floor");
                archive::archive(&ledger, partition, root.path(), false, "operator-a").await?;
            }
            advance_rollups(&ledger.pool).await?;
            archive::seal(&ledger, partition).await?;
            if !imported {
                // ID retention and verification must commit together. A
                // conflicting registry entry cannot leave a verification.
                sqlx::query("INSERT INTO qbit_prism_rejected_share_ids(share_id,share_seq) VALUES($1,$2)")
                    .bind(&original.share_id).bind(seq + 1).execute(&ledger.pool).await?;
                let error = archive::verify(&ledger, partition, root.path()).await
                    .expect_err("verified conflicting rejected history").to_string();
                ensure!(error.contains("global share ID conflict"), "{error}");
                ensure!(catalog(&ledger.pool, partition).await?
                    .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("archive_verified_at")?.is_none(),
                    "failed ID retention left the partition verified");
                sqlx::query("DELETE FROM qbit_prism_rejected_share_ids WHERE share_id=$1")
                    .bind(&original.share_id).execute(&ledger.pool).await?;
            }
            archive::verify(&ledger, partition, root.path()).await?;
            archive::verify(&ledger, partition, root.path()).await?;
            archive::detach(&ledger, partition, &retention(0)).await?;
            for dropped in [false, true] {
                if dropped {
                    archive::drop_partition(&ledger, partition, root.path()).await?;
                }
                let error = ledger.append(original.clone(), None).await
                    .expect_err("credited a rejected ID after its partition departed").to_string();
                ensure!(error.contains("duplicate-share"), "{error}");
                let unchanged: bool = sqlx::query_scalar(
                    "SELECT NOT EXISTS(SELECT 1 FROM qbit_share_ledger WHERE share_id=$1) \
                     AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_hashes WHERE share_id=$1)",
                ).bind(&original.share_id).fetch_one(&ledger.pool).await?;
                ensure!(unchanged, "a rejected replay changed the ledger or header credits");
            }
            // A foreign archive cannot move a retained rejected ID to a new
            // range, whether it labels the replay accepted or rejected.
            let replay_partition = if imported { P2 } else { P1 };
            let (replay_lower, replay_upper) = bounds(&ledger.pool, replay_partition).await?;
            for accepted in [false, true] {
                // Restore the empty destination leaf after the previous
                // iteration removed it to simulate a fresh external import.
                if accepted {
                    sqlx::query("SELECT qbit_prism_share_partition_create($1,$2,$3)")
                        .bind(replay_partition).bind(replay_lower).bind(replay_upper)
                        .execute(&ledger.pool).await?;
                }
                sqlx::query(
                    "INSERT INTO qbit_share_ledger SELECT * FROM jsonb_populate_record(\
                     NULL::qbit_share_ledger,$1::jsonb || jsonb_build_object(\
                     'share_seq',$2::bigint,'accepted',$3::boolean,\
                     'reject_reason',CASE WHEN $3 THEN NULL ELSE 'stale-job' END))",
                ).bind(&rejected_row).bind(replay_lower).bind(accepted)
                    .execute(&ledger.pool).await?;
                sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',GREATEST(qbit_prism_share_next_seq(),$1))")
                    .bind(replay_upper).execute(&ledger.pool).await?;
                archive::archive(&ledger, replay_partition, root.path(), false, "operator-a").await?;
                let replay_path = PathBuf::from(
                    catalog(&ledger.pool, replay_partition).await?.try_get::<String, _>("archive_uri")?,
                );
                sqlx::raw_sql(&format!(
                    "ALTER TABLE qbit_share_ledger DETACH PARTITION {replay_partition}; \
                     DROP TABLE {replay_partition}; \
                     DELETE FROM qbit_prism_share_partitions WHERE partition_name='{replay_partition}'"
                )).execute(&ledger.pool).await?;
                let error = archive::restore(&ledger, &replay_path, root.path(), true).await
                    .expect_err("imported a retained rejected ID in another range").to_string();
                ensure!(error.contains("global share ID conflict"), "{error}");
                let retained: i64 = sqlx::query_scalar("SELECT share_seq FROM qbit_prism_rejected_share_ids WHERE share_id=$1")
                    .bind(&original.share_id).fetch_one(&ledger.pool).await?;
                ensure!(retained == seq, "the refused import changed the retained rejected ID");
            }
            // The copy of record can return with the same ID and sequence.
            let manifest_path = PathBuf::from(
                catalog(&ledger.pool, partition).await?.try_get::<String, _>("archive_uri")?,
            );
            archive::restore(&ledger, &manifest_path, root.path(), true).await?;
            ensure!(!ledger.append(original.clone(), None).await?.inserted,
                "credited a restored rejected ID");
            let mut changed = original.clone();
            changed.share_difficulty += 1;
            let error = ledger.append(changed, None).await
                .expect_err("accepted a changed rejected payload").to_string();
            ensure!(error.contains("duplicate share_id payload mismatch"), "{error}");
            let mut other_worker = original;
            other_worker.share_id = format!("another-worker:{:064x}", 11);
            ensure!(ledger.append(other_worker, None).await?.inserted,
                "a rejected ID reserved the header across workers");
            Ok(ledger)
        }.await;
        match result {
            Ok(ledger) => db.close(vec![ledger]).await?,
            Err(error) => {
                db.close(Vec::new()).await?;
                return Err(error);
            }
        }
    }
    Ok(())
}

/// A retained global mapping is still authoritative when its original row
/// is detached or dropped. Moving that ID to a later sequence is a replay.
#[tokio::test]
async fn restore_import_rejects_ids_credited_in_departed_partitions() -> Result<()> {
    for state in ["detached", "dropped"] {
        let Some(db) = Database::open().await? else {
            return Ok(());
        };
        let result = async {
            let ledger = db.ledger("restore-departed-id").await?;
            let root = tempfile::tempdir()?;
            let original = ledger.append(share(10), None).await?.share;
            let row: Value = sqlx::query_scalar("SELECT to_jsonb(s) FROM qbit_share_ledger s WHERE share_id=$1")
                .bind(&original.share_id).fetch_one(&ledger.pool).await?;
            let watermark = advance_rollups(&ledger.pool).await?;
            let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
            let (_, p1_upper) = bounds(&ledger.pool, P1).await?;
            set_sequence(&ledger.pool, p0_upper - 1).await?;
            archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
            archive::verify(&ledger, P0, root.path()).await?;
            sqlx::raw_sql(&format!("ALTER TABLE qbit_share_ledger DETACH PARTITION {P0}"))
                .execute(&ledger.pool).await?;
            if state == "dropped" {
                sqlx::raw_sql(&format!("DROP TABLE {P0}"))
                    .execute(&ledger.pool).await?;
            }
            sqlx::query("UPDATE qbit_prism_share_partitions SET state=$1,detached_at=clock_timestamp(),dropped_at=CASE WHEN $1='dropped' THEN clock_timestamp() END WHERE partition_name=$2")
                .bind(state).bind(P0).execute(&ledger.pool).await?;
            // Build an external archive that reuses the credited ID above
            // the rollup watermark, in a non-overlapping partition range.
            sqlx::query(
                "INSERT INTO qbit_share_ledger SELECT * FROM jsonb_populate_record(\
                 NULL::qbit_share_ledger,$1::jsonb || jsonb_build_object('share_seq',$2::bigint))",
            )
            .bind(&row).bind(p0_upper).execute(&ledger.pool).await?;
            set_sequence(&ledger.pool, p1_upper - 1).await?;
            archive::archive(&ledger, P1, root.path(), false, "operator-a").await?;
            let manifest_path = PathBuf::from(
                catalog(&ledger.pool, P1).await?.try_get::<String, _>("archive_uri")?,
            );
            sqlx::raw_sql(&format!(
                "ALTER TABLE qbit_share_ledger DETACH PARTITION {P1}; DROP TABLE {P1}; \
                 DELETE FROM qbit_prism_share_partitions WHERE partition_name='{P1}'"
            )).execute(&ledger.pool).await?;

            let error = archive::restore(&ledger, &manifest_path, root.path(), true).await
                .expect_err("imported a share ID credited in a departed partition").to_string();
            ensure!(error.contains("global share ID conflict") && error.contains(&original.share_id), "{error}");
            let unchanged: bool = sqlx::query_scalar(
                "SELECT to_regclass($1) IS NULL \
                 AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_partitions WHERE partition_name=$1) \
                 AND NOT EXISTS(SELECT 1 FROM qbit_share_ledger WHERE share_id=$2) \
                 AND (SELECT count(*) FROM qbit_prism_share_hashes)=1 \
                 AND EXISTS(SELECT 1 FROM qbit_prism_share_hashes WHERE share_id=$2) \
                 AND (SELECT last_share_seq FROM qbit_hashrate_rollup_progress WHERE singleton)=$3 \
                 AND qbit_prism_share_next_seq()=$4",
            )
            .bind(P1).bind(&original.share_id).bind(watermark).bind(p1_upper)
            .fetch_one(&ledger.pool).await?;
            ensure!(unchanged, "refused replay changed the destination");
            let inspected = archive::restore(&ledger, &manifest_path, root.path(), false).await?;
            ensure!(inspected["attached"] == false && inspected["row_count"] == 1, "{inspected}");
            Ok(ledger)
        }.await;
        match result {
            Ok(ledger) => db.close(vec![ledger]).await?,
            Err(error) => {
                db.close(Vec::new()).await?;
                return Err(error);
            }
        }
    }
    Ok(())
}

/// Per-leaf uniqueness cannot protect an import from IDs in other leaves,
/// including rejected rows and a competing append that has not committed yet.
#[tokio::test]
async fn restore_import_rejects_duplicate_share_ids() -> Result<()> {
    for (accepted, concurrent) in [(true, false), (false, false), (true, true)] {
        let Some(db) = Database::open().await? else {
            return Ok(());
        };
        let result = async {
            let ledger = db.ledger("restore-import-id").await?;
            let root = tempfile::tempdir()?;
            let seq = if accepted { 10 } else { 11 };
            insert_shares(&ledger.pool, seq, seq, 1, "archive-history", 7200.0).await?;
            let row: Value = sqlx::query_scalar("SELECT to_jsonb(s) FROM qbit_share_ledger s WHERE share_seq=$1")
                .bind(seq)
                .fetch_one(&ledger.pool)
                .await?;
            let share_id = row["share_id"].as_str().context("missing share ID")?;
            move_horizon_past_p0(&ledger.pool).await?;
            archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
            let manifest_path = PathBuf::from(
                catalog(&ledger.pool, P0).await?.try_get::<String, _>("archive_uri")?,
            );
            sqlx::raw_sql(&format!(
                "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0}; DROP TABLE {P0}; \
                 DELETE FROM qbit_prism_share_partitions WHERE partition_name='{P0}'; \
                 DELETE FROM qbit_prism_share_hashes"
            ))
            .execute(&ledger.pool)
            .await?;

            let mut writer = ledger.pool.begin().await?;
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(0x505249534d000002_i64)
                .execute(&mut *writer)
                .await?;
            let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *writer)
                .await?;
            sqlx::query(
                "INSERT INTO qbit_share_ledger SELECT * FROM jsonb_populate_record(\
                 NULL::qbit_share_ledger,$1::jsonb || jsonb_build_object('share_seq',\
                 nextval(pg_get_serial_sequence('qbit_share_ledger','share_seq'))))",
            )
            .bind(&row)
            .execute(&mut *writer)
            .await?;
            if accepted {
                sqlx::query("INSERT INTO qbit_prism_share_hashes(header_hash,share_id) VALUES($1,$2)")
                    .bind(hex::encode(Sha256::digest(share_id.as_bytes())))
                    .bind(share_id)
                    .execute(&mut *writer)
                    .await?;
            }
            let imported = if concurrent {
                let (imported, written) = tokio::join!(
                    archive::restore(&ledger, &manifest_path, root.path(), true),
                    async {
                        let waiting = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                            loop {
                                let blocked: bool = sqlx::query_scalar(
                                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))",
                                )
                                .bind(writer_pid)
                                .fetch_one(&db.admin)
                                .await?;
                                if blocked {
                                    return Ok::<(), anyhow::Error>(());
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                            }
                        })
                        .await;
                        writer.commit().await?;
                        waiting.context("the import never waited for the competing append")??;
                        Ok::<(), anyhow::Error>(())
                    }
                );
                written?;
                imported
            } else {
                writer.commit().await?;
                archive::restore(&ledger, &manifest_path, root.path(), true).await
            };
            let error = imported
                .expect_err("imported a share ID already present in another partition")
                .to_string();
            ensure!(error.contains("duplicate share_id") && error.contains(share_id), "{error}");
            let unchanged: bool = sqlx::query_scalar(
                "SELECT to_regclass($1) IS NULL \
                 AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_partitions WHERE partition_name=$1) \
                 AND (SELECT count(*) FROM qbit_share_ledger WHERE share_id=$2)=1 \
                 AND (SELECT count(*) FROM qbit_prism_share_hashes)=$3",
            )
            .bind(P0)
            .bind(share_id)
            .bind(i64::from(accepted))
            .fetch_one(&ledger.pool)
            .await?;
            ensure!(unchanged, "the refused duplicate import changed the destination");
            // Inspection-only restore does not publish the duplicate row.
            let restored = archive::restore(&ledger, &manifest_path, root.path(), false).await?;
            ensure!(restored["attached"] == false && restored["row_count"] == 1, "{restored}");
            Ok(ledger)
        }
        .await;
        match result {
            Ok(ledger) => db.close(vec![ledger]).await?,
            Err(error) => {
                db.close(Vec::new()).await?;
                return Err(error);
            }
        }
    }
    Ok(())
}

/// New history must still be ahead of the rollup sweep. Otherwise the
/// watermark would certify rows that were never counted by this ledger.
#[tokio::test]
async fn restore_import_rejects_rows_at_or_below_the_rollup_watermark() -> Result<()> {
    for (watermark, empty) in [
        (None, false),
        (Some(9), false),
        (Some(10), false),
        (Some(20), false),
        (Some(20), true),
    ] {
        let Some(db) = Database::open().await? else {
            return Ok(());
        };
        let result = async {
            let ledger = db.ledger("restore-import-rollup").await?;
            let root = tempfile::tempdir()?;
            if !empty {
                insert_shares(&ledger.pool, 10, 12, 7, "archive-history", 7200.0).await?;
            }
            let (_, upper) = bounds(&ledger.pool, P0).await?;
            set_sequence(&ledger.pool, upper - 1).await?;
            archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
            let manifest_path = PathBuf::from(
                catalog(&ledger.pool, P0).await?.try_get::<String, _>("archive_uri")?,
            );
            sqlx::raw_sql(&format!(
                "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0}; DROP TABLE {P0}; \
                 DELETE FROM qbit_prism_share_partitions WHERE partition_name='{P0}'"
            ))
            .execute(&ledger.pool)
            .await?;
            if let Some(watermark) = watermark {
                sqlx::query("INSERT INTO qbit_hashrate_rollup_progress(singleton,last_share_seq) VALUES(true,$1)")
                    .bind(watermark)
                    .execute(&ledger.pool)
                    .await?;
            }
            let restored = archive::restore(&ledger, &manifest_path, root.path(), true).await;
            if !empty && watermark.is_some_and(|watermark| watermark >= 10) {
                let error = restored.expect_err("imported history the rollup sweep would skip").to_string();
                ensure!(error.contains("rollup watermark") && error.contains("first share sequence 10"), "{error}");
                let unchanged: bool = sqlx::query_scalar(
                    "SELECT to_regclass($1) IS NULL \
                     AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_partitions WHERE partition_name=$1) \
                     AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_hashes) \
                     AND (SELECT last_share_seq FROM qbit_hashrate_rollup_progress)=$2 \
                     AND qbit_prism_share_next_seq()=$3",
                )
                .bind(P0)
                .bind(watermark)
                .bind(upper)
                .fetch_one(&ledger.pool)
                .await?;
                ensure!(unchanged, "refused historical import changed the destination");
                let inspected = archive::restore(&ledger, &manifest_path, root.path(), false).await?;
                ensure!(inspected["attached"] == false && inspected["row_count"] == 3, "{inspected}");
            } else {
                let restored = restored?;
                ensure!(restored["attached"] == true, "{restored}");
                for _ in 0..2 {
                    advance_rollups(&ledger.pool).await?;
                    for table in ["qbit_hashrate_rollup_pool", "qbit_hashrate_rollup_miner"] {
                        let totals: Vec<(i32, i64, String)> = sqlx::query_as(&format!(
                            "SELECT grain_seconds,sum(accepted_share_count)::bigint,sum(accepted_share_difficulty)::text \
                             FROM {table} GROUP BY grain_seconds ORDER BY grain_seconds"
                        ))
                        .fetch_all(&ledger.pool)
                        .await?;
                        let expected = if empty { vec![] } else {
                            vec![(300, 2, "14".into()), (3600, 2, "14".into()), (86400, 2, "14".into())]
                        };
                        ensure!(totals == expected, "{table} did not fold imported history exactly once: {totals:?}");
                    }
                }
            }
            Ok(ledger)
        }.await;
        match result {
            Ok(ledger) => db.close(vec![ledger]).await?,
            Err(error) => {
                db.close(Vec::new()).await?;
                return Err(error);
            }
        }
    }
    Ok(())
}

/// A sweep already in flight must finish before import checks its watermark;
/// otherwise it could certify later rows while never seeing imported history.
#[tokio::test]
async fn restore_import_waits_for_an_inflight_rollup() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("restore-import-rollup-race").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 10, 12, 7, "archive-history", 7200.0).await?;
        let (_, upper) = bounds(&ledger.pool, P0).await?;
        set_sequence(&ledger.pool, upper - 1).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        let manifest_path = PathBuf::from(
            catalog(&ledger.pool, P0).await?.try_get::<String, _>("archive_uri")?,
        );
        sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0}; DROP TABLE {P0}; \
             DELETE FROM qbit_prism_share_partitions WHERE partition_name='{P0}'"
        ))
        .execute(&ledger.pool)
        .await?;
        insert_shares(&ledger.pool, upper, upper, 1, "destination", 1.0).await?;
        set_sequence(&ledger.pool, upper).await?;
        let mut sweep = ledger.pool.begin().await?;
        let sweep_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *sweep).await?;
        sqlx::query(include_str!("../src/rollups.sql"))
            .bind(50_000i64).execute(&mut *sweep).await?;
        let (restored, finished) = tokio::join!(
            archive::restore(&ledger, &manifest_path, root.path(), true),
            async {
                let waiting = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        let blocked: bool = sqlx::query_scalar(
                            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))",
                        )
                        .bind(sweep_pid).fetch_one(&db.admin).await?;
                        if blocked { return Ok::<(), anyhow::Error>(()); }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                }).await;
                sweep.commit().await?;
                waiting.context("the import did not wait for the in-flight sweep")??;
                Ok::<(), anyhow::Error>(())
            }
        );
        finished?;
        let error = restored.expect_err("imported behind a concurrently committed watermark").to_string();
        ensure!(error.contains("rollup watermark") && error.contains(&upper.to_string()), "{error}");
        let unchanged: bool = sqlx::query_scalar(
            "SELECT to_regclass($1) IS NULL \
             AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_partitions WHERE partition_name=$1) \
             AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_hashes) \
             AND (SELECT last_share_seq FROM qbit_hashrate_rollup_progress)=$2",
        )
        .bind(P0).bind(upper).fetch_one(&ledger.pool).await?;
        ensure!(unchanged, "the raced import changed the destination");
        Ok(ledger)
    }.await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// An import must not advance maintenance's covered bound past an unfilled
/// range. Refusal leaves the boundary routable once maintenance creates its
/// lead, and the same archive can then be imported adjacent to that lead.
#[tokio::test]
async fn restore_import_refuses_a_gap_above_the_attached_range() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("restore-import-gap").await?;
        let root = tempfile::tempdir()?;
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        let (p2_lower, p2_upper) = bounds(&ledger.pool, P2).await?;
        let p2_lower = p2_lower.context("p2 has no lower bound")?;
        insert_shares(
            &ledger.pool,
            p2_lower,
            p2_lower,
            1,
            "archive-history",
            7200.0,
        )
        .await?;
        set_sequence(&ledger.pool, p2_upper - 1).await?;
        for partition in [P0, P1, P2] {
            archive::archive(&ledger, partition, root.path(), false, "operator-a").await?;
            archive::verify(&ledger, partition, root.path()).await?;
        }
        let manifest_path = PathBuf::from(
            catalog(&ledger.pool, P2)
                .await?
                .try_get::<String, _>("archive_uri")?,
        );
        // Model an import into a ledger that only covers p0. The missing
        // catalog entry is what distinguishes an import from a re-attachment.
        let partitions: Vec<String> = sqlx::query_scalar(
            "SELECT partition_name FROM qbit_prism_share_partitions WHERE lower_seq IS NOT NULL",
        )
        .fetch_all(&ledger.pool)
        .await?;
        for partition in partitions {
            sqlx::raw_sql(&format!(
                "ALTER TABLE qbit_share_ledger DETACH PARTITION {partition}; DROP TABLE {partition}"
            ))
            .execute(&ledger.pool)
            .await?;
        }
        sqlx::query("DELETE FROM qbit_prism_share_partitions WHERE lower_seq IS NOT NULL")
            .execute(&ledger.pool)
            .await?;
        sqlx::query("UPDATE qbit_prism_share_partitioning SET lead_partitions=1 WHERE singleton")
            .execute(&ledger.pool)
            .await?;
        set_sequence(&ledger.pool, p0_upper - 1).await?;

        let error = archive::restore(&ledger, &manifest_path, root.path(), true)
            .await
            .expect_err("imported p2 while the range for p1 was missing")
            .to_string();
        ensure!(
            error.contains("routing gap")
                && error.contains(&p0_upper.to_string())
                && error.contains(&p2_lower.to_string()),
            "{error}"
        );
        let absent: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NULL")
            .bind(P2)
            .fetch_one(&ledger.pool)
            .await?;
        let catalog_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM qbit_prism_share_partitions")
                .fetch_one(&ledger.pool)
                .await?;
        let hashes: i64 = sqlx::query_scalar("SELECT count(*) FROM qbit_prism_share_hashes")
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(
            absent && catalog_rows == 1 && hashes == 0,
            "the refused import left a table, catalog row or global hash mapping"
        );
        let next: i64 = sqlx::query_scalar("SELECT qbit_prism_share_next_seq()")
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(
            next == p0_upper,
            "the refused import moved the sequence to {next}"
        );

        // Inspection-only restores do not affect routing and remain allowed.
        let restored = archive::restore(&ledger, &manifest_path, root.path(), false).await?;
        ensure!(restored["attached"] == false, "{restored}");
        sqlx::raw_sql(&format!("DROP TABLE {P2}"))
            .execute(&ledger.pool)
            .await?;

        let created: i32 = sqlx::query_scalar("SELECT qbit_prism_share_partition_ensure()")
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(
            created == 1,
            "maintenance created {created} partitions instead of filling p1"
        );
        let appended = ledger.append(share(700), None).await?;
        ensure!(
            appended.inserted && appended.share.share_seq == u64::try_from(p0_upper)?,
            "an append could not cross the old upper bound: {appended:?}"
        );
        // Adjacency alone is insufficient: explicit restored sequence values
        // must not collide with any value a future append can draw. Check
        // both a future row and the exact next-value boundary, with rollback.
        for next in [p0_upper + 1, p2_lower] {
            set_sequence(&ledger.pool, next - 1).await?;
            let error = archive::restore(&ledger, &manifest_path, root.path(), true)
                .await
                .expect_err("imported a row at or ahead of the destination sequence")
                .to_string();
            ensure!(
                error.contains("next share sequence")
                    && error.contains(&next.to_string())
                    && error.contains(&p2_lower.to_string()),
                "{error}"
            );
            let unchanged: bool = sqlx::query_scalar(
                "SELECT to_regclass($1) IS NULL \
                 AND NOT EXISTS(SELECT 1 FROM qbit_prism_share_partitions WHERE partition_name=$1) \
                 AND (SELECT count(*) FROM qbit_prism_share_hashes)=1 \
                 AND qbit_prism_share_next_seq()=$2",
            )
            .bind(P2)
            .bind(next)
            .fetch_one(&ledger.pool)
            .await?;
            ensure!(
                unchanged,
                "the refused future import changed the destination"
            );
        }
        set_sequence(&ledger.pool, p2_lower).await?;
        let restored = archive::restore(&ledger, &manifest_path, root.path(), true).await?;
        ensure!(
            restored["attached"] == true && restored["row_count"] == 1,
            "the now-adjacent import was refused: {restored}"
        );
        ensure!(
            bounds(&ledger.pool, P1).await?.1 == bounds(&ledger.pool, P2).await?.0.unwrap(),
            "the imported range is not adjacent to the maintenance-created partition"
        );
        let appended = ledger.append(share(701), None).await?;
        ensure!(
            appended.inserted && appended.share.share_seq == u64::try_from(p2_lower + 1)?,
            "the next append collided with imported history: {appended:?}"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// The verification is a proof at the instant it was taken. A row that lands
/// after it, whether an append that committed late or one written into the
/// standalone relation by name, is caught by the count the detach and the
/// drop each take against the archive, so no row leaves the ledger unarchived.
#[tokio::test]
async fn detach_and_drop_refuse_a_partition_that_outgrew_its_verified_archive() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("recount-a").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 1, 40, 7, "server-a", 7200.0).await?;
        move_horizon_past_p0(&ledger.pool).await?;
        archive::seal(&ledger, P0).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        let report = archive::plan(&ledger, &retention(0)).await?;
        ensure!(entry(&report, P0).eligible, "{:?}", entry(&report, P0));

        // An append that drew its share_seq before the sequence passed the
        // partition and committed only after the comparison.
        insert_shares(&ledger.pool, 41, 41, 7, "server-a", 7200.0).await?;
        let error = archive::detach(&ledger, P0, &retention(0))
            .await
            .expect_err("detached a partition holding a row its archive does not")
            .to_string();
        ensure!(
            error.contains("41 live rows") && error.contains("records 40"),
            "{error}"
        );
        let attached: Option<bool> = sqlx::query_scalar(
            "SELECT true FROM pg_inherits i WHERE i.inhrelid=to_regclass($1) AND i.inhparent=to_regclass('qbit_share_ledger')",
        )
        .bind(P0)
        .fetch_optional(&ledger.pool)
        .await?;
        ensure!(
            attached == Some(true)
                && catalog(&ledger.pool, P0).await?.try_get::<String, _>("state")? == "attached",
            "the refused detach changed something"
        );
        // Completing the DDL by hand cannot bypass the same count check
        // when the tool reconciles the catalog afterwards.
        sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0} CONCURRENTLY"
        )).execute(&ledger.pool).await?;
        let error = archive::detach(&ledger, P0, &retention(0))
            .await
            .expect_err("reconciled a partition holding a row its archive does not")
            .to_string();
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        let reattach = format!(
            "ALTER TABLE qbit_share_ledger ATTACH PARTITION {P0} FOR VALUES FROM (MINVALUE) TO ({p0_upper})"
        );
        ensure!(
            error.contains("41 live rows") && error.contains("records 40") && error.contains(&reattach),
            "{error}"
        );
        sqlx::raw_sql(&reattach).execute(&ledger.pool).await?;
        // Archiving again, and verifying again, is the recovery.
        archive::archive(&ledger, P0, root.path(), true, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        let detached = archive::detach(&ledger, P0, &retention(0)).await?;
        ensure!(detached["action"] == "detached", "{detached}");

        // A row written into the standalone relation by name, between the
        // detach and the drop, is the last thing the drop checks for.
        insert_shares_into(&ledger.pool, P0, 42, 42, 7, "server-a", 7200.0).await?;
        let error = archive::drop_partition(&ledger, P0, root.path())
            .await
            .expect_err("dropped a relation holding a row its archive does not")
            .to_string();
        ensure!(
            error.contains("holds 42 rows") && error.contains("records 41"),
            "{error}"
        );
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(P0)
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(
            present && catalog(&ledger.pool, P0).await?.try_get::<String, _>("state")? == "detached",
            "the refused drop changed something"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// A `DETACH PARTITION` run by hand after the archive was verified but before
/// the audits were sealed is the one detach the tool's own gates never saw.
/// The recovery run that reconciles the catalog with pg_inherits, and the drop
/// after it, hold the seal to the same standard as a detach: a canonical
/// artifact can be rebuilt only while the shares it paid on are still
/// attached, so recording, and then dropping, an unsealed relation would
/// leave the block without its advertised artifact. Both refuse it, both name
/// the way back, and a recorded `sealed_at` is not taken on its own: an audit
/// row that intersects the partition without its canonical bytes blocks them
/// the way it blocks a detach.
#[tokio::test]
async fn reconcile_and_drop_hold_a_hand_detached_partition_to_the_seal() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("unsealed-a").await?;
        let root = tempfile::tempdir()?;
        let landed = land_block(&ledger, 1451).await?;
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        move_horizon_past_p0(&ledger.pool).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        let reattach = format!(
            "ALTER TABLE qbit_share_ledger ATTACH PARTITION {P0} FOR VALUES FROM (MINVALUE) TO ({p0_upper})"
        );
        let detach_by_hand =
            format!("ALTER TABLE qbit_share_ledger DETACH PARTITION {P0} CONCURRENTLY");

        // Detached by hand with the block's audit unsealed: the recovery run
        // refuses to record it and names the way back.
        sqlx::raw_sql(&detach_by_hand).execute(&ledger.pool).await?;
        let error = archive::detach(&ledger, P0, &retention(0))
            .await
            .expect_err("reconciled a hand-detached partition that was never sealed")
            .to_string();
        ensure!(
            error.contains("no sealed_at")
                && error.contains(&reattach)
                && error.contains(&format!("share-archive seal {P0}")),
            "{error}"
        );
        ensure!(
            catalog(&ledger.pool, P0).await?.try_get::<String, _>("state")? == "attached",
            "the refused reconcile recorded the detach"
        );
        // The drop refuses it too, whatever the catalog says about the state.
        let error = archive::drop_partition(&ledger, P0, root.path())
            .await
            .expect_err("dropped a relation the catalog records attached")
            .to_string();
        ensure!(error.contains("recorded attached"), "{error}");
        sqlx::query("UPDATE qbit_prism_share_partitions SET state='detached',detached_at=clock_timestamp() WHERE partition_name=$1")
            .bind(P0)
            .execute(&ledger.pool)
            .await?;
        let error = archive::drop_partition(&ledger, P0, root.path())
            .await
            .expect_err("dropped a detached relation that was never sealed")
            .to_string();
        ensure!(
            error.contains("no sealed_at") && error.contains(&reattach),
            "{error}"
        );
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(P0)
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(present, "the refused drop removed {P0}");
        sqlx::query("UPDATE qbit_prism_share_partitions SET state='attached',detached_at=NULL WHERE partition_name=$1")
            .bind(P0)
            .execute(&ledger.pool)
            .await?;

        // Attached again, the seal goes through. A recorded sealed_at is
        // then not the whole check: the audit row without its canonical
        // bytes blocks the reconcile on its own.
        sqlx::raw_sql(&reattach).execute(&ledger.pool).await?;
        let sealed = archive::seal(&ledger, P0).await?;
        ensure!(
            sealed["sealed_now"] == 1 && sealed["unsealed_remaining"] == 0,
            "{sealed}"
        );
        sqlx::query("UPDATE qbit_pool_audit_bundles SET canonical_audit_bytes=NULL WHERE block_hash=$1")
            .bind(&landed.block_hash)
            .execute(&ledger.pool)
            .await?;
        sqlx::raw_sql(&detach_by_hand).execute(&ledger.pool).await?;
        let error = archive::detach(&ledger, P0, &retention(0))
            .await
            .expect_err("reconciled a partition an unsealed audit still depends on")
            .to_string();
        ensure!(
            error.contains("1 of 1 audit row(s)") && error.contains(&reattach),
            "{error}"
        );
        ensure!(
            catalog(&ledger.pool, P0).await?.try_get::<String, _>("state")? == "attached",
            "the refused reconcile recorded the detach"
        );

        // Sealed again while attached, the same detach by hand is reconciled,
        // the drop goes through, and the block still serves its artifact.
        sqlx::raw_sql(&reattach).execute(&ledger.pool).await?;
        let sealed = archive::seal(&ledger, P0).await?;
        ensure!(
            sealed["sealed_now"] == 1 && sealed["unsealed_remaining"] == 0,
            "{sealed}"
        );
        sqlx::raw_sql(&detach_by_hand).execute(&ledger.pool).await?;
        let reconciled = archive::detach(&ledger, P0, &retention(0)).await?;
        ensure!(reconciled["action"] == "reconciled", "{reconciled}");
        let dropped = archive::drop_partition(&ledger, P0, root.path()).await?;
        ensure!(dropped["relation_dropped"] == true, "{dropped}");
        let served = audit_canonical_bytes(&ledger.pool, &landed.block_hash)
            .await?
            .context("the archived block serves no canonical bytes")?;
        ensure!(
            served == landed.canonical,
            "the served canonical bytes differ from the artifact the block committed to"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// A fully detached relation has no pending mark, but its physical state is
/// still no proof that the retention gates passed. Reconciliation must keep
/// every blocker, including an unknown watermark and rows hidden from the
/// parent's payout window, from authorizing a subsequent drop.
#[tokio::test]
async fn reconcile_holds_a_hand_detached_partition_to_every_condition() -> Result<()> {
    for (gate_name, status) in [
        ("payout_window", "blocked"),
        ("retention_age", "blocked"),
        ("rollup_watermark", "blocked"),
        ("rollup_watermark", "unknown"),
        ("pending_references", "blocked"),
    ] {
        let Some(db) = Database::open().await? else {
            return Ok(());
        };
        let result = async {
            let ledger = db.ledger("reconcile-gates-a").await?;
            let root = tempfile::tempdir()?;
            insert_shares(&ledger.pool, 1, 40, 7, "server-a", 7200.0).await?;
            let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
            set_sequence(&ledger.pool, 40).await?;
            if gate_name == "pending_references" {
                let snapshot = ledger.snapshot(100).await?;
                let (coinbase_key, ledger_key) = keys();
                let bundle = build_audit_bundle(
                    snapshot.shares.clone(),
                    FoundBlock {
                        block_height: 102,
                        coinbase_value_sats: 500_000_000,
                        network_difficulty: 100,
                        anchor_job_issued_at_ms: snapshot.anchor_ms,
                    },
                    snapshot.prior_balances.clone(),
                    PayoutPolicy::day_one_default(),
                    &coinbase_key,
                    &ledger_key,
                )?;
                ledger.enqueue_candidate(candidate_with_bundle(
                    &bundle,
                    WindowRef::from_snapshot(&snapshot)?,
                    snapshot.payout_revision,
                    1452,
                )?).await?;
            }
            if gate_name == "payout_window" {
                set_sequence(&ledger.pool, p0_upper - 1).await?;
                advance_rollups(&ledger.pool).await?;
            } else {
                move_horizon_past_p0(&ledger.pool).await?;
            }
            if gate_name == "rollup_watermark" {
                let statement = if status == "unknown" {
                    "DELETE FROM qbit_hashrate_rollup_progress"
                } else {
                    "UPDATE qbit_hashrate_rollup_progress SET last_share_seq=0"
                };
                sqlx::query(statement).execute(&ledger.pool).await?;
            }
            archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
            archive::verify(&ledger, P0, root.path()).await?;
            archive::seal(&ledger, P0).await?;
            let options = retention(if gate_name == "retention_age" { 30 } else { 0 });
            let before = archive::plan(&ledger, &options).await?;
            ensure!(
                entry(&before, P0).blockers.len() == 1
                    && condition(entry(&before, P0), gate_name).status == status,
                "the fixture does not isolate {gate_name} ({status}): {:?}",
                entry(&before, P0)
            );
            sqlx::raw_sql(&format!(
                "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0} CONCURRENTLY"
            )).execute(&ledger.pool).await?;
            let error = archive::detach(&ledger, P0, &options)
                .await
                .expect_err("reconciled a hand-detached partition with an unmet retention condition")
                .to_string();
            let reattach = format!(
                "ALTER TABLE qbit_share_ledger ATTACH PARTITION {P0} FOR VALUES FROM (MINVALUE) TO ({p0_upper})"
            );
            ensure!(error.contains(gate_name) && error.contains(&reattach), "{error}");
            let report = archive::plan(&ledger, &options).await?;
            ensure!(
                condition(entry(&report, P0), gate_name).status == status,
                "plan lost {gate_name} ({status}) after the detach: {:?}",
                entry(&report, P0)
            );
            let record = catalog(&ledger.pool, P0).await?;
            ensure!(
                record.try_get::<String, _>("state")? == "attached"
                    && record.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("detached_at")?.is_none(),
                "the refused reconciliation changed the catalog"
            );
            let error = archive::drop_partition(&ledger, P0, root.path())
                .await
                .expect_err("dropped a partition whose retention condition still fails")
                .to_string();
            ensure!(error.contains("recorded attached"), "{error}");
            let rows: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {P0}"))
                .fetch_one(&ledger.pool).await?;
            ensure!(rows == 40, "the refused reconciliation/drop lost rows");

            if gate_name == "payout_window" {
                // Recovery remains resumable once new shares carry the whole
                // payout window without the hidden partition.
                move_horizon_past_p0(&ledger.pool).await?;
                let reconciled = archive::detach(&ledger, P0, &options).await?;
                ensure!(reconciled["action"] == "reconciled", "{reconciled}");
                let repeated = archive::detach(&ledger, P0, &options).await?;
                ensure!(
                    repeated["detached_at"] == reconciled["detached_at"],
                    "an idempotent retry moved detached_at: {repeated}"
                );
                archive::drop_partition(&ledger, P0, root.path()).await?;
            }
            Ok(ledger)
        }.await;
        match result {
            Ok(ledger) => db.close(vec![ledger]).await?,
            Err(error) => {
                db.close(Vec::new()).await?;
                return Err(error.context(format!("{gate_name} ({status})")));
            }
        }
    }
    Ok(())
}

/// `archive_verified_at` proves the archive was whole when it was compared,
/// not that it still is. The drop reads the recorded archive back right before
/// `DROP TABLE`, so a copy of record that went missing, was truncated or was
/// altered between verify and drop is refused, and the relation stays.
#[tokio::test]
async fn drop_refuses_when_the_recorded_archive_no_longer_reads_back() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("drop-reread-a").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 1, 40, 7, "server-a", 7200.0).await?;
        move_horizon_past_p0(&ledger.pool).await?;
        archive::seal(&ledger, P0).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        let detached = archive::detach(&ledger, P0, &retention(0)).await?;
        ensure!(detached["action"] == "detached", "{detached}");
        let manifest_path = PathBuf::from(
            catalog(&ledger.pool, P0)
                .await?
                .try_get::<String, _>("archive_uri")?,
        );
        let rows_path = manifest_path.parent().unwrap().join("rows.ndjson.gz");
        let manifest_bytes = std::fs::read(&manifest_path)?;
        let rows_bytes = std::fs::read(&rows_path)?;

        let refused = |what: &'static str| {
            let ledger = &ledger;
            let root = root.path();
            async move {
                let error = archive::drop_partition(ledger, P0, root)
                    .await
                    .expect_err(what);
                let error = format!("{error:#}");
                ensure!(
                    error.contains("refusing to drop") && error.contains("Nothing was changed"),
                    "{what}: {error}"
                );
                let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                    .bind(P0)
                    .fetch_one(&ledger.pool)
                    .await?;
                ensure!(
                    present
                        && catalog(&ledger.pool, P0)
                            .await?
                            .try_get::<String, _>("state")?
                            == "detached",
                    "{what}: the refused drop changed something"
                );
                Ok::<_, anyhow::Error>(error)
            }
        };

        // The rows file is gone.
        std::fs::remove_file(&rows_path)?;
        let error = refused("dropped a relation whose archived rows are missing").await?;
        ensure!(error.contains("rows.ndjson.gz"), "{error}");

        // The rows file is back but truncated.
        std::fs::write(&rows_path, &rows_bytes[..rows_bytes.len() / 2])?;
        let error = refused("dropped a relation whose archived rows are truncated").await?;
        ensure!(error.contains("rows_gz_sha256"), "{error}");

        // The rows file is whole and one byte of it was altered.
        let mut altered = rows_bytes.clone();
        let middle = altered.len() / 2;
        altered[middle] ^= 0x40;
        std::fs::write(&rows_path, &altered)?;
        let error = refused("dropped a relation whose archived rows were altered").await?;
        ensure!(error.contains("altered"), "{error}");
        std::fs::write(&rows_path, &rows_bytes)?;

        // The manifest is not the one the catalog recorded.
        let mut reformatted = manifest_bytes.clone();
        reformatted.push(b'\n');
        std::fs::write(&manifest_path, &reformatted)?;
        let error = refused("dropped a relation whose manifest was rewritten").await?;
        ensure!(error.contains("canonical"), "{error}");

        // The manifest is gone, and so is the version directory the catalog
        // points at.
        std::fs::remove_file(&manifest_path)?;
        let error = refused("dropped a relation whose manifest is missing").await?;
        ensure!(error.contains("neither that path nor"), "{error}");
        std::fs::write(&manifest_path, &manifest_bytes)?;

        // Whole again: the drop goes through and names what it read back.
        let dropped = archive::drop_partition(&ledger, P0, root.path()).await?;
        ensure!(
            dropped["relation_dropped"] == true
                && dropped["archive_checked"]
                    == serde_json::json!(manifest_path.display().to_string()),
            "{dropped}"
        );
        let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(P0)
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(!present, "{P0} still exists after the drop");
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// A predecessor rewrite must wait until a successor's concurrent detach and
/// catalog update both finish, then refuse to invalidate the departed archive.
#[tokio::test]
async fn archive_rewrite_waits_for_detach_and_catalog_reconciliation() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = tokio::task::LocalSet::new().run_until(async {
        let ledger = db.ledger("detach-race-a").await?;
        let detacher = Ledger::connect(&db.url, "detach-race-b".into(), 2, true).await?;
        let application = format!("rewrite-{}", Uuid::new_v4().simple());
        let mut url = url::Url::parse(&db.url)?;
        url.query_pairs_mut().append_pair("application_name", &application);
        let rewriter = Ledger::connect(url.as_str(), "detach-race-c".into(), 2, true).await?;
        let root = tempfile::tempdir()?;
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        let (_, p1_upper) = bounds(&ledger.pool, P1).await?;
        insert_shares(&ledger.pool, 1, 40, 7, "server-a", 7200.0).await?;
        insert_shares(&ledger.pool, p0_upper, p0_upper + 4, 7, "server-a", 7200.0).await?;
        insert_shares(&ledger.pool, p1_upper, p1_upper + 4, 1_000_000, "server-a", 1.0).await?;
        set_sequence(&ledger.pool, p1_upper + 4).await?;
        advance_rollups(&ledger.pool).await?;
        for partition in [P0, P1] {
            archive::archive(&ledger, partition, root.path(), false, "operator-a").await?;
            archive::verify(&ledger, partition, root.path()).await?;
            archive::seal(&ledger, partition).await?;
        }
        let mut reader = ledger.pool.begin().await?;
        sqlx::query("SELECT count(*) FROM qbit_share_ledger")
            .fetch_one(&mut *reader).await?;
        let detaching = tokio::task::spawn_local(async move {
            let result = archive::detach(&detacher, P1, &retention(0)).await;
            (detacher, result)
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let pending: bool = sqlx::query_scalar("SELECT COALESCE((SELECT inhdetachpending FROM pg_inherits WHERE inhrelid=to_regclass($1) AND inhparent=to_regclass('qbit_share_ledger')),false)")
                    .bind(P1).fetch_one(&ledger.pool).await?;
                if pending { return Ok::<(), anyhow::Error>(()); }
                ensure!(!detaching.is_finished(), "detach did not reach its second phase");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.context("detach never reached its second phase")??;
        let rewriting = tokio::spawn({
            let root = root.path().to_path_buf();
            async move {
                let result = archive::archive(&rewriter, P0, &root, true, "operator-b").await;
                (rewriter, result)
            }
        });
        let waited = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let blocked: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND query='SELECT pg_try_advisory_lock($1)' AND state='idle')")
                    .bind(&application).fetch_one(&db.admin).await?;
                if blocked { return Ok::<(), anyhow::Error>(()); }
                ensure!(!rewriting.is_finished(), "rewrite invalidated verification during detach");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await;
        reader.rollback().await?;
        let (detacher, detached) = detaching.await?;
        let (rewriter, rewritten) = rewriting.await?;
        waited.context("rewrite never waited for detach")??;
        ensure!(detached?["action"] == "detached", "detach did not complete");
        let error = rewritten.expect_err("rewrote a departed archive's predecessor").to_string();
        ensure!(error.contains("have left the ledger"), "{error}");
        let row = catalog(&ledger.pool, P1).await?;
        ensure!(row.try_get::<String, _>("state")? == "detached"
            && row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("archive_verified_at")?.is_some(),
            "detach left an unverified or unreconciled partition");
        archive::verify(&ledger, P1, root.path()).await?;
        Ok(vec![ledger, detacher, rewriter])
    }).await;
    match result {
        Ok(ledgers) => db.close(ledgers).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// EP-ERRORS: a `DETACH PARTITION ... CONCURRENTLY` that was interrupted
/// after PostgreSQL marked the partition detach-pending is finished with
/// FINALIZE, never restarted, and the catalog records it once it is out.
#[tokio::test]
async fn an_interrupted_concurrent_detach_is_finalized() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("finalize-a").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 1, 40, 7, "server-a", 7200.0).await?;
        move_horizon_past_p0(&ledger.pool).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        archive::seal(&ledger, P0).await?;

        // A reader holding a snapshot of the parent stops the second phase of
        // the concurrent detach; the first phase has already committed the
        // detach-pending mark, so cancelling here leaves exactly the state an
        // interrupted operator run leaves behind.
        let mut reader = ledger.pool.begin().await?;
        sqlx::query("SELECT count(*) FROM qbit_share_ledger")
            .fetch_one(&mut *reader)
            .await?;
        let mut ddl = ledger.pool.acquire().await?;
        sqlx::query("SELECT set_config('statement_timeout','2000',false)")
            .execute(&mut *ddl)
            .await?;
        let interrupted = sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0} CONCURRENTLY"
        ))
        .execute(&mut *ddl)
        .await;
        ensure!(
            interrupted.is_err(),
            "the concurrent detach was not interrupted by the open reader"
        );
        drop(ddl);
        reader.rollback().await?;
        let pending: Option<bool> = sqlx::query_scalar(
            "SELECT i.inhdetachpending FROM pg_inherits i WHERE i.inhrelid=to_regclass($1) AND i.inhparent=to_regclass('qbit_share_ledger')",
        )
        .bind(P0)
        .fetch_optional(&ledger.pool)
        .await?
        .flatten();
        ensure!(
            pending == Some(true),
            "the interrupted detach did not leave the partition detach-pending: {pending:?}"
        );

        // plan reports the interrupted attempt as an unknown, and detach
        // finalizes it instead of issuing a second CONCURRENTLY.
        let report = archive::plan(&ledger, &retention(0)).await?;
        ensure!(
            entry(&report, P0)
                .unknowns
                .iter()
                .any(|line| line.contains("inhdetachpending")),
            "plan did not report the interrupted detach: {:?}",
            entry(&report, P0).unknowns
        );
        let finalized = archive::detach(&ledger, P0, &retention(0)).await?;
        ensure!(
            finalized["action"] == "finalized"
                && finalized["statement"]
                    .as_str()
                    .is_some_and(|statement| statement.ends_with("FINALIZE")),
            "the interrupted detach was not finalized: {finalized}"
        );
        let row = catalog(&ledger.pool, P0).await?;
        ensure!(
            row.try_get::<String, _>("state")? == "detached",
            "the catalog was not updated after the finalize"
        );
        let still: Option<bool> = sqlx::query_scalar(
            "SELECT true FROM pg_inherits i WHERE i.inhrelid=to_regclass($1) AND i.inhparent=to_regclass('qbit_share_ledger')",
        )
        .bind(P0)
        .fetch_optional(&ledger.pool)
        .await?;
        ensure!(still.is_none(), "{P0} is still a partition after the finalize");
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// A detach-pending mark proves that a `DETACH PARTITION ... CONCURRENTLY`
/// was started, by share-archive detach or by hand, not that any condition
/// held, so FINALIZE is held to every condition again. PostgreSQL hides the
/// marked partition from the parent meanwhile, which is where the payout
/// window is read from, so the window gate has to see through that.
#[tokio::test]
async fn an_interrupted_detach_is_held_to_every_condition_before_finalize() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("finalize-b").await?;
        let root = tempfile::tempdir()?;
        // The whole accepted history is in p0, so the payout window at 4x
        // reaches into it; nothing else holds the partition back.
        insert_shares(&ledger.pool, 1, 40, 7, "server-a", 7200.0).await?;
        let (p0_lower, p0_upper) = bounds(&ledger.pool, P0).await?;
        set_sequence(&ledger.pool, p0_upper - 1).await?;
        advance_rollups(&ledger.pool).await?;
        archive::archive(&ledger, P0, root.path(), false, "operator-a").await?;
        archive::verify(&ledger, P0, root.path()).await?;
        archive::seal(&ledger, P0).await?;
        let before = archive::plan(&ledger, &retention(0)).await?;
        ensure!(
            entry(&before, P0).blockers.len() == 1
                && condition(entry(&before, P0), "payout_window").status == "blocked",
            "the fixture does not isolate the payout window: {:?}",
            entry(&before, P0).blockers
        );

        // An operator starts the detach by hand, and a reader's snapshot
        // interrupts its second phase, as in the test above.
        let mut reader = ledger.pool.begin().await?;
        sqlx::query("SELECT count(*) FROM qbit_share_ledger")
            .fetch_one(&mut *reader)
            .await?;
        let mut ddl = ledger.pool.acquire().await?;
        sqlx::query("SELECT set_config('statement_timeout','2000',false)")
            .execute(&mut *ddl)
            .await?;
        let interrupted = sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0} CONCURRENTLY"
        ))
        .execute(&mut *ddl)
        .await;
        ensure!(
            interrupted.is_err(),
            "the concurrent detach was not interrupted by the open reader"
        );
        drop(ddl);
        reader.rollback().await?;
        ensure!(
            detach_pending(&ledger.pool, P0).await?,
            "the interrupted detach did not leave {P0} detach-pending"
        );

        // The parent now hides p0's rows: the window walked over it holds no
        // row at all, which read as clear before the hidden rows were counted.
        let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM qbit_share_ledger")
            .fetch_one(&ledger.pool)
            .await?;
        ensure!(
            visible == 0,
            "the parent still shows {visible} row(s) of a detach-pending partition"
        );
        let accepted: i64 =
            sqlx::query_scalar(&format!("SELECT count(*) FROM {P0} WHERE accepted"))
                .fetch_one(&ledger.pool)
                .await?;
        let report = archive::plan(&ledger, &retention(0)).await?;
        let window = condition(entry(&report, P0), "payout_window");
        ensure!(
            window.status == "blocked"
                && window.detail.contains(&format!(
                    "hides this detach-pending partition's {accepted} accepted row(s)"
                )),
            "the payout window did not account for the hidden partition: {window:?}"
        );
        let error = archive::detach(&ledger, P0, &retention(0))
            .await
            .expect_err("finalized a partition the payout window still reaches")
            .to_string();
        let reattach = format!(
            "ALTER TABLE qbit_share_ledger ATTACH PARTITION {P0} FOR VALUES FROM ({}) TO ({p0_upper})",
            p0_lower.map_or_else(|| "MINVALUE".to_owned(), |lower| lower.to_string())
        );
        ensure!(
            error.starts_with(&format!(
                "refusing to finalize the interrupted detach of {P0}: payout_window:"
            )) && error.contains(&format!(
                "ALTER TABLE qbit_share_ledger DETACH PARTITION {P0} FINALIZE, then {reattach};"
            )),
            "{error}"
        );
        ensure!(
            detach_pending(&ledger.pool, P0).await?,
            "a refused finalize moved {P0}"
        );
        ensure!(
            catalog(&ledger.pool, P0).await?.try_get::<String, _>("state")? == "attached",
            "a refused finalize changed the catalog"
        );

        // Once the window has moved on past p0, the same mark is finalized.
        move_horizon_past_p0(&ledger.pool).await?;
        let finalized = archive::detach(&ledger, P0, &retention(0)).await?;
        ensure!(
            finalized["action"] == "finalized",
            "the detach was not finalized once every condition held: {finalized}"
        );
        ensure!(
            !detach_pending(&ledger.pool, P0).await?
                && catalog(&ledger.pool, P0).await?.try_get::<String, _>("state")? == "detached",
            "the catalog was not updated after the finalize"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// Sealing is idempotent and safe to run twice at once: each artifact is
/// stored exactly once, whichever run gets there first, and `sealed_at` is
/// recorded once and not moved.
#[tokio::test]
async fn seal_is_idempotent_and_safe_to_run_concurrently() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("seal-a").await?;
        land_block(&ledger, 1447).await?;
        land_block(&ledger, 1448).await?;
        let (first, second) = tokio::join!(archive::seal(&ledger, P0), archive::seal(&ledger, P0));
        let (first, second) = (first?, second?);
        let stored = first["sealed_now"].as_i64().unwrap_or(-1)
            + second["sealed_now"].as_i64().unwrap_or(-1);
        ensure!(
            stored == 2,
            "two concurrent seals stored {stored} artifacts, not two: {first} {second}"
        );
        ensure!(
            first["unsealed_remaining"] == 0 && second["unsealed_remaining"] == 0,
            "a concurrent seal left work behind: {first} {second}"
        );
        let sealed_at: Option<chrono::DateTime<chrono::Utc>> =
            catalog(&ledger.pool, P0).await?.try_get("sealed_at")?;
        let sealed_at = sealed_at.context("sealed_at was not recorded")?;

        let again = archive::seal(&ledger, P0).await?;
        ensure!(
            again["sealed_now"] == 0 && again["unsealed_remaining"] == 0,
            "a repeated seal did work: {again}"
        );
        let after: Option<chrono::DateTime<chrono::Utc>> =
            catalog(&ledger.pool, P0).await?.try_get("sealed_at")?;
        ensure!(
            after == Some(sealed_at),
            "a repeated seal moved sealed_at from {sealed_at} to {after:?}"
        );
        let bytes: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM qbit_pool_audit_bundles WHERE canonical_audit_bytes IS NOT NULL",
        )
        .fetch_one(&ledger.pool)
        .await?;
        ensure!(bytes == 2, "{bytes} rows hold canonical bytes, not two");
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

// ---------------------------------------------------------------------------
// The public API, driven against the same database
// ---------------------------------------------------------------------------

async fn api(pool: &PgPool) -> Result<(axum::Router, tokio::task::JoinHandle<()>)> {
    use axum::{routing::post, Json, Router};

    async fn rpc(Json(input): Json<Value>) -> Json<Value> {
        let result = match input["method"].as_str().unwrap_or_default() {
            "getblockchaininfo" => {
                serde_json::json!({"chain":"regtest","blocks":10,"bestblockhash":"b".repeat(64),"initialblockdownload":false})
            }
            "getblocktemplate" => {
                serde_json::json!({"bits":"207fffff","coinbasevalue":5000000000u64})
            }
            "getnetworkinfo" => serde_json::json!({"connections":2}),
            _ => Value::Null,
        };
        Json(serde_json::json!({"result":result,"error":null,"id":"prism-share-archive"}))
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, Router::new().route("/", post(rpc))).await;
    });
    let config = ApiConfig {
        rpc_url: format!("http://{address}/"),
        cache_enabled: false,
        instance_id: "operator-a".into(),
        ..ApiConfig::default()
    };
    Ok((
        router(ApiState::new(
            pool.clone(),
            config,
            std::sync::Arc::new(qbit_prism_server::metrics::Metrics::default()),
        )),
        server,
    ))
}

async fn raw(app: &axum::Router, path: &str) -> (StatusCode, Vec<u8>) {
    use axum::body::{to_bytes, Body};
    use axum::http::Request;
    use tower::ServiceExt;

    let response = app
        .clone()
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 50_000_000).await.unwrap();
    (status, bytes.to_vec())
}

async fn json(app: &axum::Router, path: &str) -> (StatusCode, Value) {
    let (status, bytes) = raw(app, path).await;
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// Sequences are nontransactional: an append can hold a `share_seq` below the
/// partition's bound in a transaction that has not committed when the
/// sequence reports the bound passed. The archive waits for it under the
/// ledger's ordering lock and then holds every row, rather than writing a copy
/// that misses the row the detach would take with the partition.
#[tokio::test]
async fn archive_waits_for_an_append_that_drew_its_share_seq_before_the_bound() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("drain-a").await?;
        let archiver = db.ledger("drain-b").await?;
        let root = tempfile::tempdir()?;
        insert_shares(&ledger.pool, 1, 250, 7, "server-a", 7200.0).await?;
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;
        // The sequence has handed out the partition's last value and stands
        // past the bound, while the append that drew it is still open: the
        // ordering lock held, the row written, nothing committed.
        set_sequence(&ledger.pool, p0_upper).await?;
        let mut writer = ledger.pool.begin().await?;
        // `ORDER_LOCK` in `ledger.rs`, the advisory key every append holds
        // from before its insert until its transaction ends.
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(0x505249534d000002_i64)
            .execute(&mut *writer)
            .await?;
        sqlx::query(
            "INSERT INTO qbit_share_ledger(share_seq,share_id,miner_id,payout_order_key,p2mr_program,\
             share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,\
             accepted,writer_id,writer_epoch) VALUES($1,'late:0001','m1','k',decode(repeat('aa',32),'hex'),7,1000,100,'job-a',\
             clock_timestamp(),1700000000,clock_timestamp(),true,'server-a',0)",
        )
        .bind(p0_upper - 1)
        .execute(&mut *writer)
        .await?;
        let archive = tokio::spawn({
            let root = root.path().to_path_buf();
            async move { archive::archive(&archiver, P0, &root, false, "operator-a").await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        ensure!(
            !archive.is_finished(),
            "the archive finished while an append below the bound was still open"
        );
        writer.commit().await?;
        let written = archive.await??;
        ensure!(
            written["manifest"]["row_count"] == 251
                && written["manifest"]["last_share_seq"] == p0_upper - 1,
            "the archive does not hold the late append: {}",
            written["manifest"]
        );
        let verified = archive::verify(&ledger, P0, root.path()).await?;
        ensure!(
            verified["live_rows_compared"] == true && verified["row_count"] == 251,
            "the archive did not verify against the live rows: {verified}"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}

/// The rollup sweep advances to the newest row it folded, never to a
/// `share_seq` the sequence handed to an append that rolled back. When such
/// an append drew a partition's last value, the sequence has passed the bound
/// but no row will ever carry it, so a gate on the bound would hold the
/// partition for a sweep that cannot happen: the gate measures the newest
/// committed row instead. An empty partition the sequence has not passed is
/// not folded either; it is not yet anything.
#[tokio::test]
async fn rollup_gate_measures_the_newest_committed_row_not_the_bound() -> Result<()> {
    let Some(db) = Database::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = db.ledger("tail-a").await?;
        let (_, p0_upper) = bounds(&ledger.pool, P0).await?;

        // A fresh ledger whose sweep has run: nothing is folded because
        // nothing exists yet, and no partition reads as eligible.
        let watermark = advance_rollups(&ledger.pool).await?;
        ensure!(watermark == 0, "the sweep of an empty ledger advanced to {watermark}");
        let report = archive::plan(&ledger, &retention(0)).await?;
        let rollup = condition(entry(&report, P0), "rollup_watermark");
        ensure!(
            rollup.status == "blocked" && rollup.detail.contains("appends can still land in it"),
            "an empty partition the sequence has not passed was not blocked: {rollup:?}"
        );
        ensure!(
            report.eligible.is_empty(),
            "an empty ledger lists eligible partitions: {:?}",
            report.eligible
        );

        insert_shares(&ledger.pool, 1, 250, 7, "server-a", 7200.0).await?;
        // An append draws the partition's last value and rolls back: the
        // sequence stands past the bound while no row carries p0_upper - 1.
        set_sequence(&ledger.pool, p0_upper - 2).await?;
        let mut writer = ledger.pool.begin().await?;
        // `ORDER_LOCK` in `ledger.rs`, as the append path holds it.
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(0x505249534d000002_i64)
            .execute(&mut *writer)
            .await?;
        let drawn: i64 = sqlx::query_scalar(
            "INSERT INTO qbit_share_ledger(share_id,miner_id,payout_order_key,p2mr_program,\
             share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,\
             accepted,writer_id,writer_epoch) VALUES('gone:0001','m1','k',decode(repeat('aa',32),'hex'),7,1000,100,'job-a',\
             clock_timestamp(),1700000000,clock_timestamp(),true,'server-a',0) RETURNING share_seq",
        )
        .fetch_one(&mut *writer)
        .await?;
        ensure!(drawn == p0_upper - 1, "the append drew {drawn}, not the bound's last value");
        writer.rollback().await?;

        let watermark = advance_rollups(&ledger.pool).await?;
        ensure!(watermark == 250, "the sweep did not stop at the newest committed row: {watermark}");
        let report = archive::plan(&ledger, &retention(0)).await?;
        ensure!(
            report.next_share_seq == p0_upper,
            "the sequence does not stand at the bound: {}",
            report.next_share_seq
        );
        let p0 = entry(&report, P0);
        ensure!(p0.newest_share_seq == Some(250), "{p0:?}");
        let rollup = condition(p0, "rollup_watermark");
        ensure!(
            rollup.status == "clear" && rollup.detail.contains("newest row 250"),
            "a watermark at the newest committed row did not clear the gate: {rollup:?}"
        );
        // The lead partition above it has no row and the sequence has not
        // reached it: still not folded, with the sequence position named.
        let p1 = entry(&report, P1);
        let rollup = condition(p1, "rollup_watermark");
        ensure!(
            p1.newest_share_seq.is_none()
                && rollup.status == "blocked"
                && rollup.detail.contains(&format!("stands at {p0_upper}")),
            "the empty lead partition was not blocked on the sequence: {rollup:?}"
        );
        Ok(ledger)
    }
    .await;
    match result {
        Ok(ledger) => db.close(vec![ledger]).await,
        Err(error) => {
            db.close(Vec::new()).await?;
            Err(error)
        }
    }
}
