//! Compressed canonical audit bodies (#913): raw rows and zstd envelopes side
//! by side, written by `share-archive seal`, `import-audits` and
//! `audit-bodies compress`, read back by every reader, converted both ways,
//! and refused when damaged.
//!
//! ```text
//! PRISM_TEST_DATABASE_URL=postgresql://user@127.0.0.1:5432/postgres \
//!   cargo test --locked -p qbit-prism-server --test audit_body_compression
//! ```
//!
//! Every test but the evidence one owns a database (`support/ledger_database.rs`):
//! the conversion's advisory lock is scoped to a database. The recovery
//! evidence test also needs `PRISM_TEST_PG_BIN_DIR` for `psql`.
use anyhow::{ensure, Context, Result};
use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    routing::post,
    Json, Router,
};
use qbit_pool_builder::ManifestSigningKey;
use qbit_prism::{
    build_audit_bundle, canonical_audit_bundle_bytes, verify_audit_bundle_with_ledger_public_key,
    AcceptedShare, AuditBundle, FoundBlock, PayoutPolicy,
};
use qbit_prism_server::{
    api::{router, ApiConfig, ApiState},
    ledger::{
        archive, audit_bodies, audit_body, audit_canonical_bytes, audit_completeness, Candidate,
        CandidateClaim, ImportAuditsOptions, Ledger, SignerKeys, WindowRef,
    },
};
use qbit_prism_test_gate as gate;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{Connection as _, PgConnection};
use std::io::Write as _;
use std::sync::Arc;
use tower::ServiceExt;

#[path = "support/ledger_database.rs"]
#[allow(dead_code)]
mod ledger_database;
use ledger_database::FixtureDatabase;

#[path = "support/recovery.rs"]
#[allow(dead_code)]
mod recovery;

const P0: &str = "qbit_share_ledger_p0";

// ---------------------------------------------------------------------------
// Fixture: one database and one ledger
// ---------------------------------------------------------------------------

struct Fixture {
    database: FixtureDatabase,
    ledger: Ledger,
}

impl Fixture {
    async fn open() -> Result<Option<Self>> {
        let Some(raw) = gate::database_url(gate::site!())? else {
            return Ok(None);
        };
        Ok(Some(Self::open_raw(&raw).await?))
    }

    async fn open_raw(raw: &str) -> Result<Self> {
        let database = FixtureDatabase::open(raw, "audit_body_compression_").await?;
        match Ledger::connect(&database.url, "audit-body-compression".into(), 8, true).await {
            Ok(ledger) => Ok(Self { database, ledger }),
            Err(error) => Err(database.abandon(error).await),
        }
    }

    /// EP-ERRORS: the database goes away on success and on failure alike.
    async fn close(self, result: Result<()>) -> Result<()> {
        self.ledger.pool.close().await;
        self.database.close(result).await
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

/// The `candidate_with_bundle` recipe of `tests/share_archive.rs`.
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
        job_id: "audit-body-compression-job".into(),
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
#[derive(Clone)]
struct Landed {
    block_hash: String,
    audit_bundle_sha256: String,
    canonical: Vec<u8>,
    logical: Value,
}

/// Append shares, land a block on the window they form through the
/// production path, and return the artifact the block committed to.
async fn land_block(ledger: &Ledger, nonce: u32) -> Result<Landed> {
    for id in 0..4 {
        ledger
            .append(share(u64::from(nonce) * 16 + id), None)
            .await?;
    }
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
    Ok(Landed {
        block_hash,
        audit_bundle_sha256,
        canonical,
        logical,
    })
}

async fn stored(ledger: &Ledger, block_hash: &str) -> Result<Option<Vec<u8>>> {
    Ok(sqlx::query_scalar(
        "SELECT canonical_audit_bytes FROM qbit_pool_audit_bundles WHERE block_hash=$1",
    )
    .bind(block_hash)
    .fetch_one(&ledger.pool)
    .await?)
}

async fn set_stored(ledger: &Ledger, block_hash: &str, value: Option<&[u8]>) -> Result<()> {
    sqlx::query("UPDATE qbit_pool_audit_bundles SET canonical_audit_bytes=$2 WHERE block_hash=$1")
        .bind(block_hash)
        .bind(value)
        .execute(&ledger.pool)
        .await?;
    Ok(())
}

fn representation(value: &[u8]) -> audit_body::Representation {
    audit_body::Representation::of(value)
}

/// A conversion that never reads the WAL backlog: a test role may not see it.
fn conversion(to: audit_body::AuditBodyCodec) -> audit_bodies::ConvertOptions {
    audit_bodies::ConvertOptions {
        to,
        max_rows: None,
        max_stored_bytes: None,
        duty_cycle: 1.0,
        max_wal_backlog_bytes: 0,
        stop: None,
    }
}

async fn convert(
    ledger: &Ledger,
    options: &audit_bodies::ConvertOptions,
) -> Result<(Value, Vec<Value>)> {
    let mut lines = Vec::new();
    let summary = audit_bodies::convert(ledger, options, |line| lines.push(line.clone())).await?;
    Ok((summary, lines))
}

// ---------------------------------------------------------------------------
// The public API, driven against the same database
// ---------------------------------------------------------------------------

async fn node_reply(Json(input): Json<Value>) -> Json<Value> {
    let result = match input["method"].as_str().unwrap_or("") {
        "getblockchaininfo" => {
            json!({"chain":"regtest","blocks":100,"bestblockhash":"ab".repeat(32),"initialblockdownload":false})
        }
        "getblocktemplate" => json!({"bits":"207fffff","coinbasevalue":5000000000u64}),
        "getnetworkinfo" => json!({"connections":2}),
        _ => Value::Null,
    };
    Json(json!({"id":input["id"],"result":result,"error":null}))
}

struct Api {
    app: Router,
    node: tokio::task::JoinHandle<()>,
}

impl Api {
    async fn start(ledger: &Ledger) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let node = tokio::spawn(async move {
            let _ = axum::serve(listener, Router::new().route("/", post(node_reply))).await;
        });
        let config = ApiConfig {
            rpc_url: format!("http://{address}/"),
            cache_enabled: false,
            instance_id: "audit-body-compression".into(),
            ..ApiConfig::default()
        };
        Ok(Self {
            app: router(ApiState::new(
                ledger.pool.clone(),
                config,
                Arc::new(qbit_prism_server::metrics::Metrics::default()),
            )),
            node,
        })
    }

    async fn get(
        &self,
        path: &str,
        if_none_match: Option<&str>,
    ) -> (StatusCode, Option<String>, Vec<u8>) {
        let mut request = Request::builder().uri(path);
        if let Some(tag) = if_none_match {
            request = request.header("if-none-match", tag);
        }
        let response = self
            .app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let etag = response
            .headers()
            .get("etag")
            .map(|value| value.to_str().unwrap().to_owned());
        let bytes = to_bytes(response.into_body(), 64 << 20).await.unwrap();
        (status, etag, bytes.to_vec())
    }

    /// The artifact route serves exactly the bytes the block committed to,
    /// under the ETag of their digest, and answers a matching
    /// `If-None-Match` with 304; the bundle route serves the logical body.
    async fn assert_serves(&self, landed: &Landed) -> Result<()> {
        let path = format!("/public/v1/artifacts/{}", landed.audit_bundle_sha256);
        let (status, etag, bytes) = self.get(&path, None).await;
        ensure!(status == StatusCode::OK, "{path}: {status}");
        ensure!(
            bytes == landed.canonical,
            "{path} served {} bytes, not the {} the block committed to",
            bytes.len(),
            landed.canonical.len()
        );
        let expected_tag = format!("\"{}\"", landed.audit_bundle_sha256);
        ensure!(
            etag.as_deref() == Some(expected_tag.as_str()),
            "{path}: ETag {etag:?}"
        );
        let (status, _, bytes) = self.get(&path, Some(&expected_tag)).await;
        ensure!(
            status == StatusCode::NOT_MODIFIED && bytes.is_empty(),
            "{path} with If-None-Match: {status}"
        );
        let path = format!("/audit/blocks/{}/bundle", landed.block_hash);
        let (status, _, bytes) = self.get(&path, None).await;
        ensure!(status == StatusCode::OK, "{path}: {status}");
        let bundle: Value = serde_json::from_slice(&bytes)?;
        ensure!(
            bundle["audit_bundle"] == landed.logical
                && bundle["audit_bundle_sha256"] == json!(landed.audit_bundle_sha256),
            "{path} served another body"
        );
        Ok(())
    }

    /// The artifact route refuses a damaged row: never a success, never
    /// other bytes.
    async fn assert_refuses(&self, landed: &Landed) -> Result<()> {
        let path = format!("/public/v1/artifacts/{}", landed.audit_bundle_sha256);
        let (status, _, bytes) = self.get(&path, None).await;
        ensure!(
            status == StatusCode::INTERNAL_SERVER_ERROR,
            "{path} answered {status} for a damaged body"
        );
        ensure!(bytes != landed.canonical, "{path} served the body anyway");
        Ok(())
    }
}

impl Drop for Api {
    fn drop(&mut self) {
        self.node.abort();
    }
}

/// Every reader returns the block's own bytes and body.
async fn assert_readers(ledger: &Ledger, landed: &Landed) -> Result<()> {
    let served = audit_canonical_bytes(&ledger.pool, &landed.block_hash)
        .await?
        .context("no canonical bytes")?;
    ensure!(served == landed.canonical, "audit_canonical_bytes differs");
    let body = ledger
        .audit_bundle(&landed.block_hash)
        .await?
        .context("no logical body")?;
    ensure!(body == landed.logical, "Ledger::audit_bundle differs");
    Ok(())
}

// ---------------------------------------------------------------------------
// Mixed rows
// ---------------------------------------------------------------------------

/// A raw sealed row, an envelope the conversion wrote, an envelope the seal
/// wrote and an unsealed native row rebuilt from its shares serve the same
/// bytes, ETags and bodies through every reader, and `plan`, `status` and
/// `verify` count each for what it is.
#[tokio::test]
async fn raw_rows_envelopes_and_unsealed_rows_serve_identically_side_by_side() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let first = land_block(ledger, 11).await?;
        let second = land_block(ledger, 12).await?;
        let sealed = archive::seal(ledger, P0).await?;
        ensure!(
            sealed["sealed_now"] == 2 && sealed["codec"] == "raw",
            "{sealed}"
        );
        let third = land_block(ledger, 13).await?;
        let sealed = archive::seal_with(ledger, P0, audit_body::AuditBodyCodec::Zstd).await?;
        ensure!(
            sealed["sealed_now"] == 1
                && sealed["codec"] == "zstd"
                && sealed["unsealed_remaining"] == 0
                && sealed["stored_bytes"].as_i64().unwrap_or(0) > 0,
            "{sealed}"
        );
        ensure!(
            representation(&stored(ledger, &third.block_hash).await?.unwrap())
                == audit_body::Representation::Envelope
        );
        // One of the two raw rows becomes an envelope.
        let mut options = conversion(audit_body::AuditBodyCodec::Zstd);
        options.max_rows = Some(1);
        let (summary, _) = convert(ledger, &options).await?;
        ensure!(
            summary["converted"] == 1 && summary["outcome"] == "limit",
            "{summary}"
        );
        let fourth = land_block(ledger, 14).await?;
        ensure!(stored(ledger, &fourth.block_hash).await?.is_none());

        let mut kinds = Vec::new();
        for landed in [&first, &second, &third] {
            kinds.push(representation(
                &stored(ledger, &landed.block_hash).await?.unwrap(),
            ));
        }
        kinds.sort_by_key(|kind| kind.name());
        ensure!(
            kinds
                == [
                    audit_body::Representation::Envelope,
                    audit_body::Representation::Envelope,
                    audit_body::Representation::Raw,
                ],
            "the rows are not mixed: {kinds:?}"
        );

        let api = Api::start(ledger).await?;
        for landed in [&first, &second, &third, &fourth] {
            api.assert_serves(landed).await?;
            assert_readers(ledger, landed).await?;
        }

        let status = audit_bodies::status(ledger, false).await?;
        ensure!(
            status["raw"]["rows"] == 1
                && status["envelope"]["rows"] == 2
                && status["absent"]["rows"] == 1
                && status["unreadable_envelopes"]["rows"] == 0
                && status["envelope"]["by_codec"]["zstd"] == 2,
            "{status}"
        );
        let exact = audit_bodies::status(ledger, true).await?;
        ensure!(exact["raw"] == status["raw"] && exact["envelope"] == status["envelope"]);
        let verified = audit_bodies::verify(ledger, false, |_| {}).await?;
        ensure!(
            verified["failed"] == 0
                && verified["verified"]["raw"]["rows"] == 1
                && verified["verified"]["envelope"]["rows"] == 2,
            "{verified}"
        );

        // The unsealed row blocks the partition until it is sealed, as an
        // envelope; envelopes count as sealed.
        let sealed = archive::seal_with(ledger, P0, audit_body::AuditBodyCodec::Zstd).await?;
        ensure!(
            sealed["sealed_now"] == 1 && sealed["unsealed_remaining"] == 0,
            "{sealed}"
        );
        let report = archive::plan(
            ledger,
            &archive::PlanOptions {
                network_difficulty: "1".into(),
                retention_days: 0,
                window_multiple: 4,
                check_duplicates: false,
            },
        )
        .await?;
        let p0 = report
            .partitions
            .iter()
            .find(|entry| entry.record.partition_name == P0)
            .context("no p0 in the plan")?;
        let audits = p0
            .conditions
            .iter()
            .find(|condition| condition.name == "audits_sealed")
            .context("no audits_sealed condition")?;
        ensure!(audits.status == "clear", "{audits:?}");
        api.assert_serves(&fourth).await?;
        audit_completeness(&ledger.pool).await?.require_complete()?;
        Ok(())
    }
    .await;
    fixture.close(result).await
}

// ---------------------------------------------------------------------------
// import-audits
// ---------------------------------------------------------------------------

/// Turn a landed native row into a legacy one: no snapshot, no stored bytes,
/// no inline body, and its canonical sidecar under `root`, as a 2.x audit
/// directory holds it.
async fn make_legacy(ledger: &Ledger, landed: &Landed, root: &std::path::Path) -> Result<()> {
    let sidecar = root.join(format!(
        "prism-audit-bundle-canonical-{}-{}.json.gz",
        landed.block_hash, landed.audit_bundle_sha256
    ));
    let mut gzip = flate2::write::GzEncoder::new(
        std::fs::File::create(&sidecar)?,
        flate2::Compression::default(),
    );
    gzip.write_all(&landed.canonical)?;
    gzip.finish()?.sync_all()?;
    let body = root.join(format!(
        "prism-audit-bundle-body-{}.json",
        landed.block_hash
    ));
    sqlx::query(
        "UPDATE qbit_pool_audit_bundles SET share_snapshot_sha256=NULL,canonical_audit_bytes=NULL,\
         audit_bundle=NULL,body_uri=$2 WHERE block_hash=$1",
    )
    .bind(&landed.block_hash)
    .bind(body.to_str().context("UTF-8 path")?)
    .execute(&ledger.pool)
    .await?;
    Ok(())
}

async fn import(
    ledger: &Ledger,
    root: &std::path::Path,
    codec: audit_body::AuditBodyCodec,
) -> Result<usize> {
    ledger
        .import_legacy_audits_with(
            Some(root),
            &ledger_public_key(),
            &ImportAuditsOptions {
                body_codec: codec,
                ..ImportAuditsOptions::default()
            },
            |_| {},
        )
        .await
}

/// `import-audits` stores a raw row and, with `PRISM_AUDIT_BODY_CODEC=zstd`,
/// an envelope; once the audit files are gone both serve from the database
/// alone, byte for byte, and a second import finds nothing to do.
#[tokio::test]
async fn imported_envelopes_serve_without_their_files() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let root = tempfile::tempdir()?;
        let raw = land_block(ledger, 21).await?;
        let envelope = land_block(ledger, 22).await?;
        make_legacy(ledger, &raw, root.path()).await?;
        ensure!(audit_completeness(&ledger.pool).await?.pending_legacy_rows == 1);
        ensure!(import(ledger, root.path(), audit_body::AuditBodyCodec::Raw).await? == 1);
        make_legacy(ledger, &envelope, root.path()).await?;
        ensure!(import(ledger, root.path(), audit_body::AuditBodyCodec::Zstd).await? == 1);
        ensure!(stored(ledger, &raw.block_hash).await?.as_deref() == Some(&raw.canonical[..]));
        let value = stored(ledger, &envelope.block_hash).await?.context("not imported")?;
        ensure!(representation(&value) == audit_body::Representation::Envelope);
        let header = audit_body::parse_header(&value)?;
        ensure!(
            header.digest_hex() == envelope.audit_bundle_sha256
                && header.decoded_len == envelope.canonical.len() as u64
        );
        // The import derived the same metadata from the envelope's body.
        let metadata: (String, String) = sqlx::query_as(
            "SELECT schema_version,found_block_coinbase_value_sats::text FROM qbit_pool_audit_bundles WHERE block_hash=$1",
        )
        .bind(&envelope.block_hash)
        .fetch_one(&ledger.pool)
        .await?;
        ensure!(
            metadata == ("qbit.prism.audit-bundle.v1".to_owned(), "500000000".to_owned()),
            "{metadata:?}"
        );
        audit_completeness(&ledger.pool).await?.require_complete()?;
        // No file outside the database is left to fall back on.
        drop(root);
        let api = Api::start(ledger).await?;
        for landed in [&raw, &envelope] {
            api.assert_serves(landed).await?;
            assert_readers(ledger, landed).await?;
        }
        ensure!(import(ledger, std::path::Path::new("/nonexistent"), audit_body::AuditBodyCodec::Zstd).await? == 0);
        let verified = audit_bodies::verify(ledger, true, |_| {}).await?;
        ensure!(verified["failed"] == 0 && verified["verified"]["envelope"]["rows"] == 1, "{verified}");
        Ok(())
    }
    .await;
    fixture.close(result).await
}

// ---------------------------------------------------------------------------
// audit-bodies compress and decompress
// ---------------------------------------------------------------------------

/// A conversion in bounded runs, interrupted by a refused write and by a
/// stop, resumes from what the rows hold, converts each row once, and
/// `decompress` gives back the exact raw bytes.
#[tokio::test]
async fn compress_and_decompress_resume_and_convert_each_row_once() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = Vec::new();
        for nonce in 31..35 {
            landed.push(land_block(ledger, nonce).await?);
        }
        archive::seal(ledger, P0).await?;
        landed.sort_by(|a, b| a.block_hash.cmp(&b.block_hash));
        let zstd = audit_body::AuditBodyCodec::Zstd;

        // A stop before the first row: nothing is touched.
        let (stop, stopped) = tokio::sync::watch::channel(true);
        let mut options = conversion(zstd);
        options.stop = Some(stopped);
        let (summary, _) = convert(ledger, &options).await?;
        ensure!(summary["outcome"] == "stopped" && summary["converted"] == 0, "{summary}");
        drop(stop);

        // A bounded run converts one row and reports it.
        let mut options = conversion(zstd);
        options.max_rows = Some(1);
        let (summary, lines) = convert(ledger, &options).await?;
        ensure!(summary["converted"] == 1 && summary["outcome"] == "limit", "{summary}");
        ensure!(
            lines.len() == 1 && lines[0]["block_hash"] == json!(landed[0].block_hash),
            "{lines:?}"
        );

        // The write of the third row fails before its commit: the run stops
        // with an error, the second row stays converted and the third raw.
        let failing = &landed[2].block_hash;
        sqlx::raw_sql(&format!(
            "CREATE FUNCTION audit_body_test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN IF NEW.block_hash='{failing}' THEN RAISE EXCEPTION 'injected write failure'; END IF; RETURN NEW; END $$; \
             CREATE TRIGGER audit_body_test_refuse BEFORE UPDATE OF canonical_audit_bytes ON qbit_pool_audit_bundles \
             FOR EACH ROW EXECUTE FUNCTION audit_body_test_refuse();"
        ))
        .execute(&ledger.pool)
        .await?;
        let error = convert(ledger, &conversion(zstd))
            .await
            .expect_err("the injected failure did not stop the run");
        ensure!(format!("{error:#}").contains("injected write failure"), "{error:#}");
        ensure!(representation(&stored(ledger, &landed[1].block_hash).await?.unwrap())
            == audit_body::Representation::Envelope);
        ensure!(stored(ledger, failing).await?.as_deref() == Some(&landed[2].canonical[..]));
        sqlx::raw_sql("DROP TRIGGER audit_body_test_refuse ON qbit_pool_audit_bundles; DROP FUNCTION audit_body_test_refuse();")
            .execute(&ledger.pool)
            .await?;

        // The rerun converts only what is left; another finds nothing.
        let (summary, _) = convert(ledger, &conversion(zstd)).await?;
        ensure!(summary["converted"] == 2 && summary["outcome"] == "complete", "{summary}");
        let (summary, _) = convert(ledger, &conversion(zstd)).await?;
        ensure!(summary["converted"] == 0, "{summary}");
        let api = Api::start(ledger).await?;
        for row in &landed {
            let value = stored(ledger, &row.block_hash).await?.unwrap();
            ensure!(representation(&value) == audit_body::Representation::Envelope);
            api.assert_serves(row).await?;
        }

        // Only one conversion at a time per database.
        let mut holder = PgConnection::connect(&fixture.database.url).await?;
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(audit_bodies::AUDIT_BODIES_LOCK)
            .execute(&mut holder)
            .await?;
        let refused = convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw))
            .await
            .expect_err("two conversions ran at once");
        ensure!(format!("{refused:#}").contains("another audit-bodies"), "{refused:#}");
        holder.close().await?;

        // Back to raw, byte for byte, once.
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
        ensure!(summary["converted"] == 4, "{summary}");
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
        ensure!(summary["converted"] == 0, "{summary}");
        for row in &landed {
            ensure!(stored(ledger, &row.block_hash).await?.as_deref() == Some(&row.canonical[..]));
            api.assert_serves(row).await?;
        }
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// A row another session is rewriting is left alone, not overwritten: the
/// conversion reports it busy, the other session's value stands, and the
/// next run finds the row done.
#[tokio::test]
async fn a_row_rewritten_under_a_conversion_keeps_the_other_writers_value() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let first = land_block(ledger, 41).await?;
        let second = land_block(ledger, 42).await?;
        archive::seal(ledger, P0).await?;
        let theirs = audit_body::encode_verified(&first.canonical)?;
        let mut other = PgConnection::connect(&fixture.database.url).await?;
        let mut tx = other.begin().await?;
        sqlx::query(
            "UPDATE qbit_pool_audit_bundles SET canonical_audit_bytes=$2 WHERE block_hash=$1",
        )
        .bind(&first.block_hash)
        .bind(&theirs)
        .execute(&mut *tx)
        .await?;
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Zstd)).await?;
        ensure!(
            summary["converted"] == 1 && summary["busy"] == json!([first.block_hash]),
            "{summary}"
        );
        tx.commit().await?;
        other.close().await?;
        ensure!(stored(ledger, &first.block_hash).await?.as_deref() == Some(&theirs[..]));
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Zstd)).await?;
        ensure!(
            summary["converted"] == 0 && summary["busy"] == json!([]),
            "{summary}"
        );
        let api = Api::start(ledger).await?;
        api.assert_serves(&first).await?;
        api.assert_serves(&second).await?;
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// A raw row whose bytes do not match its digest stops the conversion
/// before it is touched; the rows before it stay converted.
#[tokio::test]
async fn a_raw_row_that_fails_its_digest_stops_the_conversion_untouched() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = [land_block(ledger, 51).await?, land_block(ledger, 52).await?];
        archive::seal(ledger, P0).await?;
        landed.sort_by(|a, b| a.block_hash.cmp(&b.block_hash));
        let mut corrupt = landed[1].canonical.clone();
        corrupt.push(b' ');
        set_stored(ledger, &landed[1].block_hash, Some(&corrupt)).await?;
        let error = convert(ledger, &conversion(audit_body::AuditBodyCodec::Zstd))
            .await
            .expect_err("a corrupt raw row was converted");
        let message = format!("{error:#}");
        ensure!(
            message.contains(&landed[1].block_hash)
                && message.contains("failed its check against its digest"),
            "{message}"
        );
        ensure!(
            representation(&stored(ledger, &landed[0].block_hash).await?.unwrap())
                == audit_body::Representation::Envelope
        );
        ensure!(stored(ledger, &landed[1].block_hash).await?.as_deref() == Some(&corrupt[..]));
        Ok(())
    }
    .await;
    fixture.close(result).await
}

// ---------------------------------------------------------------------------
// Damaged envelopes
// ---------------------------------------------------------------------------

/// A corrupt, truncated, oversized or unknown envelope is refused by every
/// reader and never served; `verify` and `status` name it, and the good
/// envelope serves again once restored.
#[tokio::test]
async fn damaged_envelopes_are_refused_and_never_served() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let landed = land_block(ledger, 61).await?;
        archive::seal_with(ledger, P0, audit_body::AuditBodyCodec::Zstd).await?;
        let good = stored(ledger, &landed.block_hash)
            .await?
            .context("not sealed")?;
        let api = Api::start(ledger).await?;
        api.assert_serves(&landed).await?;
        let mut flipped = good.clone();
        let middle =
            audit_body::ENVELOPE_HEADER_LEN + (good.len() - audit_body::ENVELOPE_HEADER_LEN) / 2;
        flipped[middle] ^= 0x5a;
        let truncated = good[..good.len() - 7].to_vec();
        let mut oversized = good.clone();
        oversized[8..16].copy_from_slice(&(audit_body::MAX_DECODED_LEN + 1).to_be_bytes());
        let mut future = good.clone();
        future[4] = 2;
        for (damaged, header_ok) in [
            (flipped, true),
            (truncated, true),
            (oversized, false),
            (future, false),
        ] {
            set_stored(ledger, &landed.block_hash, Some(&damaged)).await?;
            api.assert_refuses(&landed).await?;
            ensure!(audit_canonical_bytes(&ledger.pool, &landed.block_hash)
                .await
                .is_err());
            ensure!(ledger.audit_bundle(&landed.block_hash).await.is_err());
            let mut failures = Vec::new();
            let verified =
                audit_bodies::verify(ledger, false, |failure| failures.push(failure.clone()))
                    .await?;
            ensure!(verified["failed"] == 1 && failures.len() == 1, "{verified}");
            let status = audit_bodies::status(ledger, false).await?;
            ensure!(
                status["unreadable_envelopes"]["rows"] == u64::from(!header_ok),
                "{status}"
            );
            // A damaged envelope is not converted back either.
            ensure!(
                convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw))
                    .await
                    .is_err()
            );
        }
        set_stored(ledger, &landed.block_hash, Some(&good)).await?;
        api.assert_serves(&landed).await?;
        Ok(())
    }
    .await;
    fixture.close(result).await
}

// ---------------------------------------------------------------------------
// A copy of a converted database
// ---------------------------------------------------------------------------

/// A physical copy of a converted database, with no audit directory
/// anywhere, serves every artifact byte for byte and verifies.
#[tokio::test]
async fn a_copy_of_a_converted_database_serves_without_any_audit_files() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    let fixture = Fixture::open_raw(&raw).await?;
    let mut landed = Vec::new();
    let prepared = async {
        let ledger = &fixture.ledger;
        let root = tempfile::tempdir()?;
        landed.push(land_block(ledger, 71).await?);
        landed.push(land_block(ledger, 72).await?);
        archive::seal(ledger, P0).await?;
        landed.push(land_block(ledger, 73).await?);
        make_legacy(ledger, &landed[2], root.path()).await?;
        ensure!(import(ledger, root.path(), audit_body::AuditBodyCodec::Raw).await? == 1);
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Zstd)).await?;
        ensure!(summary["converted"] == 3, "{summary}");
        Ok(())
    }
    .await;
    let Fixture { database, ledger } = fixture;
    ledger.pool.close().await;
    if let Err(error) = prepared {
        return Err(database.abandon(error).await);
    }
    let copy = match database.copy(&raw).await {
        Ok(copy) => copy,
        Err(error) => return Err(database.abandon(error).await),
    };
    let served = async {
        let ledger = Ledger::connect(&copy.url, "audit-body-copy".into(), 4, false).await?;
        let checked = async {
            let api = Api::start(&ledger).await?;
            for row in &landed {
                api.assert_serves(row).await?;
                assert_readers(&ledger, row).await?;
            }
            let verified = audit_bodies::verify(&ledger, false, |_| {}).await?;
            ensure!(
                verified["failed"] == 0 && verified["verified"]["envelope"]["rows"] == 3,
                "{verified}"
            );
            audit_completeness(&ledger.pool).await?.require_complete()
        }
        .await;
        ledger.pool.close().await;
        checked
    }
    .await;
    let copied = copy.close(served).await;
    database.close(copied).await
}

// ---------------------------------------------------------------------------
// Recovery evidence
// ---------------------------------------------------------------------------

/// The recovery-evidence export reads an envelope row by the digest its
/// header claims, its own digest and its stored metadata: a conversion
/// changes only the audits evidence of the rows it rewrote, a damaged
/// envelope changes it again, and converting back restores the raw evidence
/// exactly.
#[tokio::test]
async fn recovery_evidence_follows_a_conversion_and_sees_a_damaged_envelope() -> Result<()> {
    let Some(inputs) = gate::inputs(
        gate::site!(),
        &[gate::Input::DatabaseUrl, gate::Input::PgBinDir],
    )?
    else {
        return Ok(());
    };
    let db = recovery::Database::open(&inputs[0]).await?;
    let pg_bin = std::path::PathBuf::from(&inputs[1]);
    let result = async {
        let ledger = Ledger::connect(&db.url, "audit-body-evidence".into(), 4, true).await?;
        let checked = async {
            let first = land_block(&ledger, 81).await?;
            land_block(&ledger, 82).await?;
            archive::seal(&ledger, P0).await?;
            let raw = recovery::evidence(&db, &pg_bin).await?;
            let mut options = conversion(audit_body::AuditBodyCodec::Zstd);
            options.max_rows = Some(1);
            convert(&ledger, &options).await?;
            let converted = recovery::evidence(&db, &pg_bin).await?;
            ensure!(
                converted["records"]["audits"]["count"] == raw["records"]["audits"]["count"]
                    && converted["records"]["audits"]["sha256"] != raw["records"]["audits"]["sha256"],
                "a conversion left the audits evidence as it was"
            );
            let mut unchanged = converted.clone();
            unchanged["records"]["audits"] = raw["records"]["audits"].clone();
            ensure!(unchanged == raw, "a conversion changed other evidence");
            ensure!(recovery::evidence_with_bytea(&db, &pg_bin, "escape").await? == converted);

            // Damage whichever row was converted.
            let envelope_hash: String = sqlx::query_scalar(
                "SELECT block_hash FROM qbit_pool_audit_bundles WHERE substring(canonical_audit_bytes FROM 1 FOR 4)='\\x00514142'::bytea",
            )
            .fetch_one(&ledger.pool)
            .await?;
            let mut damaged = stored(&ledger, &envelope_hash).await?.unwrap();
            let last = damaged.len() - 1;
            damaged[last] ^= 1;
            set_stored(&ledger, &envelope_hash, Some(&damaged)).await?;
            let seen = recovery::evidence(&db, &pg_bin).await?;
            ensure!(
                seen["records"]["audits"]["sha256"] != converted["records"]["audits"]["sha256"],
                "a damaged envelope was invisible to the evidence"
            );
            damaged[last] ^= 1;
            set_stored(&ledger, &envelope_hash, Some(&damaged)).await?;
            ensure!(recovery::evidence(&db, &pg_bin).await? == converted);

            convert(&ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
            ensure!(
                recovery::evidence(&db, &pg_bin).await? == raw,
                "decompress did not restore the raw evidence"
            );
            ensure!(stored(&ledger, &first.block_hash).await?.as_deref() == Some(&first.canonical[..]));
            Ok(())
        }
        .await;
        ledger.pool.close().await;
        checked
    }
    .await;
    let closed = db.close().await;
    result.and(closed)
}

/// The conversion's backlog reading is a number only for a role that may
/// read every standby and the archive status; otherwise it is unknown,
/// never zero.
#[tokio::test]
async fn the_wal_backlog_is_known_or_explicitly_unknown() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let mut connection = PgConnection::connect(&fixture.database.url).await?;
        let monitor: bool = sqlx::query_scalar(
            "SELECT rolsuper OR pg_has_role(current_user,'pg_monitor','MEMBER') FROM pg_roles WHERE rolname=current_user",
        )
        .fetch_one(&mut connection)
        .await?;
        let backlog = audit_bodies::wal_backlog(&mut connection).await;
        connection.close().await?;
        match backlog {
            audit_bodies::WalBacklog::Known(_) => ensure!(monitor, "an unprivileged role read a backlog"),
            audit_bodies::WalBacklog::Unknown(reason) => {
                ensure!(!monitor, "a monitoring role could not read the backlog: {reason}");
                ensure!(reason.contains("pg_monitor"), "{reason}");
            }
        }
        Ok(())
    }
    .await;
    fixture.close(result).await
}
