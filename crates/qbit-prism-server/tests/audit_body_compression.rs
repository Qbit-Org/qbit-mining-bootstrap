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
        max_new_stored_bytes: None,
        duty_cycle: 1.0,
        max_wal_backlog_bytes: 0,
        stop: None,
        skip_damaged: false,
        reply_bounds: audit_bodies::ReplyBounds::default(),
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
                && sealed["written_value_bytes"].as_i64().unwrap_or(0) > 0,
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
                && verified["unchecked"] == 0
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
        ensure!(verified["failed"] == 0 && verified["unchecked"] == 0 && verified["verified"]["envelope"]["rows"] == 1, "{verified}");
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
        // The failed run still says what it did before the error.
        let failed = error
            .downcast_ref::<audit_bodies::ConvertFailed>()
            .context("a failed run carries its summary")?;
        ensure!(
            failed.summary["outcome"] == "failed"
                && failed.summary["converted"] == 1
                && failed.summary["stored_bytes_after"].as_u64().unwrap_or(0) > 0
                && failed.summary["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("injected write failure"))
                && audit_bodies::convert_refusal(&failed.summary)
                    .is_some_and(|refusal| refusal.contains("after converting 1 row(s)")),
            "{}",
            failed.summary
        );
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
            summary["converted"] == 1
                && summary["busy"] == json!([first.block_hash])
                && summary["remaining"]["busy"] == 1
                && summary["outcome"] == "incomplete"
                && audit_bodies::convert_refusal(&summary).is_some(),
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
            // A damaged envelope is not converted back either: it is listed,
            // counted and left, and the run fails.
            let (summary, _) =
                convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
            ensure!(
                summary["outcome"] == "incomplete"
                    && summary["remaining"]["damaged"] == 1
                    && summary["damaged"][0]["block_hash"] == json!(landed.block_hash)
                    && audit_bodies::convert_refusal(&summary).is_some(),
                "{summary}"
            );
            ensure!(stored(ledger, &landed.block_hash).await?.as_deref() == Some(&damaged[..]));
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
                verified["failed"] == 0
                    && verified["unchecked"] == 0
                    && verified["verified"]["envelope"]["rows"] == 3,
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
        let backlog = audit_bodies::wal_backlog(&mut connection).await?;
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

// ---------------------------------------------------------------------------
// Review findings (#913): classification, rollback completeness, batch
// limits, the backlog reading and metadata
// ---------------------------------------------------------------------------

/// A canonical-looking body with matching metadata: `entries` share-like
/// objects, each repeating `filler`, and a hash per entry when `hashed`.
fn synthetic_body(entries: usize, hashed: bool) -> Vec<u8> {
    let mut shares = Vec::with_capacity(entries);
    for index in 0..entries {
        let hash = if hashed {
            hex::encode(Sha256::digest(index.to_le_bytes()))
        } else {
            "ab".repeat(32)
        };
        shares.push(json!({
            "share_seq": if hashed { index } else { 1 },
            "miner_id": "qb1zrepeatedminerrepeatedminerrepeatedminerrepeatedminerrepeated",
            "share_id": format!("qb1zrepeatedminer.rig:{hash}"),
        }));
    }
    serde_json::to_vec(&json!({
        "schema": "qbit.prism.audit-bundle.v1",
        "found_block": {"block_height": 9, "coinbase_value_sats": 7u64, "network_difficulty": 11u64},
        "shares": shares,
    }))
    .unwrap()
}

/// Store `value` on `block_hash` as the body `canonical` with its digest and
/// the metadata it implies.
async fn store_synthetic(
    ledger: &Ledger,
    block_hash: &str,
    canonical: &[u8],
    value: &[u8],
) -> Result<String> {
    let digest = hex::encode(Sha256::digest(canonical));
    sqlx::query(
        "UPDATE qbit_pool_audit_bundles SET audit_bundle_sha256=$2,canonical_audit_bytes=$3,\
         schema_version='qbit.prism.audit-bundle.v1',found_block_network_difficulty=11,\
         found_block_coinbase_value_sats=7,audit_commitment_leaves_hex='[]',witness_merkle_leaves_hex='[]' \
         WHERE block_hash=$1",
    )
    .bind(block_hash)
    .bind(&digest)
    .bind(value)
    .execute(&ledger.pool)
    .await?;
    Ok(digest)
}

async fn toast_compression(ledger: &Ledger, block_hash: &str) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT pg_column_compression(canonical_audit_bytes) FROM qbit_pool_audit_bundles WHERE block_hash=$1",
    )
    .bind(block_hash)
    .fetch_one(&ledger.pool)
    .await?)
}

/// A valid envelope of `canonical` whose zstd frame is all raw blocks, the
/// body's bytes as they are: as compressible as the body itself, so
/// PostgreSQL compresses it as it would the raw body. The decoder takes any
/// single frame that records its size, whichever encoder wrote it.
fn raw_block_envelope(canonical: &[u8]) -> Vec<u8> {
    let mut envelope = b"\0QAB\x01\x01\0\0".to_vec();
    envelope.extend((canonical.len() as u64).to_be_bytes());
    envelope.extend(Sha256::digest(canonical));
    // Frame: magic, then a descriptor with a 4-byte content size and a
    // single segment (no window descriptor).
    envelope.extend(0xFD2F_B528u32.to_le_bytes());
    envelope.push(0b1010_0000);
    envelope.extend(u32::try_from(canonical.len()).unwrap().to_le_bytes());
    let blocks: Vec<&[u8]> = canonical.chunks(128 << 10).collect();
    for (index, block) in blocks.iter().enumerate() {
        let last = u32::from(index + 1 == blocks.len());
        // Raw block (type 0): size << 3 | type << 1 | last.
        let header = (u32::try_from(block.len()).unwrap() << 3) | last;
        envelope.extend(&header.to_le_bytes()[..3]);
        envelope.extend(*block);
    }
    let digest = hex::encode(Sha256::digest(canonical));
    assert_eq!(
        audit_body::canonical_from_stored(envelope.clone(), &digest).unwrap(),
        canonical
    );
    envelope
}

/// Review finding 1: an envelope PostgreSQL compresses is still an envelope.
/// `status` counts it as one, `verify --envelopes-only` checks it and fails
/// on a damaged one, and a large compressed value whose first bytes were not
/// read is unclassified, never raw.
#[tokio::test]
async fn an_envelope_postgresql_compresses_is_classified_by_its_own_bytes() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let first = land_block(ledger, 91).await?;
        let second = land_block(ledger, 92).await?;
        archive::seal(ledger, P0).await?;
        sqlx::query("ALTER TABLE qbit_pool_audit_bundles ALTER COLUMN canonical_audit_bytes SET COMPRESSION pglz")
            .execute(&ledger.pool)
            .await?;
        // An envelope as compressible as the body it holds.
        let envelope = raw_block_envelope(&first.canonical);
        set_stored(ledger, &first.block_hash, Some(&envelope)).await?;
        ensure!(
            toast_compression(ledger, &first.block_hash).await?.is_some(),
            "precondition: PostgreSQL stored the {}-byte envelope uncompressed",
            envelope.len()
        );
        // A large raw body PostgreSQL compresses to more than 1 MiB.
        let large = synthetic_body(40_000, true);
        store_synthetic(ledger, &second.block_hash, &large, &large).await?;
        let large_stored: i64 = sqlx::query_scalar(
            "SELECT pg_column_size(canonical_audit_bytes)::bigint FROM qbit_pool_audit_bundles WHERE block_hash=$1",
        )
        .bind(&second.block_hash)
        .fetch_one(&ledger.pool)
        .await?;
        ensure!(
            toast_compression(ledger, &second.block_hash).await?.is_some()
                && large_stored > audit_bodies::CHEAP_HEAD_BYTES,
            "precondition: the large body is stored compressed in more than 1 MiB ({large_stored})"
        );

        let status = audit_bodies::status(ledger, false).await?;
        ensure!(
            status["envelope"]["rows"] == 1
                && status["envelope"]["bytes"] == first.canonical.len()
                && status["raw"]["rows"] == 0
                && status["unclassified"]["rows"] == 1,
            "{status}"
        );
        let exact = audit_bodies::status(ledger, true).await?;
        ensure!(
            exact["envelope"]["rows"] == 1
                && exact["raw"]["rows"] == 1
                && exact["unclassified"]["rows"] == 0,
            "{exact}"
        );
        let verified = audit_bodies::verify(ledger, true, |_| {}).await?;
        ensure!(
            verified["failed"] == 0 && verified["unchecked"] == 0
                && verified["verified"]["envelope"]["rows"] == 1
                && verified["raw_not_checked"] == 1,
            "{verified}"
        );

        // Damaged, and still compressed by PostgreSQL: verify fails.
        let mut damaged = envelope.clone();
        let middle = audit_body::ENVELOPE_HEADER_LEN + (damaged.len() - audit_body::ENVELOPE_HEADER_LEN) / 2;
        damaged[middle] ^= 0x01;
        set_stored(ledger, &first.block_hash, Some(&damaged)).await?;
        ensure!(toast_compression(ledger, &first.block_hash).await?.is_some());
        let mut failures = Vec::new();
        let verified = audit_bodies::verify(ledger, true, |failure| failures.push(failure.clone())).await?;
        ensure!(
            verified["failed"] == 1 && failures[0]["block_hash"] == json!(first.block_hash),
            "{verified}"
        );
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Review finding 5: `verify` checks an envelope row's metadata columns
/// against its decoded body, which the evidence export cannot.
#[tokio::test]
async fn verify_finds_metadata_that_disagrees_with_an_envelope_body() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let landed = land_block(ledger, 93).await?;
        archive::seal_with(ledger, P0, audit_body::AuditBodyCodec::Zstd).await?;
        let verified = audit_bodies::verify(ledger, false, |_| {}).await?;
        ensure!(verified["failed"] == 0 && verified["unchecked"] == 0, "{verified}");
        sqlx::query("UPDATE qbit_pool_audit_bundles SET found_block_coinbase_value_sats=found_block_coinbase_value_sats+1 WHERE block_hash=$1")
            .bind(&landed.block_hash)
            .execute(&ledger.pool)
            .await?;
        let mut failures = Vec::new();
        let verified = audit_bodies::verify(ledger, true, |failure| failures.push(failure.clone())).await?;
        ensure!(
            verified["failed"] == 1
                && failures[0]["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("found_block_coinbase_value_sats")),
            "{verified}"
        );
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Review findings 2 and 6: `decompress` converts every row it can, lists
/// and counts a busy row and a damaged envelope, and fails until none is
/// left; a rerun after the lock is released converts the busy row.
#[tokio::test]
async fn decompress_leaves_no_envelope_unreported() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = Vec::new();
        for nonce in 101..104 {
            landed.push(land_block(ledger, nonce).await?);
        }
        archive::seal_with(ledger, P0, audit_body::AuditBodyCodec::Zstd).await?;
        landed.sort_by(|a, b| a.block_hash.cmp(&b.block_hash));
        // The first row damaged, the second held by another session.
        let mut damaged = stored(ledger, &landed[0].block_hash).await?.unwrap();
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        set_stored(ledger, &landed[0].block_hash, Some(&damaged)).await?;
        let mut other = PgConnection::connect(&fixture.database.url).await?;
        let mut tx = other.begin().await?;
        sqlx::query("SELECT 1 FROM qbit_pool_audit_bundles WHERE block_hash=$1 FOR UPDATE")
            .bind(&landed[1].block_hash)
            .execute(&mut *tx)
            .await?;
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
        ensure!(
            summary["outcome"] == "incomplete"
                && summary["converted"] == 1
                && summary["remaining"] == json!({"busy": 1, "damaged": 1, "written_behind": 0})
                && summary["busy"] == json!([landed[1].block_hash])
                && summary["damaged"][0]["block_hash"] == json!(landed[0].block_hash)
                && audit_bodies::convert_refusal(&summary).is_some(),
            "{summary}"
        );
        ensure!(
            stored(ledger, &landed[2].block_hash).await?.as_deref()
                == Some(&landed[2].canonical[..])
        );
        tx.rollback().await?;
        other.close().await?;
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
        ensure!(
            summary["converted"] == 1
                && summary["remaining"] == json!({"busy": 0, "damaged": 1, "written_behind": 0})
                && audit_bodies::convert_refusal(&summary).is_some(),
            "{summary}"
        );
        let exact = audit_bodies::status(ledger, true).await?;
        ensure!(exact["envelope"]["rows"] == 1, "{exact}");
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Review finding 2: an envelope a seal or an import writes behind
/// `decompress`'s cursor while it runs is found by its row version and
/// converted before the run reports complete.
#[tokio::test]
async fn decompress_converts_an_envelope_written_behind_its_cursor() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = Vec::new();
        for nonce in 111..114 {
            landed.push(land_block(ledger, nonce).await?);
        }
        archive::seal_with(ledger, P0, audit_body::AuditBodyCodec::Zstd).await?;
        landed.sort_by(|a, b| a.block_hash.cmp(&b.block_hash));
        let (behind, last) = (&landed[0], &landed[2]);
        let envelope = audit_body::encode_verified(&behind.canonical)?;
        set_stored(ledger, &behind.block_hash, None).await?;
        // As the conversion rewrites the last row, a "seal" stores the first
        // row, which the cursor has passed, as an envelope.
        sqlx::raw_sql(&format!(
            "CREATE FUNCTION audit_body_test_seal_behind() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN IF NEW.block_hash='{last}' AND substring(NEW.canonical_audit_bytes FROM 1 FOR 4)<>'\\x00514142'::bytea THEN \
             UPDATE qbit_pool_audit_bundles SET canonical_audit_bytes=decode('{envelope}','hex') \
             WHERE block_hash='{behind}' AND canonical_audit_bytes IS NULL; END IF; RETURN NULL; END $$; \
             CREATE TRIGGER audit_body_test_seal_behind AFTER UPDATE OF canonical_audit_bytes ON qbit_pool_audit_bundles \
             FOR EACH ROW EXECUTE FUNCTION audit_body_test_seal_behind();",
            last = last.block_hash,
            behind = behind.block_hash,
            envelope = hex::encode(&envelope),
        ))
        .execute(&ledger.pool)
        .await?;
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
        ensure!(
            summary["outcome"] == "complete"
                && summary["converted"] == 3
                && summary["written_behind_sweeps"] == 1
                && audit_bodies::convert_refusal(&summary).is_none(),
            "{summary}"
        );
        for row in &landed {
            ensure!(
                stored(ledger, &row.block_hash).await?.as_deref() == Some(&row.canonical[..]),
                "{} was left as an envelope",
                row.block_hash
            );
        }
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Review finding 3: a batch limit counts the new values as stored, in both
/// directions, and the dry run of `decompress` gives the decoded size of
/// every envelope as its estimate of what it writes.
#[tokio::test]
async fn batch_limits_count_new_stored_bytes_and_the_plan_estimates_a_rollback() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = Vec::new();
        for nonce in 121..124 {
            landed.push(land_block(ledger, nonce).await?);
        }
        archive::seal_with(ledger, P0, audit_body::AuditBodyCodec::Zstd).await?;
        landed.sort_by(|a, b| a.block_hash.cmp(&b.block_hash));
        let plan = audit_bodies::plan(ledger, audit_body::AuditBodyCodec::Raw).await?;
        let decoded: usize = landed.iter().map(|row| row.canonical.len()).sum();
        ensure!(
            plan["new_value_bytes_estimate"] == decoded && plan["status"]["envelope"]["rows"] == 3,
            "{plan}"
        );
        let mut options = conversion(audit_body::AuditBodyCodec::Raw);
        options.max_new_stored_bytes = Some(1);
        let (summary, lines) = convert(ledger, &options).await?;
        let written: i64 = sqlx::query_scalar(
            "SELECT pg_column_size(canonical_audit_bytes)::bigint FROM qbit_pool_audit_bundles WHERE block_hash=$1",
        )
        .bind(&landed[0].block_hash)
        .fetch_one(&ledger.pool)
        .await?;
        ensure!(
            summary["outcome"] == "limit"
                && summary["converted"] == 1
                && summary["stored_bytes_after"] == written
                && lines[0]["stored_bytes_after"] == written
                && audit_bodies::convert_refusal(&summary).is_some(),
            "{summary}"
        );
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
        ensure!(summary["converted"] == 2 && summary["outcome"] == "complete", "{summary}");
        let mut options = conversion(audit_body::AuditBodyCodec::Zstd);
        options.max_new_stored_bytes = Some(1);
        let (summary, _) = convert(ledger, &options).await?;
        ensure!(
            summary["outcome"] == "limit"
                && summary["converted"] == 1
                && audit_bodies::convert_refusal(&summary).is_none(),
            "{summary}"
        );
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Review finding 4: a conversion whose backend is terminated while it rests
/// ends with an error at its next backlog reading instead of pausing forever.
#[tokio::test]
async fn a_conversion_whose_connection_is_lost_ends_with_an_error() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        land_block(ledger, 131).await?;
        land_block(ledger, 132).await?;
        archive::seal(ledger, P0).await?;
        let mut admin = PgConnection::connect(&fixture.database.url).await?;
        let monitor: bool = sqlx::query_scalar(
            "SELECT rolsuper OR pg_has_role(current_user,'pg_monitor','MEMBER') FROM pg_roles WHERE rolname=current_user",
        )
        .fetch_one(&mut admin)
        .await?;
        let (rows, mut row_done) = tokio::sync::mpsc::unbounded_channel();
        let mut options = conversion(audit_body::AuditBodyCodec::Zstd);
        // Rest long after each row, and read the backlog before the next
        // one where this role may.
        options.duty_cycle = 0.01;
        options.max_wal_backlog_bytes = if monitor { 1 << 40 } else { 0 };
        let converter = ledger.clone();
        let run = tokio::spawn(async move {
            audit_bodies::convert(&converter, &options, |line| {
                if line.get("block_hash").is_some() {
                    let _ = rows.send(());
                }
            })
            .await
        });
        row_done.recv().await.context("no row was converted")?;
        let lock = audit_bodies::AUDIT_BODIES_LOCK;
        let terminated: bool = sqlx::query_scalar(
            "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND granted \
             AND classid::bigint=$1 AND objid::bigint=$2 AND objsubid=1 \
             AND database=(SELECT oid FROM pg_database WHERE datname=current_database())",
        )
        .bind(lock >> 32)
        .bind(lock & 0xffff_ffff)
        .fetch_one(&mut admin)
        .await?;
        ensure!(terminated, "the converter's backend was not found");
        admin.close().await?;
        let ended = tokio::time::timeout(std::time::Duration::from_secs(60), run)
            .await
            .context("the conversion did not end after its connection was lost")??;
        let error = ended.expect_err("a conversion without a connection reported success");
        let message = format!("{error:#}");
        ensure!(!message.contains("needs pg_monitor"), "{message}");
        if monitor {
            ensure!(message.contains("the connection may be gone"), "{message}");
        }
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Review finding 1, in the evidence export: the same envelope exports the
/// same line whether PostgreSQL stored it compressed or not.
#[tokio::test]
async fn recovery_evidence_reads_an_envelope_however_postgresql_stored_it() -> Result<()> {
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
        let ledger = Ledger::connect(&db.url, "audit-body-evidence-toast".into(), 4, true).await?;
        let checked = async {
            let landed = land_block(&ledger, 141).await?;
            archive::seal(&ledger, P0).await?;
            let envelope = raw_block_envelope(&landed.canonical);
            sqlx::query("ALTER TABLE qbit_pool_audit_bundles ALTER COLUMN canonical_audit_bytes SET STORAGE EXTERNAL")
                .execute(&ledger.pool)
                .await?;
            set_stored(&ledger, &landed.block_hash, Some(&envelope)).await?;
            ensure!(toast_compression(&ledger, &landed.block_hash).await?.is_none());
            let uncompressed = recovery::evidence(&db, &pg_bin).await?;
            sqlx::raw_sql("ALTER TABLE qbit_pool_audit_bundles ALTER COLUMN canonical_audit_bytes SET STORAGE EXTENDED; \
                           ALTER TABLE qbit_pool_audit_bundles ALTER COLUMN canonical_audit_bytes SET COMPRESSION pglz;")
                .execute(&ledger.pool)
                .await?;
            set_stored(&ledger, &landed.block_hash, Some(&envelope)).await?;
            ensure!(
                toast_compression(&ledger, &landed.block_hash).await?.is_some(),
                "precondition: PostgreSQL stored the {}-byte envelope uncompressed",
                envelope.len()
            );
            let compressed = recovery::evidence(&db, &pg_bin).await?;
            ensure!(
                compressed == uncompressed,
                "the export read a compressed envelope differently"
            );
            // And it is an envelope's line, not the raw body's.
            set_stored(&ledger, &landed.block_hash, Some(&landed.canonical)).await?;
            let raw = recovery::evidence(&db, &pg_bin).await?;
            ensure!(raw["records"]["audits"]["sha256"] != compressed["records"]["audits"]["sha256"]);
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

/// Second review, item 1: `decompress`'s look for rows written behind its
/// cursor reads every row's header, page by page, and never a value of a row
/// the run converted itself. Those values are raw again and stored
/// compressed with LZ4, so reading their first bytes would fetch every one
/// whole (pglz can stop early; LZ4 cannot).
#[tokio::test]
async fn decompress_looks_behind_its_cursor_without_reading_what_it_converted() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = Vec::new();
        for nonce in 151..154 {
            landed.push(land_block(ledger, nonce).await?);
        }
        archive::seal(ledger, P0).await?;
        sqlx::query("ALTER TABLE qbit_pool_audit_bundles ALTER COLUMN canonical_audit_bytes SET COMPRESSION lz4")
            .execute(&ledger.pool)
            .await?;
        for (index, row) in landed.iter().enumerate() {
            let body = synthetic_body(20_000 + index, true);
            let envelope = audit_body::encode_verified(&body)?;
            store_synthetic(ledger, &row.block_hash, &body, &envelope).await?;
        }
        let since: String = sqlx::query_scalar(
            "SELECT (pg_snapshot_xmin(pg_current_snapshot())::text::numeric%4294967296)::bigint::text",
        )
        .fetch_one(&ledger.pool)
        .await?;
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
        ensure!(
            summary["outcome"] == "complete"
                && summary["converted"] == 3
                && summary["written_behind_sweeps"] == 0
                && summary["written_behind_rows_read"] == 0,
            "{summary}"
        );
        for row in &landed {
            ensure!(toast_compression(ledger, &row.block_hash).await?.is_some());
        }
        let toast_pages: i64 = sqlx::query_scalar(
            "SELECT (pg_relation_size(reltoastrelid)/8192)::bigint FROM pg_class WHERE oid='qbit_pool_audit_bundles'::regclass",
        )
        .fetch_one(&ledger.pool)
        .await?;
        ensure!(toast_pages > 100, "precondition: only {toast_pages} TOAST pages");
        // One page of the look, after the run: every row it converted is
        // written since `since`, and the look reads none of their values.
        let plan: Value = sqlx::query_scalar(&format!(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {}",
            audit_bodies::SWEEP_PAGE_SQL
        ))
        .bind("")
        .bind(&since)
        .bind(100i64)
        .fetch_one(&ledger.pool)
        .await?;
        let node = &plan[0]["Plan"];
        let buffers = node["Shared Hit Blocks"].as_i64().unwrap_or(0)
            + node["Shared Read Blocks"].as_i64().unwrap_or(0);
        let rows: Vec<(String, Option<i64>, bool)> = sqlx::query_as(audit_bodies::SWEEP_PAGE_SQL)
            .bind("")
            .bind(&since)
            .bind(100i64)
            .fetch_all(&ledger.pool)
            .await?;
        ensure!(
            rows.iter().filter(|row| row.2).count() == 3,
            "the look did not see the rows written during the run: {rows:?}"
        );
        ensure!(
            buffers * 10 < toast_pages,
            "one page of the look read {buffers} buffers against {toast_pages} TOAST pages"
        );
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Pre-push review, item 9: `compress --skip-damaged` lists, counts and
/// leaves a raw row that fails its digest, converts every other row, and
/// still fails.
#[tokio::test]
async fn compress_can_skip_a_raw_row_that_fails_its_digest_and_still_fails() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = Vec::new();
        for nonce in 161..164 {
            landed.push(land_block(ledger, nonce).await?);
        }
        archive::seal(ledger, P0).await?;
        landed.sort_by(|a, b| a.block_hash.cmp(&b.block_hash));
        let mut corrupt = landed[0].canonical.clone();
        corrupt.push(b' ');
        set_stored(ledger, &landed[0].block_hash, Some(&corrupt)).await?;
        let mut options = conversion(audit_body::AuditBodyCodec::Zstd);
        options.skip_damaged = true;
        let (summary, _) = convert(ledger, &options).await?;
        ensure!(
            summary["outcome"] == "incomplete"
                && summary["converted"] == 2
                && summary["remaining"]["damaged"] == 1
                && summary["damaged"][0]["block_hash"] == json!(landed[0].block_hash)
                && audit_bodies::convert_refusal(&summary).is_some(),
            "{summary}"
        );
        ensure!(stored(ledger, &landed[0].block_hash).await?.as_deref() == Some(&corrupt[..]));
        for row in &landed[1..] {
            ensure!(
                representation(&stored(ledger, &row.block_hash).await?.unwrap())
                    == audit_body::Representation::Envelope
            );
        }
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Pre-push review, item 8: a raw value written behind `decompress`'s cursor
/// whose first bytes are cheap to read is seen to be raw from them and is not
/// read whole.
#[tokio::test]
async fn decompress_reads_no_raw_row_written_behind_it_whose_first_bytes_show_it() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = Vec::new();
        for nonce in 171..174 {
            landed.push(land_block(ledger, nonce).await?);
        }
        archive::seal_with(ledger, P0, audit_body::AuditBodyCodec::Zstd).await?;
        landed.sort_by(|a, b| a.block_hash.cmp(&b.block_hash));
        let (behind, last) = (&landed[0], &landed[2]);
        set_stored(ledger, &behind.block_hash, None).await?;
        // As the conversion rewrites the last row, a raw "seal" stores the
        // first row, which the cursor has passed.
        sqlx::raw_sql(&format!(
            "CREATE FUNCTION audit_body_test_raw_behind() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN IF NEW.block_hash='{last}' AND substring(NEW.canonical_audit_bytes FROM 1 FOR 4)<>'\\x00514142'::bytea THEN \
             UPDATE qbit_pool_audit_bundles SET canonical_audit_bytes=decode('{raw}','hex') \
             WHERE block_hash='{behind}' AND canonical_audit_bytes IS NULL; END IF; RETURN NULL; END $$; \
             CREATE TRIGGER audit_body_test_raw_behind AFTER UPDATE OF canonical_audit_bytes ON qbit_pool_audit_bundles \
             FOR EACH ROW EXECUTE FUNCTION audit_body_test_raw_behind();",
            last = last.block_hash,
            behind = behind.block_hash,
            raw = hex::encode(&behind.canonical),
        ))
        .execute(&ledger.pool)
        .await?;
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Raw)).await?;
        ensure!(
            summary["outcome"] == "complete"
                && summary["converted"] == 2
                && summary["written_behind_rows_read"] == 0
                && summary["remaining"]["written_behind"] == 0,
            "{summary}"
        );
        ensure!(stored(ledger, &behind.block_hash).await?.as_deref() == Some(&behind.canonical[..]));
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Pre-push review, item 3: `benchmark` ranks bodies by decoded length, so
/// after a conversion its largest is the largest body, not the largest
/// envelope.
#[tokio::test]
async fn benchmark_ranks_bodies_by_their_decoded_length() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = Vec::new();
        for nonce in 181..184 {
            landed.push(land_block(ledger, nonce).await?);
        }
        archive::seal(ledger, P0).await?;
        // The largest body is repetitive, so its envelope is the smallest.
        let largest = synthetic_body(30_000, false);
        let random = synthetic_body(3_000, true);
        let middle = synthetic_body(1_000, true);
        for (row, body) in landed.iter().zip([&largest, &random, &middle]) {
            store_synthetic(ledger, &row.block_hash, body, body).await?;
        }
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Zstd)).await?;
        ensure!(summary["converted"] == 3, "{summary}");
        let envelope_len = |block_hash: String| async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT octet_length(canonical_audit_bytes)::bigint FROM qbit_pool_audit_bundles WHERE block_hash=$1",
            )
            .bind(block_hash)
            .fetch_one(&ledger.pool)
            .await
        };
        ensure!(
            envelope_len(landed[0].block_hash.clone()).await?
                < envelope_len(landed[1].block_hash.clone()).await?,
            "precondition: the largest body's envelope is not the smaller"
        );
        let report = audit_bodies::benchmark(ledger, 1).await?;
        let top = report["sample"]
            .as_array()
            .context("no sample")?
            .iter()
            .max_by_key(|entry| entry["size_rank"].as_u64().unwrap_or(0))
            .context("an empty sample")?;
        ensure!(
            top["block_hash"] == json!(landed[0].block_hash)
                && top["decoded_bytes"] == largest.len(),
            "{report}"
        );
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// Second pre-push review, item 1: a `compress --skip-damaged` batch that
/// skipped a damaged raw row fails, although it stopped at its batch limit.
#[tokio::test]
async fn a_compress_batch_that_skipped_a_damaged_row_fails_at_its_limit() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        let mut landed = Vec::new();
        for nonce in 191..194 {
            landed.push(land_block(ledger, nonce).await?);
        }
        archive::seal(ledger, P0).await?;
        landed.sort_by(|a, b| a.block_hash.cmp(&b.block_hash));
        let mut corrupt = landed[0].canonical.clone();
        corrupt.push(b' ');
        set_stored(ledger, &landed[0].block_hash, Some(&corrupt)).await?;
        let mut options = conversion(audit_body::AuditBodyCodec::Zstd);
        options.skip_damaged = true;
        options.max_rows = Some(1);
        let (summary, _) = convert(ledger, &options).await?;
        ensure!(
            summary["outcome"] == "limit"
                && summary["converted"] == 1
                && summary["remaining"]["damaged"] == 1,
            "{summary}"
        );
        let refusal = audit_bodies::convert_refusal(&summary)
            .context("a batch that skipped a damaged row succeeded")?;
        ensure!(
            refusal.contains("1 raw row(s) that failed their digest")
                && refusal.contains("batch limit"),
            "{refusal}"
        );
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// A stop that is already set when a conversion starts over rows it has
/// nothing to do with (a raw table for `decompress`, a converted one for
/// `compress`) ends the run as `stopped`, never `complete`: the walk reads
/// the stop before its first page of row headers, not only before a row it
/// converts. A stop that arrives once a batch is done ends the run at its
/// limit, as the batch limit alone would have.
#[tokio::test]
async fn a_stop_ends_a_walk_over_rows_the_conversion_passes_over() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        for nonce in 201..204 {
            land_block(ledger, nonce).await?;
        }
        archive::seal(ledger, P0).await?;
        let (stop, stopped) = tokio::sync::watch::channel(true);

        // decompress over raw rows only.
        let mut options = conversion(audit_body::AuditBodyCodec::Raw);
        options.stop = Some(stopped.clone());
        let (summary, _) = convert(ledger, &options).await?;
        ensure!(
            summary["outcome"] == "stopped" && summary["converted"] == 0,
            "{summary}"
        );
        ensure!(
            audit_bodies::convert_refusal(&summary).is_some(),
            "a stopped decompress succeeded: {summary}"
        );

        // A stop sent as the one-row batch's row is reported: the batch is
        // done, so the run ends at its limit and does not fail.
        let (signal, signalled) = tokio::sync::watch::channel(false);
        let mut options = conversion(audit_body::AuditBodyCodec::Zstd);
        options.max_rows = Some(1);
        options.stop = Some(signalled);
        let summary = audit_bodies::convert(ledger, &options, |line| {
            if line.get("to").is_some() {
                signal.send_replace(true);
            }
        })
        .await?;
        ensure!(
            *signal.borrow() && summary["outcome"] == "limit" && summary["converted"] == 1,
            "{summary}"
        );
        ensure!(
            audit_bodies::convert_refusal(&summary).is_none(),
            "a compress batch stopped after its last row failed: {summary}"
        );

        // Convert the two raw rows left, then compress over envelopes only.
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Zstd)).await?;
        ensure!(
            summary["outcome"] == "complete" && summary["converted"] == 2,
            "{summary}"
        );
        let mut options = conversion(audit_body::AuditBodyCodec::Zstd);
        options.stop = Some(stopped);
        let (summary, _) = convert(ledger, &options).await?;
        ensure!(
            summary["outcome"] == "stopped" && summary["converted"] == 0,
            "{summary}"
        );
        ensure!(
            audit_bodies::convert_refusal(&summary).is_some(),
            "a stopped compress succeeded: {summary}"
        );
        drop(stop);
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// A batch whose limit is reached on the last row it converts still walks
/// to the end and, for `decompress`, looks behind its cursor: with nothing
/// left it ends `complete` and does not fail. A zero batch over a table with
/// nothing to convert is complete too.
#[tokio::test]
async fn a_batch_that_reaches_its_limit_on_the_last_row_is_complete() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        for nonce in 211..214 {
            land_block(ledger, nonce).await?;
        }
        archive::seal(ledger, P0).await?;
        for to in [
            audit_body::AuditBodyCodec::Zstd,
            audit_body::AuditBodyCodec::Raw,
        ] {
            let mut options = conversion(to);
            options.max_rows = Some(3);
            let (summary, _) = convert(ledger, &options).await?;
            ensure!(
                summary["outcome"] == "complete" && summary["converted"] == 3,
                "{summary}"
            );
            ensure!(
                audit_bodies::convert_refusal(&summary).is_none(),
                "a {} batch that converted every row failed: {summary}",
                to.name()
            );
        }
        let mut options = conversion(audit_body::AuditBodyCodec::Raw);
        options.max_rows = Some(0);
        let (summary, _) = convert(ledger, &options).await?;
        ensure!(
            summary["outcome"] == "complete" && summary["converted"] == 0,
            "{summary}"
        );
        ensure!(
            audit_bodies::convert_refusal(&summary).is_none(),
            "an empty decompress batch failed: {summary}"
        );
        Ok(())
    }
    .await;
    fixture.close(result).await
}

/// A database reply that does not come within its bound (here a page of
/// row headers held behind another session's lock, with the three bounds
/// shortened to distinct values) ends the run `failed`, within that bound
/// and not another, with its summary and a "no reply" error, instead of
/// waiting forever as it would on a host that vanished. The abandoned
/// connection is never used again; from PostgreSQL 14 the server ends its
/// session, and the conversion lock with it, while the table lock it waited
/// behind is still held. The rows are as they were.
#[tokio::test]
async fn a_conversion_that_gets_no_reply_in_time_ends_with_its_summary() -> Result<()> {
    let Some(fixture) = Fixture::open().await? else {
        return Ok(());
    };
    let result = async {
        let ledger = &fixture.ledger;
        for nonce in 221..224 {
            land_block(ledger, nonce).await?;
        }
        archive::seal(ledger, P0).await?;
        let mut holding = PgConnection::connect(&fixture.database.url).await?;
        let mut holder = holding.begin().await?;
        sqlx::query("LOCK TABLE qbit_pool_audit_bundles IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *holder)
            .await?;
        let mut options = conversion(audit_body::AuditBodyCodec::Zstd);
        // compress's page of headers waits on the small bound.
        let small = std::time::Duration::from_secs(2);
        options.reply_bounds = audit_bodies::ReplyBounds {
            small,
            exact_page: std::time::Duration::from_secs(10),
            body: std::time::Duration::from_secs(20),
        };
        let started = std::time::Instant::now();
        let ended = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            audit_bodies::convert(ledger, &options, |_| {}),
        )
        .await
        .context("the conversion did not give its wait up")?;
        let took = started.elapsed();
        ensure!(
            took >= small && took < small + std::time::Duration::from_secs(6),
            "the run gave up after {took:?}, not after the small bound"
        );
        let error = ended.expect_err("a conversion with no reply reported success");
        let failed = error
            .downcast_ref::<audit_bodies::ConvertFailed>()
            .context("the error carried no summary")?;
        let summary = &failed.summary;
        ensure!(
            summary["outcome"] == "failed" && summary["converted"] == 0,
            "{summary}"
        );
        let message = summary["error"].as_str().unwrap_or_default();
        ensure!(
            message.contains(
                "no reply from the database within 2 s while reading a page of row headers"
            ) && message.contains("the connection may be gone"),
            "{message}"
        );
        ensure!(
            audit_bodies::convert_refusal(summary)
                .is_some_and(|refusal| refusal.contains("no reply")),
            "{summary}"
        );

        // The abandoned session ends once the server sees its client gone,
        // and with it the conversion lock.
        let mut watcher = PgConnection::connect(&fixture.database.url).await?;
        let checks_client: bool =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::int >= 140000")
                .fetch_one(&mut watcher)
                .await?;
        let mut holder = Some(holder);
        if !checks_client {
            // No client check: the session runs on until the table lock is
            // released.
            holder.take().context("held")?.rollback().await?;
        }
        let lock = audit_bodies::AUDIT_BODIES_LOCK;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let held: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND granted \
                 AND classid::bigint=$1 AND objid::bigint=$2 AND objsubid=1 \
                 AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))",
            )
            .bind(lock >> 32)
            .bind(lock & 0xffff_ffff)
            .fetch_one(&mut watcher)
            .await?;
            if !held {
                break;
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "the abandoned session still holds the conversion lock (table lock still held: {})",
                holder.is_some()
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        if let Some(held) = holder.take() {
            held.rollback().await?;
        }
        drop(holder);
        holding.close().await?;
        watcher.close().await?;
        let (summary, _) = convert(ledger, &conversion(audit_body::AuditBodyCodec::Zstd)).await?;
        ensure!(
            summary["outcome"] == "complete" && summary["converted"] == 3,
            "{summary}"
        );
        Ok(())
    }
    .await;
    fixture.close(result).await
}
