pub(super) use super::charts::{block_markers, hashrate_series, network_hashrate};
use super::*;
use chrono::DateTime;
use num_bigint::BigUint;
use num_traits::Zero;
use std::future::Future;
use tokio::sync::watch;

pub(super) fn big(v: &Value) -> BigUint {
    v.as_str()
        .map(str::to_string)
        .unwrap_or_else(|| v.to_string())
        .parse()
        .unwrap_or_default()
}
pub(super) fn big_json(n: BigUint) -> Value {
    serde_json::from_str(&n.to_string()).expect("integer")
}
pub(super) fn number(v: &Value) -> Value {
    if v.is_string() {
        serde_json::from_str(v.as_str().unwrap()).unwrap_or(Value::Null)
    } else {
        v.clone()
    }
}
pub(super) fn numeric_fields(value: &mut Value, fields: &[&str]) {
    if let Some(rows) = value.as_array_mut() {
        for row in rows {
            for field in fields {
                if row.get(*field).is_some() {
                    row[*field] = number(&row[*field]);
                }
            }
        }
    }
}
fn round_even(n: BigUint, d: BigUint) -> BigUint {
    let q = &n / &d;
    let rem = &n % &d;
    let twice = rem * 2u8;
    if twice > d || twice == d && (&q % 2u8) != BigUint::zero() {
        q + 1u8
    } else {
        q
    }
}
pub(super) fn ratio(n: BigUint, d: BigUint) -> String {
    if n.is_zero() || d.is_zero() {
        return "0".into();
    }
    let ten = BigUint::from(10u8);
    let mut exponent = n.to_string().len() as i32 - d.to_string().len() as i32;
    let below = if exponent >= 0 {
        n < (&d * ten.pow(exponent as u32))
    } else {
        (&n * ten.pow((-exponent) as u32)) < d
    };
    if below {
        exponent -= 1;
    }
    let places = 27 - exponent;
    let value = if places >= 0 {
        round_even(n * ten.pow(places as u32), d)
    } else {
        round_even(n, d * ten.pow((-places) as u32))
    };
    if places <= 0 {
        return format!("{}{}", value, "0".repeat((-places) as usize));
    }
    let text = format!("{:0>width$}", value, width = places as usize + 1);
    let split = text.len() - places as usize;
    let fraction = text[split..].trim_end_matches('0');
    if fraction.is_empty() {
        text[..split].into()
    } else {
        format!("{}.{fraction}", &text[..split])
    }
}
pub(super) fn normalized_decimal(value: &Value) -> Value {
    match value.as_str() {
        Some(v) if v.contains('.') => json!(v.trim_end_matches('0').trim_end_matches('.')),
        _ => value.clone(),
    }
}
/// Qbit uses a 207fffff pow limit and millionths of its own difficulty unit.
pub(super) fn hashes_per_scaled_unit() -> (BigUint, BigUint) {
    (
        BigUint::from(1u8) << 256usize,
        (BigUint::from(0x7fffffu64) << 232usize) * 1_000_000u64,
    )
}
pub(super) fn hashrate(d: &Value, seconds: u64) -> Value {
    let (n, den) = hashes_per_scaled_unit();
    json!(ratio(
        big(d) * n,
        den * seconds.max(1) * 1_000_000_000_000u64
    ))
}
pub(super) fn eta(hashrate: &Value, difficulty: &Value) -> Value {
    let Some(rate) = hashrate.as_str() else {
        return Value::Null;
    };
    let (whole, fraction) = rate.split_once('.').unwrap_or((rate, ""));
    let Ok(rate_n) = format!("{whole}{fraction}").parse::<BigUint>() else {
        return Value::Null;
    };
    if rate_n.is_zero() {
        return Value::Null;
    }
    let rate_d = BigUint::from(10u8).pow(fraction.len() as u32);
    let (hash_n, hash_d) = hashes_per_scaled_unit();
    big_json(round_even(
        big(difficulty) * hash_n * rate_d,
        hash_d * rate_n * 1_000_000_000_000u64,
    ))
}
pub(super) fn pagination(page: i64, limit: i64, total: i64) -> Value {
    json!({"page":page,"limit":limit,"total_count":total,"total_pages":if total==0 {0}else{(total-1)/limit+1}})
}
pub(super) fn page_payload(mut value: Value, page: i64, limit: i64) -> Value {
    value["pagination"] = pagination(page, limit, value["total_count"].as_i64().unwrap_or(0));
    value.as_object_mut().unwrap().remove("total_count");
    value
}
pub(super) fn timestamp(v: &Value) -> Value {
    let Some(s) = v.as_str() else {
        return Value::Null;
    };
    DateTime::parse_from_rfc3339(s)
        .or_else(|_| DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z"))
        .map(|d| json!(d.to_rfc3339_opts(SecondsFormat::Secs, true)))
        .unwrap_or(Value::Null)
}
pub(super) fn link(prefix: &Option<String>, id: &Value) -> Value {
    match (prefix, id.as_str().filter(|s| !s.is_empty())) {
        (Some(p), Some(id)) => json!(format!("{}/{id}", p.trim_end_matches('/'))),
        _ => Value::Null,
    }
}
pub(super) async fn owed(state: &ApiState) -> ApiResult<Value> {
    Ok(sqlx::query_scalar("SELECT COALESCE(jsonb_agg(jsonb_build_object('recipient_id',miner_id,'order_key',payout_order_key,'p2mr_program_hex',encode(p2mr_program,'hex'),'balance_sats',owed_balance_sats) ORDER BY payout_order_key,miner_id),'[]'::jsonb) FROM qbit_current_owed_balances()").fetch_one(&state.pool).await?)
}
pub(super) async fn audit_payouts(state: &ApiState, hash: &str) -> ApiResult<Value> {
    let mut rows: Value = sqlx::query_scalar(include_str!("queries/audit_block_payouts.sql"))
        .bind(hash)
        .fetch_one(&state.pool)
        .await?;
    if rows.as_array().is_none_or(Vec::is_empty) {
        return Err(ApiError::missing("unknown PRISM block"));
    }
    numeric_fields(&mut rows, &["carry_forward_balance_sats"]);
    Ok(
        json!({"schema":"qbit.prism.audit-block-payouts.v1","ledger_backend":"postgres-native","block_hash":hash,"rows":rows}),
    )
}
pub(super) async fn bundle(state: &ApiState, id: &str, commitment: bool) -> ApiResult<Value> {
    bundle_with(state, id, commitment, BodyReader::Audit)
        .await
        .map_err(BundleError::into_api)
}
/// The message of a legacy body that is not at its recorded location.
const BODY_NOT_RETRIEVABLE: &str = "audit bundle body is not retrievable";
/// The message of an address no audit row answers, including one whose row
/// was re-imported under another digest between the lookup and the read.
const UNKNOWN_ARTIFACT: &str = "unknown public PRISM artifact";
/// Why a legacy body could not be served from its recorded `body_uri`.
enum LegacyBodyError {
    /// The body, or a share segment it names, is not at its recorded location.
    Absent,
    /// A body is there but could not be read, parsed or proven.
    Fault {
        message: &'static str,
        error: String,
    },
    Internal,
}
impl LegacyBodyError {
    fn io(error: std::io::Error) -> Self {
        if error.kind() == std::io::ErrorKind::NotFound {
            Self::Absent
        } else {
            Self::fault(BODY_NOT_RETRIEVABLE, error)
        }
    }
    /// A share segment named by a v2 or body-ref envelope is absent the same
    /// way; every other envelope failure is a fault.
    fn parse(error: qbit_prism::AuditBodyRefError) -> Self {
        match error {
            qbit_prism::AuditBodyRefError::Io(error) => Self::io(error),
            error => Self::fault(BODY_NOT_RETRIEVABLE, error),
        }
    }
    fn fault(message: &'static str, error: impl std::fmt::Display) -> Self {
        Self::Fault {
            message,
            error: error.to_string(),
        }
    }
}
/// A bundle read's failure. On the artifact routes only `Absent`, a proven
/// absence, answers 404; a read timeout keeps its 503 and anything else is a
/// 500, whatever its code.
enum BundleError {
    /// The row went away, or stopped answering the address it was found by,
    /// between the artifact lookup and this read; or its legacy body is not at
    /// its recorded location.
    Absent(ApiError),
    Other(ApiError),
}
impl BundleError {
    fn into_api(self) -> ApiError {
        match self {
            Self::Absent(error) | Self::Other(error) => error,
        }
    }
}
impl From<ApiError> for BundleError {
    fn from(error: ApiError) -> Self {
        Self::Other(error)
    }
}
impl From<sqlx::Error> for BundleError {
    fn from(error: sqlx::Error) -> Self {
        Self::Other(error.into())
    }
}
/// Who reads a legacy body, which decides what its failure answers and logs.
#[derive(Clone, Copy)]
enum BodyReader<'a> {
    /// The audit views answer 404 for any legacy body they cannot serve.
    Audit,
    /// `/public/v1/artifacts/<sha>`, for that address, answers 404 only for a
    /// body that is not there, as before `import-audits` stores the row
    /// (#735), and that includes a 2.x v2 body whose share segments are
    /// missing. A body that is there but cannot be read or proven is a server
    /// fault, and so is a 2.x v2 body this build cannot verify yet (#731):
    /// each 500 it serves is logged at warn.
    Artifact(&'a str),
    /// `artifact()` answers the same for the same address, logged at debug
    /// only: its live caller, the settlement-artifacts link check, serves none
    /// of these answers.
    LinkCheck(&'a str),
}
impl<'a> BodyReader<'a> {
    /// The address an artifact read found its row by.
    fn address(self) -> Option<&'a str> {
        match self {
            Self::Audit => None,
            Self::Artifact(address) | Self::LinkCheck(address) => Some(address),
        }
    }
    /// The block, the artifact and the body's recorded location go to the
    /// server log only, never into a response.
    fn body_failure(
        self,
        error: LegacyBodyError,
        block_hash: &str,
        artifact_sha256: &str,
        body_uri: &str,
    ) -> BundleError {
        match (self, error) {
            (_, LegacyBodyError::Internal) => ApiError::internal().into(),
            // The audit views log nothing, as before.
            (Self::Audit, LegacyBodyError::Absent) => {
                BundleError::Absent(ApiError::missing(BODY_NOT_RETRIEVABLE))
            }
            (Self::Audit, LegacyBodyError::Fault { message, .. }) => {
                ApiError::missing(message).into()
            }
            (_, LegacyBodyError::Absent) => {
                tracing::debug!(
                    block_hash,
                    artifact_sha256,
                    body_uri,
                    "legacy audit body is not at its recorded location"
                );
                BundleError::Absent(ApiError::missing(BODY_NOT_RETRIEVABLE))
            }
            (reader, LegacyBodyError::Fault { message, error }) => {
                if matches!(reader, Self::Artifact(_)) {
                    tracing::warn!(
                        block_hash,
                        artifact_sha256,
                        body_uri,
                        reason = message,
                        %error,
                        "legacy audit body cannot be served"
                    );
                } else {
                    tracing::debug!(
                        block_hash,
                        artifact_sha256,
                        body_uri,
                        reason = message,
                        %error,
                        "legacy audit body cannot be served"
                    );
                }
                ApiError::internal().into()
            }
        }
    }
}
/// Reads a legacy body from its recorded `body_uri` and proves it against the
/// row's advertised digest.
fn read_legacy_body(uri: &str, expected: &str) -> Result<Value, LegacyBodyError> {
    // A local path, or a `file://` URI for one. Any other scheme names a store
    // this server does not read, so no wait makes that body retrievable here.
    let path = match uri.strip_prefix("file://") {
        Some(path) => path,
        None if uri.contains("://") => {
            return Err(LegacyBodyError::fault(
                BODY_NOT_RETRIEVABLE,
                "unsupported body URI scheme",
            ))
        }
        None => uri,
    };
    let path = std::path::Path::new(path);
    let bytes = std::fs::read(path).map_err(LegacyBodyError::io)?;
    let body: Value = serde_json::from_slice(&bytes)
        .map_err(|error| LegacyBodyError::fault("audit bundle body is not valid JSON", error))?;
    if matches!(
        body["schema"].as_str(),
        Some(qbit_prism::AUDIT_BODY_REF_SCHEMA | qbit_prism::AUDIT_BUNDLE_V2_SCHEMA)
    ) {
        let parsed = qbit_prism::parse_audit_bundle_value(body, path.parent())
            .map_err(LegacyBodyError::parse)?;
        let canonical = qbit_prism::canonical_audit_bundle_bytes(&parsed)
            .map_err(|_| LegacyBodyError::Internal)?;
        if hex::encode(Sha256::digest(&canonical)) != expected {
            return Err(LegacyBodyError::fault(
                "audit bundle body hash mismatch",
                "canonical bytes differ from audit_bundle_sha256",
            ));
        }
        serde_json::to_value(parsed).map_err(|_| LegacyBodyError::Internal)
    } else {
        if hex::encode(Sha256::digest(&bytes)) != expected {
            return Err(LegacyBodyError::fault(
                "audit bundle body hash mismatch",
                "body bytes differ from audit_bundle_sha256",
            ));
        }
        Ok(body)
    }
}
async fn bundle_with(
    state: &ApiState,
    id: &str,
    commitment: bool,
    reader: BodyReader<'_>,
) -> Result<Value, BundleError> {
    let sql = if commitment {
        include_str!("queries/audit_bundle_by_commitment.sql")
    } else {
        include_str!("queries/audit_bundle.sql")
    };
    let mut value: Value = sqlx::query_scalar(sql)
        .bind(id)
        .fetch_one(&state.pool)
        .await?;
    if value.is_null() {
        return Err(BundleError::Absent(ApiError::missing(if commitment {
            "unknown PRISM audit commitment"
        } else {
            "unknown PRISM block"
        })));
    }
    // An artifact read found this row by its address. A row re-imported since
    // then answers another address, and its body is not this artifact.
    if reader
        .address()
        .is_some_and(|address| value["audit_bundle_sha256"] != address)
    {
        return Err(BundleError::Absent(ApiError::missing(UNKNOWN_ARTIFACT)));
    }
    if value["has_canonical_audit_bytes"] == true {
        // Stored canonical bytes are authoritative over any inline or
        // filesystem copy and over a reconstruction, whatever the row's
        // shape, so the query above projected no inline body for them. A
        // native row is sealed before its shares are archived (#144), and
        // after the detach only these bytes can still serve its advertised
        // digest. A corrupt value refuses the row; it never falls back to
        // body_uri, even when that file still exists.
        //
        // The bytes and their decode outlive the read connection, so the
        // read concurrency bounds them here. The permit moves into the
        // blocking decode: a dropped request cannot free it before the
        // decode ends. Waiting for it spends the request's own deadline.
        let permit = state
            .audit_decodes
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ApiError::internal())?;
        let row: Option<(String, Option<Vec<u8>>)> = sqlx::query_as(
            "SELECT audit_bundle_sha256,canonical_audit_bytes FROM qbit_pool_audit_bundles \
             WHERE block_hash=$1",
        )
        .bind(
            value["block_hash"]
                .as_str()
                .ok_or_else(ApiError::internal)?,
        )
        .fetch_optional(&state.pool)
        .await?;
        // The address was checked against the first read; a row re-imported
        // since is another audit, not a corrupt one.
        if let (Some(address), Some((advertised, _))) = (reader.address(), &row) {
            if advertised != address {
                return Err(BundleError::Absent(ApiError::missing(UNKNOWN_ARTIFACT)));
            }
        }
        let canonical = row.and_then(|(_, bytes)| bytes);
        if let Some(bytes) = canonical {
            let expected = value["audit_bundle_sha256"]
                .as_str()
                .ok_or_else(ApiError::internal)?
                .to_string();
            value["audit_bundle"] =
                crate::ledger::decode_canonical_audit_body(bytes, expected, Some(permit))
                    .await
                    .map_err(|error| {
                        tracing::warn!(%error,"stored canonical audit decode failed");
                        audit_read_error(error)
                    })?;
        }
    } else if !value["share_snapshot_sha256"].is_null() {
        // An unsealed native body is rebuilt from its share snapshot and its
        // canonical digest is recomputed, both proportional to the window.
        // That work runs after the read connections are released, so it
        // shares the read concurrency through the same limit as a stored
        // decode. The permit is taken here, before `materialize_audit_row`,
        // so it also spans that call's snapshot lookup and window read, the
        // two database round trips that precede the blocking job: the limit
        // bounds a native row's database work as well as its CPU work. The
        // permit moves into the blocking job: a dropped request cannot free
        // it before the rebuild ends. Waiting for it spends the request's own
        // deadline.
        let permit = state
            .audit_decodes
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ApiError::internal())?;
        crate::ledger::materialize_audit_row(&state.pool, &mut value, Some(permit))
            .await
            .map_err(|error| {
                tracing::warn!(%error,"audit snapshot reconstruction failed");
                audit_read_error(error)
            })?;
        // The digest was checked against `audit_bundle_sha256` by the rebuild;
        // the query above always projects that column, so a native row that
        // reached here has proven its canonical bytes.
        if value["audit_bundle_sha256"].as_str().is_none() {
            return Err(ApiError::internal().into());
        }
    }
    if value["audit_bundle"].is_null() {
        let uri = value["body_uri"]
            .as_str()
            .ok_or_else(ApiError::internal)?
            .to_string();
        let expected = value["audit_bundle_sha256"]
            .as_str()
            .ok_or_else(ApiError::internal)?
            .to_string();
        let (read, uri, expected) =
            tokio::task::spawn_blocking(move || (read_legacy_body(&uri, &expected), uri, expected))
                .await
                .map_err(|_| ApiError::internal())?;
        let block_hash = value["block_hash"].as_str().unwrap_or_default();
        let read = read.map_err(|error| reader.body_failure(error, block_hash, &expected, &uri));
        value["audit_bundle"] = read?;
    }
    let object = value.as_object_mut().unwrap();
    for internal in [
        "body_uri",
        "share_snapshot_sha256",
        "has_canonical_audit_bytes",
    ] {
        object.remove(internal);
    }
    Ok(value)
}
pub(super) async fn manifest_set(state: &ApiState, hash: &str) -> ApiResult<Value> {
    let v: Value = sqlx::query_scalar("SELECT qbit_audit_block_fanouts($1)")
        .bind(hash)
        .fetch_one(&state.pool)
        .await?;
    if v.is_null() {
        Err(ApiError::missing("unknown CTV fanout block"))
    } else {
        Ok(v)
    }
}
pub(super) async fn fanout(state: &ApiState, hash: &str) -> ApiResult<Value> {
    let v: Value = sqlx::query_scalar("SELECT qbit_fanout_status($1)")
        .bind(hash)
        .fetch_one(&state.pool)
        .await?;
    if v.is_null() {
        Err(ApiError::missing("unknown CTV fanout"))
    } else {
        Ok(v)
    }
}
/// One page of the pending CTV fanouts, for `/public/v1/fanouts/pending` and
/// `/audit/fanouts/pending`: each fanout of a confirmed block still to settle
/// and due now, in block, chunk and txid order.
///
/// Its statement names the pending settlement statuses rather than excluding
/// the settled ones (#688): `NOT IN` is no index condition, so a cache miss
/// read every fanout, the settled ones included, where
/// `qbit_ctv_fanout_artifacts_status_idx` serves the list.
/// `ledger_postgres::pending_fanouts_plan` checks the list against the
/// schema's statuses, the plan, and the `NOT IN` statement's output.
pub(super) async fn pending_fanouts(state: &ApiState, page: i64, limit: i64) -> ApiResult<Value> {
    let value: Value = sqlx::query_scalar(include_str!("queries/pending_fanouts.sql"))
        .bind(limit)
        .bind((page - 1) * limit)
        .fetch_one(&state.pool)
        .await?;
    Ok(page_payload(value, page, limit))
}
pub(super) async fn artifact_document(state: &ApiState, hash: &str) -> ApiResult<Payload> {
    let canonical: Option<String> = sqlx::query_scalar("SELECT canonical_json FROM (SELECT manifest_set_json AS canonical_json FROM qbit_ctv_fanout_sets WHERE manifest_set_sha256=$1 UNION ALL SELECT manifest_json FROM qbit_ctv_fanout_artifacts WHERE manifest_sha256=$1) rows LIMIT 1")
        .bind(hash).fetch_optional(&state.pool).await?;
    if let Some(canonical) = canonical {
        // A manifest is small, and nothing has digested it yet, so it is
        // hashed here and served under the address that proved it.
        if hex::encode(Sha256::digest(canonical.as_bytes())) != hash {
            return Err(ApiError::internal());
        }
        return Ok(Payload::addressed(canonical.into_bytes(), hash));
    }
    let block_hash: Option<String> = sqlx::query_scalar(
        "SELECT block_hash FROM qbit_pool_audit_bundles WHERE audit_bundle_sha256=$1 LIMIT 1",
    )
    .bind(hash)
    .fetch_optional(&state.pool)
    .await?;
    let block_hash = block_hash.ok_or_else(|| ApiError::missing(UNKNOWN_ARTIFACT))?;
    // Only audit artifacts are admitted here: the manifests above are served
    // from their stored JSON and never wait behind a rebuild. Past the cap a
    // request is refused at once, after the two point lookups above and
    // before any audit read, instead of spending its deadline in the queue.
    // The admission lives in the computation, not in the request, so with the
    // response cache on, identical requests collapse into one computation and
    // one place under the cap, and it ends with that computation.
    let _admitted =
        state
            .audit_artifacts
            .clone()
            .try_acquire_owned()
            .map_err(|error| match error {
                tokio::sync::TryAcquireError::NoPermits => ApiError::audit_artifact_busy(),
                tokio::sync::TryAcquireError::Closed => ApiError::internal(),
            })?;
    // Stored bytes are digested and parsed, and a native row is rebuilt from
    // its window, all proportional to the window and all outliving the read
    // connection. Their own limit bounds them, never the read concurrency.
    // The permit is taken before the row read, so it also spans a rebuild's
    // snapshot lookup and window read, and it moves into the blocking job: a
    // dropped request cannot free it before that job ends. Waiting for it
    // spends the request's own deadline.
    let permit = state
        .audit_rebuilds
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| ApiError::internal())?;
    let canonical = crate::ledger::audit_canonical_bytes_admitted(
        &state.pool,
        &block_hash,
        Some(hash),
        Some(permit),
    )
    .await
    .map_err(|error| {
        if error.is::<crate::ledger::AuditReaddressed>() {
            ApiError::missing(UNKNOWN_ARTIFACT)
        } else {
            audit_read_error(error)
        }
    })?;
    if let Some(canonical) = canonical {
        // The bytes were digested against `audit_bundle_sha256` inside the
        // blocking job, under the permit, after the read checked that the row
        // still advertises this address: an audit artifact is never hashed a
        // second time on a runtime thread, where a window-sized pass would
        // stall every other task.
        return Ok(Payload::addressed(canonical, hash));
    }
    let mut payload = Payload::json(
        bundle_with(state, &block_hash, false, BodyReader::Artifact(hash))
            .await
            .map_err(artifact_fallback_error)?["audit_bundle"]
            .take(),
    );
    payload.canonical_fallback = Some("missing".into());
    Ok(payload)
}

pub(super) async fn artifact(state: &ApiState, hash: &str) -> ApiResult<Value> {
    let v:Option<Value>=sqlx::query_scalar("SELECT artifact FROM (SELECT manifest_set AS artifact FROM qbit_ctv_fanout_sets WHERE manifest_set_sha256=$1 UNION ALL SELECT manifest FROM qbit_ctv_fanout_artifacts WHERE manifest_sha256=$1) t LIMIT 1").bind(hash).fetch_optional(&state.pool).await?;
    if let Some(value) = v {
        return Ok(value);
    }
    let block: Option<String> = sqlx::query_scalar(
        "SELECT block_hash FROM qbit_pool_audit_bundles WHERE audit_bundle_sha256=$1 LIMIT 1",
    )
    .bind(hash)
    .fetch_optional(&state.pool)
    .await?;
    if let Some(block) = block {
        return Ok(
            bundle_with(state, &block, false, BodyReader::LinkCheck(hash))
                .await
                .map_err(artifact_fallback_error)?["audit_bundle"]
                .take(),
        );
    }
    Err(ApiError::missing(UNKNOWN_ARTIFACT))
}
fn audit_read_error(error: anyhow::Error) -> ApiError {
    match error.downcast::<sqlx::Error>() {
        Ok(error) => ApiError::from(error),
        Err(_) => ApiError::internal(),
    }
}
fn artifact_fallback_error(error: BundleError) -> ApiError {
    match error {
        BundleError::Absent(error) => error,
        BundleError::Other(error) if error.code == "read_timeout" => error,
        BundleError::Other(_) => ApiError::internal(),
    }
}
pub(super) async fn blocks(
    state: &ApiState,
    page: i64,
    limit: i64,
    filter: &str,
) -> ApiResult<Value> {
    let mut value: Value = sqlx::query_scalar(include_str!("queries/dashboard_blocks.sql"))
        .bind(limit)
        .bind((page - 1) * limit)
        .bind(filter)
        .fetch_one(&state.pool)
        .await?;
    for row in value["rows"].as_array_mut().unwrap() {
        row["explorer_url"] = link(&state.config.explorer_block_url, &row["hash"]);
    }
    Ok(page_payload(value, page, limit))
}
pub(super) async fn workers(
    state: &ApiState,
    id: &str,
    page: i64,
    limit: i64,
    search: Option<&str>,
    hide: bool,
) -> ApiResult<Value> {
    let mut value: Value =
        sqlx::query_scalar(include_str!("queries/dashboard_miner_worker_rows.sql"))
            .bind(id)
            .bind(search)
            .bind(hide)
            .bind(limit)
            .bind((page - 1) * limit)
            .fetch_one(&state.pool)
            .await?;
    for row in value["rows"].as_array_mut().unwrap() {
        row["hashrate_ths_60s"] = hashrate(&row["m1_difficulty"], 60);
        row["hashrate_ths_3h"] = hashrate(&row["h3_difficulty"], 10800);
        row.as_object_mut().unwrap().remove("m1_difficulty");
        row.as_object_mut().unwrap().remove("h3_difficulty");
    }
    Ok(page_payload(value, page, limit))
}
pub(super) async fn payouts(
    state: &ApiState,
    id: &str,
    page: i64,
    limit: i64,
    earnings: bool,
) -> ApiResult<Value> {
    let sql = if earnings {
        include_str!("queries/dashboard_miner_earning_rows.sql")
    } else {
        include_str!("queries/dashboard_miner_payout_rows.sql")
    };
    let mut value: Value = sqlx::query_scalar(sql)
        .bind(id)
        .bind(limit)
        .bind((page - 1) * limit)
        .fetch_one(&state.pool)
        .await?;
    for row in value["rows"].as_array_mut().unwrap() {
        *row = if earnings {
            let gross = big(&row["gross_amount_sats"]);
            let fee = big(&row["settlement_fee_sats"]);
            let net = if gross >= fee {
                &gross - &fee
            } else {
                BigUint::zero()
            };
            json!({"block_height":row["block_height"],"block_hash":row["block_hash"],"found_at":timestamp(&row["found_at"]),"reward_share_percent":normalized_decimal(&row["reward_share_percent"]),"gross_earning_bits":big_json(gross),"settlement_fee_bits":big_json(fee),"net_earning_bits":big_json(net),"maturity_state":row["maturity_state"],"settlement_artifacts_url":format!("/public/v1/blocks/{}/settlement-artifacts",row["block_hash"].as_str().unwrap_or("")),"explorer_url":link(&state.config.explorer_block_url,&row["block_hash"])})
        } else {
            let onchain = row["action"] == "onchain";
            let fanout = onchain && row["fanout_txid"].as_str().is_some_and(|s| !s.is_empty());
            let txid = if fanout {
                row["fanout_txid"].clone()
            } else if onchain {
                row["coinbase_txid"].clone()
            } else {
                Value::Null
            };
            json!({"block_height":row["block_height"],"block_hash":row["block_hash"],"created_at":timestamp(&row["created_at"]),"transaction_id":txid,"transaction_kind":if fanout{"ctv_fanout"}else if !txid.is_null(){"coinbase"}else{"carry_forward"},"onchain_amount_bits":if fanout{row["fanout_amount_sats"].clone()}else{row["onchain_amount_sats"].clone()},"carry_forward_balance_bits":number(&row["carry_forward_balance_sats"]),"action":row["action"],"maturity_state":row["maturity_state"],"explorer_url":link(&state.config.explorer_tx_url,&txid)})
        };
    }
    Ok(page_payload(value, page, limit))
}
pub(super) async fn reward_leaderboard(
    state: &ApiState,
    difficulty: &str,
    page: i64,
    limit: i64,
    search: Option<&str>,
    recipient: Option<&str>,
) -> ApiResult<Value> {
    let value: Value = sqlx::query_scalar(include_str!("queries/dashboard_reward_leaderboard.sql"))
        .bind(difficulty)
        .bind(search)
        .bind(recipient)
        .bind(limit)
        .bind((page - 1) * limit)
        .fetch_one(&state.pool)
        .await?;
    let span = value["observed_span_seconds"].as_u64();
    let counted = big(&value["counted_window_weight"]);
    let requested = difficulty.parse::<BigUint>().unwrap_or_default() * 8u8;
    let pool_hashrate = span
        .filter(|n| *n > 0)
        .map(|n| hashrate(&value["counted_window_weight"], n))
        .unwrap_or(Value::Null);
    let mut rows = value["rows"].clone();
    for row in rows.as_array_mut().unwrap() {
        row["share_percent"] = normalized_decimal(&row["share_percent"]);
        row["hashrate_ths"] = span
            .filter(|n| *n > 0)
            .map(|n| hashrate(&row["counted_share_difficulty"], n))
            .unwrap_or(Value::Null);
    }
    Ok(
        json!({"schema":"prism.dashboard.leaderboard.v2","generated_at":value["ended_at"],"window":{"id":"reward","started_at":value["oldest_share_accepted_at"],"ended_at":value["ended_at"],"observed_span_seconds":value["observed_span_seconds"],"network_difficulty":difficulty,"window_multiplier":8,"requested_window_weight":requested.to_string(),"counted_window_weight":counted.to_string(),"included_share_count":value["included_share_count"],"is_complete":!requested.is_zero()&&counted>=requested},"totals":{"pool_hashrate_ths":pool_hashrate,"pool_counted_share_difficulty":counted.to_string(),"participant_count":value["participant_count"],"expected_time_to_block_seconds":eta(&pool_hashrate,&json!(difficulty))},"pagination":pagination(page,limit,value["total_count"].as_i64().unwrap_or(0)),"rows":rows}),
    )
}
/// One miner's share of the reward window for `difficulty` (#857): its
/// `share_percent` as the reward leaderboard's row for it shows it (null
/// without one), its `counted_share_difficulty`, and the window's
/// `counted_window_weight`, without the leaderboard's grouping, ranking and
/// block attribution of every miner.
pub(super) async fn miner_reward_share(
    state: &ApiState,
    difficulty: &str,
    recipient: &str,
) -> ApiResult<Value> {
    let mut value: Value =
        sqlx::query_scalar(include_str!("queries/dashboard_miner_reward_share.sql"))
            .bind(difficulty)
            .bind(recipient)
            .fetch_one(&state.pool)
            .await?;
    value["share_percent"] = normalized_decimal(&value["share_percent"]);
    Ok(value)
}
/// The pool summary's 1-, 3- and 24-hour accepted share difficulty and its
/// 3-hour participants (#857): from the 5-minute rollups and the raw shares
/// they do not hold yet, or, on a database without the rollup schema, from
/// the raw ledger.
pub(super) async fn pool_hashrate_sums(state: &ApiState) -> ApiResult<Value> {
    let rollups_present: bool = sqlx::query_scalar("SELECT to_regclass('qbit_hashrate_rollup_progress') IS NOT NULL AND to_regclass('qbit_hashrate_rollup_pool') IS NOT NULL AND to_regclass('qbit_hashrate_rollup_miner') IS NOT NULL")
        .fetch_one(&state.pool).await?;
    let sql = if rollups_present {
        include_str!("queries/dashboard_pool_hashrate_rollups.sql")
    } else {
        include_str!("queries/dashboard_pool_hashrate.sql")
    };
    Ok(sqlx::query_scalar(sql).fetch_one(&state.pool).await?)
}
pub(super) async fn leaderboard(
    state: &ApiState,
    page: i64,
    limit: i64,
    search: Option<&str>,
) -> ApiResult<Value> {
    let value: Value = sqlx::query_scalar(include_str!("queries/dashboard_leaderboard.sql"))
        .bind(search)
        .bind(limit)
        .bind((page - 1) * limit)
        .fetch_one(&state.pool)
        .await?;
    let mut rows = value["rows"].clone();
    for row in rows.as_array_mut().unwrap() {
        row["hashrate_ths_3h"] = hashrate(&row["accepted_share_difficulty"], 10800);
        row["share_percent"] = normalized_decimal(&row["share_percent"]);
        row["hash_percent"] = row["share_percent"].clone();
        row.as_object_mut()
            .unwrap()
            .remove("accepted_share_difficulty");
    }
    Ok(
        json!({"schema":"prism.dashboard.leaderboard.v1","generated_at":now(),"window":{"id":"3h","started_at":value["started_at"],"ended_at":value["ended_at"]},"totals":{"pool_hashrate_ths":hashrate(&value["total_difficulty"],10800),"pool_accepted_share_difficulty":value["total_difficulty"],"participant_count":value["participant_count"]},"pagination":pagination(page,limit,value["participant_count"].as_i64().unwrap_or(0)),"rows":rows}),
    )
}
/// One `/audit/latest` run's bound, from its first query to its last (#859):
/// fixed, as #833's integrity runs' is, and far beyond the run's usual time, a
/// decode of the newest bundle at most. It is not the run's worst case. A run
/// makes up to seven statements on the share writer's pool (the evidence key,
/// the rollup check, the counts, the payout count, then, for new evidence,
/// the bundle row and its canonical bytes, or its share snapshot and window),
/// and each may wait up to the pool's 15 s for a connection and then run up
/// to the statement timeout, 15 s by default. A new bundle's decode, last,
/// waits for a decode permit and then runs with neither. So while every
/// writer connection is busy and checkouts queue for seconds, with a raised
/// statement timeout, or with a slow decode, a valid run can pass this bound
/// every time, and the route answers `503 read_timeout` until a run fits
/// again, where before #859 it answered slowly; `docs/prism-ledger-ops.md`
/// says so.
pub(super) const LATEST_EVIDENCE_RUN_TIMEOUT: Duration = Duration::from_secs(60);
/// How long `/audit/latest`'s answer is served after its run ends (#859). No
/// request in that time touches the database, so after an answer a poller
/// starts a run at most once per run time plus this, and the lifetime counts
/// it serves are at most this much, plus the run's own time, behind the
/// ledger. A failed run is not served: the next request starts another.
pub(super) const LATEST_EVIDENCE_REUSE: Duration = Duration::from_secs(10);

/// `/audit/latest` (#859): its answer computed by one run at a time, dated,
/// and served for a short while, as the integrity routes' reports are since
/// #833.
///
/// The route reads the newest confirmed block's evidence, decoding its whole
/// audit bundle to count the shares, and lifetime share and miner counts over
/// every daily rollup and the raw tail. Each request used to do all of that
/// on the share writer's pool, with no route timeout and no limit on
/// concurrent calls: the `ApiState.latest_evidence` field that looked like a
/// cache came across from the Python runtime in #244 with its reader and no
/// writer. Now every request that arrives during a run waits for that run and
/// is answered with its outcome; its answer is served for [`reuse`] after the
/// run ends, with when it was computed; and only the first request after that
/// starts another run, bounded by [`timeout`]. A failure is never served
/// again: the next request starts a run. A run reuses the evidence the newest
/// answer decoded while the newest confirmed block, its audit bundle and its
/// payout manifest are still those, and decodes after every other read, so a
/// bundle is decoded once per new evidence unless its own decode, or the
/// run's last steps, fail; the counts are read by every run.
///
/// [`reuse`]: LATEST_EVIDENCE_REUSE
/// [`timeout`]: LATEST_EVIDENCE_RUN_TIMEOUT
pub(super) struct LatestEvidence {
    timeout: Duration,
    reuse: Duration,
    /// The frontend's stop signal: `true` once it is stopping.
    stop: watch::Receiver<bool>,
    state: std::sync::Mutex<EvidenceRuns>,
}

#[derive(Default)]
struct EvidenceRuns {
    /// How many runs have started; each run's number is its count.
    started: u64,
    /// The newest run that produced an answer.
    latest: Option<Arc<EvidenceRun>>,
    running: Option<RunningEvidence>,
}

/// The run in flight, and where the requests waiting for it hear its outcome.
struct RunningEvidence {
    number: u64,
    outcome: watch::Receiver<Option<Arc<EvidenceRun>>>,
}

/// One finished run.
struct EvidenceRun {
    number: u64,
    /// When the run started, by the wall clock. Its figures were read from
    /// then until it ended.
    computed_at: DateTime<Utc>,
    started: tokio::time::Instant,
    ended: tokio::time::Instant,
    outcome: ApiResult<EvidenceAnswer>,
}

/// A run's answer, and the evidence it decoded for the next run to reuse.
struct EvidenceAnswer {
    answer: Value,
    evidence: Arc<Evidence>,
}

/// The newest confirmed evidence a run read: which block, bundle and payout
/// manifest it is, and the fields it served from the decoded bundle.
pub(super) struct Evidence {
    key: EvidenceKey,
    fields: Value,
}
type EvidenceKey = (String, String, Option<String>);

/// What a request does: serve the newest answer, wait for the run in flight,
/// start one (`T`, its task) and wait for it, or refuse on a stopping
/// frontend.
enum NextEvidence<T> {
    Reuse(Arc<EvidenceRun>),
    Wait(watch::Receiver<Option<Arc<EvidenceRun>>>),
    Start(watch::Receiver<Option<Arc<EvidenceRun>>>, T),
    Stopping,
}

impl EvidenceRun {
    /// The answer with when it was computed, its age now and how long its run
    /// took, the three fields #833 dates the integrity reports with; or the
    /// run's own failure.
    fn response(&self) -> ApiResult<Value> {
        let answer = self.outcome.as_ref().map_err(Clone::clone)?;
        let mut answer = answer.answer.clone();
        answer["computed_at"] = json!(self
            .computed_at
            .to_rfc3339_opts(SecondsFormat::Millis, true));
        answer["age_seconds"] = json!(self.started.elapsed().as_secs_f64());
        answer["run_seconds"] = json!((self.ended - self.started).as_secs_f64());
        Ok(answer)
    }
}

impl LatestEvidence {
    /// Runs bounded by `timeout`, an answer served for `reuse`, and no stop
    /// signal.
    pub(super) fn new(timeout: Duration, reuse: Duration) -> Self {
        Self {
            timeout,
            reuse,
            // A signal whose sender is gone never stops.
            stop: watch::channel(false).1,
            state: std::sync::Mutex::default(),
        }
    }

    /// No run yet, with another run bound and reuse window.
    pub(super) fn with_timing(&self, timeout: Duration, reuse: Duration) -> Self {
        Self {
            stop: self.stop.clone(),
            ..Self::new(timeout, reuse)
        }
    }

    /// No run yet, stopping when `stop` turns `true`.
    pub(super) fn stopping_on(&self, stop: watch::Receiver<bool>) -> Self {
        Self {
            stop,
            ..Self::new(self.timeout, self.reuse)
        }
    }

    fn stopped(&self) -> bool {
        *self.stop.borrow()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, EvidenceRuns> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The route's answer from the run in flight, the newest answer while it
    /// is served, or else a new run on `state`'s ledger pool.
    pub(super) async fn answer_latest(self: &Arc<Self>, state: &ApiState) -> ApiResult<Value> {
        let state = state.clone();
        self.answer_with(move |previous| async move { latest_evidence(&state, previous).await })
            .await
    }

    /// [`LatestEvidence::answer_latest`], with `compute` producing a new run's
    /// answer from the newest answer's evidence. It is called only when a run
    /// starts.
    async fn answer_with<R, F>(self: &Arc<Self>, compute: R) -> ApiResult<Value>
    where
        R: FnOnce(Option<Arc<Evidence>>) -> F,
        F: Future<Output = ApiResult<(Value, Arc<Evidence>)>> + Send + 'static,
    {
        let next = {
            let mut runs = self.lock();
            if let Some(running) = &runs.running {
                NextEvidence::Wait(running.outcome.clone())
            } else if let Some(run) = runs
                .latest
                .clone()
                .filter(|run| run.ended.elapsed() < self.reuse)
            {
                NextEvidence::Reuse(run)
            } else if self.stopped() {
                NextEvidence::Stopping
            } else {
                let previous = runs.latest.as_ref().and_then(|run| {
                    run.outcome
                        .as_ref()
                        .ok()
                        .map(|answer| answer.evidence.clone())
                });
                let (outcome, task) = self.start(&mut runs, compute(previous));
                NextEvidence::Start(outcome, task)
            }
        };
        let mut outcome = match next {
            NextEvidence::Reuse(run) => return run.response(),
            NextEvidence::Stopping => {
                return Err(ApiError::frontend_stopping(
                    "the frontend is stopping, so it starts no latest-evidence run",
                ))
            }
            NextEvidence::Wait(outcome) => outcome,
            // Spawned once the lock is released: a runtime that is shutting
            // down drops the task at once, and its guard takes that lock.
            NextEvidence::Start(outcome, task) => {
                tokio::spawn(task);
                outcome
            }
        };
        // A run whose task died without an outcome leaves the channel closed
        // and empty.
        let run = match outcome.wait_for(Option::is_some).await {
            Ok(run) => (*run).clone(),
            Err(_) => None,
        };
        match run {
            Some(run) => run.response(),
            None => Err(ApiError::internal()),
        }
    }

    /// Record the next run and return its task, for the caller to spawn: a
    /// request that stops waiting leaves the run going, bounded by its
    /// timeout and the frontend's stop, for the next request.
    fn start<F>(
        self: &Arc<Self>,
        runs: &mut EvidenceRuns,
        running: F,
    ) -> (
        watch::Receiver<Option<Arc<EvidenceRun>>>,
        impl Future<Output = ()> + Send + 'static,
    )
    where
        F: Future<Output = ApiResult<(Value, Arc<Evidence>)>> + Send + 'static,
    {
        let computed_at = Utc::now();
        let started = tokio::time::Instant::now();
        let timeout = self.timeout;
        runs.started += 1;
        let number = runs.started;
        let (sender, outcome) = watch::channel(None);
        runs.running = Some(RunningEvidence {
            number,
            outcome: outcome.clone(),
        });
        let finishing = EvidenceFinishing {
            evidence: Arc::clone(self),
            number,
        };
        let stop = self.stop.clone();
        let task = async move {
            // Either way the run's future is dropped, and with it any
            // statement in flight, which its session's statement timeout ends.
            let outcome = tokio::select! {
                // A run that has finished keeps its outcome, stop or not.
                biased;
                outcome = tokio::time::timeout_at(started + timeout, running) => match outcome {
                    Ok(outcome) => outcome.map(|(answer, evidence)| EvidenceAnswer { answer, evidence }),
                    Err(_) => Err(ApiError {
                        status: StatusCode::SERVICE_UNAVAILABLE,
                        code: "read_timeout",
                        message: format!(
                            "the latest evidence run did not finish within its {} s; try again shortly",
                            timeout.as_secs()
                        ),
                    }),
                },
                () = evidence_stopping(stop) => Err(ApiError::frontend_stopping(
                    "the frontend stopped during the latest-evidence run",
                )),
            };
            let run = Arc::new(EvidenceRun {
                number,
                computed_at,
                started,
                ended: tokio::time::Instant::now(),
                outcome,
            });
            if let Err(error) = &run.outcome {
                tracing::warn!(
                    run_seconds = (run.ended - started).as_secs_f64(),
                    code = error.code,
                    reason = %error.message,
                    "latest evidence run failed"
                );
            }
            finishing.evidence.publish(Arc::clone(&run));
            sender.send_replace(Some(run));
            drop(finishing);
        };
        (outcome, task)
    }

    /// Record a finished run's answer, unless a newer run's answer is already
    /// recorded, and end it as the run in flight. A failure is not recorded.
    fn publish(&self, run: Arc<EvidenceRun>) {
        let mut runs = self.lock();
        if run.outcome.is_ok()
            && runs
                .latest
                .as_ref()
                .is_none_or(|latest| latest.number < run.number)
        {
            runs.latest = Some(Arc::clone(&run));
        }
        runs.end(run.number);
    }
}

impl EvidenceRuns {
    fn end(&mut self, number: u64) {
        if self
            .running
            .as_ref()
            .is_some_and(|running| running.number == number)
        {
            self.running = None;
        }
    }
}

/// Ends run `number` as the run in flight however its task ends, a panic or
/// an abort included, so a run that dies keeps no later request waiting on it
/// and none from starting another.
struct EvidenceFinishing {
    evidence: Arc<LatestEvidence>,
    number: u64,
}

impl Drop for EvidenceFinishing {
    fn drop(&mut self) {
        self.evidence.lock().end(self.number);
    }
}

/// Resolves once `stop` turns `true`; never, once its sender is gone without
/// having stopped.
async fn evidence_stopping(mut stop: watch::Receiver<bool>) {
    if stop.wait_for(|stopped| *stopped).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// One `/audit/latest` run's answer, on `state`'s ledger pool, and the
/// evidence it served: `previous`, the newest answer's, when the newest
/// confirmed block, its audit bundle and its payout manifest are still those,
/// else the newest bundle decoded anew, after every other read.
async fn latest_evidence(
    state: &ApiState,
    previous: Option<Arc<Evidence>>,
) -> ApiResult<(Value, Arc<Evidence>)> {
    let key:Option<EvidenceKey>=sqlx::query_as("SELECT a.block_hash,a.audit_bundle_sha256,b.payout_manifest_sha256 FROM qbit_pool_audit_bundles a JOIN qbit_pool_blocks b USING(block_hash) WHERE b.chain_state='confirmed' ORDER BY b.block_height DESC,a.created_at DESC LIMIT 1").fetch_optional(&state.pool).await?;
    let key = key.ok_or_else(|| ApiError::missing("no PRISM evidence has been produced"))?;
    let hash = &key.0;
    // Both counts are lifetime-scoped, and the share ledger is partitioned
    // with a retention path since #144: a `count(*)` over the online rows
    // would start falling the first time a partition is detached. The
    // permanent daily rollups hold every share the sweep has folded, and the
    // rollup watermark is one of the conditions a partition must clear before
    // it may leave, so "rollups up to the watermark plus the raw rows above
    // it" is exact and stays exact after a detach. A database whose rollups
    // have never run has no `qbit_hashrate_rollup_progress` row; it reads the
    // raw lifetime counts as before, which is also correct because nothing
    // can have been detached yet.
    let rollups_present: bool = sqlx::query_scalar("SELECT to_regclass('qbit_hashrate_rollup_progress') IS NOT NULL AND to_regclass('qbit_hashrate_rollup_pool') IS NOT NULL AND to_regclass('qbit_hashrate_rollup_miner') IS NOT NULL")
        .fetch_one(&state.pool).await?;
    let counts: Value = sqlx::query_scalar(if rollups_present {
        "WITH progress AS (
             SELECT last_share_seq FROM qbit_hashrate_rollup_progress WHERE singleton
         ), watermark AS (
             SELECT COALESCE((SELECT last_share_seq FROM progress),0) AS last_share_seq,
                    EXISTS(SELECT 1 FROM progress) AS ready
         ), rolled AS (
             SELECT COALESCE(sum(rollup.accepted_share_count),0)::bigint AS accepted_share_count
             FROM qbit_hashrate_rollup_pool rollup, watermark
             WHERE watermark.ready AND rollup.grain_seconds=86400
         ), tail AS (
             SELECT count(*) AS accepted_share_count
             FROM qbit_share_ledger ledger, watermark
             WHERE ledger.accepted
               AND (NOT watermark.ready OR ledger.share_seq>watermark.last_share_seq)
         ), miners AS (
             SELECT count(*) AS distinct_miner_count FROM (
                 SELECT rollup.miner_id
                 FROM qbit_hashrate_rollup_miner rollup, watermark
                 WHERE watermark.ready AND rollup.grain_seconds=86400
                 UNION
                 SELECT ledger.miner_id
                 FROM qbit_share_ledger ledger, watermark
                 WHERE ledger.accepted
                   AND (NOT watermark.ready OR ledger.share_seq>watermark.last_share_seq)
             ) distinct_miners
         )
         SELECT jsonb_build_object(
             'accepted_share_count',
             (SELECT accepted_share_count FROM rolled)+(SELECT accepted_share_count FROM tail),
             'distinct_miner_count',(SELECT distinct_miner_count FROM miners))"
    } else {
        "SELECT jsonb_build_object('accepted_share_count',count(*),'distinct_miner_count',count(DISTINCT miner_id)) FROM qbit_share_ledger WHERE accepted"
    })
    .fetch_one(&state.pool)
    .await?;
    let payout_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM qbit_pool_payout_entries WHERE block_hash=$1")
            .bind(hash)
            .fetch_one(&state.pool)
            .await?;
    // The window-sized decode last, so a run that fails before it, at the
    // counts say, decodes nothing, and only when the evidence is not the
    // previous answer's. Decoded, the evidence is keyed by what the body
    // itself says it is, so a row re-imported between the two reads is
    // decoded again by the next run.
    let evidence = match previous.filter(|evidence| evidence.key == key) {
        Some(evidence) => evidence,
        None => {
            let body = bundle(state, hash, false).await?;
            let text = |field: &str| body[field].as_str().map(str::to_owned);
            Arc::new(Evidence {
                key: (
                    text("block_hash").unwrap_or_default(),
                    text("audit_bundle_sha256").unwrap_or_default(),
                    text("payout_manifest_sha256"),
                ),
                fields: json!({"block_height":body["block_height"],"coinbase_tx_hex":body["coinbase_tx_hex"],"audit_bundle_sha256":body["audit_bundle_sha256"],"payout_manifest_sha256":body["payout_manifest_sha256"],"job_share_count":body["audit_bundle"]["shares"].as_array().map_or(0,Vec::len)}),
            })
        }
    };
    let body = &evidence.fields;
    let answer = json!({"schema":"qbit.prism.live-stratum-evidence.v1","block_hash":hash,"block_height":body["block_height"],"coinbase_tx_hex":body["coinbase_tx_hex"],"audit_bundle_path":format!("/audit/blocks/{hash}/bundle"),"audit_report":{"audit_bundle_sha256":body["audit_bundle_sha256"],"payout_manifest_sha256":body["payout_manifest_sha256"]},"ledger_backend":"postgres-native","persistence":{"backend":"postgres-native","payout_entry_count":payout_count},"confirmation":{"block_hash":hash,"chain_state":"confirmed"},"ctv_persistence":null,"accepted_share_count":counts["accepted_share_count"],"distinct_miner_count":counts["distinct_miner_count"],"job_share_count":body["job_share_count"]});
    Ok((answer, evidence))
}

#[cfg(test)]
mod latest_evidence_tests;
#[cfg(test)]
mod artifact_fallback_tests {
    use super::*;

    fn answer(error: BundleError) -> (StatusCode, &'static str, String) {
        let error = artifact_fallback_error(error);
        (error.status, error.code, error.message)
    }

    /// #735: only a proven absence is a 404 for an artifact. A not_found from
    /// anywhere else in a bundle read is a server fault, and a read timeout
    /// keeps its 503.
    #[test]
    fn only_a_proven_absence_answers_404_for_an_artifact() {
        for message in [BODY_NOT_RETRIEVABLE, "unknown PRISM block"] {
            assert_eq!(
                answer(BundleError::Absent(ApiError::missing(message))),
                (StatusCode::NOT_FOUND, "not_found", message.to_string())
            );
        }
        assert_eq!(
            answer(ApiError::missing("unknown PRISM audit commitment").into()).0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(answer(ApiError::read_timeout().into()).1, "read_timeout");
        assert_eq!(
            answer(ApiError::bad("bad").into()).0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        let reader = BodyReader::Artifact("sha");
        let failure = |error| reader.body_failure(error, "block", "sha", "file:///body.json");
        assert!(matches!(
            failure(LegacyBodyError::Absent),
            BundleError::Absent(_)
        ));
        assert_eq!(
            answer(failure(LegacyBodyError::fault(
                BODY_NOT_RETRIEVABLE,
                "unreadable"
            )))
            .0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    /// A body recorded under a scheme other than `file://` is not absent: no
    /// wait makes it retrievable here.
    #[test]
    fn a_body_uri_with_another_scheme_is_a_fault_not_an_absence() {
        for uri in [
            "s3://bucket/audit.json",
            "https://example.invalid/audit.json",
        ] {
            assert!(
                matches!(
                    read_legacy_body(uri, "sha"),
                    Err(LegacyBodyError::Fault { .. })
                ),
                "{uri}"
            );
        }
        assert!(matches!(
            read_legacy_body("file:///nonexistent/prism/audit.json", "sha"),
            Err(LegacyBodyError::Absent)
        ));
    }
}
