//! Compatibility HTTP API. Every accounting read uses the shared PostgreSQL ledger.
mod charts;
mod integrity;
mod metrics_snapshot;
mod operator_auth;
mod public;
pub mod public_service;
mod read_models;
mod response_cache;

use crate::config;
use axum::{
    body::{Body, Bytes},
    extract::{OriginalUri, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
    Router,
};
use chrono::{SecondsFormat, Utc};
pub(crate) use metrics_snapshot::health_stale_after;
use metrics_snapshot::MetricsSnapshot;
use percent_encoding::percent_decode_str;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Semaphore};

#[derive(Clone)]
pub struct ApiConfig {
    pub rpc_url: String,
    pub rpc_user: String,
    pub rpc_password: String,
    pub stratum_host: String,
    pub stratum_port: u16,
    pub instance_id: String,
    pub pool_name: String,
    /// The pool fee rate the payout policy applies; 0 while the fee is off.
    pub pool_fee_bps: u16,
    /// The payout floor the payout policy applies.
    pub minimum_payout_bits: u64,
    pub explorer_block_url: Option<String>,
    pub explorer_tx_url: Option<String>,
    pub cache_enabled: bool,
    pub cache_max_entries: usize,
    pub cache_max_bytes: usize,
    pub cache_lifetimes: CacheLifetimes,
    pub cache_debug_headers: bool,
    pub read_timeout: Duration,
    pub read_concurrency: u32,
    /// Window-sized audit artifact rebuilds and decodes admitted at once,
    /// independently of `read_concurrency`.
    pub audit_rebuild_concurrency: u32,
    /// Audit artifact requests in flight, running or waiting for a rebuild;
    /// the next distinct one is refused without waiting.
    pub audit_artifact_max_in_flight: u32,
    pub public_stratum_url: Option<String>,
    pub public_stratum_highdiff_url: Option<String>,
    pub stratum_highdiff_port: Option<u16>,
    pub configuration_label: String,
    pub configuration_description: String,
    pub block_template_policy: String,
    pub hashrate_smoothing_seconds: i64,
    /// Operator health publication cadence; freshness budgets derive from it.
    pub health_refresh_interval: Duration,
    /// Required on every operator route when set; the public service ignores it.
    pub operator_bearer_token: Option<String>,
}
/// CDN lifetimes, in seconds, for one class of public responses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheLifetime {
    pub ttl: u64,
    pub stale_while_revalidate: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheLifetimes {
    pub default: CacheLifetime,
    pub configuration: CacheLifetime,
    pub artifact: CacheLifetime,
    pub aggregate: CacheLifetime,
}
impl Default for CacheLifetimes {
    fn default() -> Self {
        let lifetime = |ttl, stale_while_revalidate| CacheLifetime {
            ttl,
            stale_while_revalidate,
        };
        Self {
            default: lifetime(5, 30),
            configuration: lifetime(300, 3600),
            artifact: lifetime(86400, 86400),
            aggregate: lifetime(30, 30),
        }
    }
}
impl CacheLifetimes {
    fn from_env() -> anyhow::Result<Self> {
        let defaults = Self::default();
        let lifetime = |kind: &str, default: CacheLifetime| -> anyhow::Result<CacheLifetime> {
            Ok(CacheLifetime {
                ttl: config::number(
                    &format!("PRISM_PUBLIC_{kind}CACHE_TTL_SECONDS"),
                    default.ttl,
                )?,
                stale_while_revalidate: config::number(
                    &format!("PRISM_PUBLIC_{kind}CACHE_STALE_WHILE_REVALIDATE_SECONDS"),
                    default.stale_while_revalidate,
                )?,
            })
        };
        Ok(Self {
            default: lifetime("", defaults.default)?,
            configuration: lifetime("CONFIG_", defaults.configuration)?,
            artifact: lifetime("ARTIFACT_", defaults.artifact)?,
            aggregate: lifetime("AGGREGATE_", defaults.aggregate)?,
        })
    }
}
/// Parse one numeric setting and reject values outside its inclusive range.
fn bounded<T>(name: &str, default: T, minimum: T, maximum: T) -> anyhow::Result<T>
where
    T: std::str::FromStr + PartialOrd + std::fmt::Display,
{
    let value = config::number(name, default)?;
    anyhow::ensure!(
        value >= minimum && value <= maximum,
        "{name} must be {minimum}..{maximum}"
    );
    Ok(value)
}
/// The operator health publisher cadence. Readers derive staleness from the
/// same value, so a slower publisher never reports its own snapshots stale.
pub fn health_refresh_interval_from_env() -> anyhow::Result<Duration> {
    Ok(Duration::from_secs(bounded(
        "PRISM_HEALTH_REFRESH_SECONDS",
        2u64,
        1,
        86400,
    )?))
}
/// The optional operator credential, read only by the operator role.
fn operator_bearer_token_from_env() -> anyhow::Result<Option<String>> {
    let token = config::secret("PRISM_OPERATOR_BEARER_TOKEN")?;
    if let Some(token) = &token {
        anyhow::ensure!(
            token.len() >= 16 && token.bytes().all(|byte| byte.is_ascii_graphic()),
            "PRISM_OPERATOR_BEARER_TOKEN must be at least 16 visible ASCII characters without whitespace"
        );
    }
    Ok(token)
}
/// Say once, where an operator sees it whatever the log filter is, what
/// became of a public setting: through the log when it prints warnings, and
/// on standard error otherwise, which is where `check-config` and a process
/// started without `RUST_LOG` would have dropped it.
fn warn_about_public_setting(message: &str) {
    if tracing::enabled!(tracing::Level::WARN) {
        tracing::warn!("{message}");
    } else {
        eprintln!("WARNING: {message}");
    }
}
/// The minimum payout and pool fee the public API publishes: the floor and
/// rate the payout policy applies, read through the coordinator's own readers
/// in every start-up path. `PRISM_PUBLIC_MINIMUM_PAYOUT_BITS` and
/// `PRISM_PUBLIC_POOL_FEE_BPS` choose nothing where the applied value is
/// known. A malformed one is refused as it always was; a well-formed one that
/// says something else than the pool does is ignored with a warning and never
/// stops start-up, since releases before this one passed
/// `PRISM_PUBLIC_POOL_FEE_BPS=0` by default.
///
/// `standalone` is the independent public service, which knows the applied
/// values only if its environment carries the coordinator's settings. A
/// Compose file of before this release passes it neither the pool fee nor the
/// fee-rate settings. Given none of them it cannot know what the pool
/// applies, so it publishes the public value as it did before, and says that
/// it does: an operator who kept the public fee right by hand keeps
/// publishing the right fee until the service is given the settings. The API
/// embedded in the coordinator reads the coordinator's own environment and
/// never does this.
fn applied_payout_terms_from_env(standalone: bool) -> anyhow::Result<(u64, u16)> {
    let applied_floor = config::payout_floor_policy_from_env()?.min_output_sats()?;
    let public_floor = config::number("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", applied_floor)?;
    let public_floor_set = config::optional("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS").is_some();
    // The pool applies no floor of 0, so a public 0 is never what it pays from.
    let floor = if standalone
        && public_floor_set
        && public_floor > 0
        && !config::payout_floor_settings_given()
    {
        warn_about_public_setting(&format!(
            "the payout floor the pool applies is not known to this process: neither \
             PRISM_PAYOUT_MIN_OUTPUT_BITS nor a PRISM_PAYOUT_* fee-rate setting is set here, so \
             PRISM_PUBLIC_MINIMUM_PAYOUT_BITS={public_floor} is published as given; pass the \
             coordinator's PRISM_PAYOUT_* floor and fee-rate settings to this service, as this \
             release's compose.yaml does, and it publishes the applied floor"
        ));
        public_floor
    } else {
        if public_floor != applied_floor {
            warn_about_public_setting(&format!(
                "PRISM_PUBLIC_MINIMUM_PAYOUT_BITS={public_floor} is ignored: the public API \
                 publishes the payout floor the pool applies, {applied_floor} \
                 (PRISM_PAYOUT_MIN_OUTPUT_BITS, or derived from the PRISM_PAYOUT_* fee-rate \
                 settings while that is unset); remove PRISM_PUBLIC_MINIMUM_PAYOUT_BITS or set it \
                 to {applied_floor}"
            ));
        }
        applied_floor
    };
    let applied_fee_bps = config::pool_fee_bps_from_env()?.unwrap_or(0);
    let public_fee_bps = bounded("PRISM_PUBLIC_POOL_FEE_BPS", applied_fee_bps, 0, 10_000)?;
    let public_fee_set = config::optional("PRISM_PUBLIC_POOL_FEE_BPS").is_some();
    let fee_bps = if standalone && public_fee_set && !config::pool_fee_switch_given() {
        warn_about_public_setting(&format!(
            "the pool fee the pool charges is not known to this process: \
             PRISM_POOL_FEE_ENABLED is not set here, so PRISM_PUBLIC_POOL_FEE_BPS={public_fee_bps} \
             is published as given; pass the coordinator's PRISM_POOL_FEE_ENABLED and \
             PRISM_POOL_FEE_BPS to this service, as this release's compose.yaml does, and it \
             publishes the applied fee"
        ));
        public_fee_bps
    } else {
        if public_fee_bps != applied_fee_bps {
            warn_about_public_setting(&format!(
                "PRISM_PUBLIC_POOL_FEE_BPS={public_fee_bps} is ignored: the public API publishes \
                 the pool fee the pool charges, {applied_fee_bps} (PRISM_POOL_FEE_BPS while \
                 PRISM_POOL_FEE_ENABLED is on, 0 while it is off); remove \
                 PRISM_PUBLIC_POOL_FEE_BPS or set it to {applied_fee_bps}"
            ));
        }
        applied_fee_bps
    };
    Ok((floor, fee_bps))
}
impl ApiConfig {
    /// Operator role: the shared API settings plus the operator credential.
    /// This is the API embedded in the coordinator.
    pub fn from_env() -> anyhow::Result<Self> {
        let mut config = Self::api_settings_from_env(false)?;
        config.operator_bearer_token = operator_bearer_token_from_env()?;
        Ok(config)
    }
    /// Independent public role: never opens or validates operator credentials.
    pub fn from_public_env() -> anyhow::Result<Self> {
        Self::api_settings_from_env(true)
    }
    /// The settings both roles share. `standalone` is the independent public
    /// service: see `applied_payout_terms_from_env`.
    fn api_settings_from_env(standalone: bool) -> anyhow::Result<Self> {
        let (rpc_url, rpc_user, rpc_password) = config::rpc_connection_from_env();
        let defaults = Self::default();
        let (minimum_payout_bits, pool_fee_bps) = applied_payout_terms_from_env(standalone)?;
        let cache_max_entries =
            config::number("PRISM_PUBLIC_CACHE_MAX_ENTRIES", defaults.cache_max_entries)?;
        anyhow::ensure!(
            cache_max_entries > 0,
            "PRISM_PUBLIC_CACHE_MAX_ENTRIES must be positive"
        );
        Ok(Self {
            rpc_url,
            rpc_user,
            rpc_password,
            stratum_host: config::optional("PRISM_PUBLIC_STRATUM_HOST")
                .unwrap_or_else(|| config::value("PRISM_STRATUM_BIND", "127.0.0.1")),
            stratum_port: config::number("PRISM_STRATUM_PORT", defaults.stratum_port)?,
            instance_id: config::value("PRISM_INSTANCE_ID", "prism"),
            pool_name: config::value("PRISM_PUBLIC_POOL_NAME", "PRISM"),
            pool_fee_bps,
            minimum_payout_bits,
            explorer_block_url: config::optional("PRISM_PUBLIC_EXPLORER_BLOCK_URL_PREFIX"),
            explorer_tx_url: config::optional("PRISM_PUBLIC_EXPLORER_TX_URL_PREFIX"),
            cache_enabled: config::flag("PRISM_PUBLIC_CACHE_ENABLED", defaults.cache_enabled)?,
            cache_max_entries,
            cache_max_bytes: if config::optional("PRISM_PUBLIC_CACHE_MAX_RESPONSE_BYTES").is_some()
            {
                config::number("PRISM_PUBLIC_CACHE_MAX_RESPONSE_BYTES", 0usize)?
            } else {
                config::number(
                    "PRISM_PUBLIC_CACHE_MAX_PAYLOAD_BYTES",
                    defaults.cache_max_bytes,
                )?
            },
            cache_lifetimes: CacheLifetimes::from_env()?,
            cache_debug_headers: config::flag("PRISM_PUBLIC_CACHE_DEBUG_HEADERS", false)?,
            // Zero keeps its established meaning: no whole-request deadline.
            read_timeout: Duration::from_secs(bounded(
                "PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS",
                defaults.read_timeout.as_secs(),
                0,
                86400,
            )?),
            read_concurrency: bounded(
                "PRISM_POSTGRES_READ_CONCURRENCY",
                defaults.read_concurrency,
                1,
                1024,
            )?,
            audit_rebuild_concurrency: bounded(
                "PRISM_PUBLIC_AUDIT_REBUILD_CONCURRENCY",
                defaults.audit_rebuild_concurrency,
                1,
                64,
            )?,
            audit_artifact_max_in_flight: bounded(
                "PRISM_PUBLIC_AUDIT_ARTIFACT_MAX_IN_FLIGHT",
                defaults.audit_artifact_max_in_flight,
                1,
                4096,
            )?,
            public_stratum_url: config::optional("PRISM_PUBLIC_STRATUM_URL"),
            public_stratum_highdiff_url: config::optional("PRISM_PUBLIC_STRATUM_HIGHDIFF_URL"),
            stratum_highdiff_port: Some(config::number("PRISM_STRATUM_HIGHDIFF_PORT", 0u16)?)
                .filter(|port| *port > 0),
            configuration_label: config::value(
                "PRISM_PUBLIC_CONFIGURATION_LABEL",
                &defaults.configuration_label,
            ),
            configuration_description: config::value(
                "PRISM_PUBLIC_CONFIGURATION_DESCRIPTION",
                &defaults.configuration_description,
            ),
            block_template_policy: config::value(
                "PRISM_PUBLIC_BLOCK_TEMPLATE_POLICY",
                &defaults.block_template_policy,
            ),
            hashrate_smoothing_seconds: bounded(
                "PRISM_PUBLIC_HASHRATE_SMOOTHING_SECONDS",
                defaults.hashrate_smoothing_seconds,
                0,
                86400,
            )?,
            health_refresh_interval: health_refresh_interval_from_env()?,
            operator_bearer_token: None,
        })
    }
    /// Snapshots older than this are reported stale by health and metrics.
    pub fn health_stale_after(&self) -> Duration {
        metrics_snapshot::health_stale_after(self.health_refresh_interval)
    }
}
/// Deterministic built-in defaults; never reads the process environment.
impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            rpc_url: "http://127.0.0.1:18452/".into(),
            rpc_user: "qbit".into(),
            rpc_password: "change-this".into(),
            stratum_host: "127.0.0.1".into(),
            stratum_port: 3340,
            instance_id: "prism".into(),
            pool_name: "PRISM".into(),
            pool_fee_bps: 0,
            minimum_payout_bits: 0,
            explorer_block_url: None,
            explorer_tx_url: None,
            cache_enabled: true,
            cache_max_entries: 1024,
            cache_max_bytes: 1024 * 1024,
            cache_lifetimes: CacheLifetimes::default(),
            cache_debug_headers: false,
            read_timeout: Duration::from_secs(20),
            read_concurrency: 4,
            audit_rebuild_concurrency: 1,
            audit_artifact_max_in_flight: 32,
            public_stratum_url: None,
            public_stratum_highdiff_url: None,
            stratum_highdiff_port: None,
            configuration_label: "PRISM default".into(),
            configuration_description: "Default PRISM Stratum endpoint using the pool's current block template and payout policy.".into(),
            block_template_policy:
                "pool-selected qbit block template with PRISM payout settlement".into(),
            hashrate_smoothing_seconds: 1800,
            health_refresh_interval: Duration::from_secs(2),
            operator_bearer_token: None,
        }
    }
}

type ResponseCache = Arc<Mutex<BTreeMap<String, Arc<response_cache::CacheSlot>>>>;

#[derive(Clone)]
pub struct ApiState {
    pub pool: PgPool,
    pub config: Arc<ApiConfig>,
    /// Published by the runtime; health handlers never wait on database queries.
    pub health: Arc<RwLock<Value>>,
    metrics: Arc<RwLock<MetricsSnapshot>>,
    registry: Arc<crate::metrics::Metrics>,
    /// `/audit/latest`'s run and newest answer (#859).
    latest_evidence: Arc<read_models::LatestEvidence>,
    health_published_at: Arc<RwLock<Instant>>,
    client: reqwest::Client,
    cache: ResponseCache,
    /// `network()`'s node answers, shared by the routes that read them (#858),
    /// and the pool summary's network hashrate.
    network: Arc<public::NetworkMemo>,
    public_pool: PgPool,
    /// Imported audit decodes run after their read connection is released,
    /// so they share the read pool's concurrency through this limit instead.
    audit_decodes: Arc<Semaphore>,
    /// Content-addressed audit artifacts are rebuilt from a share window or
    /// decoded from sealed bytes, both proportional to the window; this limit
    /// is sized on its own so a larger read pool admits no more of them.
    audit_rebuilds: Arc<Semaphore>,
    /// Audit artifact requests admitted to wait for, or run, a rebuild.
    audit_artifacts: Arc<Semaphore>,
    /// The `/audit` integrity routes' report run and newest outcome (#737).
    integrity: Arc<integrity::IntegrityReports>,
    public_service: Option<Arc<public_service::ServiceState>>,
}
#[derive(Clone, Debug)]
struct Payload {
    bytes: Bytes,
    canonical_fallback: Option<String>,
    /// The SHA-256 these bytes are already known to hash to, for a body that
    /// was served by its content address. The ETag is that hash, so carrying
    /// it keeps a second pass over a window-sized body off the runtime.
    content_address: Option<String>,
}
impl Payload {
    fn json(value: Value) -> Self {
        Self {
            bytes: Bytes::from(serde_json::to_vec(&value).expect("JSON value")),
            canonical_fallback: None,
            content_address: None,
        }
    }
    fn raw(bytes: Vec<u8>) -> Self {
        Self {
            bytes: bytes.into(),
            canonical_fallback: None,
            content_address: None,
        }
    }
    /// Bytes whose SHA-256 is `address`, proved before this call.
    fn addressed(bytes: Vec<u8>, address: &str) -> Self {
        Self {
            content_address: Some(address.to_owned()),
            ..Self::raw(bytes)
        }
    }
}
impl ApiState {
    pub fn new(pool: PgPool, config: ApiConfig, registry: Arc<crate::metrics::Metrics>) -> Self {
        let (public_pool, audit_decodes, audit_rebuilds) = read_limits(
            &pool,
            config.read_concurrency,
            config.audit_rebuild_concurrency,
        );
        Self {
            pool,
            public_pool,
            audit_decodes,
            audit_rebuilds,
            audit_artifacts: Arc::new(Semaphore::new(config.audit_artifact_max_in_flight as usize)),
            integrity: Arc::new(integrity::IntegrityReports::new(
                integrity::RUN_TIMEOUT,
                integrity::REUSE,
            )),
            network: Arc::default(),
            public_service: None,
            config: Arc::new(config),
            health: Arc::new(RwLock::new(
                json!({"schema":"qbit.prism.audit-health.v1","ok":false,"state":"starting","error":"health snapshot warm-up has not completed yet"}),
            )),
            metrics: Arc::new(RwLock::new(MetricsSnapshot::default())),
            registry,
            latest_evidence: Arc::new(read_models::LatestEvidence::new(
                read_models::LATEST_EVIDENCE_RUN_TIMEOUT,
                read_models::LATEST_EVIDENCE_REUSE,
            )),
            health_published_at: Arc::new(RwLock::new(Instant::now())),
            // Idle node connections are dropped before the node's idle close (#759).
            client: crate::rpc::node_client_builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("HTTP client"),
            cache: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }
    /// Resize the public read pool and the audit limits together.
    pub fn with_read_concurrency(mut self, concurrency: u32) -> Self {
        (self.public_pool, self.audit_decodes, self.audit_rebuilds) = read_limits(
            &self.pool,
            concurrency,
            self.config.audit_rebuild_concurrency,
        );
        self
    }
    /// The shared imported-audit decode limit, observed by the tests.
    #[doc(hidden)]
    pub fn audit_decode_limit(&self) -> Arc<Semaphore> {
        self.audit_decodes.clone()
    }
    /// The artifact route's rebuild and decode limit, observed by the tests.
    #[doc(hidden)]
    pub fn audit_rebuild_limit(&self) -> Arc<Semaphore> {
        self.audit_rebuilds.clone()
    }
    /// The artifact route's in-flight admission, observed by the tests.
    #[doc(hidden)]
    pub fn audit_artifact_admission(&self) -> Arc<Semaphore> {
        self.audit_artifacts.clone()
    }
    /// The integrity routes with another run bound and reuse window than
    /// their 300 s each, for the tests.
    #[doc(hidden)]
    pub fn with_integrity_report_timing(mut self, timeout: Duration, reuse: Duration) -> Self {
        self.integrity = Arc::new(self.integrity.with_timing(timeout, reuse));
        self
    }
    /// `/audit/latest` with another reuse window than its 10 s, for the
    /// tests; zero starts a run for every request that finds none in flight.
    #[doc(hidden)]
    pub fn with_latest_evidence_reuse(mut self, reuse: Duration) -> Self {
        self.latest_evidence = Arc::new(
            self.latest_evidence
                .with_timing(read_models::LATEST_EVIDENCE_RUN_TIMEOUT, reuse),
        );
        self
    }
    /// `/audit/latest` with another run bound than its 60 s and another reuse
    /// window than its 10 s, for the tests.
    #[doc(hidden)]
    pub fn with_latest_evidence_timing(mut self, timeout: Duration, reuse: Duration) -> Self {
        self.latest_evidence = Arc::new(self.latest_evidence.with_timing(timeout, reuse));
        self
    }
    /// The frontend's stop signal, `true` once it is stopping: the integrity
    /// routes and `/audit/latest` then abandon their run in flight and start
    /// none, so a stop never waits on a report (#737, #859). An abandoned
    /// `/audit/latest` statement still holds its ledger connection until it
    /// ends, up to the statement timeout, which closing the ledger pool
    /// waits for.
    pub fn with_shutdown(mut self, shutdown: tokio::sync::watch::Receiver<bool>) -> Self {
        self.latest_evidence = Arc::new(self.latest_evidence.stopping_on(shutdown.clone()));
        self.integrity = Arc::new(self.integrity.stopping_on(shutdown));
        self
    }
    #[cfg(test)]
    pub(crate) fn health_published_at_for_test(&self) -> &RwLock<Instant> {
        &self.health_published_at
    }
    pub fn metrics(&self) -> Arc<crate::metrics::Metrics> {
        self.registry.clone()
    }
    pub fn publish_health(&self, payload: Value) {
        let mut health = self.health.write().unwrap_or_else(|e| e.into_inner());
        *health = payload;
        *self
            .health_published_at
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Instant::now();
    }
    /// Replace the complete metrics body and its publication instant together.
    pub fn publish_metrics(&self, body: String) -> anyhow::Result<()> {
        let mut snapshot = self
            .metrics
            .write()
            .map_err(|_| anyhow::anyhow!("metrics lock poisoned"))?;
        *snapshot = MetricsSnapshot::published(body);
        Ok(())
    }
    async fn rpc(&self, method: &str, params: Value) -> ApiResult<Value> {
        let response = self
            .client
            .post(&self.config.rpc_url)
            .basic_auth(&self.config.rpc_user, Some(&self.config.rpc_password))
            .json(&json!({"jsonrpc":"1.0","id":"prism-public","method":method,"params":params}))
            .send()
            .await
            .map_err(|_| ApiError::upstream(format!("qbit RPC {method} failed")))?;
        let payload: Value = response
            .error_for_status()
            .map_err(|_| ApiError::upstream(format!("qbit RPC {method} failed")))?
            .json()
            .await
            .map_err(|_| {
                ApiError::upstream(format!("qbit RPC {method} returned an invalid payload"))
            })?;
        if !payload["error"].is_null() {
            return Err(ApiError::upstream(format!("qbit RPC {method} failed")));
        }
        Ok(payload["result"].clone())
    }
}
/// One read concurrency bounds both the public read pool and the imported
/// audit decodes that continue after their connection is back in that pool.
/// Artifact rebuilds have their own limit: each holds a window in memory, so
/// raising the read concurrency must not admit more of them.
fn read_limits(
    pool: &PgPool,
    concurrency: u32,
    rebuilds: u32,
) -> (PgPool, Arc<Semaphore>, Arc<Semaphore>) {
    (
        public_service::read_pool(pool.connect_options().as_ref().clone(), concurrency),
        Arc::new(Semaphore::new(concurrency as usize)),
        Arc::new(Semaphore::new(rebuilds as usize)),
    )
}
/// Seconds an over-cap audit artifact request is told to wait before retrying:
/// about one measured rebuild at a 100,000-share window.
const AUDIT_ARTIFACT_RETRY_AFTER_SECONDS: u64 = 5;
/// The error code of that refusal, which the public service counts.
const AUDIT_ARTIFACT_BUSY: &str = "audit_artifact_busy";
pub fn router(state: ApiState) -> Router {
    Router::new().fallback(any(handle)).with_state(state)
}

#[derive(Clone, Debug)]
struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}
type ApiResult<T> = Result<T, ApiError>;
impl ApiError {
    fn bad(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "bad_request",
            message: message.into(),
        }
    }
    fn missing(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "not_found",
            message: message.into(),
        }
    }
    fn upstream(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "upstream_unavailable",
            message: message.into(),
        }
    }
    fn read_timeout() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "read_timeout",
            message: "the read timed out; try again shortly".into(),
        }
    }
    /// Refused before any audit read: too many audit artifacts are in flight.
    fn audit_artifact_busy() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: AUDIT_ARTIFACT_BUSY,
            message:
                "too many audit artifacts are being rebuilt; retry after the Retry-After delay"
                    .into(),
        }
    }
    /// The integrity routes have no current report: its run failed, or
    /// ended without an outcome (#737).
    fn integrity_unavailable(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "integrity_report_unavailable",
            message: message.into(),
        }
    }
    /// This frontend is shutting down and starts no run for the route: ask
    /// again later, or ask another frontend.
    fn frontend_stopping(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "frontend_stopping",
            message: message.into(),
        }
    }
    /// The `Retry-After` delay an error carries, in seconds.
    fn retry_after(&self) -> Option<u64> {
        (self.code == AUDIT_ARTIFACT_BUSY).then_some(AUDIT_ARTIFACT_RETRY_AFTER_SECONDS)
    }
    fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal_error",
            message: "internal server error".into(),
        }
    }
}
impl From<sqlx::Error> for ApiError {
    fn from(error: sqlx::Error) -> Self {
        tracing::warn!(%error,"public ledger read failed");
        if error
            .as_database_error()
            .is_some_and(|e| e.code().as_deref() == Some("57014"))
            || matches!(error, sqlx::Error::PoolTimedOut)
        {
            Self::read_timeout()
        } else {
            Self::internal()
        }
    }
}

async fn handle(
    State(state): State<ApiState>,
    uri: OriginalUri,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let response = handle_inner(State(state.clone()), uri, method, headers).await;
    if let Some(service) = &state.public_service {
        service.record_response(response.status());
    }
    response
}
async fn handle_inner(
    State(state): State<ApiState>,
    OriginalUri(uri): OriginalUri,
    method: Method,
    headers: HeaderMap,
) -> Response {
    if state.public_service.is_none() {
        if let Some(token) = &state.config.operator_bearer_token {
            if !operator_auth::authorized(&headers, token) {
                return finish(operator_auth::challenge(), &method);
            }
        }
    }
    let path = uri.path().trim_end_matches('/');
    let is_public = path == "/public/v1" || path.starts_with("/public/v1/");
    if let Some(service) = &state.public_service {
        service
            .requests
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    if state.public_service.is_some() && !is_public && !matches!(path, "/healthz" | "/metrics") {
        return finish(
            json_response(StatusCode::NOT_FOUND, json!({"error":"unknown endpoint"})),
            &method,
        );
    }
    if method == Method::OPTIONS {
        let mut response = StatusCode::NO_CONTENT.into_response();
        cors(response.headers_mut());
        response.headers_mut().insert(
            "access-control-allow-methods",
            HeaderValue::from_static("GET, HEAD, OPTIONS"),
        );
        response.headers_mut().insert(
            "access-control-allow-headers",
            HeaderValue::from_static("If-None-Match, Content-Type"),
        );
        return response;
    }
    if method != Method::GET && method != Method::HEAD {
        let mut response = json_response(
            StatusCode::METHOD_NOT_ALLOWED,
            if is_public {
                json!({"schema":"prism.dashboard.error.v1","error":{"code":"bad_request","message":"method not allowed","request_id":null}})
            } else {
                json!({"error":"method not allowed"})
            },
        );
        response
            .headers_mut()
            .insert("allow", HeaderValue::from_static("GET, HEAD, OPTIONS"));
        return response;
    }
    if path == "/healthz" {
        if let Some(service) = &state.public_service {
            return finish(service.health_response(), &method);
        }
        let (mut payload, age) = {
            // Match the publisher's lock order so a later publication cannot
            // lend its freshness to the previous health payload.
            let health = state.health.read().unwrap_or_else(|e| e.into_inner());
            let age = state
                .health_published_at
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .elapsed();
            (health.clone(), age)
        };
        payload["snapshot_age_seconds"] = json!(age.as_secs_f64());
        if age > state.config.health_stale_after() {
            payload["ok"] = json!(false);
            payload["error"] = json!("health snapshot is stale");
        }
        state
            .registry
            .runtime()
            .snapshot()
            .apply_health(&mut payload);
        return finish(
            json_response(
                if payload["ok"] == true {
                    StatusCode::OK
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                },
                payload,
            ),
            &method,
        );
    }
    if path == "/metrics" {
        if let Some(service) = &state.public_service {
            return finish(service.metrics_response(), &method);
        }
        let snapshot = state
            .metrics
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        return finish(
            snapshot.response_with_runtime(
                Instant::now(),
                state.config.health_stale_after(),
                Some(state.registry.runtime().snapshot()),
                Some(&state.registry),
            ),
            &method,
        );
    }
    let query = Query::parse(uri.query().unwrap_or(""));
    let policy = if is_public {
        CachePolicy::for_path(path, &state.config)
    } else {
        CachePolicy::default()
    };
    let service_view = state.public_service.as_ref().map(|service| service.view());
    let (result, cache_status, age) = if is_public {
        response_cache::public_response(&state, path, &query, &policy, service_view.as_ref()).await
    } else {
        (
            audit(&state, path, &query).await.map(Payload::json),
            "BYPASS",
            0,
        )
    };
    if let (Some(service), Some(view)) = (&state.public_service, &service_view) {
        service.record_cache(path, cache_status, age, &result, view);
    }
    let response = match result {
        Ok(payload) => {
            // A content-addressed body carries the hash the ETag is made of;
            // only a body without one is hashed here.
            let etag = match &payload.content_address {
                Some(address) => format!("\"{address}\""),
                None => format!("\"{}\"", hex::encode(Sha256::digest(&payload.bytes))),
            };
            let matched = headers
                .get("if-none-match")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|h| {
                    h.split(',').any(|v| {
                        let v = v.trim().strip_prefix("W/").unwrap_or(v.trim());
                        v == etag || v == "*"
                    })
                });
            let mut response = if matched {
                StatusCode::NOT_MODIFIED.into_response()
            } else {
                (
                    [("content-type", "application/json")],
                    payload.bytes.clone(),
                )
                    .into_response()
            };
            response
                .headers_mut()
                .insert("etag", HeaderValue::from_str(&etag).expect("hash header"));
            if is_public {
                if let Some(reason) = &payload.canonical_fallback {
                    response
                        .headers_mut()
                        .insert("cache-control", HeaderValue::from_static("no-store"));
                    response.headers_mut().insert(
                        "x-prism-artifact-canonical-state",
                        HeaderValue::from_str(reason).unwrap(),
                    );
                } else {
                    policy.headers(response.headers_mut(), cache_status, age);
                }
            }
            response
        }
        Err(error) => {
            let mut response = json_response(
                error.status,
                if is_public {
                    json!({"schema":"prism.dashboard.error.v1","error":{"code":error.code,"message":error.message,"request_id":null}})
                } else {
                    operational_error(path, &error)
                },
            );
            if let Some(seconds) = error.retry_after() {
                response
                    .headers_mut()
                    .insert("retry-after", HeaderValue::from(seconds));
            }
            response
        }
    };
    let mut response = response;
    if is_public {
        if let Some(view) = service_view {
            public_service::decorate(&mut response, path, &policy, &view, age, cache_status);
        }
    }
    finish(response, &method)
}
/// An operator route's error body: the message under `error`, as before, and
/// beside it the error's `code` (3.1.2), the stable value a probe or alert
/// matches on while the message's wording may change. A code is a fixed
/// string in this source (`ApiError::code` is `&'static str`), never request
/// input. A 404 for a block, a fanout or an audit commitment also names it.
fn operational_error(path: &str, error: &ApiError) -> Value {
    let mut payload = json!({"error":error.message,"code":error.code});
    if error.status != StatusCode::NOT_FOUND {
        return payload;
    }
    let resource = if let Some(v) = path
        .strip_prefix("/audit/blocks/")
        .and_then(|s| s.rsplit_once('/').map(|v| v.0))
        .or_else(|| path.strip_prefix("/audit/block/"))
    {
        Some(("block_hash", v))
    } else if let Some(v) = path
        .strip_prefix("/audit/fanouts/")
        .and_then(|v| v.strip_suffix("/status"))
    {
        Some(("fanout_txid", v))
    } else {
        path.strip_prefix("/audit/commitments/")
            .and_then(|v| v.strip_suffix("/bundle"))
            .map(|v| ("audit_commitment_leaf_hex", v))
    };
    if let Some((key, value)) = resource {
        if let Ok(hash) = clean_hash(value, "hash") {
            payload[key] = json!(hash);
        }
    }
    payload
}
fn finish(mut response: Response, method: &Method) -> Response {
    if method == Method::HEAD {
        *response.body_mut() = Body::empty();
    }
    cors(response.headers_mut());
    response
}
fn cors(headers: &mut HeaderMap) {
    headers.insert("access-control-allow-origin", HeaderValue::from_static("*"));
    headers.insert(
        "access-control-expose-headers",
        HeaderValue::from_static("ETag, Age, X-Prism-Public-Cache, X-Prism-Staleness-Budget-Seconds, X-Prism-Database-State, X-Prism-Replica-Lag-Seconds, X-Prism-Artifact-Canonical-State, Warning, Retry-After"),
    );
}
fn json_response(status: StatusCode, payload: Value) -> Response {
    let mut response = (status, axum::Json(payload)).into_response();
    if !status.is_success() {
        response
            .headers_mut()
            .insert("cache-control", HeaderValue::from_static("no-store"));
    }
    response
}

/// A request's query parameters: the first non-empty value of each, the only
/// value a handler ever reads.
#[derive(Default, Clone, Debug)]
struct Query {
    values: BTreeMap<String, String>,
    /// The names [`Query::only`] kept, which are all a handler may ask for.
    allowed: Option<&'static [&'static str]>,
}
#[cfg(test)]
tokio::task_local! {
    /// Every parameter name a handler asks a [`Query`] for, in this task.
    static QUERY_READS: std::cell::RefCell<std::collections::BTreeSet<String>>;
}
impl Query {
    fn parse(value: &str) -> Self {
        let mut values = BTreeMap::new();
        for (k, v) in url::form_urlencoded::parse(value.as_bytes()) {
            if !v.is_empty() {
                values
                    .entry(k.into_owned())
                    .or_insert_with(|| v.into_owned());
            }
        }
        Self {
            values,
            allowed: None,
        }
    }
    /// Only the parameters named in `names`, the only ones a handler may then
    /// ask for.
    fn only(&self, names: &'static [&'static str]) -> Self {
        Self {
            values: self
                .values
                .iter()
                .filter(|(name, _)| names.contains(&name.as_str()))
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
            allowed: Some(names),
        }
    }
    fn get(&self, key: &str) -> Option<&str> {
        // A public route that asks for a parameter its list leaves out sees it
        // absent, whatever the request sent. In a build with debug assertions
        // it panics here instead: a cached route's shared computation turns
        // that into a 500 `internal_error`; computed outside it (the cache off
        // or full), the panic ends the request without a response.
        debug_assert!(
            self.allowed.is_none_or(|names| names.contains(&key)),
            "a route read the query parameter {key:?}, which public::parameters leaves out of its cache key"
        );
        #[cfg(test)]
        let _ = QUERY_READS.try_with(|reads| reads.borrow_mut().insert(key.to_owned()));
        self.values.get(key).map(String::as_str)
    }
    fn page(&self) -> ApiResult<(i64, i64)> {
        let page = self
            .get("page")
            .unwrap_or("1")
            .parse::<i64>()
            .map_err(|_| ApiError::bad("page and limit must be integers"))?;
        let limit = self
            .get("limit")
            .unwrap_or("15")
            .parse::<i64>()
            .map_err(|_| ApiError::bad("page and limit must be integers"))?;
        if page < 1 {
            return Err(ApiError::bad("page must be >= 1"));
        }
        if !(1..=100).contains(&limit) {
            return Err(ApiError::bad("limit must be between 1 and 100"));
        }
        if (page - 1).checked_mul(limit).is_none() {
            return Err(ApiError::bad("page is too large"));
        }
        Ok((page, limit))
    }
    fn search(&self) -> ApiResult<Option<&str>> {
        let s = self.get("search");
        if s.is_some_and(|v| v.chars().count() > 128) {
            return Err(ApiError::bad("search must be 128 characters or fewer"));
        }
        Ok(s)
    }
}
#[derive(Default, Clone)]
struct CachePolicy {
    ttl: u64,
    stale: u64,
    immutable: bool,
    debug_headers: bool,
}
impl CachePolicy {
    fn for_path(path: &str, config: &ApiConfig) -> Self {
        if !config.cache_enabled {
            return Self {
                debug_headers: config.cache_debug_headers,
                ..Self::default()
            };
        }
        let lifetimes = &config.cache_lifetimes;
        let immutable = path.starts_with("/public/v1/artifacts/");
        let lifetime = if path == "/public/v1/mining-configuration" {
            lifetimes.configuration
        } else if immutable {
            lifetimes.artifact
        } else if matches!(
            path,
            "/public/v1/pool-summary" | "/public/v1/hashrate-series"
        ) || path.starts_with("/public/v1/miners/") && path.ends_with("/workers")
        {
            lifetimes.aggregate
        } else {
            lifetimes.default
        };
        Self {
            ttl: lifetime.ttl,
            stale: lifetime.stale_while_revalidate,
            immutable,
            debug_headers: config.cache_debug_headers,
        }
    }
    fn headers(&self, h: &mut HeaderMap, state: &str, age: u64) {
        h.insert(
            "cache-control",
            HeaderValue::from_static("public, max-age=0, must-revalidate"),
        );
        h.insert("age", HeaderValue::from_str(&age.to_string()).unwrap());
        if self.ttl > 0 {
            let mut value = format!("public, max-age={}", self.ttl);
            if self.stale > 0 {
                value.push_str(&format!(", stale-while-revalidate={}", self.stale));
            }
            if self.immutable {
                value.push_str(", immutable");
            }
            let value = HeaderValue::from_str(&value).unwrap();
            h.insert("cdn-cache-control", value.clone());
            h.insert("vercel-cdn-cache-control", value);
        }
        if self.debug_headers {
            h.insert(
                "x-prism-public-cache",
                HeaderValue::from_str(state).unwrap(),
            );
        }
    }
}
/// The origin cache key of `path` with `q`: the path, its hashes in lower
/// case, and only the parameters the route reads ([`public::parameters`]).
fn cache_key(path: &str, q: &Query) -> String {
    let q = q.only(public::parameters(path));
    let canonical = if path.starts_with("/public/v1/artifacts/")
        || path.starts_with("/public/v1/blocks/")
        || path.starts_with("/public/v1/fanouts/")
    {
        path.split('/')
            .map(|p| {
                if p.len() == 64 && p.bytes().all(|b| b.is_ascii_hexdigit()) {
                    p.to_ascii_lowercase()
                } else {
                    p.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("/")
    } else {
        path.into()
    };
    format!("{canonical}?{}", serde_json::to_string(&q.values).unwrap())
}
fn decode(s: &str) -> String {
    percent_decode_str(s).decode_utf8_lossy().into_owned()
}
fn clean_hash(s: &str, name: &str) -> ApiResult<String> {
    let s = decode(s).trim().to_string();
    if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ApiError::bad(format!("{name} must be 64 hex characters")));
    }
    Ok(s.to_ascii_lowercase())
}
fn recipient(s: &str) -> ApiResult<String> {
    let s = decode(s).trim().to_string();
    if s.is_empty() {
        return Err(ApiError::bad("recipient_id is required"));
    }
    if s.chars().count() > 256 {
        return Err(ApiError::bad(
            "recipient_id must be 256 characters or fewer",
        ));
    }
    Ok(s)
}
fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

async fn audit(state: &ApiState, path: &str, q: &Query) -> ApiResult<Value> {
    match path {
        "/owed" | "/owed-balances" => {
            return Ok(
                json!({"schema":"qbit.prism.owed-balances.v1","ledger_backend":"postgres-native","balances":read_models::owed(state).await?}),
            )
        }
        "/audit/carry-forward-integrity" | "/audit/ledger-integrity" => {
            // #737: one run at a time under its own timeout, its outcome
            // served with when it was computed.
            return state.integrity.answer_request(&state.pool).await;
        }
        "/audit/latest" => {
            // #859: one run at a time under its own timeout, its answer
            // served with when it was computed, for a few seconds.
            return state.latest_evidence.answer_latest(state).await;
        }
        "/audit/share-window" => {
            let anchor = q
                .get("anchor_job_issued_at_ms")
                .or(q.get("anchor"))
                .ok_or_else(|| {
                    ApiError::bad("anchor_job_issued_at_ms and network_difficulty are required")
                })?
                .parse::<i64>()
                .map_err(|_| ApiError::bad("anchor_job_issued_at_ms must be an integer"))?;
            let difficulty = q.get("network_difficulty").ok_or_else(|| {
                ApiError::bad("anchor_job_issued_at_ms and network_difficulty are required")
            })?;
            if difficulty.parse::<num_bigint::BigUint>().is_err()
                || difficulty.bytes().all(|v| v == b'0')
            {
                return Err(ApiError::bad("network_difficulty must be positive"));
            }
            let mut rows: Value =
                sqlx::query_scalar(include_str!("api/queries/audit_share_window.sql"))
                    .bind(anchor as f64)
                    .bind(difficulty)
                    .fetch_one(&state.pool)
                    .await?;
            read_models::numeric_fields(
                &mut rows,
                &[
                    "window_multiplier",
                    "requested_window_weight",
                    "share_difficulty",
                    "counted_difficulty",
                ],
            );
            return Ok(
                json!({"schema":"qbit.prism.audit-share-window.v1","ledger_backend":"postgres-native","rows":rows}),
            );
        }
        "/audit/fanouts/pending" => {
            let limit = q
                .get("limit")
                .unwrap_or("100")
                .parse::<i64>()
                .map_err(|_| ApiError::bad("limit must be an integer"))?
                .clamp(1, 1000);
            let payload = read_models::pending_fanouts(state, 1, limit).await?;
            return Ok(
                json!({"schema":"qbit.prism.pending-ctv-fanouts.v1","ledger_backend":"postgres-native","count":payload["rows"].as_array().map_or(0,Vec::len),"rows":payload["rows"]}),
            );
        }
        _ => {}
    }
    if let Some(id) = path
        .strip_prefix("/miners/")
        .or_else(|| path.strip_prefix("/payouts/"))
        .and_then(|p| p.strip_suffix("/status"))
    {
        let id = recipient(id)?;
        let balances = read_models::owed(state).await?;
        let matching: Vec<Value> = balances
            .as_array()
            .into_iter()
            .flatten()
            .filter(|b| b["recipient_id"] == id)
            .cloned()
            .collect();
        let total = matching
            .iter()
            .map(|v| read_models::big(&v["balance_sats"]))
            .sum::<num_bigint::BigUint>();
        let mut history: Value =
            sqlx::query_scalar(include_str!("api/queries/recipient_payout_history.sql"))
                .bind(&id)
                .bind(50i64)
                .fetch_one(&state.pool)
                .await?;
        read_models::numeric_fields(&mut history, &["carry_forward_balance_sats"]);
        return Ok(
            json!({"schema":"qbit.prism.miner-status.v1","ledger_backend":"postgres-native","recipient_id":id,"owed_balance_sats":read_models::big_json(total),"owed_balances":matching,"recent_payouts":history}),
        );
    }
    if let Some(leaf) = path
        .strip_prefix("/audit/commitments/")
        .and_then(|p| p.strip_suffix("/bundle"))
    {
        return read_models::bundle(state, &clean_hash(leaf, "audit commitment leaf")?, true).await;
    }
    if let Some(id) = path
        .strip_prefix("/audit/fanouts/")
        .and_then(|p| p.strip_suffix("/status"))
    {
        return read_models::fanout(state, &clean_hash(id, "fanout txid")?).await;
    }
    if let Some(suffix) = path.strip_prefix("/audit/blocks/") {
        if let Some((hash, kind)) = suffix.rsplit_once('/') {
            let hash = clean_hash(hash, "block hash")?;
            match kind {
                "bundle" => return read_models::bundle(state, &hash, false).await,
                "payouts" => return read_models::audit_payouts(state, &hash).await,
                "ctv-fanout-manifest-set" => return read_models::manifest_set(state, &hash).await,
                "ctv-fanouts" => {
                    let payload = read_models::manifest_set(state, &hash).await?;
                    return Ok(
                        json!({"schema":"qbit.prism.audit-ctv-fanouts.v1","ledger_backend":"postgres-native","block_hash":hash,"rows":payload["artifacts"]}),
                    );
                }
                _ => {}
            }
        }
    }
    if let Some(hash) = path.strip_prefix("/audit/block/") {
        return read_models::audit_payouts(state, &clean_hash(hash, "block hash")?).await;
    }
    Err(ApiError::missing("unknown endpoint"))
}

#[cfg(test)]
mod health_tests {
    use super::*;
    use axum::http::Request;
    use tower::ServiceExt;
    #[tokio::test]
    async fn expired_health_snapshot_returns_503_even_when_last_snapshot_was_ready() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://invalid@127.0.0.1:1/invalid")
            .unwrap();
        let state = ApiState::new(
            pool,
            ApiConfig::default(),
            std::sync::Arc::new(crate::metrics::Metrics::default()),
        );
        state.publish_health(json!({"ok":true,"schema":"qbit.prism.audit-health.v1"}));
        *state.health_published_at.write().unwrap() = Instant::now() - Duration::from_secs(3600);
        let response = router(state)
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
