use anyhow::{bail, ensure, Context, Result};
use qbit_pool_builder::ManifestSigningKey;
use qbit_prism::{
    CoinbaseOutputPolicy, FanoutFeeRatePolicy, PayoutPolicy, PoolFeePolicy, SettlementModeConfig,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{env, time::Duration};

mod database;
mod dual_writer;
mod environment;
mod policy_transition;
pub use database::{public_database_options_from_env, DatabaseConfig};
pub use dual_writer::{
    dual_writer_downgrade, DualWriterConfig, DEFAULT_PEER_INGEST_WAIT_MS,
    DEFAULT_PEER_SYNC_BATCH_ROWS, DEFAULT_PEER_SYNC_INTERVAL_MS,
};
pub use environment::check_environment;
pub(crate) use policy_transition::transition_configs;

/// The pool fee recipient `.env.example` configures for a lab setup (#535):
/// a synthetic program nobody holds a key for, refused in production.
pub const DEVELOPMENT_POOL_FEE_P2MR_PROGRAM_HEX: &str =
    "dfeedfeedfeedfeedfeedfeedfeedfeedfeedfeedfeedfeedfeedfeedfeedfee";

/// What `PRISM_BLOCK_SUBMIT_ENABLED` off holds back, in the words the startup
/// warning, `check-config`, `self-check` and every refusal use. It names the
/// setting, not a value: `0`, `false`, `no` and `off` all turn it off.
pub const BLOCK_SUBMIT_DISABLED: &str = "block submission is disabled by \
    PRISM_BLOCK_SUBMIT_ENABLED: found blocks stay pending in the candidate outbox and \
    are never sent to the node's submitblock, and no CTV fanout is broadcast";

/// What `PRISM_BLOCK_SUBMIT_ENABLED` off does to a configured CTV broadcaster.
pub const CTV_BROADCASTER_HELD: &str = "PRISM_CTV_BROADCASTER_ENABLED is held by \
    PRISM_BLOCK_SUBMIT_ENABLED: the CTV fanout broadcaster does not start";

/// The CTV fanout broadcaster a frontend with this configuration runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CtvBroadcaster {
    /// `PRISM_CTV_BROADCASTER_ENABLED` is off.
    Off,
    On,
    /// Configured on, and held back by `PRISM_BLOCK_SUBMIT_ENABLED`.
    Held,
}

/// What a frontend with this configuration may send to its node: the lines
/// `check-config` prints and the `block_submission` section of `self-check`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct BlockSubmission {
    pub enabled: bool,
    pub ctv_broadcaster: CtvBroadcaster,
    /// [`BLOCK_SUBMIT_DISABLED`] while the kill switch is on.
    pub warning: Option<&'static str>,
}

#[derive(Clone)]
pub struct Config {
    pub database_url: String,
    pub instance_id: String,
    pub database_connections: u32,
    pub initialize_schema: bool,
    pub chain: String,
    pub expected_genesis_hash: Option<String>,
    pub min_peers: u64,
    pub template_max_age: Duration,
    pub submit_tip_max_age: Duration,
    pub template_refresh_failure_exit: Duration,
    pub rpc_url: String,
    pub rpc_user: String,
    pub rpc_password: String,
    pub rpc_timeout: Duration,
    pub block_submit_timeout: Duration,
    /// `PRISM_BLOCK_SUBMIT_ENABLED` (default on): the kill switch a rehearsal
    /// against a real node runs with (#291). Off, this frontend sends its node
    /// no block and no transaction: the submit loop claims no candidate, so
    /// every found block stays `pending` and `submitblock` is never called,
    /// and the CTV fanout broadcaster does not start, whatever
    /// `PRISM_CTV_BROADCASTER_ENABLED` says. Per frontend, not in the cluster
    /// fingerprint.
    pub block_submit_enabled: bool,
    pub poll_interval: Duration,
    pub blockwait: bool,
    pub build_workers: usize,
    /// `PRISM_REFRESH_BUILD_THREADS`: the refresh builder pool's threads for
    /// this process (`0` runs the builder serially); `None` lets the builder
    /// size it from the host.
    pub refresh_build_threads: Option<usize>,
    pub runtime_workers: usize,
    pub snapshot_interval: Duration,
    pub health_timeout: Duration,
    /// `PRISM_SHARE_COMMIT_TIMEOUT_SECONDS`: a share's acknowledgement
    /// deadline, and also the bound a block-only proof (a captured, deferred
    /// or below-target block) waits for its enqueue and landing (#574).
    pub share_commit_timeout: Duration,
    /// How long a share whose COMMIT was already in flight at
    /// `share_commit_timeout` may still be confirmed. Not an environment
    /// variable.
    pub share_commit_grace: Duration,
    /// `PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS` (#415): how many confirmations
    /// a DIFFERENT block active at an offered candidate's height needs, on
    /// one coherent tip observation, before the post-offer settlement marks
    /// the row `orphaned` instead of keeping it in reconciliation. Counted
    /// from the tip the observation proved: a competitor at height `h` has
    /// `tip_height - h + 1` confirmations. Default 6, the conventional
    /// settlement depth, so a lost tip race (a same-height competitor, the
    /// common case) leaves the pending gauges within a few block intervals
    /// while a deeper reorg back is still ordinary rather than the
    /// disposition being wrong; the disposition is reversible for credit
    /// either way, because the reorg reconciler credits a reactivated block
    /// from its landed audit. 1 to 1000.
    pub candidate_orphan_confirmations: u64,
    /// `PRISM_CAPTURE_OVERPAY_CEILING_BPS` (#478): the most a captured block
    /// may overpay, in basis points of its own coinbase value. A pending block
    /// on the current tip whose payout revision was superseded is offered only
    /// when its positive as-issued float, the most debt its confirmation can
    /// create in any order, is at most this share of its coinbase; above it
    /// the block is abandoned, as every such block was before #478. `0` turns
    /// capture off entirely (the pre-#478 behaviour): such a block is refused
    /// at submit and abandoned at offer. Per frontend, not in the cluster
    /// fingerprint: every frontend should run the same value. Default 100
    /// (1%), 0 to 10000.
    pub capture_overpay_ceiling_bps: u16,
    /// `PRISM_OFFER_STANDBY_APPLICATION_NAME` and
    /// `PRISM_OFFER_STANDBY_FLUSH_WAIT_MS` (#529): before a found block's
    /// `submitblock`, wait up to the bound for the named failover standby to
    /// flush its candidate row and offer reservation. `None` (no name, or a
    /// 0 ms bound) offers without waiting. Per frontend, not in the cluster
    /// fingerprint.
    pub offer_standby: Option<crate::ledger::OfferStandbyWait>,
    pub extranonce2_size: usize,
    pub coinbase_tag: String,
    pub manifest_seed: String,
    pub ledger_seed: String,
    pub ledger_public_key: String,
    pub username_fallback: Option<String>,
    pub payout_policy: PayoutPolicy,
    pub fee_address: Option<String>,
    pub ctv_enabled: bool,
    pub ctv_config: SettlementModeConfig,
    pub ctv_direct_floor: u64,
    pub ctv_fee: Option<FanoutFeeRatePolicy>,
    pub ctv_fee_premium_bps: u64,
    pub ctv_broadcast: bool,
    pub ctv_broadcast_interval: Duration,
    pub version_mask: u32,
    pub audit_bind: String,
    pub audit_port: u16,
    /// `PRISM_DUAL_WRITER` and its settings (3.1): `None`, the default,
    /// is the single writer, which behaves exactly as 3.0 does. Per node,
    /// not in the cluster fingerprint: each node's database is its own
    /// cluster, and the two nodes differ by design.
    pub dual_writer: Option<DualWriterConfig>,
}

pub fn value(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.into())
}
pub fn optional(name: &str) -> Option<String> {
    env::var(name).ok().filter(|s| !s.trim().is_empty())
}

/// Read a secret directly or from its mounted `_FILE`, never echoing its value.
/// File reads are bounded and tolerate the trailing newline added by editors.
pub fn secret(name: &str) -> Result<Option<String>> {
    use std::io::Read;
    let direct = optional(name);
    let file_name = format!("{name}_FILE");
    let path = optional(&file_name);
    ensure!(
        direct.is_none() || path.is_none(),
        "configure only one of {name} and {file_name}"
    );
    let Some(path) = path else { return Ok(direct) };
    let file = std::fs::File::open(path).map_err(|_| anyhow::anyhow!("cannot open {file_name}"))?;
    let mut bytes = Vec::new();
    file.take(16_385)
        .read_to_end(&mut bytes)
        .map_err(|_| anyhow::anyhow!("cannot read {file_name}"))?;
    ensure!(bytes.len() <= 16_384, "{file_name} exceeds 16384 bytes");
    let text = String::from_utf8(bytes)
        .map_err(|_| anyhow::anyhow!("{file_name} must contain UTF-8 text"))?;
    let text = text.trim();
    ensure!(!text.is_empty(), "{file_name} must not be empty");
    Ok(Some(text.to_owned()))
}

pub fn production_mode() -> Result<bool> {
    Ok(matches!(
        value("QBIT_CHAIN", "regtest")
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "main" | "mainnet"
    ) || flag("QBIT_PRODUCTION", false)?
        || flag("QBIT_TOOLS_PRODUCTION", false)?)
}
pub(crate) fn authority_host(host: &str) -> String {
    if host.parse::<std::net::Ipv6Addr>().is_ok() {
        format!("[{host}]")
    } else {
        host.into()
    }
}
/// Keep the independent public reader and mining coordinator on the same
/// node unless the operator explicitly overrides their process environment.
pub(crate) fn rpc_connection_from_env() -> (String, String, String) {
    let endpoint = optional("QBIT_RPC_URL").unwrap_or_else(|| {
        format!(
            "http://{}:{}/",
            authority_host(&value("QBIT_RPC_HOST", "127.0.0.1")),
            value("QBIT_RPC_PORT", "18452")
        )
    });
    (
        endpoint,
        value("QBIT_RPC_USER", "qbit"),
        value("QBIT_RPC_PASSWORD", "change-this"),
    )
}
pub fn flag(name: &str, default: bool) -> Result<bool> {
    match optional(name)
        .as_deref()
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        None => Ok(default),
        Some("1" | "true" | "yes" | "on") => Ok(true),
        Some("0" | "false" | "no" | "off") => Ok(false),
        _ => bail!("{name} must be a boolean"),
    }
}
pub fn number<T: std::str::FromStr>(name: &str, default: T) -> Result<T> {
    match optional(name) {
        Some(s) => s.parse().map_err(|_| anyhow::anyhow!("invalid {name}")),
        None => Ok(default),
    }
}
fn positive(name: &str, default: u64) -> Result<u64> {
    let n = number(name, default)?;
    ensure!(n > 0, "{name} must be positive");
    Ok(n)
}
fn genesis_pin(chain: &str, pin: Option<String>) -> Result<Option<String>> {
    ensure!(
        !matches!(chain, "main" | "mainnet") || pin.is_some(),
        "QBIT_EXPECTED_GENESIS_HASH is required on mainnet"
    );
    pin.map(|pin| {
        ensure!(
            pin.len() == 64 && pin.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "QBIT_EXPECTED_GENESIS_HASH must be exactly 64 hexadecimal characters"
        );
        Ok(pin.to_ascii_lowercase())
    })
    .transpose()
}
fn bounded_usize(name: &str, default: usize, minimum: usize, maximum: usize) -> Result<usize> {
    let value = number::<u64>(
        name,
        u64::try_from(default).context("default budget exceeds uint64")?,
    )?;
    let value =
        usize::try_from(value).with_context(|| format!("{name} exceeds platform capacity"))?;
    ensure!(
        (minimum..=maximum).contains(&value),
        "{name} must be {minimum}..{maximum}"
    );
    Ok(value)
}
fn alias(primary: &str, legacy: &str, default: u64) -> Result<u64> {
    if optional(primary).is_some() {
        positive(primary, default)
    } else {
        positive(legacy, default)
    }
}
const POOL_FEE_NEEDS_ITS_SWITCH: &str =
    "pool fee configuration requires PRISM_POOL_FEE_ENABLED=1, which every settlement \
     mode requires (PRISM_POOL_FEE_BPS=0 is allowed)";
/// The settings the payout floor comes from, as the payout policy applies
/// them: `PRISM_PAYOUT_MIN_OUTPUT_BITS` (or its `_SATS` alias) when one is
/// set, otherwise the fee-rate settings `PayoutPolicy::min_output_sats`
/// derives the floor from. The coordinator's configuration and the public
/// API both read the floor here, so the minimum payout a miner is shown is
/// the one the pool pays from. A floor that cannot be computed is refused
/// here, so `min_output_sats()` of the returned policy does not fail.
pub fn payout_floor_policy_from_env() -> Result<PayoutPolicy> {
    let mut payout_policy = PayoutPolicy::day_one_default();
    payout_policy.p2mr_spend_input_bytes = positive("PRISM_PAYOUT_P2MR_SPEND_INPUT_BYTES", 3680)?;
    payout_policy.target_feerate_sats_per_byte = alias(
        "PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE",
        "PRISM_PAYOUT_TARGET_FEERATE_SATS_PER_BYTE",
        1,
    )?;
    payout_policy.safety_multiplier = positive("PRISM_PAYOUT_SAFETY_MULTIPLIER", 4)?;
    if optional("PRISM_PAYOUT_MIN_OUTPUT_BITS")
        .or_else(|| optional("PRISM_PAYOUT_MIN_OUTPUT_SATS"))
        .is_some()
    {
        payout_policy.min_output_sats = Some(alias(
            "PRISM_PAYOUT_MIN_OUTPUT_BITS",
            "PRISM_PAYOUT_MIN_OUTPUT_SATS",
            14720,
        )?);
    }
    payout_policy.min_output_sats().context(
        "the payout floor derived from PRISM_PAYOUT_P2MR_SPEND_INPUT_BYTES, \
         PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE and PRISM_PAYOUT_SAFETY_MULTIPLIER",
    )?;
    Ok(payout_policy)
}
/// The pool fee rate the payout policy applies: `PRISM_POOL_FEE_BPS` while
/// `PRISM_POOL_FEE_ENABLED` is on, and `None`, no pool fee, while it is off.
/// The coordinator's configuration and the public API both read the rate
/// here. It opens neither the fee recipient nor any credential: the rate is
/// all the public role needs.
pub fn pool_fee_bps_from_env() -> Result<Option<u16>> {
    if flag("PRISM_POOL_FEE_ENABLED", false)? {
        let fee_bps = number("PRISM_POOL_FEE_BPS", 0u16)?;
        ensure!(
            fee_bps <= 10_000,
            "PRISM_POOL_FEE_BPS: pool fee cannot exceed 10000 bps"
        );
        Ok(Some(fee_bps))
    } else {
        ensure!(
            optional("PRISM_POOL_FEE_BPS").is_none(),
            POOL_FEE_NEEDS_ITS_SWITCH
        );
        Ok(None)
    }
}
/// Whether this process was given the pool fee's switch at all. The
/// coordinator's `compose.yaml` entry always carries it, 0 by default; a
/// standalone public API started from an earlier Compose file is not
/// given it, and so cannot tell a pool without a fee from one whose fee it
/// was not told.
pub fn pool_fee_switch_given() -> bool {
    optional("PRISM_POOL_FEE_ENABLED").is_some()
}
/// Whether this process was given any setting the payout floor comes from:
/// the floor itself or a fee-rate setting it is derived from. With none of
/// them `payout_floor_policy_from_env` yields the built-in default, which is
/// the coordinator's floor only if the coordinator runs on the defaults too.
pub fn payout_floor_settings_given() -> bool {
    [
        "PRISM_PAYOUT_MIN_OUTPUT_BITS",
        "PRISM_PAYOUT_MIN_OUTPUT_SATS",
        "PRISM_PAYOUT_P2MR_SPEND_INPUT_BYTES",
        "PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE",
        "PRISM_PAYOUT_TARGET_FEERATE_SATS_PER_BYTE",
        "PRISM_PAYOUT_SAFETY_MULTIPLIER",
    ]
    .into_iter()
    .any(|name| optional(name).is_some())
}
pub(crate) fn seconds(name: &str, default: f64) -> Result<Duration> {
    let n = number(name, default)?;
    ensure!(
        n.is_finite() && n > 0.0 && n <= 86400.0,
        "{name} must be between 0 and 86400 seconds"
    );
    Ok(Duration::from_secs_f64(n))
}
fn seconds_allow_zero(name: &str, default: f64) -> Result<Duration> {
    let n = number(name, default)?;
    ensure!(
        n.is_finite() && (0.0..=86400.0).contains(&n),
        "{name} must be between 0 and 86400 seconds"
    );
    Ok(Duration::from_secs_f64(n))
}

/// The default `PRISM_OFFER_STANDBY_FLUSH_WAIT_MS`: two orders of magnitude
/// above a healthy standby's p99 wait (#529), 0.4% of a 60 s block interval.
const OFFER_STANDBY_FLUSH_WAIT_MS: u64 = 250;
/// The largest accepted bound: a lagging standby delays every found block's
/// offer, and the block-only acknowledgements waiting on it, by the bound.
const OFFER_STANDBY_FLUSH_WAIT_MAX_MS: u64 = 10_000;

/// #529: the found-block offer's standby wait, on when a standby name is set
/// and the bound is positive. PostgreSQL keeps at most 63 bytes of an
/// `application_name` and replaces non-printable ASCII, so a name it could
/// never report is refused rather than never matched.
fn offer_standby(
    name: Option<String>,
    wait_ms: Option<String>,
) -> Result<Option<crate::ledger::OfferStandbyWait>> {
    let wait_ms = match wait_ms {
        None => OFFER_STANDBY_FLUSH_WAIT_MS,
        Some(raw) => raw
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|ms| *ms <= OFFER_STANDBY_FLUSH_WAIT_MAX_MS)
            .with_context(|| {
                format!(
                    "PRISM_OFFER_STANDBY_FLUSH_WAIT_MS must be 0..{OFFER_STANDBY_FLUSH_WAIT_MAX_MS} milliseconds"
                )
            })?,
    };
    let Some(name) = name.map(|name| name.trim().to_owned()) else {
        return Ok(None);
    };
    ensure!(
        name.len() <= 63 && name.bytes().all(|byte| (0x20..=0x7e).contains(&byte)),
        "PRISM_OFFER_STANDBY_APPLICATION_NAME must be at most 63 printable ASCII bytes, \
         the failover standby's application_name"
    );
    Ok((wait_ms > 0).then(|| crate::ledger::OfferStandbyWait {
        application_name: name,
        bound: Duration::from_millis(wait_ms),
    }))
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let requested_chain = value("QBIT_CHAIN", "regtest").trim().to_ascii_lowercase();
        let chain = match requested_chain.as_str() {
            "main" | "mainnet" => "mainnet",
            "test" | "testnet" | "testnet3" => "testnet",
            "testnet4" => "testnet4",
            "signet" => "signet",
            "regtest" => "regtest",
            _ => bail!("QBIT_CHAIN must name mainnet, testnet, testnet4, signet, or regtest"),
        }
        .to_string();
        let production = production_mode()?;
        if production {
            ensure!(
                chain != "regtest",
                "production mode rejects regtest QBIT_CHAIN"
            );
            for name in [
                "PRISM_ALLOW_MEMORY_LEDGER",
                "PRISM_ALLOW_TEST_SIGNING_SEEDS",
                "PRISM_ALLOW_BUNDLE_EMBEDDED_LEDGER_KEY",
                "PRISM_ALLOW_FIXED_LEDGER_SESSION_TOKEN",
            ] {
                ensure!(!flag(name, false)?, "production rejects {name}");
            }
            for name in [
                "PRISM_STRATUM_SHARE_DIFF",
                "PRISM_STRATUM_VARDIFF_MIN_DIFF",
                "PRISM_STRATUM_VARDIFF_START_DIFF",
                "PRISM_STRATUM_VARDIFF_MAX_DIFF",
            ] {
                let n: f64 = optional(name)
                    .with_context(|| format!("production requires {name}"))?
                    .parse()
                    .with_context(|| format!("invalid {name}"))?;
                ensure!(
                    n.is_finite() && n > 0.0 && n != 1e-9,
                    "production requires a non-lab {name}"
                );
            }
            ensure!(
                number("PRISM_STRATUM_MAX_CONNECTIONS", 384u64)? > 0,
                "production requires a connection limit"
            );
            ensure!(
                number("PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS", 30f64)? > 0.0,
                "production requires initial-job timeout"
            );
        }
        let expected_genesis_hash = genesis_pin(&chain, optional("QBIT_EXPECTED_GENESIS_HASH"))?;
        let min_peers = positive("PRISM_MIN_PEERS", 1)?;
        let submit_tip_max_age = seconds_allow_zero("PRISM_SUBMIT_TIP_MAX_AGE_SECONDS", 10.0)?;
        let template_refresh_failure_exit =
            seconds_allow_zero("PRISM_TEMPLATE_REFRESH_FAILURE_EXIT_SECONDS", 120.0)?;
        ensure!(
            !production || !template_refresh_failure_exit.is_zero(),
            "production mode requires a positive PRISM_TEMPLATE_REFRESH_FAILURE_EXIT_SECONDS"
        );
        let template_max_age_seconds = number("PRISM_TEMPLATE_MAX_AGE_SECONDS", 120u64)?;
        ensure!(
            template_max_age_seconds <= 86400,
            "PRISM_TEMPLATE_MAX_AGE_SECONDS must be 0..86400"
        );
        ensure!(
            !flag("PRISM_ALLOW_MEMORY_LEDGER", false)?,
            "PRISM_ALLOW_MEMORY_LEDGER is retired; Rust PRISM requires PostgreSQL"
        );
        ensure!(!flag("PRISM_ALLOW_FIXED_LEDGER_SESSION_TOKEN",false)? && optional("PRISM_LEDGER_WRITER_SESSION_TOKEN").is_none(),
            "fixed ledger writer sessions are retired; unset PRISM_LEDGER_WRITER_SESSION_TOKEN and PRISM_ALLOW_FIXED_LEDGER_SESSION_TOKEN");
        let database = DatabaseConfig::from_env()?;
        let database_url = database.database_url;
        let dual_writer = DualWriterConfig::from_env(&database_url)?;
        let allow_test = flag("PRISM_ALLOW_TEST_SIGNING_SEEDS", false)? && !production;
        let seed = |name: &str, byte: &str| -> Result<String> {
            ensure!(
                !production || optional(name).is_none(),
                "production requires mounted {name}_FILE; unset {name}"
            );
            let s = secret(name)?
                .or_else(|| allow_test.then(|| byte.repeat(32)))
                .with_context(|| format!("{name} is required"))?;
            ManifestSigningKey::from_seed_hex(&s).map_err(|_| anyhow::anyhow!("invalid {name}"))?;
            if !allow_test {
                ensure!(
                    !["11", "22", "42", "43"]
                        .iter()
                        .any(|byte| s.eq_ignore_ascii_case(&byte.repeat(32))),
                    "test signing seeds require PRISM_ALLOW_TEST_SIGNING_SEEDS=1"
                );
            }
            Ok(s)
        };
        let manifest_seed = seed("PRISM_MANIFEST_SIGNING_SEED_HEX", "11")?;
        let ledger_seed = seed("PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX", "22")?;
        let manifest_key = ManifestSigningKey::from_seed_hex(&manifest_seed)?;
        let ledger_key = ManifestSigningKey::from_seed_hex(&ledger_seed)?;
        ensure!(
            manifest_key.public_key_hex() != ledger_key.public_key_hex(),
            "manifest and ledger signing keys must differ"
        );
        let ledger_public_key = optional("PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX")
            .or_else(|| allow_test.then(|| ledger_key.public_key_hex()))
            .context("PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX is required")?
            .to_lowercase();
        ensure!(
            ledger_public_key == ledger_key.public_key_hex(),
            "trusted ledger public key does not match signing seed"
        );
        let coinbase_tag = value("PRISM_COINBASE_TAG", "/PRISM/");
        ensure!(
            coinbase_tag.len() <= 40 && coinbase_tag.bytes().all(|b| (0x20..=0x7e).contains(&b)),
            "PRISM_COINBASE_TAG must be at most 40 printable ASCII bytes"
        );
        if dual_writer.is_some() {
            check_dual_writer_coinbase_tag(&coinbase_tag)?;
        }
        let extranonce2_size = bounded_usize("PRISM_STRATUM_EXTRANONCE2_SIZE", 8, 1, 32)?;
        let mut payout_policy = payout_floor_policy_from_env()?;
        let fee_address = optional("PRISM_POOL_FEE_ADDRESS");
        let fee_program = optional("PRISM_POOL_FEE_P2MR_PROGRAM_HEX");
        if flag("PRISM_POOL_FEE_ENABLED", false)? {
            ensure!(
                fee_address.is_some() != fee_program.is_some(),
                "configure exactly one pool fee address or P2MR program: PRISM_POOL_FEE_ENABLED=1 \
                 needs PRISM_POOL_FEE_ADDRESS, or PRISM_POOL_FEE_P2MR_PROGRAM_HEX with \
                 PRISM_POOL_FEE_RECIPIENT_ID, but not both"
            );
        }
        if let Some(fee_bps) = pool_fee_bps_from_env()? {
            let recipient_id = fee_address
                .clone()
                .or_else(|| optional("PRISM_POOL_FEE_RECIPIENT_ID"))
                .context("pool fee recipient ID is required")?;
            let p2mr_program_hex = fee_program.unwrap_or_default();
            if !p2mr_program_hex.is_empty() {
                let program = hex::decode(&p2mr_program_hex)?;
                ensure!(program.len() == 32, "pool fee program must be 32 bytes");
                // #535: .env.example ships this recipient so a fresh lab
                // setup is valid; nobody holds its key, so a real pool must
                // not sweep dust to it.
                ensure!(
                    !production || program != hex::decode(DEVELOPMENT_POOL_FEE_P2MR_PROGRAM_HEX)?,
                    "production rejects the development pool fee recipient from .env.example; set \
                     PRISM_POOL_FEE_ADDRESS (and clear PRISM_POOL_FEE_P2MR_PROGRAM_HEX) or your own \
                     PRISM_POOL_FEE_P2MR_PROGRAM_HEX"
                );
            }
            payout_policy.pool_fee_policy = Some(PoolFeePolicy {
                fee_bps,
                order_key: optional("PRISM_POOL_FEE_ORDER_KEY")
                    .unwrap_or_else(|| recipient_id.clone()),
                recipient_id,
                p2mr_program_hex,
            });
        } else {
            ensure!(
                fee_address.is_none() && fee_program.is_none(),
                POOL_FEE_NEEDS_ITS_SWITCH
            );
        }
        payout_policy.coinbase_output_policy =
            match value("PRISM_COINBASE_OUTPUT_POLICY", "canonical").as_str() {
                "canonical" => CoinbaseOutputPolicy::Canonical,
                "pool-fee-first" if payout_policy.pool_fee_policy.is_some() => {
                    CoinbaseOutputPolicy::PoolFeeFirst
                }
                _ => bail!("invalid PRISM_COINBASE_OUTPUT_POLICY or missing pool fee"),
            };
        payout_policy.min_output_sats()?;
        let ctv_enabled = flag("PRISM_CTV_SETTLEMENT_ENABLED", false)?;
        let ctv_fee_premium_bps = positive("PRISM_CTV_FANOUT_FEE_PREMIUM_BPS", 12000)?;
        let ctv_fee = if optional("PRISM_CTV_FANOUT_FEE_MARKET_RATE_BITS_PER_1000_WEIGHT")
            .or_else(|| optional("PRISM_CTV_FANOUT_FEE_MARKET_RATE_SATS_PER_1000_WEIGHT"))
            .is_some()
        {
            Some(FanoutFeeRatePolicy::new(
                alias(
                    "PRISM_CTV_FANOUT_FEE_MARKET_RATE_BITS_PER_1000_WEIGHT",
                    "PRISM_CTV_FANOUT_FEE_MARKET_RATE_SATS_PER_1000_WEIGHT",
                    1000,
                )?,
                ctv_fee_premium_bps,
            ))
        } else {
            None
        };
        ensure!(
            !(ctv_enabled && matches!(chain.as_str(), "main" | "mainnet") && ctv_fee.is_none()),
            "mainnet CTV requires an explicit market fee rate"
        );
        let (rpc_url, rpc_user, rpc_password) = rpc_connection_from_env();
        if production {
            ensure!(
                !database_url.contains("change-this")
                    && rpc_password != "change-this"
                    && !rpc_password.is_empty(),
                "production requires non-default database and RPC credentials"
            );
        }
        let runtime_workers = bounded_usize(
            "PRISM_RUNTIME_WORKERS",
            std::thread::available_parallelism().map_or(2, usize::from),
            1,
            1024,
        )?;
        let database_connections = database.database_connections;
        let build_workers = bounded_usize(
            "PRISM_JOB_BUILD_EXECUTOR_WORKERS",
            runtime_workers.min(4),
            1,
            runtime_workers + 8,
        )?;
        let refresh_build_threads = optional("PRISM_REFRESH_BUILD_THREADS")
            .map(|_| bounded_usize("PRISM_REFRESH_BUILD_THREADS", 0, 0, 64))
            .transpose()?;
        let ctv_config = SettlementModeConfig {
            max_coinbase_settlement_outputs: bounded_usize(
                "PRISM_MAX_COINBASE_SETTLEMENT_OUTPUTS",
                16,
                1,
                qbit_prism::MAX_COINBASE_SETTLEMENT_OUTPUTS,
            )?,
            max_direct_coinbase_outputs: bounded_usize(
                "PRISM_MAX_DIRECT_COINBASE_OUTPUTS",
                12,
                0,
                qbit_prism::MAX_DIRECT_COINBASE_OUTPUTS,
            )?,
            max_fanout_recipients_per_transaction: bounded_usize(
                "PRISM_MAX_CTV_FANOUT_RECIPIENTS_PER_TRANSACTION",
                1000,
                1,
                qbit_prism::MAX_CTV_FANOUT_RECIPIENTS_PER_TRANSACTION,
            )?,
            reserved_coinbase_outputs: bounded_usize(
                "PRISM_RESERVED_COINBASE_OUTPUTS",
                0,
                0,
                qbit_prism::MAX_COINBASE_SETTLEMENT_OUTPUTS,
            )?,
        };
        ensure!(
            ctv_config.reserved_coinbase_outputs < ctv_config.max_coinbase_settlement_outputs,
            "reserved coinbase outputs leave no settlement capacity"
        );
        let instance_id = database.instance_id;
        let parsed_rpc = url::Url::parse(&rpc_url)
            .context("invalid QBIT_RPC_URL or QBIT_RPC_HOST/QBIT_RPC_PORT")?;
        ensure!(
            matches!(parsed_rpc.scheme(), "http" | "https") && parsed_rpc.host().is_some(),
            "qbit RPC URL must use http or https and include a host"
        );
        let version_mask = u32::from_str_radix(
            value("PRISM_VERSION_ROLLING_MASK", "1fffe000").trim_start_matches("0x"),
            16,
        )
        .context("invalid PRISM_VERSION_ROLLING_MASK")?;
        let share_commit_timeout = seconds("PRISM_SHARE_COMMIT_TIMEOUT_SECONDS", 15.0)?;
        // The grace is not an environment variable.
        let share_commit_grace = Duration::from_secs(5);
        ensure!(
            share_commit_grace > Duration::ZERO,
            "share commit grace must be positive"
        );
        let candidate_orphan_confirmations =
            bounded_usize("PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS", 6, 1, 1000)? as u64;
        let capture_overpay_ceiling_bps =
            bounded_usize("PRISM_CAPTURE_OVERPAY_CEILING_BPS", 100, 0, 10_000)? as u16;
        let offer_standby = offer_standby(
            optional("PRISM_OFFER_STANDBY_APPLICATION_NAME"),
            optional("PRISM_OFFER_STANDBY_FLUSH_WAIT_MS"),
        )?;
        Ok(Self {
            database_url,
            instance_id,
            database_connections,
            initialize_schema: flag("PRISM_POSTGRES_INIT_SCHEMA", false)?,
            chain: chain.clone(),
            expected_genesis_hash,
            min_peers,
            template_max_age: Duration::from_secs(template_max_age_seconds),
            submit_tip_max_age,
            template_refresh_failure_exit,
            rpc_url,
            rpc_user,
            rpc_password,
            rpc_timeout: seconds("PRISM_RPC_TIMEOUT_SECONDS", 15.0)?,
            block_submit_timeout: seconds("PRISM_BLOCK_SUBMIT_RPC_TIMEOUT_SECONDS", 1.0)?,
            block_submit_enabled: flag("PRISM_BLOCK_SUBMIT_ENABLED", true)?,
            poll_interval: seconds("PRISM_BLOCKPOLL_SECONDS", 2.0)?,
            blockwait: flag("PRISM_BLOCKWAIT_ENABLED", true)?,
            runtime_workers,
            build_workers,
            refresh_build_threads,
            snapshot_interval: seconds("PRISM_PAYOUT_ARTIFACT_REANCHOR_SECONDS", 60.0)?,
            health_timeout: seconds("PRISM_HEALTH_TIP_POLL_MAX_AGE_SECONDS", 15.0)?,
            share_commit_timeout,
            share_commit_grace,
            candidate_orphan_confirmations,
            capture_overpay_ceiling_bps,
            offer_standby,
            extranonce2_size,
            coinbase_tag,
            manifest_seed,
            ledger_seed,
            ledger_public_key,
            username_fallback: optional("PRISM_USERNAME_FALLBACK_ADDRESS").or_else(|| {
                matches!(
                    chain.as_str(),
                    "testnet" | "testnet3" | "testnet4" | "signet"
                )
                .then(|| "tq1zlsq9dpxz8mennhdpr9nf9s0f2tjtq6gxs9m84k6xglhkfp92q2zszzu4m3".into())
            }),
            payout_policy,
            fee_address,
            ctv_enabled,
            ctv_fee,
            ctv_fee_premium_bps,
            ctv_config,
            ctv_direct_floor: alias(
                "PRISM_DIRECT_COINBASE_PAYOUT_FLOOR_BITS",
                "PRISM_DIRECT_COINBASE_PAYOUT_FLOOR_SATS",
                10_485_760,
            )?,
            ctv_broadcast: flag("PRISM_CTV_BROADCASTER_ENABLED", false)?,
            ctv_broadcast_interval: seconds("PRISM_CTV_BROADCASTER_POLL_SECONDS", 10.0)?,
            version_mask,
            audit_bind: value("PRISM_AUDIT_BIND", "127.0.0.1"),
            audit_port: number("PRISM_AUDIT_PORT", 3341u16)?,
            dual_writer,
        })
    }

    /// #525, #535: refuse a configuration that can build no work once a
    /// sub-floor balance exists. `apply_payout_policy` selects only the
    /// accounts whose candidate balance reaches the payout floor, so any
    /// positive sub-floor balance leaves the selected balances short of the
    /// coinbase; only a pool fee (`add_swept_dust_to_pool_fee`, at any rate,
    /// 0 bps included) can take that dust. Without one every work build on
    /// the new tip fails with `PayoutExceedsCandidateBalance` and mining
    /// stops. CTV and direct settlement apply the same policy, so both
    /// require a fee.
    ///
    /// Checked where a process would run or validate this policy (`run`,
    /// `check-config`, `self-check` and a policy-transition target), not in
    /// `from_env`: the operator tools, and the current side of the policy
    /// transition that leaves this configuration, must still read it.
    pub fn ensure_pool_fee_settles_dust(&self) -> Result<()> {
        let mode = if self.ctv_enabled {
            "PRISM_CTV_SETTLEMENT_ENABLED=1"
        } else {
            "direct settlement (PRISM_CTV_SETTLEMENT_ENABLED=0)"
        };
        ensure!(
            self.payout_policy.pool_fee_policy.is_some(),
            "{mode} requires PRISM_POOL_FEE_ENABLED=1 (PRISM_POOL_FEE_BPS=0 is allowed) with a \
             pool fee recipient: without a pool fee, sub-floor dust cannot be settled, so the \
             first positive balance below the payout floor fails every work build and stops \
             mining"
        );
        Ok(())
    }

    /// Refuse `what` while `PRISM_BLOCK_SUBMIT_ENABLED` is off (#291): the one
    /// rule every path that could hand the node a block or a fanout checks.
    pub fn require_block_submission(&self, what: impl std::fmt::Display) -> Result<()> {
        ensure!(self.block_submit_enabled, "{BLOCK_SUBMIT_DISABLED}; {what}");
        Ok(())
    }

    /// `PRISM_BLOCK_SUBMIT_ENABLED` and what it holds back (#291).
    pub fn block_submission(&self) -> BlockSubmission {
        BlockSubmission {
            enabled: self.block_submit_enabled,
            ctv_broadcaster: match (self.ctv_broadcast, self.block_submit_enabled) {
                (false, _) => CtvBroadcaster::Off,
                (true, true) => CtvBroadcaster::On,
                (true, false) => CtvBroadcaster::Held,
            },
            warning: (!self.block_submit_enabled).then_some(BLOCK_SUBMIT_DISABLED),
        }
    }

    pub(crate) fn verify_genesis(&self, actual: &str) -> Result<()> {
        if let Some(expected) = genesis_pin(&self.chain, self.expected_genesis_hash.clone())? {
            ensure!(
                actual.eq_ignore_ascii_case(&expected),
                "qbit genesis hash differs from QBIT_EXPECTED_GENESIS_HASH"
            );
        }
        Ok(())
    }

    /// Every node in a cluster must construct the same payouts and attestations.
    /// Credentials and local resource limits are intentionally absent.
    pub fn fingerprint(&self, genesis: &str) -> Result<String> {
        Ok(hex::encode(Sha256::digest(serde_json::to_vec(
            &self.policy_document(genesis)?,
        )?)))
    }

    /// Public policy inputs only; signing seeds and credentials never enter the journal.
    pub(crate) fn policy_document(&self, genesis: &str) -> Result<serde_json::Value> {
        let mut policy = json!({
            "schema":2,"genesis":genesis,"ledger_key":self.ledger_public_key,
            "manifest_key":ManifestSigningKey::from_seed_hex(&self.manifest_seed)?.public_key_hex(),
            "username_fallback":self.username_fallback,
            "payout_policy":self.payout_policy,"ctv_enabled":self.ctv_enabled,"ctv_config":self.ctv_config,
            "ctv_direct_floor":self.ctv_direct_floor,"ctv_fee":self.ctv_fee,
            "window_multiplier":qbit_prism::PRISM_WINDOW_MULTIPLIER
        });
        // Explicit rates already bind their premium in ctv_fee. Bind the
        // separate automatic policy only when it can affect a constructed payout.
        if self.ctv_enabled && self.ctv_fee.is_none() {
            policy["ctv_auto_fee_premium_bps"] = json!(self.ctv_fee_premium_bps);
        }
        Ok(policy)
    }
}

/// 3.1 dual writer: which node found a block is read right after the
/// coinbase tag (`ledger/carry.rs`, `finder_node`), so the tag must be there
/// to be found. An empty tag would verify nothing, and a very short one could
/// match by chance.
pub(crate) fn check_dual_writer_coinbase_tag(tag: &str) -> Result<()> {
    ensure!(
        tag.len() >= 4,
        "PRISM_DUAL_WRITER needs a PRISM_COINBASE_TAG of at least 4 bytes ({tag:?} has {}): which node found a block is read right after it",
        tag.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dual_writer_needs_a_coinbase_tag_of_four_bytes_or_more() {
        assert!(check_dual_writer_coinbase_tag("").is_err());
        assert!(check_dual_writer_coinbase_tag("/P/").is_err());
        assert!(check_dual_writer_coinbase_tag("/PR/").is_ok());
        assert!(check_dual_writer_coinbase_tag("/PRISM/").is_ok());
    }

    fn automatic_ctv_config() -> Config {
        Config {
            database_url: "postgresql://localhost/prism".into(),
            instance_id: "frontend-a".into(),
            database_connections: 4,
            initialize_schema: false,
            chain: "regtest".into(),
            expected_genesis_hash: None,
            min_peers: 1,
            template_max_age: Duration::from_secs(120),
            submit_tip_max_age: Duration::from_secs(10),
            template_refresh_failure_exit: Duration::from_secs(120),
            rpc_url: "http://127.0.0.1:18452/".into(),
            rpc_user: "operator".into(),
            rpc_password: "test-only".into(),
            rpc_timeout: Duration::from_secs(15),
            block_submit_timeout: Duration::from_secs(1),
            block_submit_enabled: true,
            poll_interval: Duration::from_secs(2),
            blockwait: true,
            build_workers: 2,
            refresh_build_threads: None,
            runtime_workers: 2,
            snapshot_interval: Duration::from_secs(60),
            health_timeout: Duration::from_secs(15),
            share_commit_timeout: Duration::from_secs(15),
            share_commit_grace: Duration::from_secs(5),
            candidate_orphan_confirmations: 6,
            capture_overpay_ceiling_bps: 100,
            offer_standby: None,
            extranonce2_size: 8,
            coinbase_tag: "/PRISM/".into(),
            manifest_seed: "11".repeat(32),
            ledger_seed: "22".repeat(32),
            ledger_public_key: ManifestSigningKey::from_seed_hex(&"22".repeat(32))
                .unwrap()
                .public_key_hex(),
            username_fallback: None,
            payout_policy: PayoutPolicy::day_one_default(),
            fee_address: None,
            ctv_enabled: true,
            ctv_config: SettlementModeConfig::default(),
            ctv_direct_floor: 10_485_760,
            ctv_fee: None,
            ctv_fee_premium_bps: 12000,
            ctv_broadcast: false,
            ctv_broadcast_interval: Duration::from_secs(10),
            version_mask: 0x1fffe000,
            audit_bind: "127.0.0.1".into(),
            audit_port: 3341,
            dual_writer: None,
        }
    }

    fn pool_fee(fee_bps: u16) -> Option<PoolFeePolicy> {
        Some(PoolFeePolicy {
            fee_bps,
            recipient_id: "pool-fee".into(),
            order_key: "pool-fee".into(),
            p2mr_program_hex: "fe".repeat(32),
        })
    }

    /// #525, #535: either settlement mode without a pool fee stalls on the
    /// first sub-floor balance, so it must be refused, naming the mode, the
    /// setting and the reason.
    #[test]
    fn settlement_without_a_pool_fee_is_refused_in_every_mode() {
        for (ctv_enabled, mode) in [
            (true, "PRISM_CTV_SETTLEMENT_ENABLED=1 requires"),
            (
                false,
                "direct settlement (PRISM_CTV_SETTLEMENT_ENABLED=0) requires",
            ),
        ] {
            let mut config = automatic_ctv_config();
            config.ctv_enabled = ctv_enabled;
            assert!(config.payout_policy.pool_fee_policy.is_none());
            let error = config
                .ensure_pool_fee_settles_dust()
                .unwrap_err()
                .to_string();
            for part in [
                mode,
                "PRISM_POOL_FEE_ENABLED=1",
                "PRISM_POOL_FEE_BPS=0 is allowed",
                "sub-floor dust cannot be settled",
                "stops mining",
            ] {
                assert!(error.contains(part), "{part:?} missing from {error:?}");
            }
        }
    }

    #[test]
    fn settlement_with_any_pool_fee_is_accepted_in_every_mode() {
        for ctv_enabled in [true, false] {
            for fee_bps in [200, 0] {
                let mut config = automatic_ctv_config();
                config.ctv_enabled = ctv_enabled;
                config.payout_policy.pool_fee_policy = pool_fee(fee_bps);
                config.ensure_pool_fee_settles_dust().unwrap();
            }
        }
    }

    /// #529: the wait is on only with a standby name and a positive bound;
    /// the bound defaults to 250 ms and is refused outside 0..10000 ms.
    #[test]
    fn offer_standby_wait_needs_a_name_and_a_positive_bound() {
        let parse = |name: Option<&str>, wait: Option<&str>| {
            offer_standby(name.map(str::to_owned), wait.map(str::to_owned))
        };
        let on = |name: &str, ms: u64| {
            Some(crate::ledger::OfferStandbyWait {
                application_name: name.into(),
                bound: Duration::from_millis(ms),
            })
        };
        assert_eq!(parse(None, None).unwrap(), None);
        assert_eq!(parse(None, Some("400")).unwrap(), None);
        assert_eq!(
            parse(Some(" prism_standby_1 "), None).unwrap(),
            on("prism_standby_1", 250)
        );
        assert_eq!(
            parse(Some("prism_standby_1"), Some("0")).unwrap(),
            None,
            "0 ms turns the wait off"
        );
        assert_eq!(
            parse(Some("prism_standby_1"), Some("10000")).unwrap(),
            on("prism_standby_1", 10_000)
        );
        for bad in ["10001", "-1", "0.5", "250ms", "18446744073709551616"] {
            let error = parse(Some("prism_standby_1"), Some(bad)).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("PRISM_OFFER_STANDBY_FLUSH_WAIT_MS must be 0..10000"),
                "{bad:?}: {error}"
            );
            assert!(
                parse(None, Some(bad)).is_err(),
                "a malformed bound is refused even without a name: {bad:?}"
            );
        }
        for bad in ["x".repeat(64), "stand\u{e9}by".into(), "a\tb".into()] {
            let error = parse(Some(&bad), None).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("PRISM_OFFER_STANDBY_APPLICATION_NAME"),
                "{bad:?}: {error}"
            );
        }
        assert_eq!(
            parse(Some(&"x".repeat(63)), Some("1")).unwrap(),
            on(&"x".repeat(63), 1)
        );
    }

    #[test]
    fn automatic_ctv_fee_premium_binds_the_shared_configuration() {
        let first = automatic_ctv_config();
        let mut second = first.clone();
        second.instance_id = "frontend-b".into();
        second.database_connections = 16;
        second.runtime_workers = 4;
        second.rpc_password = "different-local-credential".into();
        assert_eq!(
            first.fingerprint("genesis").unwrap(),
            second.fingerprint("genesis").unwrap(),
            "local resources and credentials must not split the pool"
        );
        second.ctv_fee_premium_bps = 15000;
        assert_ne!(
            first.fingerprint("genesis").unwrap(),
            second.fingerprint("genesis").unwrap(),
            "automatic fee premiums change immutable payouts"
        );
    }

    /// #291: the kill switch reports itself, holds a configured CTV
    /// broadcaster, and stays out of the cluster fingerprint, so one frontend
    /// of a cluster can run a rehearsal with it while another does not.
    #[test]
    fn the_block_submit_kill_switch_holds_the_broadcaster_and_is_per_frontend() {
        for (enabled, broadcast, broadcaster) in [
            (true, false, CtvBroadcaster::Off),
            (true, true, CtvBroadcaster::On),
            (false, false, CtvBroadcaster::Off),
            (false, true, CtvBroadcaster::Held),
        ] {
            let mut config = automatic_ctv_config();
            config.block_submit_enabled = enabled;
            config.ctv_broadcast = broadcast;
            assert_eq!(
                config.block_submission(),
                BlockSubmission {
                    enabled,
                    ctv_broadcaster: broadcaster,
                    warning: (!enabled).then_some(BLOCK_SUBMIT_DISABLED),
                }
            );
        }
        let report = serde_json::to_value(automatic_ctv_config().block_submission()).unwrap();
        assert_eq!(
            report,
            json!({"enabled":true,"ctv_broadcaster":"off","warning":null})
        );
        let mut held = automatic_ctv_config();
        held.block_submit_enabled = false;
        assert_eq!(
            held.fingerprint("genesis").unwrap(),
            automatic_ctv_config().fingerprint("genesis").unwrap(),
            "the kill switch is local: it must not split the pool"
        );
        automatic_ctv_config()
            .require_block_submission("unreachable")
            .unwrap();
        assert_eq!(
            held.require_block_submission("block 00 was not processed")
                .unwrap_err()
                .to_string(),
            format!("{BLOCK_SUBMIT_DISABLED}; block 00 was not processed")
        );
    }

    #[test]
    fn mainnet_genesis_pin_is_required_and_matches_the_node() {
        let mut config = automatic_ctv_config();
        config.chain = "mainnet".into();
        let actual = "ab".repeat(32);
        assert!(config
            .verify_genesis(&actual)
            .unwrap_err()
            .to_string()
            .contains("required on mainnet"));
        config.expected_genesis_hash = Some("ab".repeat(31));
        assert!(config.verify_genesis(&actual).is_err());
        config.expected_genesis_hash = Some("AB".repeat(32));
        config.verify_genesis(&actual).unwrap();
        assert!(config
            .verify_genesis(&"cd".repeat(32))
            .unwrap_err()
            .to_string()
            .contains("differs"));
        config.chain = "regtest".into();
        assert!(
            config.verify_genesis(&"cd".repeat(32)).is_err(),
            "optional pins still protect non-mainnet chains"
        );
        config.expected_genesis_hash = None;
        config.verify_genesis(&actual).unwrap();
    }

    #[test]
    fn explicit_ctv_policy_and_disabled_ctv_keep_their_effective_fingerprint() {
        let mut first = automatic_ctv_config();
        first.ctv_fee = Some(FanoutFeeRatePolicy::new(1000, 12000));
        let mut second = first.clone();
        second.ctv_fee_premium_bps = 15000;
        assert_eq!(
            first.fingerprint("genesis").unwrap(),
            second.fingerprint("genesis").unwrap(),
            "explicit fee policy already contains the effective premium"
        );
        second.ctv_fee = Some(FanoutFeeRatePolicy::new(1000, 15000));
        assert_ne!(
            first.fingerprint("genesis").unwrap(),
            second.fingerprint("genesis").unwrap()
        );
        first.ctv_enabled = false;
        first.ctv_fee = None;
        second = first.clone();
        second.ctv_fee_premium_bps = 15000;
        assert_eq!(
            first.fingerprint("genesis").unwrap(),
            second.fingerprint("genesis").unwrap(),
            "unused automatic fee policy must not change a non-CTV cluster"
        );
    }

    #[test]
    fn effective_username_fallback_is_shared_policy_even_without_ctv() {
        let mut first = automatic_ctv_config();
        first.ctv_enabled = false;
        first.username_fallback =
            Some("tq1zlsq9dpxz8mennhdpr9nf9s0f2tjtq6gxs9m84k6xglhkfp92q2zszzu4m3".into());
        let mut second = first.clone();
        second.username_fallback = None;
        assert_ne!(
            first.fingerprint("genesis").unwrap(),
            second.fingerprint("genesis").unwrap(),
            "rejecting an alias and redirecting it to a fallback are different policies"
        );
        second.username_fallback = Some("another-payout-address".into());
        assert_ne!(
            first.fingerprint("genesis").unwrap(),
            second.fingerprint("genesis").unwrap(),
            "an alias must not select its payout recipient by frontend"
        );
    }
}
