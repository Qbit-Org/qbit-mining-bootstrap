//! Each environment case runs in a clean child process: configuration
//! regressions must not race other tests by changing the shared runner's
//! environment.
use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    Router,
};
use qbit_prism_server::{
    api::{
        health_refresh_interval_from_env, public_service, router, ApiConfig, ApiState,
        CacheLifetime,
    },
    config::Config,
};
use std::{process::Command, time::Duration};
use tower::ServiceExt;
#[path = "support/pool_fee.rs"]
mod pool_fee;

const CASE: &str = "API_CONFIG_TEST_CASE";

/// Run `test` in a child with only `settings` in its environment.
fn child(test: &str, case: &str, settings: &[(&str, &str)]) -> std::process::Output {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env_clear()
        .env(CASE, case)
        .envs(settings.iter().copied())
        .output()
        .unwrap()
}

#[test]
fn public_and_coordinator_rpc_settings_match_in_isolated_processes() {
    if let Ok(expected) = std::env::var(CASE) {
        let expected: (String, String, String) = serde_json::from_str(&expected).unwrap();
        let public = ApiConfig::from_env().unwrap();
        assert_eq!(
            (public.rpc_url, public.rpc_user, public.rpc_password),
            expected
        );
        let coordinator = Config::from_env().unwrap();
        assert_eq!(
            (
                coordinator.rpc_url,
                coordinator.rpc_user,
                coordinator.rpc_password
            ),
            expected
        );
        return;
    }
    type Overrides<'a> = &'a [(&'a str, &'a str)];
    type EndpointAndAuth<'a> = (&'a str, &'a str, &'a str);
    let cases: &[(&str, Overrides<'_>, EndpointAndAuth<'_>)] = &[
        (
            "defaults",
            &[],
            ("http://127.0.0.1:18452/", "qbit", "change-this"),
        ),
        (
            "host",
            &[("QBIT_RPC_HOST", "qbitd")],
            ("http://qbitd:18452/", "qbit", "change-this"),
        ),
        (
            "port",
            &[("QBIT_RPC_PORT", "28452")],
            ("http://127.0.0.1:28452/", "qbit", "change-this"),
        ),
        (
            "host_and_port",
            &[("QBIT_RPC_HOST", "qbitd"), ("QBIT_RPC_PORT", "28452")],
            ("http://qbitd:28452/", "qbit", "change-this"),
        ),
        (
            "url_precedence_and_auth",
            &[
                ("QBIT_RPC_URL", "https://rpc.example:443/wallet/public"),
                ("QBIT_RPC_HOST", "ignored"),
                ("QBIT_RPC_PORT", "1"),
                ("QBIT_RPC_USER", "public-reader"),
                ("QBIT_RPC_PASSWORD", "test-only-secret"),
            ],
            (
                "https://rpc.example:443/wallet/public",
                "public-reader",
                "test-only-secret",
            ),
        ),
        (
            "blank_url_ipv6",
            &[
                ("QBIT_RPC_URL", "  "),
                ("QBIT_RPC_HOST", "::1"),
                ("QBIT_RPC_PORT", "28452"),
            ],
            ("http://[::1]:28452/", "qbit", "change-this"),
        ),
    ];
    for (name, settings, expected) in cases {
        let expected = serde_json::to_string(expected).unwrap();
        let mut settings = settings.to_vec();
        settings.extend([
            (
                "PRISM_DATABASE_URL",
                "postgresql://operator@127.0.0.1:1/offline",
            ),
            ("PRISM_ALLOW_TEST_SIGNING_SEEDS", "1"),
            ("PRISM_RUNTIME_WORKERS", "2"),
            ("QBIT_CHAIN", "regtest"),
        ]);
        let output = child(
            "public_and_coordinator_rpc_settings_match_in_isolated_processes",
            &expected,
            &settings,
        );
        assert!(
            output.status.success(),
            "{name}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// Malformed values fail startup naming the setting, never echoing its value.
#[test]
fn malformed_api_settings_fail_without_silent_fallback() {
    const TEST: &str = "malformed_api_settings_fail_without_silent_fallback";
    if let Ok(case) = std::env::var(CASE) {
        let (name, value): (String, String) = serde_json::from_str(&case).unwrap();
        let error = match name.as_str() {
            "PRISM_PUBLIC_API_PORT"
            | "PRISM_PUBLIC_REPLICA_MAX_LAG_SECONDS"
            | "PRISM_PUBLIC_READINESS_PROBE_INTERVAL_SECONDS" => {
                public_service::ServiceConfig::from_env()
                    .err()
                    .expect("public service configuration must fail")
            }
            _ => ApiConfig::from_env()
                .err()
                .expect("API configuration must fail"),
        };
        let error = format!("{error:#}");
        assert!(error.contains(&name), "{name}: {error}");
        // Short numbers can legitimately appear inside a documented range.
        if value.len() > 5 {
            assert!(!error.contains(&value), "{name} leaked its value: {error}");
        }
        return;
    }
    for (name, value) in [
        ("PRISM_STRATUM_PORT", "70000"),
        ("PRISM_PUBLIC_POOL_FEE_BPS", "10001"),
        ("PRISM_PUBLIC_POOL_FEE_BPS", "fee-bps-value"),
        ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "payout-bits-value"),
        ("PRISM_PAYOUT_MIN_OUTPUT_SATS", "legacy-sats-value"),
        ("PRISM_PAYOUT_MIN_OUTPUT_BITS", "0"),
        ("PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE", "0"),
        ("PRISM_PAYOUT_SAFETY_MULTIPLIER", "safety-value"),
        ("PRISM_PAYOUT_SAFETY_MULTIPLIER", "18446744073709551615"),
        ("PRISM_POOL_FEE_ENABLED", "maybe-fee"),
        ("PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS", "-100000"),
        ("PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS", "86401"),
        (
            "PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS",
            "timeout-value",
        ),
        ("PRISM_PUBLIC_CACHE_ENABLED", "maybe-cache"),
        ("PRISM_PUBLIC_CACHE_MAX_ENTRIES", "0"),
        ("PRISM_PUBLIC_CACHE_MAX_RESPONSE_BYTES", "-12345"),
        (
            "PRISM_PUBLIC_CACHE_MAX_PAYLOAD_BYTES",
            "payload-bytes-value",
        ),
        ("PRISM_PUBLIC_CACHE_TTL_SECONDS", "ttl-value"),
        (
            "PRISM_PUBLIC_CACHE_STALE_WHILE_REVALIDATE_SECONDS",
            "-54321",
        ),
        ("PRISM_PUBLIC_CONFIG_CACHE_TTL_SECONDS", "config-ttl-value"),
        (
            "PRISM_PUBLIC_ARTIFACT_CACHE_STALE_WHILE_REVALIDATE_SECONDS",
            "artifact-swr-value",
        ),
        ("PRISM_PUBLIC_AGGREGATE_CACHE_TTL_SECONDS", "3.5"),
        ("PRISM_PUBLIC_CACHE_DEBUG_HEADERS", "debug-flag-value"),
        ("PRISM_POSTGRES_READ_CONCURRENCY", "0"),
        ("PRISM_POSTGRES_READ_CONCURRENCY", "concurrency-value"),
        ("PRISM_PUBLIC_HASHRATE_SMOOTHING_SECONDS", "90000"),
        ("PRISM_STRATUM_HIGHDIFF_PORT", "highdiff-port-value"),
        ("PRISM_HEALTH_REFRESH_SECONDS", "0"),
        ("PRISM_HEALTH_REFRESH_SECONDS", "1.5"),
        ("PRISM_HEALTH_REFRESH_SECONDS", "refresh-value"),
        ("PRISM_OPERATOR_BEARER_TOKEN", "short-token"),
        (
            "PRISM_OPERATOR_BEARER_TOKEN",
            "private operator token value",
        ),
        ("PRISM_PUBLIC_API_PORT", "public-port-value"),
        ("PRISM_PUBLIC_REPLICA_MAX_LAG_SECONDS", "0"),
        (
            "PRISM_PUBLIC_READINESS_PROBE_INTERVAL_SECONDS",
            "probe-value",
        ),
    ] {
        let case = serde_json::to_string(&(name, value)).unwrap();
        let output = child(TEST, &case, &[(name, value)]);
        assert!(
            output.status.success(),
            "{name}={value}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn operator_token_file_and_nondefault_settings_are_parsed_at_startup() {
    const TEST: &str = "operator_token_file_and_nondefault_settings_are_parsed_at_startup";
    if let Ok(case) = std::env::var(CASE) {
        if case == "conflict" {
            let error = format!("{:#}", ApiConfig::from_env().err().unwrap());
            assert!(error.contains("PRISM_OPERATOR_BEARER_TOKEN"), "{error}");
            assert!(!error.contains("private-direct-token"), "{error}");
            return;
        }
        let config = ApiConfig::from_env().unwrap();
        assert_eq!(
            config.operator_bearer_token.as_deref(),
            Some("file-operator-token-0123")
        );
        assert_eq!(config.health_refresh_interval, Duration::from_secs(6));
        assert_eq!(config.health_stale_after(), Duration::from_secs(18));
        assert_eq!(
            health_refresh_interval_from_env().unwrap(),
            Duration::from_secs(6)
        );
        assert_eq!(config.stratum_port, 3350);
        assert_eq!(config.pool_fee_bps, 150);
        assert_eq!(config.minimum_payout_bits, 777);
        assert_eq!(config.read_timeout, Duration::from_secs(7));
        assert_eq!(config.read_concurrency, 9);
        assert!(!config.cache_enabled);
        assert!(config.cache_debug_headers);
        assert_eq!(config.cache_max_entries, 12);
        assert_eq!(config.cache_max_bytes, 4096);
        assert_eq!(
            config.cache_lifetimes.default,
            CacheLifetime {
                ttl: 7,
                stale_while_revalidate: 0
            }
        );
        assert_eq!(config.cache_lifetimes.artifact.ttl, 600);
        assert_eq!(config.cache_lifetimes.configuration.ttl, 300);
        assert_eq!(config.stratum_highdiff_port, None);
        assert_eq!(config.hashrate_smoothing_seconds, 0);
        assert_eq!(config.configuration_label, "Operator label");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, "file-operator-token-0123\n").unwrap();
    let token_file = token_file.to_str().unwrap();
    let output = child(
        TEST,
        "custom",
        &[
            ("PRISM_OPERATOR_BEARER_TOKEN_FILE", token_file),
            ("PRISM_HEALTH_REFRESH_SECONDS", "6"),
            ("PRISM_STRATUM_PORT", "3350"),
            ("PRISM_POOL_FEE_ENABLED", "1"),
            ("PRISM_POOL_FEE_BPS", "150"),
            ("PRISM_PUBLIC_POOL_FEE_BPS", "150"),
            ("PRISM_PAYOUT_MIN_OUTPUT_BITS", "777"),
            ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "777"),
            ("PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS", "7"),
            ("PRISM_POSTGRES_READ_CONCURRENCY", "9"),
            ("PRISM_PUBLIC_CACHE_ENABLED", "off"),
            ("PRISM_PUBLIC_CACHE_DEBUG_HEADERS", "yes"),
            ("PRISM_PUBLIC_CACHE_MAX_ENTRIES", "12"),
            ("PRISM_PUBLIC_CACHE_MAX_RESPONSE_BYTES", "4096"),
            (
                "PRISM_PUBLIC_CACHE_MAX_PAYLOAD_BYTES",
                "invalid-but-shadowed",
            ),
            ("PRISM_PUBLIC_CACHE_TTL_SECONDS", "7"),
            ("PRISM_PUBLIC_CACHE_STALE_WHILE_REVALIDATE_SECONDS", "0"),
            ("PRISM_PUBLIC_ARTIFACT_CACHE_TTL_SECONDS", "600"),
            ("PRISM_STRATUM_HIGHDIFF_PORT", "0"),
            ("PRISM_PUBLIC_HASHRATE_SMOOTHING_SECONDS", "0"),
            ("PRISM_PUBLIC_CONFIGURATION_LABEL", "Operator label"),
        ],
    );
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let output = child(
        TEST,
        "conflict",
        &[
            ("PRISM_OPERATOR_BEARER_TOKEN_FILE", token_file),
            ("PRISM_OPERATOR_BEARER_TOKEN", "private-direct-token"),
        ],
    );
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Only the operator role opens operator credentials: the independent public
/// service starts even when the operator's mounted token file is absent.
#[test]
fn public_role_never_opens_operator_credentials() {
    const TEST: &str = "public_role_never_opens_operator_credentials";
    const MISSING: &str = "/nonexistent/prism-operator-token-path";
    if let Ok(case) = std::env::var(CASE) {
        match case.as_str() {
            "public" => {
                let config = ApiConfig::from_public_env().unwrap();
                assert_eq!(config.operator_bearer_token, None);
                // The real public entry point, stopped as soon as it is serving.
                let (_stop, shutdown) = tokio::sync::watch::channel(true);
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(public_service::run_from_env(shutdown))
                    .unwrap();
            }
            "operator" => {
                let error = format!("{:#}", ApiConfig::from_env().err().unwrap());
                assert!(
                    error.contains("PRISM_OPERATOR_BEARER_TOKEN_FILE"),
                    "{error}"
                );
                assert!(!error.contains(MISSING), "{error}");
            }
            _ => panic!("unknown case {case}"),
        }
        return;
    }
    let token = [("PRISM_OPERATOR_BEARER_TOKEN_FILE", MISSING)];
    for case in ["public", "operator"] {
        let mut settings = token.to_vec();
        settings.extend([
            ("PRISM_PUBLIC_STRATUM_URL", "stratum+tcp://127.0.0.1:3340"),
            (
                "PRISM_DATABASE_URL",
                "postgresql://operator@127.0.0.1:1/offline",
            ),
            ("PRISM_PUBLIC_API_BIND", "127.0.0.1"),
            ("PRISM_PUBLIC_API_PORT", "0"),
        ]);
        let output = child(TEST, case, &settings);
        assert!(
            output.status.success(),
            "{case}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let check_config = |settings: &[(&str, &str)]| {
        Command::new(env!("CARGO_BIN_EXE_qbit-prism-server"))
            .arg("check-config")
            .env_clear()
            .env(
                "PRISM_DATABASE_URL",
                "postgresql://operator@127.0.0.1:1/offline",
            )
            .env("PRISM_ALLOW_TEST_SIGNING_SEEDS", "1")
            .env("PRISM_RUNTIME_WORKERS", "2")
            .env("QBIT_CHAIN", "regtest")
            .envs(pool_fee::ZERO_BPS_POOL_FEE)
            .envs(settings.iter().copied())
            .output()
            .unwrap()
    };
    let baseline = check_config(&[]);
    assert!(
        baseline.status.success(),
        "{}",
        String::from_utf8_lossy(&baseline.stderr)
    );
    let missing = check_config(&token);
    let error = String::from_utf8_lossy(&missing.stderr);
    assert!(!missing.status.success());
    assert!(
        error.contains("PRISM_OPERATOR_BEARER_TOKEN_FILE"),
        "{error}"
    );
    assert!(!error.contains(MISSING), "{error}");
}

/// What the public role needs to start, besides the settings under test.
const PUBLIC_ROLE: [(&str, &str); 4] = [
    ("PRISM_PUBLIC_STRATUM_URL", "stratum+tcp://127.0.0.1:3340"),
    (
        "PRISM_DATABASE_URL",
        "postgresql://operator@127.0.0.1:1/offline",
    ),
    ("PRISM_PUBLIC_API_BIND", "127.0.0.1"),
    ("PRISM_PUBLIC_API_PORT", "0"),
];
/// What the coordinator's configuration needs besides them.
const COORDINATOR_ROLE: [(&str, &str); 4] = [
    (
        "PRISM_DATABASE_URL",
        "postgresql://operator@127.0.0.1:1/offline",
    ),
    ("PRISM_ALLOW_TEST_SIGNING_SEEDS", "1"),
    ("PRISM_RUNTIME_WORKERS", "2"),
    ("QBIT_CHAIN", "regtest"),
];
/// The floor and fee settings as `compose.yaml` renders them for
/// `prism-public-api` from an `.env` that sets none of them.
const COMPOSE_DEFAULTS: [(&str, &str); 10] = [
    ("PRISM_PAYOUT_MIN_OUTPUT_BITS", ""),
    ("PRISM_PAYOUT_MIN_OUTPUT_SATS", ""),
    ("PRISM_PAYOUT_P2MR_SPEND_INPUT_BYTES", "3680"),
    ("PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE", "1"),
    ("PRISM_PAYOUT_TARGET_FEERATE_SATS_PER_BYTE", "1"),
    ("PRISM_PAYOUT_SAFETY_MULTIPLIER", "4"),
    ("PRISM_POOL_FEE_ENABLED", "0"),
    ("PRISM_POOL_FEE_BPS", ""),
    ("PRISM_PUBLIC_POOL_FEE_BPS", ""),
    ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", ""),
];

/// One case's settings: the whole of what is under test in a child's
/// environment.
type Settings<'a> = &'a [(&'a str, &'a str)];

/// What a child writes to standard error once its role's start-up has
/// returned: what the start-up logged is everything before it.
const STARTED: &str = "--- the start-up returned";

/// What a start-up with one set of floor and fee settings must come to.
#[derive(Clone, Copy)]
enum Terms<'a> {
    /// The minimum payout and pool fee the public API publishes.
    Published { floor: u64, fee_bps: u16 },
    /// Start-up is refused, and the refusal names every one of these.
    Refused(&'a [&'a str]),
}

/// The child side of `payout_terms_case`: one role's start-up, in a process
/// whose whole environment is that case's settings.
fn observe_payout_terms(case: &str) {
    let case: serde_json::Value = serde_json::from_str(case).unwrap();
    let refused: Option<Vec<&str>> = case["refused"]
        .as_array()
        .map(|names| names.iter().map(|name| name.as_str().unwrap()).collect());
    let refusal = |error: anyhow::Error| {
        let error = format!("{error:#}");
        let names = refused
            .as_ref()
            .unwrap_or_else(|| panic!("start-up was refused: {error}"));
        for name in names {
            assert!(error.contains(name), "{name} is not named: {error}");
        }
    };
    let (floor, fee_bps) = (case["floor"].as_u64(), case["fee_bps"].as_u64());
    if case["role"] == "embedded" {
        // The API the coordinator embeds, as its start-up list loads it.
        let loaded = ApiConfig::from_env();
        eprintln!("{STARTED}");
        match loaded {
            Ok(config) => {
                assert!(refused.is_none(), "the embedded API's configuration loaded");
                assert_eq!(Some(config.minimum_payout_bits), floor);
                assert_eq!(Some(u64::from(config.pool_fee_bps)), fee_bps);
            }
            Err(error) => refusal(error),
        }
        return;
    }
    if case["role"] == "coordinator" {
        // The payout policy the coordinator pays by.
        let loaded = Config::from_env();
        eprintln!("{STARTED}");
        match loaded {
            Ok(config) => {
                assert!(refused.is_none(), "the coordinator's configuration loaded");
                let policy = config.payout_policy;
                assert_eq!(policy.min_output_sats().ok(), floor);
                let applied = policy.pool_fee_policy.map_or(0, |fee| fee.fee_bps);
                assert_eq!(Some(u64::from(applied)), fee_bps);
            }
            Err(error) => refusal(error),
        }
        return;
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // The real public entry point, stopped as soon as it is serving.
    let (_stop, shutdown) = tokio::sync::watch::channel(true);
    let started = runtime.block_on(public_service::run_from_env(shutdown));
    eprintln!("{STARTED}");
    let config = match (started, ApiConfig::from_public_env()) {
        (Ok(()), Ok(config)) => config,
        (Err(error), Err(same)) => {
            assert_eq!(format!("{error:#}"), format!("{same:#}"));
            return refusal(error);
        }
        (started, config) => panic!(
            "the entry point and its configuration disagree: {:?} and {:?}",
            started.err(),
            config.err()
        ),
    };
    assert!(refused.is_none(), "the public service started");
    assert_eq!(Some(config.minimum_payout_bits), floor);
    assert_eq!(Some(u64::from(config.pool_fee_bps)), fee_bps);
    // What a miner is served: the fee in the mining configuration.
    let (status, _, body) = runtime.block_on(async {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://invalid@127.0.0.1:1/invalid")
            .unwrap();
        let state = ApiState::new(
            pool,
            config,
            std::sync::Arc::new(qbit_prism_server::metrics::Metrics::default()),
        );
        let (public, _) = public_service::router(state, public_service::ServiceConfig::default());
        request(&public, "GET", "/public/v1/mining-configuration", None).await
    });
    assert_eq!(status, StatusCode::OK, "{body}");
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        body["configurations"][0]["pool_fee_bps"].as_u64(),
        fee_bps,
        "{body}"
    );
}

/// One role's start-up on `environment`, as `test`'s child: the standalone
/// service ("public"), the API the coordinator embeds ("embedded"), or the
/// coordinator's payout policy ("coordinator"). Returns what the start-up
/// wrote to standard error.
fn role_start_up(
    test: &str,
    name: &str,
    role: &str,
    environment: Settings<'_>,
    expected: Terms<'_>,
) -> String {
    let fee_on = environment
        .iter()
        .any(|(name, value)| *name == "PRISM_POOL_FEE_ENABLED" && *value == "1");
    let mut environment = environment.to_vec();
    if role == "public" {
        environment.extend(PUBLIC_ROLE);
    } else {
        environment.extend(COORDINATOR_ROLE);
        if role == "coordinator" && fee_on {
            // The recipient only the coordinator is given.
            environment.extend(&pool_fee::ZERO_BPS_POOL_FEE[2..]);
        }
    }
    let case = match expected {
        Terms::Published { floor, fee_bps } => {
            serde_json::json!({"role": role, "floor": floor, "fee_bps": fee_bps})
        }
        Terms::Refused(names) => serde_json::json!({"role": role, "refused": names}),
    };
    let output = child(test, &case.to_string(), &environment);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{name} ({role}): {}{stderr}",
        String::from_utf8_lossy(&output.stdout),
    );
    let (start_up_log, _) = stderr
        .split_once(STARTED)
        .unwrap_or_else(|| panic!("{name} ({role}): the start-up never returned: {stderr}"));
    start_up_log.to_string()
}

/// Start the independent public service on `settings`, as `test`'s child,
/// and then load the coordinator's configuration on the same settings: the
/// public values are the ones the payout policy applies, and a start-up the
/// public role refuses for an applied setting the coordinator refuses too.
/// Returns what the public service wrote to standard error while it started.
fn payout_terms_case(
    test: &str,
    name: &str,
    settings: Settings<'_>,
    expected: Terms<'_>,
) -> String {
    let start_up_log = role_start_up(test, name, "public", settings, expected);
    // A refusal of a public value is the API's, not the policy's.
    let public_refusal = matches!(expected, Terms::Refused(names)
        if names.iter().any(|name| name.starts_with("PRISM_PUBLIC_")));
    if !public_refusal {
        role_start_up(test, name, "coordinator", settings, expected);
    }
    start_up_log
}

/// The lines of `log` that say what became of a public setting.
fn public_setting_warnings(log: &str) -> Vec<&str> {
    log.lines()
        .filter(|line| line.contains("is ignored") || line.contains("is published as given"))
        .collect()
}

/// What each warning of a start-up must contain, in the order they are
/// written: the public setting with its value, and the applied setting or
/// value it gave way to.
type Warning<'a> = &'a [&'a str];
fn assert_public_setting_warnings(name: &str, log: &str, expected: &[Warning<'_>]) {
    let warnings = public_setting_warnings(log);
    assert_eq!(warnings.len(), expected.len(), "{name}: {log}");
    for (warning, fragments) in warnings.iter().zip(expected) {
        for fragment in *fragments {
            assert!(warning.contains(fragment), "{name}: {fragment}: {warning}");
        }
    }
}

/// Every case at once, each in children of its own: a public service that
/// starts takes a few seconds to stop.
fn payout_terms_cases(test: &str, cases: &[(&str, Settings<'_>, Terms<'_>)]) {
    std::thread::scope(|scope| {
        for (name, settings, expected) in cases {
            scope.spawn(move || {
                let log = payout_terms_case(test, name, settings, *expected);
                // Nothing here sets a public value that differs.
                assert_public_setting_warnings(name, &log, &[]);
            });
        }
    });
}

/// The minimum payout on a miner's page is the floor the payout policy
/// applies, in the standalone service too: derived from the fee-rate settings
/// while no floor is set, and never the 0 that would call every balance due.
#[test]
fn the_public_service_shows_the_applied_payout_floor() {
    const TEST: &str = "the_public_service_shows_the_applied_payout_floor";
    if let Ok(case) = std::env::var(CASE) {
        return observe_payout_terms(&case);
    }
    let floor = |floor| Terms::Published { floor, fee_bps: 0 };
    let cases: &[(&str, Settings<'_>, Terms<'_>)] = &[
        ("nothing set", &[], floor(14720)),
        ("the Compose defaults", &COMPOSE_DEFAULTS, floor(14720)),
        (
            "a non-default fee rate",
            &[
                ("PRISM_PAYOUT_P2MR_SPEND_INPUT_BYTES", "1000"),
                ("PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE", "3"),
                ("PRISM_PAYOUT_SAFETY_MULTIPLIER", "5"),
            ],
            floor(15000),
        ),
        (
            "the fee rate's legacy name",
            &[("PRISM_PAYOUT_TARGET_FEERATE_SATS_PER_BYTE", "2")],
            floor(29440),
        ),
        (
            "a floor that is set",
            &[
                ("PRISM_PAYOUT_MIN_OUTPUT_BITS", "24576"),
                ("PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE", "3"),
            ],
            floor(24576),
        ),
        (
            "the floor's legacy name",
            &[("PRISM_PAYOUT_MIN_OUTPUT_SATS", "777")],
            floor(777),
        ),
        (
            "both names of the floor",
            &[
                ("PRISM_PAYOUT_MIN_OUTPUT_BITS", "1"),
                ("PRISM_PAYOUT_MIN_OUTPUT_SATS", "777"),
            ],
            floor(1),
        ),
        (
            "a public floor that says the same",
            &[
                ("PRISM_PAYOUT_MIN_OUTPUT_BITS", "24576"),
                ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "24576"),
            ],
            floor(24576),
        ),
        (
            "a floor of 0",
            &[("PRISM_PAYOUT_MIN_OUTPUT_BITS", "0")],
            Terms::Refused(&["PRISM_PAYOUT_MIN_OUTPUT_BITS"]),
        ),
        (
            "a malformed floor",
            &[("PRISM_PAYOUT_MIN_OUTPUT_BITS", "floor-value")],
            Terms::Refused(&["PRISM_PAYOUT_MIN_OUTPUT_BITS"]),
        ),
        (
            "a derived floor past the range",
            &[("PRISM_PAYOUT_SAFETY_MULTIPLIER", "18446744073709551615")],
            Terms::Refused(&["PRISM_PAYOUT_SAFETY_MULTIPLIER"]),
        ),
    ];
    payout_terms_cases(TEST, cases);
}

/// The published pool fee is the rate the pool charges, not a setting of the
/// public API's own.
#[test]
fn the_public_fee_is_the_applied_pool_fee() {
    const TEST: &str = "the_public_fee_is_the_applied_pool_fee";
    if let Ok(case) = std::env::var(CASE) {
        return observe_payout_terms(&case);
    }
    let fee = |fee_bps| Terms::Published {
        floor: 14720,
        fee_bps,
    };
    let on = ("PRISM_POOL_FEE_ENABLED", "1");
    let cases: &[(&str, Settings<'_>, Terms<'_>)] = &[
        ("a rate", &[on, ("PRISM_POOL_FEE_BPS", "150")], fee(150)),
        (
            "a rate beside Compose's empty public value",
            &[
                on,
                ("PRISM_POOL_FEE_BPS", "150"),
                ("PRISM_PUBLIC_POOL_FEE_BPS", ""),
            ],
            fee(150),
        ),
        (
            "a public fee that says the same",
            &[
                on,
                ("PRISM_POOL_FEE_BPS", "150"),
                ("PRISM_PUBLIC_POOL_FEE_BPS", "150"),
            ],
            fee(150),
        ),
        ("no rate", &[on], fee(0)),
        ("an empty rate", &[on, ("PRISM_POOL_FEE_BPS", "")], fee(0)),
        (
            "the highest rate",
            &[on, ("PRISM_POOL_FEE_BPS", "10000")],
            fee(10000),
        ),
        (
            "a rate past the range",
            &[on, ("PRISM_POOL_FEE_BPS", "10001")],
            Terms::Refused(&["PRISM_POOL_FEE_BPS"]),
        ),
        (
            "a malformed rate",
            &[on, ("PRISM_POOL_FEE_BPS", "fee-rate")],
            Terms::Refused(&["PRISM_POOL_FEE_BPS"]),
        ),
    ];
    payout_terms_cases(TEST, cases);
}

/// With the pool fee off the pool charges nothing, whatever rate is written
/// beside the switch: the coordinator refuses that rate, and so does the
/// public role rather than publish it.
#[test]
fn the_public_fee_is_zero_when_the_pool_fee_is_off() {
    const TEST: &str = "the_public_fee_is_zero_when_the_pool_fee_is_off";
    if let Ok(case) = std::env::var(CASE) {
        return observe_payout_terms(&case);
    }
    let no_fee = Terms::Published {
        floor: 14720,
        fee_bps: 0,
    };
    let cases: &[(&str, Settings<'_>, Terms<'_>)] = &[
        ("no switch", &[], no_fee),
        ("the switch off", &[("PRISM_POOL_FEE_ENABLED", "0")], no_fee),
        (
            "the switch off beside a public fee of 0",
            &[
                ("PRISM_POOL_FEE_ENABLED", "0"),
                ("PRISM_PUBLIC_POOL_FEE_BPS", "0"),
            ],
            no_fee,
        ),
        (
            "a rate with the switch off",
            &[
                ("PRISM_POOL_FEE_ENABLED", "0"),
                ("PRISM_POOL_FEE_BPS", "250"),
            ],
            Terms::Refused(&["PRISM_POOL_FEE_ENABLED", "PRISM_POOL_FEE_BPS"]),
        ),
        (
            "a rate with no switch",
            &[("PRISM_POOL_FEE_BPS", "250")],
            Terms::Refused(&["PRISM_POOL_FEE_ENABLED", "PRISM_POOL_FEE_BPS"]),
        ),
        (
            "a malformed switch",
            &[
                ("PRISM_POOL_FEE_ENABLED", "maybe"),
                ("PRISM_POOL_FEE_BPS", "250"),
            ],
            Terms::Refused(&["PRISM_POOL_FEE_ENABLED"]),
        ),
    ];
    payout_terms_cases(TEST, cases);
}

/// A public value that says something else than the pool applies stops
/// nothing: releases before this one passed `PRISM_PUBLIC_POOL_FEE_BPS=0` by
/// default, so refusing it would stop an unchanged deployment at its upgrade.
/// Where the applied value is known it is published and the ignored setting
/// is named once: by the standalone service given this release's Compose
/// settings, by the API the coordinator embeds whatever it is given, and by
/// `check-config`, which loads the list `run` loads.
#[test]
fn a_public_fee_or_floor_that_contradicts_the_policy_is_ignored_with_a_warning() {
    const TEST: &str =
        "a_public_fee_or_floor_that_contradicts_the_policy_is_ignored_with_a_warning";
    if let Ok(case) = std::env::var(CASE) {
        return observe_payout_terms(&case);
    }
    let on = ("PRISM_POOL_FEE_ENABLED", "1");
    // The settings, what is published, and what each warning must name.
    type Ignored<'a> = (&'a str, Settings<'a>, (u64, u16), &'a [Warning<'a>]);
    let cases: &[Ignored<'_>] = &[
        (
            "a public floor beside the derived one",
            &[("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "777")],
            (14720, 0),
            &[&[
                "PRISM_PUBLIC_MINIMUM_PAYOUT_BITS=777 is ignored",
                "PRISM_PAYOUT_MIN_OUTPUT_BITS",
                "14720",
            ]],
        ),
        (
            "a public floor of 0",
            &[("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "0")],
            (14720, 0),
            &[&[
                "PRISM_PUBLIC_MINIMUM_PAYOUT_BITS=0 is ignored",
                "PRISM_PAYOUT_MIN_OUTPUT_BITS",
                "14720",
            ]],
        ),
        (
            "the derived floor beside a floor that is set",
            &[
                ("PRISM_PAYOUT_MIN_OUTPUT_BITS", "24576"),
                ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "14720"),
            ],
            (24576, 0),
            &[&[
                "PRISM_PUBLIC_MINIMUM_PAYOUT_BITS=14720 is ignored",
                "PRISM_PAYOUT_MIN_OUTPUT_BITS",
                "24576",
            ]],
        ),
        (
            "the 0 earlier releases passed, beside a rate",
            &[
                on,
                ("PRISM_POOL_FEE_BPS", "200"),
                ("PRISM_PUBLIC_POOL_FEE_BPS", "0"),
            ],
            (14720, 200),
            &[&[
                "PRISM_PUBLIC_POOL_FEE_BPS=0 is ignored",
                "PRISM_POOL_FEE_BPS while PRISM_POOL_FEE_ENABLED is on",
                "200",
            ]],
        ),
        (
            "a public fee with the pool fee off",
            &[("PRISM_PUBLIC_POOL_FEE_BPS", "150")],
            (14720, 0),
            &[&[
                "PRISM_PUBLIC_POOL_FEE_BPS=150 is ignored",
                "PRISM_POOL_FEE_ENABLED",
                "charges, 0 ",
            ]],
        ),
        (
            "both public values",
            &[
                on,
                ("PRISM_POOL_FEE_BPS", "150"),
                ("PRISM_PUBLIC_POOL_FEE_BPS", "25"),
                ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "1"),
            ],
            (14720, 150),
            &[
                &["PRISM_PUBLIC_MINIMUM_PAYOUT_BITS=1 is ignored", "14720"],
                &["PRISM_PUBLIC_POOL_FEE_BPS=25 is ignored", "150"],
            ],
        ),
        (
            "public values that agree",
            &[
                on,
                ("PRISM_POOL_FEE_BPS", "150"),
                ("PRISM_PUBLIC_POOL_FEE_BPS", "150"),
                ("PRISM_PAYOUT_MIN_OUTPUT_BITS", "24576"),
                ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "24576"),
            ],
            (24576, 150),
            &[],
        ),
        (
            "no public value",
            &[on, ("PRISM_POOL_FEE_BPS", "150")],
            (14720, 150),
            &[],
        ),
    ];
    let check_config = |settings: Settings<'_>, log_filter: Option<&str>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_qbit-prism-server"));
        command
            .arg("check-config")
            .env_clear()
            .envs(COORDINATOR_ROLE)
            .envs(pool_fee::ZERO_BPS_POOL_FEE)
            .envs(settings.iter().copied());
        if let Some(filter) = log_filter {
            command.env("RUST_LOG", filter);
        }
        command.output().unwrap()
    };
    std::thread::scope(|scope| {
        for (name, settings, (floor, fee_bps), expected) in cases {
            scope.spawn(move || {
                let published = Terms::Published {
                    floor: *floor,
                    fee_bps: *fee_bps,
                };
                // The standalone service as this release's Compose file
                // starts it, with the applied settings: it publishes them and
                // says once what it ignored. The coordinator's policy on the
                // same settings applies the same values.
                let mut given = COMPOSE_DEFAULTS.to_vec();
                given.extend(*settings);
                let log = payout_terms_case(TEST, name, &given, published);
                assert_public_setting_warnings(name, &log, expected);
                // The API the coordinator embeds, given the case's settings
                // and nothing else: it reads the coordinator's own
                // environment, so what is not set there is not applied.
                let log = role_start_up(TEST, name, "embedded", settings, published);
                assert_public_setting_warnings(name, &log, expected);
            });
        }
    });
    // The coordinator's list, with its 0-bps fee unless the case sets one:
    // the same warnings, whatever the log filter is, and exit 0.
    for (name, settings, _, expected) in cases {
        for log_filter in [None, Some("warn"), Some("error")] {
            let output = check_config(settings, log_filter);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{name} {log_filter:?}: {stderr}");
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("PRISM configuration valid"),
                "{name} {log_filter:?}"
            );
            assert_public_setting_warnings(name, &stderr, expected);
            // Through the log when it prints warnings, on standard error
            // itself when it would not, and never both.
            for warning in public_setting_warnings(&stderr) {
                let (logged, printed) =
                    (warning.contains("WARN"), warning.starts_with("WARNING: "));
                assert!(logged, "{name} {log_filter:?}: {warning}");
                assert_eq!(printed, log_filter != Some("warn"), "{name}: {warning}");
            }
        }
    }
    // A malformed public value is refused, as it was before this setting
    // stopped choosing anything.
    for (name, value) in [
        ("PRISM_PUBLIC_POOL_FEE_BPS", "10001"),
        ("PRISM_PUBLIC_POOL_FEE_BPS", "fee"),
        ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "-1"),
    ] {
        let refused = Terms::Refused(std::slice::from_ref(&name));
        payout_terms_case(TEST, name, &[(name, value)], refused);
        role_start_up(TEST, name, "embedded", &[(name, value)], refused);
        let output = check_config(&[(name, value)], None);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success(),
            "{name}={value}: check-config passed"
        );
        assert!(stderr.contains(name), "{name}={value}: {stderr}");
    }
}

/// The floor and fee settings as the `compose.yaml` of before this change
/// rendered them from `env_file`, for `prism-public-api` or, with
/// `coordinator`, for `prism-coordinator`. It passed the public service the
/// floor but neither the fee-rate settings nor the pool fee, and both
/// services `PRISM_PUBLIC_POOL_FEE_BPS` with a default of 0.
fn earlier_compose<'a>(env_file: Settings<'a>, coordinator: bool) -> Vec<(&'a str, &'a str)> {
    let rendered = |name: &'a str, default: &'a str| {
        let set = env_file.iter().find(|(set, _)| *set == name);
        (name, set.map_or(default, |(_, value)| *value))
    };
    let mut environment = vec![
        rendered("PRISM_PAYOUT_MIN_OUTPUT_BITS", ""),
        rendered("PRISM_PAYOUT_MIN_OUTPUT_SATS", ""),
        rendered("PRISM_PUBLIC_POOL_FEE_BPS", "0"),
        rendered("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", ""),
    ];
    if coordinator {
        environment.extend([
            rendered("PRISM_PAYOUT_P2MR_SPEND_INPUT_BYTES", "3680"),
            rendered("PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE", "1"),
            rendered("PRISM_PAYOUT_TARGET_FEERATE_SATS_PER_BYTE", "1"),
            rendered("PRISM_PAYOUT_SAFETY_MULTIPLIER", "4"),
            rendered("PRISM_POOL_FEE_ENABLED", "0"),
            rendered("PRISM_POOL_FEE_BPS", ""),
        ]);
    }
    environment
}

/// A standalone service that is not given the applied settings cannot know
/// what the pool applies. That is the service of a deployment that upgraded
/// the image and kept its Compose file. It publishes the public value as it
/// did before, so a public fee or floor an operator kept right by hand stays
/// right, and it says that it does. Given the pool fee's switch, at any
/// value, or any floor setting, it knows, and publishes the applied value.
#[test]
fn a_standalone_service_not_given_the_applied_settings_publishes_the_public_values() {
    const TEST: &str =
        "a_standalone_service_not_given_the_applied_settings_publishes_the_public_values";
    if let Ok(case) = std::env::var(CASE) {
        return observe_payout_terms(&case);
    }
    let on = ("PRISM_POOL_FEE_ENABLED", "1");
    const FEE_AS_GIVEN: Warning<'static> = &[
        "the pool fee the pool charges is not known to this process",
        "PRISM_POOL_FEE_ENABLED is not set here",
        "PRISM_POOL_FEE_BPS to this service",
    ];
    // The `.env`, what the public service publishes on the earlier Compose
    // file with its warnings, and what the coordinator on that file applies.
    type Earlier<'a> = (
        &'a str,
        Settings<'a>,
        (u64, u16),
        &'a [Warning<'a>],
        (u64, u16),
    );
    let cases: &[Earlier<'_>] = &[
        (
            "a public fee kept right by hand",
            &[
                on,
                ("PRISM_POOL_FEE_BPS", "200"),
                ("PRISM_PUBLIC_POOL_FEE_BPS", "200"),
            ],
            (14720, 200),
            &[&[
                "PRISM_PUBLIC_POOL_FEE_BPS=200 is published as given",
                FEE_AS_GIVEN[0],
                FEE_AS_GIVEN[1],
                FEE_AS_GIVEN[2],
            ]],
            (14720, 200),
        ),
        (
            // What it published before this change too: 0, and now it says
            // that it does not know.
            "a pool fee and the earlier default of 0",
            &[on, ("PRISM_POOL_FEE_BPS", "200")],
            (14720, 0),
            &[&["PRISM_PUBLIC_POOL_FEE_BPS=0 is published as given"]],
            (14720, 200),
        ),
        (
            "a public floor kept right by hand beside a fee rate",
            &[
                ("PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE", "2"),
                ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "29440"),
            ],
            (29440, 0),
            &[
                &[
                    "PRISM_PUBLIC_MINIMUM_PAYOUT_BITS=29440 is published as given",
                    "the payout floor the pool applies is not known to this process",
                    "PRISM_PAYOUT_MIN_OUTPUT_BITS",
                    "fee-rate settings to this service",
                ],
                &["PRISM_PUBLIC_POOL_FEE_BPS=0 is published as given"],
            ],
            (29440, 0),
        ),
        (
            // Without a public floor it publishes the built-in default where
            // it published 0, which is the pool's floor only on the default
            // fee rate.
            "a fee rate and no public floor",
            &[("PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE", "2")],
            (14720, 0),
            &[&["PRISM_PUBLIC_POOL_FEE_BPS=0 is published as given"]],
            (29440, 0),
        ),
        (
            // The earlier file passes the floor, so the applied one is known.
            "a floor that is set beside another public floor",
            &[
                ("PRISM_PAYOUT_MIN_OUTPUT_BITS", "24576"),
                ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "777"),
            ],
            (24576, 0),
            &[
                &["PRISM_PUBLIC_MINIMUM_PAYOUT_BITS=777 is ignored", "24576"],
                &["PRISM_PUBLIC_POOL_FEE_BPS=0 is published as given"],
            ],
            (24576, 0),
        ),
        (
            // No pool pays from a floor of 0.
            "a public floor of 0",
            &[("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "0")],
            (14720, 0),
            &[
                &["PRISM_PUBLIC_MINIMUM_PAYOUT_BITS=0 is ignored", "14720"],
                &["PRISM_PUBLIC_POOL_FEE_BPS=0 is published as given"],
            ],
            (14720, 0),
        ),
        (
            "an empty .env",
            &[],
            (14720, 0),
            &[&["PRISM_PUBLIC_POOL_FEE_BPS=0 is published as given"]],
            (14720, 0),
        ),
    ];
    std::thread::scope(|scope| {
        for (name, env_file, published, expected, applied) in cases {
            scope.spawn(move || {
                let terms = |(floor, fee_bps): (u64, u16)| Terms::Published { floor, fee_bps };
                let public = earlier_compose(env_file, false);
                let log = role_start_up(TEST, name, "public", &public, terms(*published));
                assert_public_setting_warnings(name, &log, expected);
                let coordinator = earlier_compose(env_file, true);
                role_start_up(TEST, name, "coordinator", &coordinator, terms(*applied));
            });
        }
        // The same public values in a service that is told: the pool fee's
        // switch at any value, here the 0 this release's Compose file passes
        // by default, or any floor setting, and the applied value is known.
        scope.spawn(|| {
            let name = "the switch given as 0";
            let environment = [
                ("PRISM_POOL_FEE_ENABLED", "0"),
                ("PRISM_PUBLIC_POOL_FEE_BPS", "200"),
            ];
            let nothing = Terms::Published {
                floor: 14720,
                fee_bps: 0,
            };
            let log = payout_terms_case(TEST, name, &environment, nothing);
            let ignored: Warning<'_> = &["PRISM_PUBLIC_POOL_FEE_BPS=200 is ignored"];
            assert_public_setting_warnings(name, &log, &[ignored]);
        });
        scope.spawn(|| {
            let name = "a fee-rate setting given at its default";
            let environment = [
                ("PRISM_PAYOUT_SAFETY_MULTIPLIER", "4"),
                ("PRISM_PUBLIC_MINIMUM_PAYOUT_BITS", "29440"),
            ];
            let derived = Terms::Published {
                floor: 14720,
                fee_bps: 0,
            };
            let log = payout_terms_case(TEST, name, &environment, derived);
            let ignored: Warning<'_> = &["PRISM_PUBLIC_MINIMUM_PAYOUT_BITS=29440 is ignored"];
            assert_public_setting_warnings(name, &log, &[ignored]);
        });
    });
}

fn state(token: Option<&str>) -> ApiState {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://invalid@127.0.0.1:1/invalid")
        .unwrap();
    ApiState::new(
        pool,
        ApiConfig {
            operator_bearer_token: token.map(Into::into),
            ..ApiConfig::default()
        },
        std::sync::Arc::new(qbit_prism_server::metrics::Metrics::default()),
    )
}

async fn request(
    app: &Router,
    method: &str,
    path: &str,
    authorization: Option<&str>,
) -> (StatusCode, axum::http::HeaderMap, String) {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(value) = authorization {
        builder = builder.header("authorization", value);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (status, headers, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn operator_bearer_token_guards_every_operator_route_but_not_public_service() {
    const TOKEN: &str = "operator-route-token-0123456789";
    let operator = router(state(Some(TOKEN)));
    let paths = ["/healthz", "/metrics", "/public/v1/mining-configuration"];
    for path in paths {
        for (method, authorization) in [
            ("GET", None),
            ("HEAD", None),
            ("OPTIONS", None),
            ("GET", Some("Bearer operator-route-token-012345678")),
            ("GET", Some("Basic b3BlcmF0b3I=")),
            ("GET", Some(TOKEN)),
        ] {
            let (status, headers, body) = request(&operator, method, path, authorization).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {path}");
            assert_eq!(
                headers["www-authenticate"],
                "Bearer realm=\"prism-operator\""
            );
            assert_eq!(headers["cache-control"], "no-store");
            assert!(!body.contains(TOKEN) && !body.contains("012345678"));
        }
        let (status, _, _) =
            request(&operator, "GET", path, Some(&format!("bearer {TOKEN}"))).await;
        assert_ne!(status, StatusCode::UNAUTHORIZED, "{path}");
    }
    let (status, _, body) = request(
        &operator,
        "GET",
        "/public/v1/mining-configuration",
        Some(&format!("Bearer {TOKEN}")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // The same state behind the independent public service needs no credential.
    let (public, _) =
        public_service::router(state(Some(TOKEN)), public_service::ServiceConfig::default());
    for path in paths {
        let (status, headers, _) = request(&public, "GET", path, None).await;
        assert_ne!(status, StatusCode::UNAUTHORIZED, "{path}");
        assert!(!headers.contains_key("www-authenticate"));
    }
    let (status, _, _) = request(&public, "GET", "/public/v1/mining-configuration", None).await;
    assert_eq!(status, StatusCode::OK);

    // Without a configured token the operator listener stays open.
    let open = router(state(None));
    for path in paths {
        let (status, _, _) = request(&open, "GET", path, None).await;
        assert_ne!(status, StatusCode::UNAUTHORIZED, "{path}");
    }
}
