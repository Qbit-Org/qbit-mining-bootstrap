//! Validate operator configuration in isolated subprocesses without mutating
//! the test runner's environment or contacting PostgreSQL/qbit.
use qbit_pool_builder::ManifestSigningKey;
use std::{
    process::Output,
    time::{Duration, Instant},
};
use tokio::{process::Command, time::timeout};
#[path = "support/pool_fee.rs"]
mod pool_fee;

async fn check(production: bool, settings: &[(&str, &str)]) -> Output {
    configured_command("check-config", production, settings).await
}

async fn configured_command(
    subcommand: &str,
    production: bool,
    settings: &[(&str, &str)],
) -> Output {
    let secrets = tempfile::tempdir().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_qbit-prism-server"));
    command.arg(subcommand).kill_on_drop(true);
    // The PostgreSQL client's PGSSL* defaults decide whether a database URL
    // is valid, so a test sees only those it sets.
    for (name, _) in std::env::vars().filter(|(name, _)| {
        name.starts_with("PRISM_")
            || name.starts_with("QBIT_")
            || name.starts_with("PGSSL")
            || name == "RUST_LOG"
    }) {
        command.env_remove(name);
    }
    command
        .env("PRISM_RUNTIME_WORKERS", "2")
        .env(
            "PRISM_DATABASE_URL",
            "postgresql://operator:test-only-password@127.0.0.1:1/offline",
        )
        .env("QBIT_RPC_URL", "http://127.0.0.1:1/")
        .env("QBIT_CHAIN", "regtest")
        .env("PRISM_ALLOW_TEST_SIGNING_SEEDS", "1");
    if production {
        let seed = "94".repeat(32);
        let manifest_file = secrets.path().join("manifest");
        let ledger_file = secrets.path().join("ledger");
        std::fs::write(&manifest_file, "93".repeat(32)).unwrap();
        std::fs::write(&ledger_file, &seed).unwrap();
        let public_key = ManifestSigningKey::from_seed_hex(&seed)
            .unwrap()
            .public_key_hex();
        command
            .env("QBIT_PRODUCTION", "1")
            .env("QBIT_CHAIN", "mainnet")
            .env("QBIT_EXPECTED_GENESIS_HASH", "ab".repeat(32))
            .env("PRISM_STRATUM_STALE_GRACE_SECONDS", "0")
            .env("PRISM_ALLOW_TEST_SIGNING_SEEDS", "0")
            .env("PRISM_MANIFEST_SIGNING_SEED_HEX_FILE", manifest_file)
            .env(
                "PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX_FILE",
                ledger_file,
            )
            .env("PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX", public_key)
            .env("QBIT_RPC_USER", "operator")
            .env("QBIT_RPC_PASSWORD", "test-only-password")
            .env("PRISM_STRATUM_SHARE_DIFF", "16")
            .env("PRISM_STRATUM_VARDIFF_MIN_DIFF", "1")
            .env("PRISM_STRATUM_VARDIFF_START_DIFF", "16")
            .env("PRISM_STRATUM_VARDIFF_MAX_DIFF", "1024");
    }
    for (name, value) in pool_fee::default_pool_fee(settings.iter().map(|(name, _)| *name)) {
        command.env(name, value);
    }
    for (name, value) in settings {
        command.env(name, value);
    }
    timeout(Duration::from_secs(3), command.output())
        .await
        .expect("configuration validation attempted network access or stalled")
        .unwrap()
}

/// A command line with several arguments, isolated like `configured_command`
/// and with the database unreachable.
async fn configured_command_args(args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_qbit-prism-server"));
    command.args(args).kill_on_drop(true);
    for (name, _) in std::env::vars().filter(|(name, _)| {
        name.starts_with("PRISM_") || name.starts_with("QBIT_") || name == "RUST_LOG"
    }) {
        command.env_remove(name);
    }
    command.env("PRISM_RUNTIME_WORKERS", "2").env(
        "PRISM_DATABASE_URL",
        "postgresql://operator:test-only-password@127.0.0.1:1/offline",
    );
    timeout(Duration::from_secs(3), command.output())
        .await
        .expect("the command attempted network access or stalled")
        .unwrap()
}

async fn rejects(production: bool, settings: &[(&str, &str)], message: &str) {
    let output = check(production, settings).await;
    assert!(
        !output.status.success(),
        "invalid configuration accepted: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains(message), "expected {message:?}, got {error}");
    assert!(
        !error.contains("test-only-password"),
        "configuration error exposed credentials"
    );
}

#[tokio::test]
async fn valid_regtest_and_production_configuration_are_checked_without_services() {
    let started = Instant::now();
    for production in [false, true] {
        let settings = if production {
            vec![
                ("QBIT_CHAIN", "mainnet"),
                ("PRISM_STRATUM_STALE_GRACE_SECONDS", "0"),
            ]
        } else {
            Vec::new()
        };
        let output = check(production, &settings).await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("configuration valid"));
    }
    assert!(started.elapsed() < Duration::from_secs(3));
}

/// #664: check-config never reads the database, so it says where the
/// cluster-wide hold that overrides the switch is reported instead.
const CLUSTER_HOLD: &str = "a cluster-wide block submission hold in the database overrides \
    PRISM_BLOCK_SUBMIT_ENABLED; `qbit-prism-server submission-hold show` and self-check report it";

/// #291: `check-config` states the block submission mode, and leads with the
/// kill switch when it is on, in production too: a rehearsal runs on mainnet.
#[tokio::test]
async fn check_config_reports_the_block_submission_kill_switch_first() {
    let output = check(false, &[]).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report = String::from_utf8_lossy(&output.stdout);
    for line in [
        "PRISM_BLOCK_SUBMIT_ENABLED is on: found blocks are offered to the node's submitblock",
        "found-block offers do not wait for a failover standby",
        CLUSTER_HOLD,
    ] {
        assert!(report.contains(line), "{line:?} missing from {report}");
    }
    assert!(!report.contains("WARNING"), "{report}");
    // Every spelling `flag` accepts turns it off, and the report names the
    // setting rather than a value.
    for (production, off) in [(false, "0"), (true, "off")] {
        let output = check(
            production,
            &[
                ("PRISM_BLOCK_SUBMIT_ENABLED", off),
                ("PRISM_CTV_BROADCASTER_ENABLED", "1"),
            ],
        )
        .await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report = String::from_utf8_lossy(&output.stdout);
        let lines: Vec<_> = report.lines().take(3).collect();
        assert_eq!(
            lines,
            [
                "WARNING: block submission is disabled by PRISM_BLOCK_SUBMIT_ENABLED: found \
                 blocks stay pending in the candidate outbox and are never sent to the node's \
                 submitblock, and no CTV fanout is broadcast",
                "WARNING: PRISM_CTV_BROADCASTER_ENABLED is held by PRISM_BLOCK_SUBMIT_ENABLED: \
                 the CTV fanout broadcaster does not start",
                "PRISM configuration valid; 2 runtime workers",
            ],
            "production={production}: {report}"
        );
        // A held frontend makes no offer, so it reports none.
        assert!(!report.contains("found blocks are offered"), "{report}");
        assert!(report.contains(CLUSTER_HOLD), "{report}");
        assert!(!report.contains("found-block offers"), "{report}");
    }
    rejects(
        false,
        &[("PRISM_BLOCK_SUBMIT_ENABLED", "maybe")],
        "PRISM_BLOCK_SUBMIT_ENABLED must be a boolean",
    )
    .await;
}

/// #291: the one-shot broadcaster refuses under the kill switch before it
/// reaches the node or the database. Both are unreachable here, so any later
/// refusal would name a connection instead.
#[tokio::test]
async fn broadcast_ctv_refuses_before_reaching_services_when_block_submission_is_disabled() {
    let output = configured_command(
        "broadcast-ctv",
        false,
        &[("PRISM_BLOCK_SUBMIT_ENABLED", "0")],
    )
    .await;
    assert!(
        !output.status.success(),
        "broadcast-ctv ran under the kill switch: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("block submission is disabled by PRISM_BLOCK_SUBMIT_ENABLED")
            && error.contains("broadcast-ctv refuses to run"),
        "{error}"
    );
}

#[tokio::test]
async fn large_resource_budgets_fail_instead_of_truncating_or_panicking() {
    for (name, value) in [
        ("PRISM_DATABASE_MAX_CONNECTIONS", "4294967312"), // previously truncated to 16
        ("PRISM_DATABASE_MAX_CONNECTIONS", "1025"),
        ("PRISM_DATABASE_MAX_CONNECTIONS", "3"),
        ("PRISM_JOB_BUILD_EXECUTOR_WORKERS", "18446744073709551615"),
        ("PRISM_JOB_BUILD_EXECUTOR_WORKERS", "11"), // runtime permits 2 + 8 blocking threads
        ("PRISM_REFRESH_BUILD_THREADS", "65"),
        ("PRISM_REFRESH_BUILD_THREADS", "18446744073709551616"),
        ("PRISM_RUNTIME_WORKERS", "1025"),
        ("PRISM_SHARE_COMMIT_TIMEOUT_SECONDS", "1e100"),
        ("PRISM_STRATUM_EXTRANONCE2_SIZE", "4294967304"),
        (
            "PRISM_MAX_COINBASE_SETTLEMENT_OUTPUTS",
            "18446744073709551615",
        ),
        ("PRISM_MAX_CTV_FANOUT_RECIPIENTS_PER_TRANSACTION", "1161"),
        ("PRISM_HASHRATE_ROLLUP_BATCH_SHARES", "0"),
        ("PRISM_HASHRATE_ROLLUP_BATCH_SHARES", "100001"),
        ("PRISM_HASHRATE_ROLLUP_INTERVAL_SECONDS", "1e-300"),
    ] {
        rejects(false, &[(name, value)], name).await;
    }
    for name in [
        "PRISM_SUBMIT_TIP_MAX_AGE_SECONDS",
        "PRISM_TEMPLATE_REFRESH_FAILURE_EXIT_SECONDS",
    ] {
        for value in ["-1", "86401", "NaN", "inf", "1e309"] {
            rejects(false, &[(name, value)], name).await;
        }
    }
    for name in [
        "PRISM_SUBMIT_TIP_MAX_AGE_SECONDS",
        "PRISM_TEMPLATE_REFRESH_FAILURE_EXIT_SECONDS",
    ] {
        let output = check(false, &[(name, "0")]).await;
        assert!(
            output.status.success(),
            "zero {name} rejected: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    rejects(
        true,
        &[("PRISM_TEMPLATE_REFRESH_FAILURE_EXIT_SECONDS", "0")],
        "production mode requires a positive PRISM_TEMPLATE_REFRESH_FAILURE_EXIT_SECONDS",
    )
    .await;
}

#[tokio::test]
async fn reconnect_and_initial_convergence_settings_are_bounded_and_optional() {
    for (name, value, message) in [
        (
            "PRISM_STRATUM_VARDIFF_RESUME_TTL_SECONDS",
            "86401",
            "resume retention",
        ),
        (
            "PRISM_STRATUM_VARDIFF_RESUME_MAX_ENTRIES",
            "1000001",
            "resume retention",
        ),
        (
            "PRISM_STRATUM_VARDIFF_RESUME_MAX_START_FACTOR",
            "NaN",
            "PRISM_STRATUM_VARDIFF_RESUME_MAX_START_FACTOR",
        ),
        (
            "PRISM_STRATUM_VARDIFF_INITIAL_MAX_STEP_UP",
            "3",
            "initial vardiff convergence",
        ),
        (
            "PRISM_STRATUM_VARDIFF_INITIAL_MIN_STEP_UP",
            "0.5",
            "initial vardiff convergence",
        ),
        (
            "PRISM_STRATUM_VARDIFF_INITIAL_MIN_SHARES",
            "0",
            "initial vardiff convergence",
        ),
        (
            "PRISM_STRATUM_VARDIFF_INITIAL_MIN_SECONDS",
            "inf",
            "finite and positive",
        ),
    ] {
        rejects(false, &[(name, value)], message).await;
    }
    let output = check(
        false,
        &[
            ("PRISM_STRATUM_VARDIFF_RESUME_TTL_SECONDS", "0"),
            ("PRISM_STRATUM_VARDIFF_RESUME_MAX_ENTRIES", "0"),
            ("PRISM_STRATUM_VARDIFF_INITIAL_CONVERGENCE", "0"),
            ("PRISM_STRATUM_VARDIFF_INITIAL_MAX_STEP_UP", "ignored"),
            ("PRISM_STRATUM_VARDIFF_INITIAL_MIN_SHARES", "ignored"),
            ("PRISM_STRATUM_VARDIFF_INITIAL_MIN_SECONDS", "ignored"),
            ("PRISM_STRATUM_VARDIFF_INITIAL_MIN_STEP_UP", "ignored"),
        ],
    )
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn production_rejects_test_seeds_and_reused_or_mismatched_trust_keys() {
    let seeds = tempfile::tempdir().unwrap();
    let test_seed = seeds.path().join("test-seed");
    let reused_seed = seeds.path().join("reused-seed");
    std::fs::write(&test_seed, "11".repeat(32)).unwrap();
    std::fs::write(&reused_seed, "93".repeat(32)).unwrap();
    rejects(
        true,
        &[("PRISM_ALLOW_TEST_SIGNING_SEEDS", "1")],
        "production rejects PRISM_ALLOW_TEST_SIGNING_SEEDS",
    )
    .await;
    rejects(
        true,
        &[(
            "PRISM_MANIFEST_SIGNING_SEED_HEX_FILE",
            test_seed.to_str().unwrap(),
        )],
        "test signing seeds require",
    )
    .await;
    rejects(
        true,
        &[("PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX", &"00".repeat(32))],
        "trusted ledger public key does not match",
    )
    .await;
    rejects(
        true,
        &[(
            "PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX_FILE",
            reused_seed.to_str().unwrap(),
        )],
        "manifest and ledger signing keys must differ",
    )
    .await;
}

#[tokio::test]
async fn mainnet_aliases_allow_bounded_stale_grace_and_enforce_production_rules() {
    let output = check(
        true,
        &[
            ("QBIT_CHAIN", "mainnet"),
            ("PRISM_STRATUM_STALE_GRACE_SECONDS", "3"),
        ],
    )
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    rejects(
        false,
        &[
            ("QBIT_CHAIN", " MAINNET "),
            ("PRISM_STRATUM_STALE_GRACE_SECONDS", "0"),
        ],
        "production rejects PRISM_ALLOW_TEST_SIGNING_SEEDS",
    )
    .await;
    rejects(
        false,
        &[("QBIT_CHAIN", "made-up-chain")],
        "QBIT_CHAIN must name",
    )
    .await;
    for chain in ["test", "testnet3", "testnet4", "signet"] {
        let output = check(false, &[("QBIT_CHAIN", chain)]).await;
        assert!(
            output.status.success(),
            "known chain {chain} rejected: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[tokio::test]
async fn mainnet_requires_a_valid_genesis_pin_before_startup() {
    for chain in ["main", "mainnet"] {
        for pin in ["", "abc", &"g".repeat(64), &"a".repeat(63), &"a".repeat(65)] {
            rejects(
                true,
                &[("QBIT_CHAIN", chain), ("QBIT_EXPECTED_GENESIS_HASH", pin)],
                "QBIT_EXPECTED_GENESIS_HASH",
            )
            .await;
        }
        let output = check(
            true,
            &[
                ("QBIT_CHAIN", chain),
                ("QBIT_EXPECTED_GENESIS_HASH", &"AB".repeat(32)),
            ],
        )
        .await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    rejects(
        false,
        &[("QBIT_EXPECTED_GENESIS_HASH", "invalid")],
        "QBIT_EXPECTED_GENESIS_HASH",
    )
    .await;
}

#[tokio::test]
async fn production_flags_reject_regtest_and_readiness_budgets_are_validated() {
    for flag in ["QBIT_PRODUCTION", "QBIT_TOOLS_PRODUCTION"] {
        rejects(
            false,
            &[(flag, "1")],
            "production mode rejects regtest QBIT_CHAIN",
        )
        .await;
    }
    for (name, value) in [
        ("PRISM_MIN_PEERS", "0"),
        ("PRISM_MIN_PEERS", "-1"),
        ("PRISM_MIN_PEERS", "18446744073709551616"),
        ("PRISM_TEMPLATE_MAX_AGE_SECONDS", "-1"),
        ("PRISM_TEMPLATE_MAX_AGE_SECONDS", "0.5"),
        ("PRISM_TEMPLATE_MAX_AGE_SECONDS", "86401"),
    ] {
        rejects(false, &[(name, value)], name).await;
    }
    let output = check(
        false,
        &[
            ("PRISM_MIN_PEERS", "2"),
            ("PRISM_TEMPLATE_MAX_AGE_SECONDS", "0"),
        ],
    )
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn retired_writer_sessions_and_invalid_backend_urls_fail_before_startup() {
    rejects(
        false,
        &[("PRISM_LEDGER_WRITER_SESSION_TOKEN", "old-python-session")],
        "fixed ledger writer sessions are retired",
    )
    .await;
    rejects(
        false,
        &[("PRISM_ALLOW_FIXED_LEDGER_SESSION_TOKEN", "1")],
        "fixed ledger writer sessions are retired",
    )
    .await;
    rejects(
        false,
        &[("PRISM_ALLOW_MEMORY_LEDGER", "1")],
        "PRISM_ALLOW_MEMORY_LEDGER is retired",
    )
    .await;
    rejects(
        false,
        &[("PRISM_DATABASE_URL", "sqlite://local")],
        "PRISM_DATABASE_URL must use postgres",
    )
    .await;
    rejects(
        false,
        &[("QBIT_RPC_URL", "ftp://127.0.0.1/")],
        "qbit RPC URL must use http or https",
    )
    .await;
    rejects(
        false,
        &[(
            "PRISM_DATABASE_URL",
            "postgresql://operator:test-only-password@127.0.0.1:1/offline?sslmode=sometimes",
        )],
        "PRISM_DATABASE_URL is not a connection URL the PostgreSQL client accepts",
    )
    .await;
}

/// The connect's refusal of verify-ca without a root certificate (#818).
const VERIFY_CA_WITHOUT_SSLROOTCERT: &str =
    "sslmode=verify-ca requires sslrootcert: verify-ca does not check the server's host name";

/// #825: verify-ca trusts only sslrootcert's certificates, so since #818
/// every connect without one fails. Startup refuses such a URL first, by
/// name, for this node's database and both peer paths, resolving the mode
/// and the certificate as the connect does: the URL's sslmode and
/// sslrootcert over PGSSLMODE and PGSSLROOTCERT. The other modes are
/// unchanged, and check-config never reads the certificate file.
#[tokio::test]
async fn verify_ca_without_a_root_certificate_fails_before_startup() {
    const OWN: &str = "postgresql://operator:test-only-password@127.0.0.1:1/offline";
    const PEER: &str = "postgresql://sync:test-only-password@127.0.0.2:1/offline";
    const CA: &str = "/run/secrets/prism-db-ca.pem";
    let dual = [
        ("PRISM_DUAL_WRITER", "1"),
        ("PRISM_NODE_INDEX", "0"),
        ("PRISM_CARRY_OWNER", "1"),
    ];
    let with_ca = format!("?sslmode=verify-ca&sslrootcert={CA}");
    // A URL's query, the PGSSL* settings beside it, and whether startup refuses it.
    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], bool);
    let cases: [Case; 10] = [
        ("?sslmode=verify-ca", &[], true),
        ("?sslmode=verify-ca&sslrootcert=", &[], true),
        ("?sslmode=verify-ca", &[("PGSSLROOTCERT", "")], true),
        ("", &[("PGSSLMODE", "verify-ca")], true),
        (&with_ca, &[], false),
        ("?sslmode=verify-ca", &[("PGSSLROOTCERT", CA)], false),
        (
            "",
            &[("PGSSLMODE", "verify-ca"), ("PGSSLROOTCERT", CA)],
            false,
        ),
        ("?sslmode=verify-full", &[], false),
        ("?sslmode=require", &[], false),
        ("?sslmode=require", &[("PGSSLMODE", "verify-ca")], false),
    ];
    for name in [
        "PRISM_DATABASE_URL",
        "PRISM_PEER_DATABASE_URL",
        "PRISM_PEER_DATABASE_URL_FALLBACK",
    ] {
        let base = if name == "PRISM_DATABASE_URL" {
            OWN
        } else {
            PEER
        };
        for (query, environment, refused) in &cases {
            let url = format!("{base}{query}");
            // The other URLs name their TLS mode, so only `name`'s takes the
            // PGSSL* defaults.
            let own = format!("{OWN}?sslmode=disable");
            let first = format!("{PEER}?sslmode=disable");
            let mut settings = environment.to_vec();
            if name != "PRISM_DATABASE_URL" {
                settings.extend(dual);
                settings.push(("PRISM_DATABASE_URL", &own));
            }
            if name == "PRISM_PEER_DATABASE_URL_FALLBACK" {
                settings.push(("PRISM_PEER_DATABASE_URL", &first));
            }
            settings.push((name, &url));
            let output = check(false, &settings).await;
            let stderr = String::from_utf8_lossy(&output.stderr);
            let case = format!("{name}{query} with {environment:?}");
            assert!(
                !stderr.contains("test-only-password"),
                "{case}: a credential leaked"
            );
            if *refused {
                assert!(!output.status.success(), "{case} was accepted");
                let expected = format!("{name}: {VERIFY_CA_WITHOUT_SSLROOTCERT}");
                assert!(stderr.contains(&expected), "{case}: {stderr}");
            } else {
                assert!(output.status.success(), "{case} was refused: {stderr}");
            }
        }
    }
}

/// #825: the refusal is the connect's own. In one environment, startup's
/// check refuses verify-ca without a root certificate, and a connect with
/// the same URL fails with the same message once the server agrees to TLS,
/// before the client sends any TLS byte.
#[tokio::test]
async fn startup_refuses_verify_ca_with_the_message_the_connect_gives() {
    if std::env::var_os("VERIFY_CA_CONNECT_CHILD").is_some() {
        use sqlx::Connection;
        let refusal = qbit_prism_server::config::DatabaseConfig::url_from_env()
            .unwrap_err()
            .to_string();
        let url = std::env::var("PRISM_DATABASE_URL").unwrap();
        let error = sqlx::PgConnection::connect(&url).await.unwrap_err();
        let sqlx::Error::Configuration(message) = &error else {
            panic!("the connect failed with something other than a configuration error: {error}");
        };
        assert_eq!(refusal, format!("PRISM_DATABASE_URL: {message}"));
        return;
    }
    // A server that agrees to TLS, then records what the client sends.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0; 8];
        socket.read_exact(&mut request).await.unwrap();
        assert_eq!(request, [0, 0, 0, 8, 4, 210, 22, 47], "not an SSLRequest");
        socket.write_all(b"S").await.unwrap();
        let mut rest = Vec::new();
        socket.read_to_end(&mut rest).await.unwrap();
        rest.len()
    });
    let output = timeout(
        Duration::from_secs(10),
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "startup_refuses_verify_ca_with_the_message_the_connect_gives",
                "--nocapture",
            ])
            .env_clear()
            .env("VERIFY_CA_CONNECT_CHILD", "1")
            .env("HOME", "/nonexistent-prism-config-test")
            .env("PGPASSFILE", "/nonexistent-prism-config-test")
            .env(
                "PRISM_DATABASE_URL",
                format!("postgresql://operator@127.0.0.1:{port}/offline?sslmode=verify-ca"),
            )
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("the connect stalled")
    .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let sent = timeout(Duration::from_secs(5), server)
        .await
        .expect("the client kept the connection open")
        .unwrap();
    assert_eq!(sent, 0, "the client started the TLS handshake");
}

#[tokio::test]
async fn ipv6_rpc_host_configuration_is_valid_without_an_explicit_url() {
    let output = check(
        false,
        &[
            ("QBIT_RPC_URL", ""),
            ("QBIT_RPC_HOST", "::1"),
            ("QBIT_RPC_PORT", "1"),
        ],
    )
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn healthcheck_reaches_ipv6_loopback_and_wildcard_binds() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    for bind in ["::1", "::"] {
        let listener = TcpListener::bind(("::1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
                assert!(request.len() < 4096);
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("GET /healthz HTTP/1.1\r\n"));
            assert!(request
                .to_ascii_lowercase()
                .contains(&format!("host: [::1]:{port}\r\n")));
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}").await.unwrap();
        });
        let mut command = Command::new(env!("CARGO_BIN_EXE_qbit-prism-server"));
        command
            .arg("healthcheck")
            .kill_on_drop(true)
            .env("PRISM_RUNTIME_WORKERS", "2")
            .env("PRISM_AUDIT_BIND", bind)
            .env("PRISM_AUDIT_PORT", port.to_string());
        for name in [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
        ] {
            command.env_remove(name);
        }
        let output = timeout(Duration::from_secs(5), command.output())
            .await
            .unwrap()
            .unwrap();
        if !output.status.success() {
            server.abort();
        }
        assert!(
            output.status.success(),
            "bind {bind}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn ctv_fee_premiums_are_validated_before_automatic_or_explicit_fee_work() {
    for market_rate in ["", "1000"] {
        for premium in ["0", "-1", "invalid", "18446744073709551616"] {
            rejects(
                false,
                &[
                    ("PRISM_CTV_SETTLEMENT_ENABLED", "1"),
                    (
                        "PRISM_CTV_FANOUT_FEE_MARKET_RATE_BITS_PER_1000_WEIGHT",
                        market_rate,
                    ),
                    ("PRISM_CTV_FANOUT_FEE_PREMIUM_BPS", premium),
                ],
                "PRISM_CTV_FANOUT_FEE_PREMIUM_BPS",
            )
            .await;
        }
        let output = check(
            false,
            &[
                ("PRISM_CTV_SETTLEMENT_ENABLED", "1"),
                (
                    "PRISM_CTV_FANOUT_FEE_MARKET_RATE_BITS_PER_1000_WEIGHT",
                    market_rate,
                ),
                ("PRISM_CTV_FANOUT_FEE_PREMIUM_BPS", "15000"),
                // #525: CTV settlement requires a pool fee, 0 bps included.
                ("PRISM_POOL_FEE_ENABLED", "1"),
                ("PRISM_POOL_FEE_BPS", "0"),
                ("PRISM_POOL_FEE_RECIPIENT_ID", "pool-fee"),
                ("PRISM_POOL_FEE_P2MR_PROGRAM_HEX", &"fe".repeat(32)),
            ],
        )
        .await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[tokio::test]
async fn run_rejects_invalid_highdiff_settings_before_connecting() {
    for settings in [
        vec![("PRISM_STRATUM_HIGHDIFF_PORT", "0")],
        vec![
            ("PRISM_STRATUM_HIGHDIFF_PORT", "4334"),
            ("PRISM_STRATUM_HIGHDIFF_SHARE_DIFF", "invalid"),
        ],
    ] {
        // The fixture's database and RPC endpoints are intentionally unreachable.
        // Reject these settings before either external dependency is contacted.
        let output = configured_command("run", false, &settings).await;
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("invalid PRISM_STRATUM_HIGHDIFF"), "{error}");
        assert!(!error.contains("test-only-password"));
    }
}

/// The Stratum listen backlog takes the `listen(2)` range, 1 through
/// `i32::MAX`; the kernel, not this check, caps it at somaxconn.
#[tokio::test]
async fn stratum_listen_backlog_is_checked_against_the_listen_range() {
    const RANGE: &str = "PRISM_STRATUM_LISTEN_BACKLOG must be between 1 and 2147483647";
    const PARSE: &str = "invalid PRISM_STRATUM_LISTEN_BACKLOG";
    for (value, message) in [
        ("0", RANGE),
        ("2147483648", RANGE),
        ("-1", PARSE),
        ("4k", PARSE),
    ] {
        rejects(false, &[("PRISM_STRATUM_LISTEN_BACKLOG", value)], message).await;
    }
    for value in ["", "1", "4096", "65536", "2147483647"] {
        let output = check(false, &[("PRISM_STRATUM_LISTEN_BACKLOG", value)]).await;
        assert!(
            output.status.success(),
            "{value:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[tokio::test]
async fn unread_environment_reports_every_name_without_values() {
    let names: Vec<_> = include_str!("../src/config/retired-settings.txt")
        .lines()
        .filter(|line| line.starts_with("PRISM_"))
        .collect();
    let mut settings: Vec<_> = names
        .iter()
        .map(|name| (*name, "private-unread-value"))
        .collect();
    settings.push(("PRISM_MISSPELLED_SETTING", "another-private-value"));
    settings.push(("PRISM_MISSPELLED_EMPTY_SETTING", ""));
    for production in [false, true] {
        let output = check(production, &settings).await;
        assert_eq!(output.status.success(), !production);
        let error = String::from_utf8_lossy(&output.stderr);
        for (name, _) in &settings {
            assert!(error.contains(name), "missing {name}: {error}");
        }
        assert!(!error.contains("private-unread-value"));
        assert!(!error.contains("another-private-value"));
    }
}

#[tokio::test]
async fn malformed_public_timeout_fails_check_config() {
    for production in [false, true] {
        rejects(
            production,
            &[(
                "PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS",
                "not-a-number",
            )],
            "PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS",
        )
        .await;
    }
}

#[tokio::test]
async fn mounted_signing_secrets_fail_closed_without_exposing_contents() {
    let dir = tempfile::tempdir().unwrap();
    let seed_file = dir.path().join("seed");
    for content in ["", "private-invalid-seed", "93".repeat(32).as_str()] {
        std::fs::write(&seed_file, content).unwrap();
        let output = check(
            true,
            &[(
                "PRISM_MANIFEST_SIGNING_SEED_HEX_FILE",
                seed_file.to_str().unwrap(),
            )],
        )
        .await;
        assert_eq!(
            output.status.success(),
            content.len() == 64,
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!String::from_utf8_lossy(&output.stderr).contains("private-invalid-seed"));
    }
    for name in [
        "PRISM_MANIFEST_SIGNING_SEED_HEX",
        "PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX",
    ] {
        rejects(
            true,
            &[(name, "private-direct-seed")],
            "production requires mounted",
        )
        .await;
    }
    std::fs::write(&seed_file, format!("{}\n", "93".repeat(32))).unwrap();
    let output = check(
        true,
        &[(
            "PRISM_MANIFEST_SIGNING_SEED_HEX_FILE",
            seed_file.to_str().unwrap(),
        )],
    )
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    rejects(
        false,
        &[
            ("PRISM_MANIFEST_SIGNING_SEED_HEX", "private-direct-seed"),
            (
                "PRISM_MANIFEST_SIGNING_SEED_HEX_FILE",
                seed_file.to_str().unwrap(),
            ),
        ],
        "configure only one",
    )
    .await;
    std::fs::write(&seed_file, vec![b'a'; 16_385]).unwrap();
    rejects(
        true,
        &[(
            "PRISM_MANIFEST_SIGNING_SEED_HEX_FILE",
            seed_file.to_str().unwrap(),
        )],
        "exceeds 16384 bytes",
    )
    .await;
    let missing = dir.path().join("missing");
    rejects(
        true,
        &[(
            "PRISM_MANIFEST_SIGNING_SEED_HEX_FILE",
            missing.to_str().unwrap(),
        )],
        "cannot open PRISM_MANIFEST_SIGNING_SEED_HEX_FILE",
    )
    .await;
}

#[test]
fn database_configuration_requires_only_connection_and_public_trust() {
    if std::env::var_os("DATABASE_CONFIG_CHILD").is_some() {
        let config = qbit_prism_server::config::DatabaseConfig::from_env().unwrap();
        assert_eq!(config.instance_id, "offline-tool");
        assert_eq!(config.database_connections, 4);
        assert!(qbit_prism_server::config::DatabaseConfig::ledger_public_key().is_err());
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "database_configuration_requires_only_connection_and_public_trust",
            "--nocapture",
        ])
        .env_clear()
        .env("DATABASE_CONFIG_CHILD", "1")
        .env("QBIT_PRODUCTION", "1")
        .env(
            "PRISM_DATABASE_URL",
            "postgresql://operator:test-only-password@127.0.0.1:1/offline",
        )
        .env("PRISM_DATABASE_MAX_CONNECTIONS", "4")
        .env("PRISM_INSTANCE_ID", "offline-tool")
        // Database-only tools must not even try to read these files.
        .env("PRISM_MANIFEST_SIGNING_SEED_HEX_FILE", "/missing/manifest")
        .env(
            "PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX_FILE",
            "/missing/ledger",
        )
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn healthcheck_sends_operator_token_only_to_the_operator_role() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, "test-operator-token\n").unwrap();
    for public in [false, true] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
                assert!(request.len() < 4096);
            }
            let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
            assert_eq!(
                request.contains("authorization: bearer test-operator-token\r\n"),
                !public
            );
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}").await.unwrap();
        });
        let mut command = Command::new(env!("CARGO_BIN_EXE_qbit-prism-server"));
        command
            .args([
                "healthcheck",
                "--url",
                &format!("http://127.0.0.1:{port}/healthz"),
            ])
            .env_clear()
            .env("PRISM_RUNTIME_WORKERS", "2")
            .env("PRISM_OPERATOR_BEARER_TOKEN_FILE", &token_file)
            .kill_on_drop(true);
        if public {
            command.arg("--public-api");
        }
        let output = timeout(Duration::from_secs(5), command.output())
            .await
            .unwrap()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn database_only_cli_commands_reach_postgres_without_reading_seeds() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    for subcommand in [
        &["migrate"][..],
        &["migrate", "--defer-share-hashes"],
        &["migrate", "--offline-indexes", "--index-build-workers", "8"],
        &[
            "migrate",
            "--offline-indexes",
            "--index-build-memory",
            "1.5GB",
        ],
        // The W1 cutover's migrate step: both modes in one run.
        &["migrate", "--defer-share-hashes", "--offline-indexes"],
        &["backfill-share-hashes"],
        &["import-audits"],
        &["backfill-ctv"],
    ] {
        // Stop at PostgreSQL startup, before any schema or data mutation. Reaching
        // this explicit server refusal proves the real CLI selected seedless config.
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let length = stream.read_u32().await.unwrap();
            assert!((8..4096).contains(&length));
            let mut startup = vec![0; length as usize - 4];
            stream.read_exact(&mut startup).await.unwrap();
            let fields = b"SFATAL\0VFATAL\0C28P01\0Mseedless-command-reached-postgres\0\0";
            stream.write_u8(b'E').await.unwrap();
            stream.write_u32(fields.len() as u32 + 4).await.unwrap();
            stream.write_all(fields).await.unwrap();
        });
        let output = timeout(Duration::from_secs(5), Command::new(env!("CARGO_BIN_EXE_qbit-prism-server"))
            .args(subcommand).env_clear().kill_on_drop(true)
            .env("PRISM_RUNTIME_WORKERS", "2")
            .env("QBIT_PRODUCTION", "1")
            .env("PRISM_DATABASE_URL", format!("postgresql://operator:test-only-password@127.0.0.1:{port}/offline?sslmode=disable"))
            .env("PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX", "dd".repeat(32))
            .env("PRISM_MANIFEST_SIGNING_SEED_HEX_FILE", "/missing/manifest")
            .env("PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX_FILE", "/missing/ledger")
            .output()).await.unwrap().unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(
            error.contains("seedless-command-reached-postgres"),
            "{subcommand:?}: {error}"
        );
        assert!(!error.contains("test-only-password"));
        timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
    }
}

/// A deploy that skips `check-config` must not start on a 2.x.x environment:
/// the serve path applies the same unread-settings check, and applies it before
/// it parses configuration or contacts the node.
#[tokio::test]
async fn unread_environment_stops_the_serve_path_in_production() {
    let settings = [
        // A known setting the parser rejects. Ordering is what is under test:
        // this error may only surface once the unread names are gone.
        ("PRISM_BLOCKWAIT_ENABLED", "not-a-boolean"),
        (
            "PRISM_CANDIDATE_ORPHAN_TERMINAL_CONFIRMATIONS",
            "private-retired-value",
        ),
        ("PRISM_MISSPELLED_SETTING", "another-private-value"),
    ];
    let output = configured_command("run", true, &settings).await;
    assert!(
        !output.status.success(),
        "serve path started on an unread environment: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("set but unread by native PRISM"), "{error}");
    assert!(
        error.contains("PRISM_CANDIDATE_ORPHAN_TERMINAL_CONFIRMATIONS"),
        "{error}"
    );
    assert!(error.contains("PRISM_MISSPELLED_SETTING"), "{error}");
    assert!(!error.contains("private-retired-value"));
    assert!(!error.contains("another-private-value"));
    assert!(!error.contains("test-only-password"));
    // The refusal is the whole failure. Configuration was never parsed and the
    // node was never contacted, so nothing downstream of the check ran.
    assert!(
        !error.contains("PRISM_BLOCKWAIT_ENABLED must be a boolean"),
        "{error}"
    );
    assert!(!error.contains("transport failed"), "{error}");
}

/// Outside production the same names warn and the serve path keeps going, so an
/// operator sees the leftovers without a lab frontend refusing to start.
#[tokio::test]
async fn unread_environment_only_warns_on_the_lab_serve_path() {
    let settings = [
        (
            "PRISM_CANDIDATE_ORPHAN_TERMINAL_CONFIRMATIONS",
            "private-retired-value",
        ),
        ("PRISM_MISSPELLED_SETTING", "another-private-value"),
    ];
    let output = configured_command("run", false, &settings).await;
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("warning: set but unread by native PRISM"),
        "{error}"
    );
    assert!(
        error.contains("PRISM_CANDIDATE_ORPHAN_TERMINAL_CONFIRMATIONS"),
        "{error}"
    );
    assert!(error.contains("PRISM_MISSPELLED_SETTING"), "{error}");
    assert!(!error.contains("private-retired-value"));
    assert!(!error.contains("another-private-value"));
    // The warning did not stop the frontend: startup continued until the
    // fixture's unreachable node refused the first RPC call.
    assert!(
        error.contains("qbit RPC getblockhash transport failed"),
        "{error}"
    );
}

/// The predecessor of the native orphan-confirmation setting stays inventoried,
/// so operator guidance cannot present it as a live name again.
#[tokio::test]
async fn retired_inventory_covers_the_final_python_runtime_name() {
    let retired: Vec<_> = include_str!("../src/config/retired-settings.txt")
        .lines()
        .filter(|line| line.starts_with("PRISM_"))
        .collect();
    assert!(
        retired.contains(&"PRISM_CANDIDATE_ORPHAN_TERMINAL_CONFIRMATIONS"),
        "retired inventory lost the 2.x.x orphan-confirmation name"
    );
    let mut sorted = retired.clone();
    sorted.sort_unstable();
    assert_eq!(retired, sorted, "retired inventory is not sorted");
}

/// `--defer-share-hashes` is a switch of `migrate` alone, never a setting:
/// compose frontends migrate too, with PRISM_POSTGRES_INIT_SCHEMA=1, and
/// must never defer. Clap refuses it on any other command, and refuses a
/// value, before anything connects; `migrate --help` documents it.
#[tokio::test]
async fn defer_share_hashes_is_a_switch_of_migrate_alone() {
    for args in [
        &["run", "--defer-share-hashes"][..],
        &["self-check", "--defer-share-hashes"],
        &["import-audits", "--defer-share-hashes"],
        &["migrate", "--defer-share-hashes=true"],
    ] {
        let output = configured_command_args(args).await;
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}: clap's usage exit code"
        );
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("--defer-share-hashes"), "{args:?}: {error}");
    }
    let help = configured_command_args(&["migrate", "--help"]).await;
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("--defer-share-hashes"));
}

/// `backfill-share-hashes` refuses a throttle the runner would not take
/// before anything connects, with clap's usage exit code, and documents its
/// three knobs and their defaults.
#[tokio::test]
async fn backfill_share_hashes_refuses_a_bad_throttle_before_connecting() {
    for (args, flag) in [
        (
            &["backfill-share-hashes", "--max-batch", "0"][..],
            "--max-batch",
        ),
        (
            &["backfill-share-hashes", "--max-batch", "50001"],
            "--max-batch",
        ),
        (
            &["backfill-share-hashes", "--statement-timeout-ms", "0"],
            "--statement-timeout-ms",
        ),
        // #738: nothing holds a snapshot on the serving primary past 5 s.
        (
            &["backfill-share-hashes", "--statement-timeout-ms", "5001"],
            "1 to 5000 milliseconds",
        ),
        (
            &["backfill-share-hashes", "--duty-cycle", "0"],
            "--duty-cycle",
        ),
        (
            &["backfill-share-hashes", "--duty-cycle", "2"],
            "--duty-cycle",
        ),
        (
            &["backfill-share-hashes", "--duty-cycle", "NaN"],
            "--duty-cycle",
        ),
        (&["migrate", "--duty-cycle", "0.5"], "--duty-cycle"),
    ] {
        let output = configured_command_args(args).await;
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}: clap's usage exit code"
        );
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(flag), "{args:?}: {error}");
        assert!(!error.contains("test-only-password"), "{args:?}: {error}");
    }
    let help = configured_command_args(&["backfill-share-hashes", "--help"]).await;
    assert!(help.status.success());
    let help = String::from_utf8_lossy(&help.stdout);
    for knob in [
        "--max-batch <MAX_BATCH>",
        "[default: 5000]",
        "--statement-timeout-ms <STATEMENT_TIMEOUT_MS>",
        "[default: 2000]",
        "--duty-cycle <DUTY_CYCLE>",
        "[default: 0.5]",
    ] {
        assert!(help.contains(knob), "{knob}: {help}");
    }
}

/// #664: `submission-hold set` and `clear` check their reason before they
/// open a connection, so a blank one is refused even with the database
/// unreachable, and both require one: each is journaled.
#[tokio::test]
async fn submission_hold_set_and_clear_refuse_a_blank_reason_before_reaching_the_database() {
    for command in ["set", "clear"] {
        let blank = configured_command_args(&["submission-hold", command, "--reason", "  "]).await;
        assert!(!blank.status.success(), "{command}");
        let error = String::from_utf8_lossy(&blank.stderr);
        assert!(
            error.contains("--reason must contain 1 to 4096 bytes of nonblank text"),
            "{command}: {error}"
        );
        let missing = configured_command_args(&["submission-hold", command]).await;
        assert_eq!(
            missing.status.code(),
            Some(2),
            "{command}: clap's usage exit code"
        );
        assert!(
            String::from_utf8_lossy(&missing.stderr).contains("--reason"),
            "{command}"
        );
    }
}

/// #737: `fatal-state clear --timeout-seconds` takes 10 to 3600 and is
/// checked before any configuration is read or connection opened: a value
/// out of range is clap's usage error, while one in range gets as far as the
/// configuration this environment lacks.
#[tokio::test]
async fn clear_timeout_flag_is_validated_before_connecting() {
    for (value, valid) in [
        ("5", false),
        ("9", false),
        ("10", true),
        ("3600", true),
        ("3601", false),
        ("4000", false),
        ("ten", false),
    ] {
        let output = configured_command_args(&[
            "fatal-state",
            "clear",
            "--reason",
            "reviewed",
            "--timeout-seconds",
            value,
        ])
        .await;
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{value}: {error}");
        if valid {
            assert_eq!(output.status.code(), Some(1), "{value}: {error}");
            assert!(!error.contains("--timeout-seconds"), "{value}: {error}");
        } else {
            assert_eq!(
                output.status.code(),
                Some(2),
                "{value}: clap's usage exit code; {error}"
            );
            assert!(
                error.contains("invalid value") && error.contains("--timeout-seconds"),
                "{value}: {error}"
            );
        }
        assert!(!error.contains("test-only-password"), "{value}: {error}");
    }
}

/// `--offline-indexes` is a switch of `migrate` alone, never a setting:
/// compose frontends migrate too, with PRISM_POSTGRES_INIT_SCHEMA=1, and
/// must always build concurrently. `--index-build-workers` sizes only an
/// offline build, so it is refused without the switch, and so is a count
/// above PostgreSQL's limit. Clap refuses each before anything connects;
/// `migrate --help` documents both. That `migrate --offline-indexes`
/// parses is `database_only_cli_commands_reach_postgres_without_reading_seeds`.
#[tokio::test]
async fn offline_indexes_is_a_switch_of_migrate_alone() {
    for (args, named) in [
        (&["run", "--offline-indexes"][..], "--offline-indexes"),
        (&["self-check", "--offline-indexes"], "--offline-indexes"),
        (&["migrate", "--offline-indexes=true"], "--offline-indexes"),
        (
            &["migrate", "--index-build-workers", "8"],
            "--offline-indexes",
        ),
        (
            &[
                "migrate",
                "--offline-indexes",
                "--index-build-workers",
                "1025",
            ],
            "--index-build-workers",
        ),
    ] {
        let output = configured_command_args(args).await;
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}: clap's usage exit code"
        );
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(named), "{args:?}: {error}");
    }
    let help = configured_command_args(&["migrate", "--help"]).await;
    assert!(help.status.success());
    let help = String::from_utf8_lossy(&help.stdout);
    for flag in ["--offline-indexes", "--index-build-workers"] {
        assert!(help.contains(flag), "{help}");
    }
}

/// `--index-build-memory` is an offline build's maintenance_work_mem, as
/// PostgreSQL writes one: clap refuses it without `--offline-indexes` and
/// refuses a size PostgreSQL would refuse, before anything connects, and
/// `migrate --help` documents it. That a good size parses is
/// `database_only_cli_commands_reach_postgres_without_reading_seeds`.
#[tokio::test]
async fn index_build_memory_is_checked_before_connecting() {
    for (args, named) in [
        (
            &["migrate", "--index-build-memory", "512MB"][..],
            "--offline-indexes",
        ),
        (
            &[
                "migrate",
                "--offline-indexes",
                "--index-build-memory",
                "2gb",
            ],
            "case-sensitive",
        ),
        (
            &[
                "migrate",
                "--offline-indexes",
                "--index-build-memory",
                "512kB",
            ],
            "between 1MB and 2147483647kB",
        ),
    ] {
        let output = configured_command_args(args).await;
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}: clap's usage exit code"
        );
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(named), "{args:?}: {error}");
    }
    let help = configured_command_args(&["migrate", "--help"]).await;
    assert!(help.status.success());
    let help = String::from_utf8_lossy(&help.stdout);
    assert!(help.contains("--index-build-memory"), "{help}");
}

/// #881: each refusal must name its setting and say nothing of the value.
async fn refuses_naming(subcommand: &str, settings: &[(&str, &str)], name: &str) {
    let output = configured_command(subcommand, false, settings).await;
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "{subcommand} accepted {settings:?}"
    );
    assert!(error.contains(name), "{subcommand} {settings:?}: {error}");
    assert!(!error.contains("sentinel"), "{error}");
    assert!(!error.contains("test-only-password"), "{error}");
}

async fn passes(settings: &[(&str, &str)]) {
    let output = check(false, settings).await;
    assert!(
        output.status.success(),
        "{settings:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn check_config_refuses_what_the_ledger_connect_refuses() {
    for name in [
        "PRISM_DATABASE_STATEMENT_TIMEOUT_MS",
        "PRISM_DATABASE_LOCK_TIMEOUT_MS",
    ] {
        // An empty value is refused too, unlike other settings: 3.1.2's
        // connect refuses it, so accepting it would stop a rollback.
        for value in ["0", "600001", "-1", "sentinel", "", "1.5", " 5000"] {
            refuses_naming("check-config", &[(name, value)], name).await;
        }
        for value in ["1", "600000"] {
            passes(&[(name, value)]).await;
        }
    }
    let name = "PRISM_DATABASE_ACQUIRE_PROBE_IDLE_MS";
    for value in ["600001", "-1", "sentinel", ""] {
        refuses_naming("check-config", &[(name, value)], name).await;
    }
    for value in ["0", "600000"] {
        passes(&[(name, value)]).await;
    }
}

#[tokio::test]
async fn check_config_refuses_what_the_readiness_endpoint_refuses() {
    const PORT: &str = "PRISM_READINESS_PORT";
    const TOKEN: &str = "PRISM_READINESS_TOKEN";
    const TOKEN_FILE: &str = "PRISM_READINESS_TOKEN_FILE";
    const GRACE: &str = "PRISM_READINESS_GRACE_SECONDS";
    const GOOD: &str = "sentinel-token16";
    assert_eq!(GOOD.len(), 16);
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("sentinel-file");
    std::fs::write(&file, GOOD).unwrap();
    let file = file.to_str().unwrap();
    for (settings, name) in [
        (vec![(PORT, "9084")], TOKEN),
        (vec![(PORT, "65536"), (TOKEN, GOOD)], PORT),
        (vec![(PORT, "sentinel"), (TOKEN, GOOD)], PORT),
        (vec![(PORT, "9084"), (TOKEN, &GOOD[1..])], TOKEN),
        (vec![(PORT, "9084"), (TOKEN, "sentinel with spaces")], TOKEN),
        (
            vec![(PORT, "9084"), (TOKEN_FILE, "/nonexistent/sentinel")],
            TOKEN_FILE,
        ),
        (
            vec![(PORT, "9084"), (TOKEN, GOOD), (TOKEN_FILE, file)],
            TOKEN_FILE,
        ),
        (vec![(GRACE, "121")], GRACE),
        (vec![(GRACE, "300")], GRACE),
        (vec![(GRACE, "-1")], GRACE),
    ] {
        refuses_naming("check-config", &settings, name).await;
    }
    for settings in [
        vec![(PORT, "0")],
        vec![(PORT, "9084"), (TOKEN, GOOD)],
        vec![(PORT, "9084"), (TOKEN_FILE, file)],
        vec![(GRACE, "0")],
        vec![(GRACE, "120")],
    ] {
        passes(&settings).await;
    }
}

const BROADCASTER: (&str, &str) = ("PRISM_CTV_BROADCASTER_ENABLED", "1");

#[tokio::test]
async fn check_config_refuses_broadcaster_values_only_where_it_is_enabled() {
    for (name, value) in [
        ("PRISM_CTV_SPEND_SCAN_BLOCKS", "0"),
        ("PRISM_CTV_SPEND_SCAN_BLOCKS", "257"),
        ("PRISM_CTV_SPEND_SCAN_BLOCKS", "sentinel"),
        ("PRISM_CTV_BROADCASTER_LIMIT", "sentinel"),
        ("PRISM_CTV_BROADCASTER_LIMIT", "-1"),
        ("PRISM_CTV_BROADCASTER_FEE_BITS", "sentinel"),
        ("PRISM_CTV_BROADCASTER_FEE_SATS", "sentinel"),
    ] {
        refuses_naming("check-config", &[BROADCASTER, (name, value)], name).await;
        // Held by the kill switch it is still enabled: a rehearsal must not
        // pass a value that stops the frontend once the switch is back on.
        refuses_naming(
            "check-config",
            &[
                BROADCASTER,
                ("PRISM_BLOCK_SUBMIT_ENABLED", "0"),
                (name, value),
            ],
            name,
        )
        .await;
        // Nothing reads it while the broadcaster is off, the default.
        passes(&[(name, value)]).await;
    }
    for (name, value) in [
        ("PRISM_CTV_SPEND_SCAN_BLOCKS", "1"),
        ("PRISM_CTV_SPEND_SCAN_BLOCKS", "256"),
        ("PRISM_CTV_SPEND_SCAN_BLOCKS", ""),
        // A pass clamps the limit to 1000 and 0 claims nothing; neither is
        // refused.
        ("PRISM_CTV_BROADCASTER_LIMIT", "0"),
        ("PRISM_CTV_BROADCASTER_LIMIT", "1000"),
        ("PRISM_CTV_BROADCASTER_LIMIT", "1001"),
        ("PRISM_CTV_BROADCASTER_FEE_BITS", "0"),
        ("PRISM_CTV_BROADCASTER_FEE_SATS", "500"),
    ] {
        passes(&[BROADCASTER, (name, value)]).await;
    }
    // The bits setting shadows the sats one, which is then never read.
    passes(&[
        BROADCASTER,
        ("PRISM_CTV_BROADCASTER_FEE_BITS", "0"),
        ("PRISM_CTV_BROADCASTER_FEE_SATS", "sentinel"),
    ])
    .await;
}

#[tokio::test]
async fn check_config_judges_the_downgrade_flag_only_for_a_single_writer() {
    const DOWNGRADE: &str = "PRISM_DUAL_WRITER_DOWNGRADE";
    refuses_naming("check-config", &[(DOWNGRADE, "sentinel")], DOWNGRADE).await;
    passes(&[(DOWNGRADE, "1")]).await;
    passes(&[
        (DOWNGRADE, "sentinel"),
        ("PRISM_DUAL_WRITER", "1"),
        ("PRISM_NODE_INDEX", "0"),
        ("PRISM_CARRY_OWNER", "1"),
        (
            "PRISM_PEER_DATABASE_URL",
            "postgresql://peer:test-only-password@127.0.0.2:1/offline",
        ),
    ])
    .await;
}

/// #881: `run` and `check-config` load one list, so `run` refuses these too,
/// before it binds, connects or writes anything.
#[tokio::test]
async fn run_refuses_the_same_startup_values_before_connecting() {
    // A Stratum port no listener can bind: a refusal after the binds would
    // name that instead.
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port().to_string();
    let port = ("PRISM_STRATUM_PORT", port.as_str());
    for (settings, name) in [
        (
            vec![port, BROADCASTER, ("PRISM_CTV_SPEND_SCAN_BLOCKS", "0")],
            "PRISM_CTV_SPEND_SCAN_BLOCKS",
        ),
        (
            vec![port, ("PRISM_DATABASE_STATEMENT_TIMEOUT_MS", "sentinel")],
            "PRISM_DATABASE_STATEMENT_TIMEOUT_MS",
        ),
        (
            vec![port, ("PRISM_DUAL_WRITER_DOWNGRADE", "sentinel")],
            "PRISM_DUAL_WRITER_DOWNGRADE",
        ),
        (
            vec![port, ("PRISM_READINESS_GRACE_SECONDS", "121")],
            "PRISM_READINESS_GRACE_SECONDS",
        ),
    ] {
        refuses_naming("run", &settings, name).await;
    }
    // With the broadcaster off the scan value is not read, so `run` gets past
    // its settings and fails at the held port.
    refuses_naming(
        "run",
        &[port, ("PRISM_CTV_SPEND_SCAN_BLOCKS", "0")],
        "bind primary Stratum listener",
    )
    .await;
}

/// #881: `broadcast-ctv` runs a pass whatever the flag, so it judges the
/// values whatever the flag, before it reaches the node or the database.
#[tokio::test]
async fn broadcast_ctv_refuses_bad_scan_settings_before_reaching_services() {
    for (name, value) in [
        ("PRISM_CTV_SPEND_SCAN_BLOCKS", "257"),
        ("PRISM_CTV_BROADCASTER_LIMIT", "sentinel"),
        ("PRISM_CTV_BROADCASTER_FEE_BITS", "sentinel"),
    ] {
        refuses_naming("broadcast-ctv", &[(name, value)], name).await;
    }
}
