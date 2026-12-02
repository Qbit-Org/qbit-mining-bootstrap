#!/usr/bin/env python3

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
CHECK_ENV = ROOT_DIR / "scripts" / "check-env.sh"
FAKE_PUBLIC_VALIDATION = ('if [ "$1" = compose ]; then\n'
                          # Compose consumes the piped overlay. Exiting before
                          # reading it can SIGPIPE the producer under pipefail.
                          '  case " $* " in *" -f - "*) cat >/dev/null ;; esac\n'
                          '  echo "PRISM public database configuration valid; authentication is checked by readiness"\n'
                          'fi\n')
AUTHORIZE_BUDGET = "PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL"
AUTHORIZE_BUDGET_WARNING = f"doctor: warning: {AUTHORIZE_BUDGET}="


class CheckEnvProductionGateTests(unittest.TestCase):
    def setUp(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        # Policy tests stop at a predictable Docker boundary. The runner's
        # daemon may still be starting, or may not be installed at all.
        self.docker_bin = self.write_fake_docker(root, exit_code=1)

    def production_prism_env(self, root: Path) -> dict[str, str]:
        return {
            "MINING_LANES": "prism",
            "QBIT_PRODUCTION": "1",
            "QBIT_REQUIRE_RELEASE_PROVENANCE": "1",
            "QBIT_CHAIN": "signet",
            "QBIT_CHAIN_FLAG": "-signet",
            "QBIT_GIT_COMMIT": "41" * 20,
            "QBIT_RPC_USER": "qbitrpc",
            "QBIT_RPC_PASSWORD": "not-default",
            "QBIT_RPC_PORT_HOST": "127.0.0.1:19552",
            "QBITD_IMAGE": "registry.example.invalid/qbitd@sha256:" + "d" * 64,
            "QBIT_DATA_SOURCE": str(root / "qbit-data"),
            "PRISM_COORDINATOR_IMAGE": "registry.example.invalid/prism@sha256:" + "b" * 64,
            "PRISM_POSTGRES_IMAGE": "registry.example.invalid/postgres@sha256:" + "e" * 64,
            "PRISM_POSTGRES_DATA_SOURCE": str(root / "postgres-data"),
            "PRISM_POSTGRES_WAL_SOURCE": str(root / "postgres-wal"),
            "PRISM_AUDIT_DATA_SOURCE": str(root / "prism-audit"),
            "PRISM_SECRETS_SOURCE": str(root / "prism-secrets"),
            "PRISM_DATABASE_URL": "postgresql://example.invalid/qbit",
            "PRISM_POSTGRES_PASSWORD": "not-default",
            "PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX": "44" * 32,
            "PRISM_AUDIT_DIR": "/var/lib/qbit/prism/audit",
            "PRISM_STRATUM_STALE_GRACE_SECONDS": "3",
            "PRISM_STRATUM_SHARE_DIFF": "1024",
            "PRISM_STRATUM_VARDIFF": "1",
            "PRISM_STRATUM_VARDIFF_TARGET_SECONDS": "15",
            "PRISM_STRATUM_VARDIFF_MIN_DIFF": "1024",
            "PRISM_STRATUM_VARDIFF_START_DIFF": "4096",
            "PRISM_STRATUM_VARDIFF_MAX_DIFF": "65536",
            "PRISM_STRATUM_VARDIFF_RETARGET_SECONDS": "90",
            "PRISM_STRATUM_VARDIFF_MAX_STEP_UP": "4",
            "PRISM_STRATUM_VARDIFF_MAX_STEP_DOWN": "4",
            "PRISM_STRATUM_VARDIFF_EWMA_ALPHA": "0.4",
            "PRISM_STRATUM_VARDIFF_RETARGET_TOLERANCE": "0.25",
            "PRISM_SHARE_COMMIT_TIMEOUT_SECONDS": "15",
            "PRISM_STRATUM_SEND_TIMEOUT_SECONDS": "20",
        }

    def write_pinned_qbit_checkout(self, root: Path) -> tuple[Path, str]:
        checkout = root / "qbit"
        checkout.mkdir()
        for relative_path in (
            "CMakeLists.txt",
            "src/CMakeLists.txt",
            "test/functional/test_framework/auxpow.py",
        ):
            path = checkout / relative_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("# test\n", encoding="utf-8")
        subprocess.run(["git", "init", "-q", str(checkout)], check=True)
        subprocess.run(["git", "-C", str(checkout), "add", "."], check=True)
        subprocess.run(
            [
                "git",
                "-C",
                str(checkout),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "-qm",
                "fixture",
            ],
            check=True,
        )
        commit = subprocess.check_output(
            ["git", "-C", str(checkout), "rev-parse", "HEAD"],
            text=True,
        ).strip()
        return checkout, commit

    def write_fake_docker(self, root: Path, *, exit_code: int = 0) -> Path:
        fake_bin = root / "bin"
        fake_bin.mkdir()
        docker = fake_bin / "docker"
        # These tests isolate the surrounding production gates. Credential
        # validation itself is qualified through the native CLI/image tests.
        docker.write_text(
            '#!/bin/sh\n' + FAKE_PUBLIC_VALIDATION + f'exit {exit_code}\n', encoding="utf-8")
        docker.chmod(0o755)
        return fake_bin

    def test_public_validation_fixture_consumes_compose_stdin(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            docker = self.write_fake_docker(Path(temp_dir)) / "docker"
            # More than a pipe buffer makes an early reader exit deterministic,
            # instead of depending on scheduling of the small real overlay.
            result = subprocess.run(
                [
                    "/bin/bash", "-o", "pipefail", "-c",
                    'printf "%1048576s" "" | "$1" compose -f -',
                    "fixture-overlay", str(docker),
                ],
                text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                timeout=5,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("PRISM public database configuration valid", result.stdout)

    def production_testnet4_env(self, root: Path) -> dict[str, str]:
        checkout, commit = self.write_pinned_qbit_checkout(root)
        fake_bin = self.write_fake_docker(root)
        return {
            "PATH": f"{fake_bin}:{os.environ['PATH']}",
            "MINING_LANES": "all",
            "QBIT_PRODUCTION": "1",
            "QBIT_CHAIN": "testnet4",
            "QBIT_CHAIN_FLAG": "-testnet4",
            "BITCOIN_CHAIN": "testnet4",
            "BITCOIN_CHAIN_FLAG": "-testnet4",
            "BITCOIN_DNSSEED": "1",
            "QBIT_GIT_COMMIT": commit,
            "QBIT_SRC_DIR": str(checkout),
            "QBIT_SRC_DIR_OVERRIDE": str(checkout),
            "QBIT_RPC_USER": "qbitrpc",
            "QBIT_RPC_PASSWORD": "not-default",
            "QBIT_RPC_PORT_HOST": "127.0.0.1:19552",
            "BITCOIN_RPC_USER": "bitcoinrpc",
            "BITCOIN_RPC_PASSWORD": "not-default",
            "BITCOIN_RPC_PORT_HOST": "127.0.0.1:18443",
            "QBIT_MINER_ADDRESS": "tq1explicitminer",
            "BITCOIN_MINER_ADDRESS": "tb1explicitminer",
            "CKPOOL_GIT_REF": "42" * 20,
            "CKPOOL_STRATUM_PORT_HOST": "0.0.0.0:3333",
            "CKPOOL_MINDIFF": "1024",
            "CKPOOL_STARTDIFF": "65536",
            "PRISM_DATABASE_URL": "postgresql://example.invalid/qbit",
            "PRISM_POSTGRES_PASSWORD": "not-default",
            "PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX": "44" * 32,
            "PRISM_AUDIT_DIR": "/var/lib/qbit/prism/audit",
            "PRISM_STRATUM_STALE_GRACE_SECONDS": "3",
            "PRISM_STRATUM_SHARE_DIFF": "1024",
            "PRISM_STRATUM_VARDIFF_MIN_DIFF": "1024",
            "PRISM_STRATUM_VARDIFF_START_DIFF": "4096",
            "PRISM_STRATUM_VARDIFF_MAX_DIFF": "65536",
        }

    def run_check_env(
        self,
        *arguments: str,
        script: Path = CHECK_ENV,
        cwd: Path = ROOT_DIR,
        **overrides: str,
    ) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env.pop("QBIT_GIT_COMMIT", None)
        # Set, even empty, it outranks the env files; tests opt in.
        env.pop(AUTHORIZE_BUDGET, None)
        env["PATH"] = f"{self.docker_bin}:{env['PATH']}"
        # A deployment names its own pool fee recipient: production refuses
        # .env.example's lab program without one (#535). An empty override
        # leaves the sourced files' value in place, as for every setting.
        env["PRISM_POOL_FEE_ADDRESS"] = "qb1doctortestpoolfee"
        # Tests exercising successful Docker checks or a minimal PATH supply
        # their own controlled tool fixtures through overrides.
        env.update(overrides)
        return subprocess.run(
            ["/bin/bash", str(script), *arguments],
            cwd=cwd,
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=10,
        )

    def isolated_check_env_root(self, directory: Path) -> tuple[Path, Path]:
        root = directory / "bootstrap"
        (root / "scripts").mkdir(parents=True)
        (root / "config").mkdir()
        script = root / "scripts" / "check-env.sh"
        shutil.copyfile(CHECK_ENV, script)
        shutil.copyfile(ROOT_DIR / ".env.example", root / ".env.example")
        shutil.copyfile(ROOT_DIR / "config" / "upstream.env.example", root / "config" / "upstream.env")
        return root, script

    def test_deploy_env_file_is_loaded_as_the_final_config_layer(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            deploy_env = Path(temp_dir) / "mainnet.env"
            deploy_env.write_text("MINING_LANES=unsupported\n", encoding="utf-8")

            result = self.run_check_env(DEPLOY_ENV_FILE=str(deploy_env))

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unsupported lane 'unsupported'", result.stderr)

    def test_deployment_env_omits_repository_env_from_validation(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root, script = self.isolated_check_env_root(Path(temp_dir))
            (root / ".env").write_text("MINING_LANES=unsupported\n", encoding="utf-8")
            deploy_env = root / "mainnet.env"
            deploy_env.write_text("", encoding="utf-8")

            result = self.run_check_env(
                "--require-lab",
                script=script,
                cwd=root,
                DEPLOY_ENV_FILE=str(deploy_env),
                MINING_LANES="",
                QBIT_PRODUCTION="",
                QBIT_CHAIN="",
                BITCOIN_CHAIN="",
            )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("lab-only target confirmed", result.stdout)

    def test_external_environment_overrides_deployment_env_during_validation(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            deploy_env = Path(temp_dir) / "mainnet.env"
            deploy_env.write_text("MINING_LANES=unsupported\n", encoding="utf-8")

            result = self.run_check_env(
                "--require-lab",
                DEPLOY_ENV_FILE=str(deploy_env),
                MINING_LANES="ckpool",
            )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("lab-only target confirmed", result.stdout)

    def test_lab_guard_refuses_production_and_main_chain(self) -> None:
        cases = (
            {"QBIT_PRODUCTION": "1"},
            {"QBIT_CHAIN": "mainnet", "QBIT_CHAIN_FLAG": "-chain=main"},
            {"BITCOIN_CHAIN": "mainnet", "BITCOIN_CHAIN_FLAG": "-chain=main"},
        )
        for overrides in cases:
            with self.subTest(overrides=overrides):
                result = self.run_check_env("--require-lab", **overrides)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("lab-only target refuses", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_lab_guard_accepts_default_regtest_without_docker(self) -> None:
        result = self.run_check_env("--require-lab")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("lab-only target confirmed", result.stdout)

    def test_lab_guard_refuses_network_selectors_in_extra_args(self) -> None:
        cases = (
            {"QBIT_NODE_EXTRA_ARG": "-chain=main"},
            {"QBIT_NODE_EXTRA_ARG": "--main"},
            {"QBIT_NODE_EXTRA_ARG": "-regtest=0"},
            {"BITCOIN_NODE_EXTRA_ARGS": "-noregtest"},
            {"BITCOIN_NODE_EXTRA_ARGS": "--testnet4=1"},
        )
        for overrides in cases:
            with self.subTest(overrides=overrides):
                result = self.run_check_env("--require-lab", **overrides)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("network selector", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_lab_guard_refuses_negated_or_boolean_dedicated_chain_flags(self) -> None:
        cases = (
            {"QBIT_CHAIN": "testnet4", "QBIT_CHAIN_FLAG": "-notestnet4"},
            {"QBIT_CHAIN": "testnet4", "QBIT_CHAIN_FLAG": "-testnet4=0"},
            {"QBIT_CHAIN": "signet", "QBIT_CHAIN_FLAG": "--nosignet"},
            {"BITCOIN_CHAIN": "testnet4", "BITCOIN_CHAIN_FLAG": "-notestnet4"},
            {"BITCOIN_CHAIN": "signet", "BITCOIN_CHAIN_FLAG": "--nosignet"},
        )
        for overrides in cases:
            with self.subTest(overrides=overrides):
                result = self.run_check_env("--require-lab", **overrides)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("requires", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_non_auxpow_lane_ignores_unused_bitcoin_validation_settings(self) -> None:
        result = self.run_check_env(
            MINING_LANES="ckpool",
            BITCOIN_CHAIN="unsupported",
            BITCOIN_CHAIN_FLAG="--invalid",
            BITCOIN_DNSSEED="not-a-boolean",
            BITCOIN_DISCOVER="not-a-boolean",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("BITCOIN_CHAIN must", result.stderr)
        self.assertNotIn("BITCOIN_DNSSEED must", result.stderr)
        self.assertNotIn("BITCOIN_DISCOVER must", result.stderr)
        self.assertIn("docker daemon is not reachable", result.stderr)

    def test_production_mode_rejects_regtest_before_docker_check(self) -> None:
        result = self.run_check_env(QBIT_PRODUCTION="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("production mode rejects regtest QBIT_CHAIN", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_production_mainnet_prelaunch_requires_explicit_authorization(self) -> None:
        # PR #21 tests, adapted: this branch also requires the explicit mainnet
        # chain flag and genesis pin, runs the PRISM behavioral block before
        # the ckpool lane, so the ckpool lane is selected directly.
        result = self.run_check_env(
            MINING_LANES="ckpool",
            QBIT_PRODUCTION="1",
            QBIT_TOOLS_PRODUCTION="1",
            QBIT_CHAIN="mainnet",
            QBIT_CHAIN_FLAG="-chain=main",
            QBIT_EXPECTED_GENESIS_HASH="11" * 32,
            CKPOOL_NON_TEST_READINESS_GATE="0",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED=0", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_nonproduction_skips_production_only_policy_checks(self) -> None:
        result = self.run_check_env(
            QBIT_PRODUCTION="0",
            QBIT_TOOLS_PRODUCTION="0",
            CKPOOL_NON_TEST_READINESS_GATE="0",
            CKPOOL_PUBLIC_DIFF_POLICY="permissive",
            PRISM_ALLOW_MEMORY_LEDGER="1",
            PRISM_ALLOW_TEST_SIGNING_SEEDS="1",
        )

        self.assertNotIn("mainnet prelaunch requires", result.stderr)
        self.assertNotIn("rejects CKPOOL_PUBLIC_DIFF_POLICY=permissive", result.stderr)
        self.assertNotIn("rejects PRISM_ALLOW_MEMORY_LEDGER=1", result.stderr)
        self.assertNotIn("rejects PRISM_ALLOW_TEST_SIGNING_SEEDS=1", result.stderr)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("docker daemon is not reachable", result.stderr)

    def test_production_mainnet_prelaunch_accepts_explicit_authorization(self) -> None:
        result = self.run_check_env(
            MINING_LANES="ckpool",
            QBIT_PRODUCTION="1",
            QBIT_TOOLS_PRODUCTION="1",
            QBIT_CHAIN="mainnet",
            QBIT_CHAIN_FLAG="-chain=main",
            QBIT_EXPECTED_GENESIS_HASH="11" * 32,
            CKPOOL_NON_TEST_READINESS_GATE="0",
            QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED="0",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("mainnet prelaunch requires", result.stderr)
        self.assertNotIn(
            "requires the explicitly authorized mainnet prelaunch combination",
            result.stderr,
        )
        self.assertIn("production CKPool requires an explicit QBIT_MINER_ADDRESS", result.stderr)

    def test_production_mainnet_prelaunch_accepts_whitespace_around_launch_flag(self) -> None:
        result = self.run_check_env(
            MINING_LANES="ckpool",
            QBIT_PRODUCTION="1",
            QBIT_TOOLS_PRODUCTION="1",
            QBIT_CHAIN="mainnet",
            QBIT_CHAIN_FLAG="-chain=main",
            QBIT_EXPECTED_GENESIS_HASH="11" * 32,
            CKPOOL_NON_TEST_READINESS_GATE="0",
            QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED=" 0\t",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("true/false style value", result.stderr)
        self.assertNotIn("mainnet prelaunch requires", result.stderr)
        self.assertIn("production CKPool requires an explicit QBIT_MINER_ADDRESS", result.stderr)

    def test_production_mainnet_prelaunch_requires_both_production_flags(self) -> None:
        for name in ("QBIT_PRODUCTION", "QBIT_TOOLS_PRODUCTION"):
            flags = {
                "QBIT_PRODUCTION": "1",
                "QBIT_TOOLS_PRODUCTION": "1",
            }
            flags[name] = "0"
            with self.subTest(name=name):
                result = self.run_check_env(
                    MINING_LANES="ckpool",
                    QBIT_CHAIN="mainnet",
                    QBIT_CHAIN_FLAG="-chain=main",
                    QBIT_EXPECTED_GENESIS_HASH="11" * 32,
                    CKPOOL_NON_TEST_READINESS_GATE="0",
                    QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED="0",
                    **flags,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(
                    "requires the explicitly authorized mainnet prelaunch combination",
                    result.stderr,
                )
                self.assertNotIn("docker is required", result.stderr)

    def test_production_mainnet_launch_rejects_disabled_readiness(self) -> None:
        result = self.run_check_env(
            MINING_LANES="ckpool",
            QBIT_PRODUCTION="1",
            QBIT_TOOLS_PRODUCTION="1",
            QBIT_CHAIN="mainnet",
            QBIT_CHAIN_FLAG="-chain=main",
            QBIT_EXPECTED_GENESIS_HASH="11" * 32,
            CKPOOL_NON_TEST_READINESS_GATE="0",
            QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED=0", result.stderr)

    def test_production_gate_rejects_malformed_boolean_flags(self) -> None:
        cases = (
            ("CKPOOL_NON_TEST_READINESS_GATE", "sometimes", "mainnet"),
            ("QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED", "prelaunch", "mainnet"),
            ("QBIT_TOOLS_PRODUCTION", "maybe", "mainnet"),
        )
        for name, value, chain in cases:
            with self.subTest(name=name):
                chain_env = (
                    {
                        "QBIT_CHAIN": "mainnet",
                        "QBIT_CHAIN_FLAG": "-chain=main",
                        "QBIT_EXPECTED_GENESIS_HASH": "11" * 32,
                    }
                    if chain == "mainnet"
                    else {"QBIT_CHAIN": "signet", "QBIT_CHAIN_FLAG": "-signet"}
                )
                result = self.run_check_env(
                    MINING_LANES="ckpool",
                    QBIT_PRODUCTION="1",
                    **chain_env,
                    **{name: value},
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"{name} must be a true/false style value", result.stderr)

    def test_mainnet_prelaunch_accepts_valid_reviewed_tip_age(self) -> None:
        result = self.run_check_env(
            QBIT_PRODUCTION="1",
            QBIT_TOOLS_PRODUCTION="1",
            QBIT_CHAIN="mainnet",
            QBIT_CHAIN_FLAG="-chain=main",
            QBIT_EXPECTED_GENESIS_HASH="11" * 32,
            QBIT_NODE_EXTRA_ARG="-listen=1",
            CKPOOL_NON_TEST_READINESS_GATE="0",
            QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED="0",
            QBIT_MAINNET_PRELAUNCH_MAX_TIP_AGE_SECONDS="456789",
            PRISM_STRATUM_STALE_GRACE_SECONDS="0",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("QBIT_MAINNET_PRELAUNCH_MAX_TIP_AGE_SECONDS", result.stderr)
        self.assertIn("requires a non-default PRISM_POSTGRES_PASSWORD", result.stderr)

    def test_launch_rejects_caller_supplied_qbitd_tip_age_before_docker_check(self) -> None:
        result = self.run_check_env(
            QBIT_PRODUCTION="1",
            QBIT_TOOLS_PRODUCTION="1",
            QBIT_CHAIN="mainnet",
            QBIT_CHAIN_FLAG="-chain=main",
            QBIT_EXPECTED_GENESIS_HASH="11" * 32,
            QBIT_NODE_EXTRA_ARG="-maxtipage=9223372036854775807",
            CKPOOL_NON_TEST_READINESS_GATE="1",
            QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("caller-provided -maxtipage", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_mainnet_prelaunch_rejects_test_chain_in_qbitd_argv(self) -> None:
        cases = (
            {"QBIT_CHAIN_FLAG": "-regtest", "QBIT_NODE_EXTRA_ARG": "-listen=1"},
            {"QBIT_CHAIN_FLAG": "-chain=main", "QBIT_NODE_EXTRA_ARG": "-signet"},
        )
        for overrides in cases:
            with self.subTest(overrides=overrides):
                result = self.run_check_env(
                    QBIT_PRODUCTION="1",
                    QBIT_TOOLS_PRODUCTION="1",
                    QBIT_CHAIN="mainnet",
                    CKPOOL_NON_TEST_READINESS_GATE="0",
                    QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED="0",
                    QBIT_MAINNET_PRELAUNCH_MAX_TIP_AGE_SECONDS="456789",
                    **overrides,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("selects a test chain", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_mainnet_prelaunch_rejects_invalid_tip_age_before_docker_check(self) -> None:
        for value in ("", "0", "-1", "1;echo injected", "9223372036854775808"):
            with self.subTest(value=value):
                result = self.run_check_env(
                    QBIT_PRODUCTION="1",
                    QBIT_TOOLS_PRODUCTION="1",
                    QBIT_CHAIN="mainnet",
                    CKPOOL_NON_TEST_READINESS_GATE="0",
                    QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED="0",
                    QBIT_MAINNET_PRELAUNCH_MAX_TIP_AGE_SECONDS=value,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("QBIT_MAINNET_PRELAUNCH_MAX_TIP_AGE_SECONDS", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_tip_age_rejects_incompatible_chain_or_production_mode(self) -> None:
        cases = (
            {"QBIT_PRODUCTION": "0", "QBIT_CHAIN": "mainnet"},
            {"QBIT_PRODUCTION": "1", "QBIT_CHAIN": "signet", "QBIT_CHAIN_FLAG": "-signet"},
        )
        for overrides in cases:
            with self.subTest(overrides=overrides):
                result = self.run_check_env(
                    QBIT_MAINNET_PRELAUNCH_MAX_TIP_AGE_SECONDS="456789",
                    **overrides,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("QBIT_MAINNET_PRELAUNCH_MAX_TIP_AGE_SECONDS", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_non_mainnet_production_rejects_mainnet_launch_flag(self) -> None:
        result = self.run_check_env(
            MINING_LANES="ckpool",
            QBIT_PRODUCTION="1",
            QBIT_CHAIN="testnet4",
            QBIT_CHAIN_FLAG="-testnet4",
            CKPOOL_NON_TEST_READINESS_GATE="0",
            QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED="0",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("valid only for QBIT_CHAIN=mainnet", result.stderr)

    def test_prism_lane_validates_shared_launch_flag(self) -> None:
        result = self.run_check_env(
            MINING_LANES="prism",
            QBIT_PRODUCTION="1",
            QBIT_CHAIN="signet",
            QBIT_CHAIN_FLAG="-signet",
            CKPOOL_NON_TEST_READINESS_GATE="sometimes",
            QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED="prelaunch",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("QBIT_MAINNET_LAUNCH_READINESS_CHECKS_ENABLED", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_lane_selection_rejects_unknown_lane(self) -> None:
        result = self.run_check_env(MINING_LANES="ckpool,unknown")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unsupported lane 'unknown'", result.stderr)

    def test_ckpool_lane_does_not_require_prism_configuration(self) -> None:
        result = self.run_check_env(
            MINING_LANES="ckpool",
            QBIT_PRODUCTION="1",
            QBIT_REQUIRE_RELEASE_PROVENANCE="1",
            QBIT_CHAIN="signet",
            QBIT_CHAIN_FLAG="-signet",
            QBIT_GIT_COMMIT="41" * 20,
            QBIT_RPC_USER="qbitrpc",
            QBIT_RPC_PASSWORD="not-default",
            QBIT_RPC_PORT_HOST="127.0.0.1:19552",
            QBIT_MINER_ADDRESS="qb1explicit",
            CKPOOL_GIT_REF="42" * 20,
            CKPOOL_STRATUM_PORT_HOST="0.0.0.0:3333",
            PRISM_ALLOW_MEMORY_LEDGER="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("PRISM_ALLOW_MEMORY_LEDGER", result.stderr)
        self.assertIn("QBITD_IMAGE", result.stderr)

    def test_production_ckpool_requires_explicit_payout_address(self) -> None:
        common = {
            "MINING_LANES": "ckpool",
            "QBIT_PRODUCTION": "1",
            "QBIT_CHAIN": "signet",
            "QBIT_CHAIN_FLAG": "-signet",
        }
        for address in ("", "auto", "AUTO"):
            with self.subTest(address=address):
                result = self.run_check_env(**common, QBIT_MINER_ADDRESS=address)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(
                    "production CKPool requires an explicit QBIT_MINER_ADDRESS",
                    result.stderr,
                )
                self.assertNotIn("docker is required", result.stderr)

    def test_production_rejects_public_or_implicit_rpc_bindings(self) -> None:
        ckpool_common = {
            "MINING_LANES": "ckpool",
            "QBIT_PRODUCTION": "1",
            "QBIT_CHAIN": "signet",
            "QBIT_CHAIN_FLAG": "-signet",
            "QBIT_MINER_ADDRESS": "qb1explicit",
            "QBIT_RPC_USER": "qbitrpc",
            "QBIT_RPC_PASSWORD": "not-default",
        }
        for value in ("19552", "0.0.0.0:19552", "[::]:19552", "203.0.113.8:19552"):
            with self.subTest(name="QBIT_RPC_PORT_HOST", value=value):
                result = self.run_check_env(**ckpool_common, QBIT_RPC_PORT_HOST=value)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("QBIT_RPC_PORT_HOST", result.stderr)
                self.assertIn("loopback or private", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

        auxpow_common = {
            "MINING_LANES": "auxpow",
            "QBIT_PRODUCTION": "1",
            "QBIT_CHAIN": "signet",
            "QBIT_CHAIN_FLAG": "-signet",
            "BITCOIN_CHAIN": "signet",
            "BITCOIN_CHAIN_FLAG": "-signet",
            "QBIT_MINER_ADDRESS": "qb1explicit",
            "BITCOIN_MINER_ADDRESS": "bc1explicit",
            "QBIT_RPC_USER": "qbitrpc",
            "QBIT_RPC_PASSWORD": "not-default",
            "QBIT_RPC_PORT_HOST": "127.0.0.1:19552",
            "BITCOIN_RPC_USER": "bitcoinrpc",
            "BITCOIN_RPC_PASSWORD": "not-default",
        }
        for value in ("8332", "0.0.0.0:8332", "[::]:8332", "203.0.113.8:8332"):
            with self.subTest(name="BITCOIN_RPC_PORT_HOST", value=value):
                result = self.run_check_env(**auxpow_common, BITCOIN_RPC_PORT_HOST=value)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("BITCOIN_RPC_PORT_HOST", result.stderr)
                self.assertIn("loopback or private", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_production_rejects_chain_and_discovery_flags_in_extra_args(self) -> None:
        common = {
            "MINING_LANES": "ckpool",
            "QBIT_PRODUCTION": "1",
            "QBIT_CHAIN": "signet",
            "QBIT_CHAIN_FLAG": "-signet",
        }
        cases = (
            ("QBIT_NODE_EXTRA_ARG", "-testnet4", "network selector"),
            ("QBIT_NODE_EXTRA_ARG", "--TESTNET4=1", "network selector"),
            ("QBIT_NODE_EXTRA_ARG", "--signet=1", "network selector"),
            ("QBIT_NODE_EXTRA_ARG", "-server=1 -chain=main", "network selector"),
            ("BITCOIN_NODE_EXTRA_ARGS", "-regtest", "network selector"),
            ("BITCOIN_NODE_EXTRA_ARGS", "--regtest=1", "network selector"),
        )
        for name, value, expected in cases:
            with self.subTest(name=name, value=value):
                result = self.run_check_env(**common, **{name: value})

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(name, result.stderr)
                self.assertIn(expected, result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_production_auxpow_rejects_discovery_flags_in_extra_args(self) -> None:
        common = {
            "MINING_LANES": "auxpow",
            "QBIT_PRODUCTION": "1",
            "QBIT_CHAIN": "signet",
            "QBIT_CHAIN_FLAG": "-signet",
            "BITCOIN_CHAIN": "signet",
            "BITCOIN_CHAIN_FLAG": "-signet",
        }
        for value, expected in (
            ("-DNSSEED=0", "BITCOIN_DNSSEED"),
            ("--dnsseed=0", "BITCOIN_DNSSEED"),
            ("-discover=0", "BITCOIN_DISCOVER"),
        ):
            with self.subTest(value=value):
                result = self.run_check_env(**common, BITCOIN_NODE_EXTRA_ARGS=value)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("BITCOIN_NODE_EXTRA_ARGS", result.stderr)
                self.assertIn(expected, result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_production_accepts_explicit_private_qbit_rpc_bindings(self) -> None:
        common = {
            "MINING_LANES": "ckpool",
            "QBIT_PRODUCTION": "1",
            "QBIT_REQUIRE_RELEASE_PROVENANCE": "1",
            "QBIT_CHAIN": "signet",
            "QBIT_CHAIN_FLAG": "-signet",
            "QBIT_GIT_COMMIT": "41" * 20,
            "QBIT_MINER_ADDRESS": "qb1explicit",
            "QBIT_RPC_USER": "qbitrpc",
            "QBIT_RPC_PASSWORD": "not-default",
            "CKPOOL_GIT_REF": "42" * 20,
        }
        for value in (
            "127.0.0.1:19552",
            "10.0.0.2:19552",
            "100.64.0.2:19552",
            "172.16.0.2:19552",
            "192.168.1.2:19552",
            "[::1]:19552",
            "[FD00::2]:19552",
        ):
            with self.subTest(value=value):
                result = self.run_check_env(**common, QBIT_RPC_PORT_HOST=value)

                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("QBIT_RPC_PORT_HOST", result.stderr)
                self.assertIn("QBITD_IMAGE", result.stderr)

    def test_production_rejects_non_digest_images_before_docker_check(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            env = self.production_prism_env(root)
            env["PRISM_COORDINATOR_IMAGE"] = "prism:latest"

            result = self.run_check_env(**env)

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PRISM_COORDINATOR_IMAGE as a digest-qualified image reference", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_production_rejects_reused_state_paths_before_docker_check(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            env = self.production_prism_env(root)
            env["PRISM_POSTGRES_WAL_SOURCE"] = env["PRISM_POSTGRES_DATA_SOURCE"]

            result = self.run_check_env(**env)

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PRISM_POSTGRES_DATA_SOURCE and PRISM_POSTGRES_WAL_SOURCE must be distinct", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_production_rejects_direct_signing_seeds_before_docker_check(self) -> None:
        for name in ("PRISM_MANIFEST_SIGNING_SEED_HEX", "PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX"):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temp_dir:
                env = self.production_prism_env(Path(temp_dir))
                env[name] = "42" * 32

                result = self.run_check_env(**env)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"production mode requires mounted {name}_FILE; unset {name}", result.stderr)
                self.assertNotIn("42" * 32, result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_production_treats_whitespace_signing_seeds_as_unset(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            env = self.production_prism_env(Path(temp_dir))
            env["PRISM_MANIFEST_SIGNING_SEED_HEX"] = " \t "

            result = self.run_check_env(**env)

        self.assertNotIn("requires mounted", result.stderr)

    def test_release_provenance_requires_distinct_absolute_prism_secrets_source(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            for value, message in (
                ("", "release provenance requires PRISM_SECRETS_SOURCE as an absolute host path"),
                ("relative/secrets", "release provenance requires PRISM_SECRETS_SOURCE as an absolute host path"),
                (str(root / "prism-audit"), "PRISM_AUDIT_DATA_SOURCE and PRISM_SECRETS_SOURCE must be distinct"),
            ):
                with self.subTest(value=value):
                    env = self.production_prism_env(root)
                    env["PRISM_SECRETS_SOURCE"] = value

                    result = self.run_check_env(**env)

                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(message, result.stderr)

    def test_lab_accepts_direct_signing_seeds(self) -> None:
        result = self.run_check_env(
            MINING_LANES="prism",
            PRISM_MANIFEST_SIGNING_SEED_HEX="42" * 32,
            PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX="43" * 32,
        )

        self.assertNotIn("requires mounted", result.stderr)
        self.assertIn("docker daemon is not reachable", result.stderr)

    def test_qbit_mainnet_auxpow_requires_mainnet_parent(self) -> None:
        result = self.run_check_env(
            MINING_LANES="auxpow",
            QBIT_CHAIN="mainnet",
            QBIT_CHAIN_FLAG="-chain=main",
            QBIT_EXPECTED_GENESIS_HASH="11" * 32,
            BITCOIN_CHAIN="regtest",
            BITCOIN_CHAIN_FLAG="-regtest",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires BITCOIN_CHAIN=mainnet", result.stderr)

    def test_production_mode_rejects_prism_test_bypass_before_docker_check(self) -> None:
        result = self.run_check_env(
            QBIT_PRODUCTION="1",
            QBIT_CHAIN="signet",
            QBIT_CHAIN_FLAG="-signet",
            QBIT_GIT_COMMIT="41" * 20,
            QBIT_RPC_PASSWORD="not-default",
            BITCOIN_RPC_PASSWORD="not-default",
            PRISM_DATABASE_URL="postgresql://example.invalid/qbit",
            PRISM_POSTGRES_PASSWORD="not-default",
            PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX="44" * 32,
            PRISM_AUDIT_DIR="/var/lib/qbit/prism/audit",
            CKPOOL_MINDIFF="1024",
            CKPOOL_STARTDIFF="65536",
            CKPOOL_REQUIRE_P2MR_PAYOUT="1",
            AUXPOW_STRATUM_HEADER_VARIANT="canonical",
            PRISM_STRATUM_STALE_GRACE_SECONDS="0",
            PRISM_ALLOW_MEMORY_LEDGER="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("production mode rejects PRISM_ALLOW_MEMORY_LEDGER=1", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_production_mode_rejects_default_prism_postgres_password(self) -> None:
        result = self.run_check_env(
            QBIT_PRODUCTION="1",
            QBIT_CHAIN="signet",
            QBIT_CHAIN_FLAG="-signet",
            QBIT_GIT_COMMIT="41" * 20,
            QBIT_RPC_PASSWORD="not-default",
            BITCOIN_RPC_PASSWORD="not-default",
            PRISM_DATABASE_URL="postgresql://example.invalid/qbit",
            PRISM_POSTGRES_PASSWORD="change-this",
            PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX="44" * 32,
            PRISM_AUDIT_DIR="/var/lib/qbit/prism/audit",
            CKPOOL_MINDIFF="1024",
            CKPOOL_STARTDIFF="65536",
            CKPOOL_REQUIRE_P2MR_PAYOUT="1",
            AUXPOW_STRATUM_HEADER_VARIANT="canonical",
            PRISM_STRATUM_STALE_GRACE_SECONDS="0",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("production mode requires a non-default PRISM_POSTGRES_PASSWORD", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_production_mode_rejects_default_prism_database_url_password(self) -> None:
        result = self.run_check_env(
            QBIT_PRODUCTION="1",
            QBIT_CHAIN="signet",
            QBIT_CHAIN_FLAG="-signet",
            QBIT_GIT_COMMIT="41" * 20,
            QBIT_RPC_PASSWORD="not-default",
            BITCOIN_RPC_PASSWORD="not-default",
            PRISM_DATABASE_URL="postgresql://qbit:change-this@prism-postgres:5432/qbit",
            PRISM_POSTGRES_PASSWORD="not-default",
            PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX="44" * 32,
            PRISM_AUDIT_DIR="/var/lib/qbit/prism/audit",
            CKPOOL_MINDIFF="1024",
            CKPOOL_STARTDIFF="65536",
            CKPOOL_REQUIRE_P2MR_PAYOUT="1",
            AUXPOW_STRATUM_HEADER_VARIANT="canonical",
            PRISM_STRATUM_STALE_GRACE_SECONDS="0",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("production mode requires a non-default PRISM_DATABASE_URL", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_mainnet_requires_canonical_explicit_chain_selector(self) -> None:
        for chain_flag in ("", "-server=1", "-regtest", "-testnet4"):
            with self.subTest(chain_flag=chain_flag):
                result = self.run_check_env(
                    QBIT_CHAIN="mainnet",
                    QBIT_CHAIN_FLAG=chain_flag,
                    QBIT_EXPECTED_GENESIS_HASH="11" * 32,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(
                    "QBIT_CHAIN=mainnet requires explicit QBIT_CHAIN_FLAG=-chain=main",
                    result.stderr,
                )
                self.assertNotIn("docker is required", result.stderr)

    def test_mainnet_requires_pinned_genesis_hash(self) -> None:
        for genesis_hash in ("", "not-a-hash", "11" * 31):
            with self.subTest(genesis_hash=genesis_hash):
                result = self.run_check_env(
                    QBIT_CHAIN="mainnet",
                    QBIT_CHAIN_FLAG="-chain=main",
                    QBIT_EXPECTED_GENESIS_HASH=genesis_hash,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(
                    "QBIT_CHAIN=mainnet requires QBIT_EXPECTED_GENESIS_HASH as 64 hex characters",
                    result.stderr,
                )
                self.assertNotIn("docker is required", result.stderr)

    def test_bitcoin_chain_requires_matching_explicit_selector(self) -> None:
        cases = (
            ("regtest", "-chain=main", "-regtest"),
            ("testnet4", "-testnet", "-testnet4"),
            ("signet", "-regtest", "-signet"),
            ("mainnet", "-server=1", "-chain=main"),
        )
        for bitcoin_chain, chain_flag, expected_flag in cases:
            with self.subTest(bitcoin_chain=bitcoin_chain, chain_flag=chain_flag):
                result = self.run_check_env(
                    BITCOIN_CHAIN=bitcoin_chain,
                    BITCOIN_CHAIN_FLAG=chain_flag,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(
                    f"BITCOIN_CHAIN={bitcoin_chain} requires",
                    result.stderr,
                )
                self.assertIn(expected_flag, result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_bitcoin_mainnet_requires_canonical_genesis_hash(self) -> None:
        for genesis_hash in ("", "11" * 32, "not-a-hash"):
            with self.subTest(genesis_hash=genesis_hash):
                result = self.run_check_env(
                    BITCOIN_CHAIN="mainnet",
                    BITCOIN_CHAIN_FLAG="-chain=main",
                    BITCOIN_EXPECTED_GENESIS_HASH=genesis_hash,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("BITCOIN_EXPECTED_GENESIS_HASH", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_mainnet_implies_production_safeguards(self) -> None:
        result = self.run_check_env(
            QBIT_CHAIN="mainnet",
            QBIT_CHAIN_FLAG="-chain=main",
            QBIT_EXPECTED_GENESIS_HASH="11" * 32,
            QBIT_GIT_COMMIT="41" * 20,
            PRISM_ALLOW_MEMORY_LEDGER="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("production mode rejects PRISM_ALLOW_MEMORY_LEDGER=1", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_production_auxpow_requires_explicit_payouts(self) -> None:
        common = {
            "MINING_LANES": "auxpow",
            "QBIT_CHAIN": "mainnet",
            "QBIT_CHAIN_FLAG": "-chain=main",
            "QBIT_EXPECTED_GENESIS_HASH": "11" * 32,
            "QBIT_GIT_COMMIT": "41" * 20,
            "BITCOIN_CHAIN": "mainnet",
            "BITCOIN_CHAIN_FLAG": "-chain=main",
            "BITCOIN_EXPECTED_GENESIS_HASH": (
                "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"
            ).upper(),
            "PRISM_STRATUM_STALE_GRACE_SECONDS": "3",
        }
        for qbit_address, bitcoin_address, expected_name in (
            ("auto", "bc1explicit", "QBIT_MINER_ADDRESS"),
            ("qb1explicit", "auto", "BITCOIN_MINER_ADDRESS"),
        ):
            with self.subTest(expected_name=expected_name):
                result = self.run_check_env(
                    **common,
                    QBIT_MINER_ADDRESS=qbit_address,
                    BITCOIN_MINER_ADDRESS=bitcoin_address,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"production AuxPoW requires an explicit {expected_name}", result.stderr)
                self.assertNotIn("docker is required", result.stderr)

    def test_production_git_provider_requires_exact_commit_pin(self) -> None:
        for commit in ("", "main", "11" * 19, "zz" * 20):
            with self.subTest(commit=commit):
                overrides = {
                    "MINING_LANES": "prism",
                    "QBIT_PRODUCTION": "1",
                    "QBIT_CHAIN": "signet",
                    "QBIT_CHAIN_FLAG": "-signet",
                    "QBIT_RPC_PASSWORD": "not-default",
                    "BITCOIN_RPC_PASSWORD": "not-default",
                    "PRISM_DATABASE_URL": "postgresql://example.invalid/qbit",
                    "PRISM_POSTGRES_PASSWORD": "not-default",
                    "PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX": "44" * 32,
                    "PRISM_AUDIT_DIR": "/var/lib/qbit/prism/audit",
                    "PRISM_STRATUM_STALE_GRACE_SECONDS": "3",
                    "CKPOOL_MINDIFF": "1024",
                    "CKPOOL_STARTDIFF": "65536",
                    "CKPOOL_REQUIRE_P2MR_PAYOUT": "1",
                    "AUXPOW_STRATUM_HEADER_VARIANT": "canonical",
                }
                if commit:
                    overrides["QBIT_GIT_COMMIT"] = commit
                    result = self.run_check_env(**overrides)
                else:
                    with tempfile.TemporaryDirectory() as temp_dir:
                        deploy_env = Path(temp_dir) / "mainnet.env"
                        deploy_env.write_text("QBIT_GIT_COMMIT=\n", encoding="utf-8")
                        result = self.run_check_env(
                            DEPLOY_ENV_FILE=str(deploy_env),
                            QBIT_GIT_COMMIT="",
                            **overrides,
                        )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(
                    "production mode requires QBIT_GIT_COMMIT as exactly 40 hex characters",
                    result.stderr,
                )
                self.assertNotIn("docker is required", result.stderr)

    def test_mainnet_accepts_bounded_stale_grace(self) -> None:
        # Mainnet follows the same bounded-grace rule as every other chain:
        # zero grace rejects every in-flight prior-tip share at each block,
        # which miners read as pool failure. Run a complete mainnet production
        # environment so a clean exit proves the gate accepts the window,
        # rather than only that the old message is gone.
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            checkout, commit = self.write_pinned_qbit_checkout(root)
            fake_bin = self.write_fake_docker(root)
            common = self.production_prism_env(root)
            common.update({
                "PATH": f"{fake_bin}:{os.environ['PATH']}",
                "QBIT_CHAIN": "mainnet",
                "QBIT_CHAIN_FLAG": "-chain=main",
                "QBIT_EXPECTED_GENESIS_HASH": "11" * 32,
                "QBIT_GIT_COMMIT": commit,
                "QBIT_SRC_DIR": str(checkout),
                "QBIT_SRC_DIR_OVERRIDE": str(checkout),
            })

            for grace in ("3", "0.5", "0"):
                with self.subTest(grace=grace):
                    result = self.run_check_env(
                        **{**common, "PRISM_STRATUM_STALE_GRACE_SECONDS": grace}
                    )

                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertNotIn("PRISM_STRATUM_STALE_GRACE_SECONDS", result.stderr)

    def test_prism_stale_grace_validates_without_python_in_lab_and_production(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root, script = self.isolated_check_env_root(Path(temp_dir))
            (root / "docker" / "qbit").mkdir(parents=True)
            shutil.copyfile(
                ROOT_DIR / "docker" / "qbit" / "qbit-entrypoint.sh",
                root / "docker" / "qbit" / "qbit-entrypoint.sh",
            )
            checkout, commit = self.write_pinned_qbit_checkout(root)
            minimal_bin = root / "no-python-bin"
            minimal_bin.mkdir()
            for tool in (
                "awk",
                "bash",
                "sh",
                "cat",
                "dirname",
                "env",
                "git",
                "rm",
                "sed",
                "tr",
                "uname",
            ):
                resolved = (
                    str(self.docker_bin / "docker")
                    if tool == "docker"
                    else shutil.which(tool)
                )
                self.assertIsNotNone(resolved, f"test needs {tool}")
                (minimal_bin / tool).symlink_to(resolved)
            docker_calls = root / "docker-calls"
            docker = minimal_bin / "docker"
            docker.write_text(
                '#!/bin/sh\nprintf "called\\n" >> "$FAKE_DOCKER_CALLS"\n' + FAKE_PUBLIC_VALIDATION,
                encoding="utf-8",
            )
            docker.chmod(0o755)
            self.assertIsNone(
                shutil.which("python3", path=str(minimal_bin)),
                "the minimal PATH must not expose python3",
            )
            common = self.production_prism_env(root)
            common.update({
                "PATH": str(minimal_bin),
                "FAKE_DOCKER_CALLS": str(docker_calls),
                "QBIT_GIT_COMMIT": commit,
                "QBIT_SRC_DIR": str(checkout),
                "QBIT_SRC_DIR_OVERRIDE": str(checkout),
            })
            for production in (False, True):
                mode = {} if production else {
                    "QBIT_PRODUCTION": "0",
                    "QBIT_TOOLS_PRODUCTION": "0",
                    "QBIT_REQUIRE_RELEASE_PROVENANCE": "0",
                    "QBIT_CHAIN": "regtest",
                    "QBIT_CHAIN_FLAG": "-regtest",
                }
                for grace, valid in (
                    ("3", True), ("0", True), ("+.5", True),
                    ("18446744073709549568", True),
                    ("not-a-number", False), ("-1", False),
                    ("18446744073709551616", False), (r"\063", False),
                ):
                    with self.subTest(production=production, grace=grace):
                        docker_calls.unlink(missing_ok=True)
                        result = self.run_check_env(
                            script=script, cwd=root,
                            **{**common, **mode, "PRISM_STRATUM_STALE_GRACE_SECONDS": grace},
                        )
                        if valid:
                            self.assertEqual(result.returncode, 0, result.stderr)
                            self.assertTrue(docker_calls.exists(), result.stdout)
                        else:
                            self.assertNotEqual(result.returncode, 0)
                            self.assertIn("PRISM_STRATUM_STALE_GRACE_SECONDS", result.stderr)
                            self.assertFalse(docker_calls.exists(), "invalid grace reached Docker")
                        self.assertNotIn("python", result.stderr + result.stdout)

    def test_prism_rejects_invalid_stale_grace_before_docker_check(self) -> None:
        # The exported value is what Compose hands the coordinator, so the
        # doctor validates it (not the .env.example default) in every mode,
        # with the coordinator's own float syntax and range.
        for grace in (
            "-1", "not-a-number", "nan", "inf", "1" + "0" * 400,
            "1e20", "18446744073709551615", "18446744073709550592",
            " 3 ", "1_0", "0x3", "3\\n", "1,5",
        ):
            with self.subTest(grace=grace):
                result = self.run_check_env(
                    MINING_LANES="prism",
                    PRISM_STRATUM_STALE_GRACE_SECONDS=grace,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(
                    "PRISM_STRATUM_STALE_GRACE_SECONDS must be a finite non-negative number",
                    result.stderr,
                )
                self.assertNotIn("docker is required", result.stderr)

    def test_prism_accepts_runtime_float_stale_grace_syntax(self) -> None:
        for grace in (
            "0", "-0", "+0", "3", "0.5", "1e-1", ".5", "3.",
            "+.5", "3E+0", "1e-999", "-1e-999", "18446744073709550591", " \t ",
        ):
            with self.subTest(grace=grace):
                result = self.run_check_env(
                    MINING_LANES="prism",
                    PRISM_STRATUM_STALE_GRACE_SECONDS=grace,
                )

                self.assertNotIn("PRISM_STRATUM_STALE_GRACE_SECONDS", result.stderr)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("docker daemon is not reachable", result.stderr)

    def test_non_mainnet_production_accepts_bounded_stale_grace(self) -> None:
        # A public-chain production pool may credit shares that raced a block
        # within a bounded grace window.
        result = self.run_check_env(
            MINING_LANES="prism",
            QBIT_PRODUCTION="1",
            QBIT_CHAIN="signet",
            QBIT_CHAIN_FLAG="-signet",
            QBIT_GIT_COMMIT="41" * 20,
            PRISM_STRATUM_STALE_GRACE_SECONDS="2",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("PRISM_STRATUM_STALE_GRACE_SECONDS", result.stderr)

    def test_mainnet_provenance_passes_without_capacity_evidence_and_verifies_pin(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            checkout = root / "qbit"
            checkout.mkdir()
            for relative_path in (
                "CMakeLists.txt",
                "src/CMakeLists.txt",
                "test/functional/test_framework/auxpow.py",
            ):
                path = checkout / relative_path
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("# test\n", encoding="utf-8")
            subprocess.run(["git", "init", "-q", str(checkout)], check=True)
            subprocess.run(["git", "-C", str(checkout), "add", "."], check=True)
            subprocess.run(
                [
                    "git",
                    "-C",
                    str(checkout),
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "commit",
                    "-qm",
                    "fixture",
                ],
                check=True,
            )
            actual_commit = subprocess.check_output(
                ["git", "-C", str(checkout), "rev-parse", "HEAD"],
                text=True,
            ).strip()
            fake_bin = root / "bin"
            fake_bin.mkdir()
            docker = fake_bin / "docker"
            docker.write_text("#!/bin/sh\n" + FAKE_PUBLIC_VALIDATION + "exit 0\n", encoding="utf-8")
            docker.chmod(0o755)
            common = self.production_prism_env(root)
            common.update({
                "PATH": f"{fake_bin}:{os.environ['PATH']}",
                "QBIT_CHAIN": "mainnet",
                "QBIT_CHAIN_FLAG": "-chain=main",
                "QBIT_EXPECTED_GENESIS_HASH": "11" * 32,
                "QBIT_SRC_DIR": str(checkout),
                "QBIT_SRC_DIR_OVERRIDE": str(checkout),
            })

            matching = self.run_check_env(**{**common, "QBIT_GIT_COMMIT": actual_commit.upper()})
            self.assertEqual(matching.returncode, 0, matching.stderr)
            self.assertIn(f"qbit source checkout verified at {actual_commit}", matching.stdout)

            mismatched = self.run_check_env(**{**common, "QBIT_GIT_COMMIT": "ff" * 20})
            self.assertNotEqual(mismatched.returncode, 0)
            self.assertIn("does not match QBIT_GIT_COMMIT", mismatched.stderr)

    def test_production_testnet4_passes_without_release_provenance_inputs(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            env = self.production_testnet4_env(Path(temp_dir))

            result = self.run_check_env(**env)

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            "release provenance not enforced for QBIT_CHAIN=testnet4",
            result.stdout,
        )
        self.assertIn("qbit source checkout verified at", result.stdout)

    def test_release_provenance_opt_in_enforces_on_testnet4(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            env = self.production_testnet4_env(Path(temp_dir))

            result = self.run_check_env(**env, QBIT_REQUIRE_RELEASE_PROVENANCE="1")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "release provenance requires QBITD_IMAGE as a digest-qualified image reference",
            result.stderr,
        )
        self.assertNotIn("release provenance not enforced", result.stdout)

    def test_mainnet_release_provenance_cannot_be_disabled(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            env = self.production_testnet4_env(Path(temp_dir))
            env.update(
                {
                    "QBIT_CHAIN": "mainnet",
                    "QBIT_CHAIN_FLAG": "-chain=main",
                    "QBIT_EXPECTED_GENESIS_HASH": "11" * 32,
                    "BITCOIN_CHAIN": "mainnet",
                    "BITCOIN_CHAIN_FLAG": "-chain=main",
                    "BITCOIN_EXPECTED_GENESIS_HASH": (
                        "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"
                    ),
                }
            )
            for opt_out in ("", "0", "false"):
                with self.subTest(opt_out=opt_out):
                    result = self.run_check_env(
                        **env,
                        QBIT_REQUIRE_RELEASE_PROVENANCE=opt_out,
                    )

                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(
                        "release provenance requires QBITD_IMAGE as a digest-qualified image reference",
                        result.stderr,
                    )
                    self.assertNotIn("release provenance not enforced", result.stdout)

    def test_release_provenance_opt_in_applies_without_production_mode(self) -> None:
        result = self.run_check_env(
            MINING_LANES="ckpool",
            QBIT_PRODUCTION="0",
            QBIT_CHAIN="testnet4",
            QBIT_CHAIN_FLAG="-testnet4",
            QBIT_REQUIRE_RELEASE_PROVENANCE="1",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "release provenance requires QBITD_IMAGE as a digest-qualified image reference",
            result.stderr,
        )
        self.assertNotIn("docker is required", result.stderr)

    def test_production_rejects_literal_difficulty_escapes_before_docker(self) -> None:
        names = (
            "PRISM_STRATUM_SHARE_DIFF",
            "PRISM_STRATUM_VARDIFF_MIN_DIFF",
            "PRISM_STRATUM_VARDIFF_START_DIFF",
            "PRISM_STRATUM_VARDIFF_MAX_DIFF",
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            checkout, commit = self.write_pinned_qbit_checkout(root)
            fake_bin = self.write_fake_docker(root)
            docker_calls = root / "docker-calls"
            (fake_bin / "docker").write_text(
                '#!/bin/sh\nprintf "called\\n" >> "$FAKE_DOCKER_CALLS"\n' + FAKE_PUBLIC_VALIDATION,
                encoding="utf-8",
            )
            common = self.production_prism_env(root)
            common.update({
                "PATH": f"{fake_bin}:{os.environ['PATH']}",
                "FAKE_DOCKER_CALLS": str(docker_calls),
                "QBIT_GIT_COMMIT": commit,
                "QBIT_SRC_DIR": str(checkout),
                "QBIT_SRC_DIR_OVERRIDE": str(checkout),
                **dict.fromkeys(names, "1"),
            })
            valid = self.run_check_env(**common)
            self.assertEqual(valid.returncode, 0, valid.stderr)
            self.assertTrue(docker_calls.exists())
            for name in names:
                for value in (r"\x31", r"\061"):
                    with self.subTest(name=name, value=value):
                        docker_calls.unlink(missing_ok=True)
                        result = self.run_check_env(**{**common, name: value})
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn(f"{name} must be a decimal number", result.stderr)
                        self.assertFalse(docker_calls.exists(), "invalid difficulty reached Docker")

    def test_production_rejects_unsafe_prism_difficulty_profiles(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            base = self.production_prism_env(root)
            cases = (
                ("PRISM_STRATUM_SHARE_DIFF", "", "requires an explicit PRISM_STRATUM_SHARE_DIFF"),
                (
                    "PRISM_STRATUM_VARDIFF_MIN_DIFF",
                    "",
                    "requires an explicit PRISM_STRATUM_VARDIFF_MIN_DIFF",
                ),
                (
                    "PRISM_STRATUM_VARDIFF_START_DIFF",
                    "",
                    "requires an explicit PRISM_STRATUM_VARDIFF_START_DIFF",
                ),
                (
                    "PRISM_STRATUM_VARDIFF_MAX_DIFF",
                    "",
                    "requires an explicit PRISM_STRATUM_VARDIFF_MAX_DIFF",
                ),
                ("PRISM_STRATUM_SHARE_DIFF", "not-a-decimal", "must be a decimal number"),
                ("PRISM_STRATUM_SHARE_DIFF", "NaN", "must be positive"),
                ("PRISM_STRATUM_SHARE_DIFF", "Infinity", "must be positive"),
                ("PRISM_STRATUM_SHARE_DIFF", "0", "must be positive"),
                ("PRISM_STRATUM_SHARE_DIFF", "-1", "must be positive"),
                ("PRISM_STRATUM_SHARE_DIFF", "0.000000001", "lab-only 1e-9 difficulty"),
                (
                    "PRISM_STRATUM_VARDIFF_MIN_DIFF",
                    "8192",
                    "production vardiff minimum exceeds its start difficulty",
                ),
                (
                    "PRISM_STRATUM_VARDIFF_START_DIFF",
                    "131072",
                    "production vardiff start exceeds its maximum difficulty",
                ),
            )
            for name, value, message in cases:
                with self.subTest(name=name, value=value):
                    deploy_env = root / "difficulty.env"
                    deploy_env.write_text(f"{name}={value}\n", encoding="utf-8")
                    env = {
                        **base,
                        "DEPLOY_ENV_FILE": str(deploy_env),
                        # An empty shell value does not override DEPLOY_ENV_FILE,
                        # including when the deployed value itself is empty.
                        name: "",
                    }

                    result = self.run_check_env(**env)

                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(message, result.stderr)
                    self.assertNotIn("docker is required", result.stderr)

    def test_production_requires_commit_pinned_mining_sources(self) -> None:
        common = {
            "MINING_LANES": "ckpool",
            "QBIT_PRODUCTION": "1",
            "QBIT_CHAIN": "signet",
            "QBIT_CHAIN_FLAG": "-signet",
            "QBIT_GIT_COMMIT": "41" * 20,
            "QBIT_MINER_ADDRESS": "qb1explicit",
            "QBIT_RPC_PORT_HOST": "127.0.0.1:19552",
            "QBIT_RPC_PASSWORD": "not-default",
            "BITCOIN_RPC_PASSWORD": "not-default",
            "PRISM_DATABASE_URL": "postgresql://example.invalid/qbit",
            "PRISM_POSTGRES_PASSWORD": "not-default",
            "PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX": "44" * 32,
            "PRISM_AUDIT_DIR": "/var/lib/qbit/prism/audit",
            "PRISM_STRATUM_STALE_GRACE_SECONDS": "3",
            "CKPOOL_MINDIFF": "1024",
            "CKPOOL_STARTDIFF": "65536",
        }
        result = self.run_check_env(**common, CKPOOL_GIT_REF="main")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "production mode requires CKPOOL_GIT_REF as exactly 40 hex characters",
            result.stderr,
        )
        self.assertNotIn("docker is required", result.stderr)

    def test_mainnet_parent_requires_peer_bootstrap(self) -> None:
        result = self.run_check_env(
            MINING_LANES="auxpow",
            BITCOIN_CHAIN="mainnet",
            BITCOIN_CHAIN_FLAG="-chain=main",
            BITCOIN_EXPECTED_GENESIS_HASH=(
                "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"
            ),
            BITCOIN_DNSSEED="0",
            BITCOIN_NODE_EXTRA_ARGS="",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("BITCOIN_CHAIN=mainnet needs parent peer bootstrap", result.stderr)
        self.assertNotIn("docker is required", result.stderr)

    def test_ctv_rejects_non_positive_explicit_fee_rate_before_docker_check(self) -> None:
        for fee_rate in ("0", "-1", "1.5", "invalid"):
            with self.subTest(fee_rate=fee_rate):
                result = self.run_check_env(
                    MINING_LANES="prism",
                    PRISM_CTV_SETTLEMENT_ENABLED="1",
                    PRISM_CTV_FANOUT_FEE_MARKET_RATE_BITS_PER_1000_WEIGHT=fee_rate,
                )

                self.assertNotEqual(result.returncode, 0)
                self.assertIn(
                    "PRISM_CTV_FANOUT_FEE_MARKET_RATE_BITS_PER_1000_WEIGHT must be a positive integer",
                    result.stderr,
                )
                self.assertNotIn("docker is required", result.stderr)


    def test_settlement_requires_a_pool_fee_in_every_mode_before_docker_check(self) -> None:
        # #525, #535: mirrors the server's startup refusal in both settlement
        # modes, including an explicit process-environment disable over the
        # sourced defaults.
        for ctv, mode in (
            ("1", "PRISM_CTV_SETTLEMENT_ENABLED=1"),
            ("0", "direct settlement (PRISM_CTV_SETTLEMENT_ENABLED=0)"),
        ):
            for fee_enabled in ("0", "false", "OFF"):
                with self.subTest(ctv=ctv, fee_enabled=fee_enabled):
                    result = self.run_check_env(
                        MINING_LANES="prism",
                        PRISM_CTV_SETTLEMENT_ENABLED=ctv,
                        PRISM_POOL_FEE_ENABLED=fee_enabled,
                    )

                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(
                        f"{mode} requires PRISM_POOL_FEE_ENABLED=1 (PRISM_POOL_FEE_BPS=0 is allowed)",
                        result.stderr,
                    )
                    self.assertNotIn("docker is required", result.stderr)

    def test_env_example_defaults_enable_a_pool_fee_in_every_mode(self) -> None:
        # #535: a fresh setup copied from .env.example passes the fee check
        # in either mode and stops only at the Docker boundary.
        for ctv in ("0", "1"):
            with self.subTest(ctv=ctv):
                result = self.run_check_env(
                    MINING_LANES="prism", PRISM_CTV_SETTLEMENT_ENABLED=ctv
                )

                self.assertNotIn("requires PRISM_POOL_FEE_ENABLED=1", result.stderr)
                self.assertIn("docker", result.stderr)

    def test_process_environment_disables_a_pool_fee_the_env_file_enables(self) -> None:
        # Compose prefers the shell value over the env file; so must the doctor.
        with tempfile.TemporaryDirectory() as temp_dir:
            deploy_env = Path(temp_dir) / "deploy.env"
            deploy_env.write_text(
                "MINING_LANES=prism\nPRISM_CTV_SETTLEMENT_ENABLED=1\n"
                "PRISM_POOL_FEE_ENABLED=1\nPRISM_POOL_FEE_BPS=0\n",
                encoding="utf-8",
            )
            accepted = self.run_check_env(DEPLOY_ENV_FILE=str(deploy_env))
            refused = self.run_check_env(
                DEPLOY_ENV_FILE=str(deploy_env), PRISM_POOL_FEE_ENABLED="0"
            )

        self.assertNotIn("requires PRISM_POOL_FEE_ENABLED=1", accepted.stderr)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn(
            "PRISM_CTV_SETTLEMENT_ENABLED=1 requires PRISM_POOL_FEE_ENABLED=1", refused.stderr
        )

    def test_an_enabled_pool_fee_needs_a_recipient(self) -> None:
        # The lab program is sourced from .env.example; clearing it with no
        # address leaves no recipient, which the server refuses.
        with tempfile.TemporaryDirectory() as temp_dir:
            deploy_env = Path(temp_dir) / "deploy.env"
            deploy_env.write_text(
                "MINING_LANES=prism\nPRISM_POOL_FEE_ENABLED=1\n"
                "PRISM_POOL_FEE_P2MR_PROGRAM_HEX=\n",
                encoding="utf-8",
            )
            refused = self.run_check_env(
                DEPLOY_ENV_FILE=str(deploy_env), PRISM_POOL_FEE_ADDRESS=""
            )
            accepted = self.run_check_env(DEPLOY_ENV_FILE=str(deploy_env))

        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("PRISM_POOL_FEE_ENABLED=1 needs a pool fee recipient", refused.stderr)
        self.assertNotIn("docker is required", refused.stderr)
        self.assertNotIn("needs a pool fee recipient", accepted.stderr)

    def test_production_rejects_the_lab_pool_fee_recipient(self) -> None:
        # #535: .env.example's program is refused in production unless an
        # address replaces it; lab mode keeps it.
        with tempfile.TemporaryDirectory() as temp_dir:
            env = self.production_prism_env(Path(temp_dir))
            refused = self.run_check_env(**env, PRISM_POOL_FEE_ADDRESS="")
            with_address = self.run_check_env(**env)
            own_program = self.run_check_env(
                **env,
                PRISM_POOL_FEE_ADDRESS="",
                PRISM_POOL_FEE_P2MR_PROGRAM_HEX="ab" * 32,
            )
        lab = self.run_check_env(MINING_LANES="prism", PRISM_POOL_FEE_ADDRESS="")

        message = "production rejects the development pool fee recipient"
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn(message, refused.stderr)
        self.assertNotIn("docker is required", refused.stderr)
        for result in (with_address, own_program, lab):
            self.assertNotIn(message, result.stderr)

    def test_settlement_accepts_any_enabled_pool_fee_in_every_mode(self) -> None:
        for ctv in ("0", "1"):
            for fee_enabled in ("1", "True", "on"):
                with self.subTest(ctv=ctv, fee_enabled=fee_enabled):
                    result = self.run_check_env(
                        MINING_LANES="prism",
                        PRISM_CTV_SETTLEMENT_ENABLED=ctv,
                        PRISM_POOL_FEE_ENABLED=fee_enabled,
                        PRISM_POOL_FEE_BPS="0",
                    )

                    self.assertNotIn("requires PRISM_POOL_FEE_ENABLED=1", result.stderr)


    def authorize_budget_check(
        self, file_value: str | None, **overrides: str
    ) -> subprocess.CompletedProcess[str]:
        # #894: the value an env file (here DEPLOY_ENV_FILE) leaves for Compose.
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            deploy_env = root / "deploy.env"
            line = "" if file_value is None else f"{AUTHORIZE_BUDGET}={file_value}\n"
            deploy_env.write_text(line, encoding="utf-8")
            env = {**self.production_prism_env(root), **overrides}
            return self.run_check_env(DEPLOY_ENV_FILE=str(deploy_env), **env)

    def test_production_warns_when_the_authorize_budget_is_disabled(self) -> None:
        # Every spelling the server parses as zero; it reads no sign but +.
        for value in ("0", "00", "+0"):
            with self.subTest(value=value):
                result = self.authorize_budget_check(value)

                self.assertIn(f"{AUTHORIZE_BUDGET_WARNING}{value} turns off", result.stderr)
                self.assertIn("default 32", result.stderr)
                # The gates passed: only the fake Docker daemon stops it.
                self.assertIn("docker daemon is not reachable", result.stderr)

    def test_a_disabled_authorize_budget_does_not_refuse(self) -> None:
        # A warning, never a refusal: 0 is supported, and a lane start that
        # runs check-env must not stop over it. A complete environment passes.
        with tempfile.TemporaryDirectory() as temp_dir:
            env = self.production_testnet4_env(Path(temp_dir))
            for value, warned in (("0", True), ("32", False)):
                with self.subTest(value=value):
                    result = self.run_check_env(**{**env, AUTHORIZE_BUDGET: value})

                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn("qbit source checkout verified at", result.stdout)
                    self.assertEqual(AUTHORIZE_BUDGET_WARNING in result.stderr, warned)
                    self.assertNotIn(AUTHORIZE_BUDGET_WARNING, result.stdout)

    def test_the_authorize_budget_warning_follows_the_effective_value(self) -> None:
        # Compose prefers a process value over the env file even when it is
        # empty, and maps empty to compose.yaml's :-32; so must the doctor.
        for file_value, process, warned in (
            ("0", None, True),
            ("0", "32", False),
            ("32", "0", True),
            ("0", "", False),
            ("", None, False),
            (None, None, False),
            ("32", None, False),
            ("10", None, False),
        ):
            with self.subTest(file_value=file_value, process=process):
                overrides = {} if process is None else {AUTHORIZE_BUDGET: process}
                result = self.authorize_budget_check(file_value, **overrides)

                self.assertEqual(AUTHORIZE_BUDGET_WARNING in result.stderr, warned, result.stderr)
                self.assertIn("docker daemon is not reachable", result.stderr)

    def test_a_repository_env_copied_from_3_1_1_warns(self) -> None:
        # The #894 case itself: no DEPLOY_ENV_FILE, and the repository's own
        # .env, read after .env.example, keeps 3.1.1's 0.
        with tempfile.TemporaryDirectory() as temp_dir:
            root, script = self.isolated_check_env_root(Path(temp_dir))
            entrypoint = root / "docker" / "qbit" / "qbit-entrypoint.sh"
            entrypoint.parent.mkdir(parents=True)
            shutil.copyfile(ROOT_DIR / "docker" / "qbit" / "qbit-entrypoint.sh", entrypoint)
            env = self.production_prism_env(root)
            for value, warned in (("0", True), ("32", False)):
                with self.subTest(value=value):
                    (root / ".env").write_text(f"{AUTHORIZE_BUDGET}={value}\n", encoding="utf-8")
                    result = self.run_check_env(script=script, cwd=root, **env)

                    self.assertEqual(AUTHORIZE_BUDGET_WARNING in result.stderr, warned, result.stderr)
                    self.assertIn("docker daemon is not reachable", result.stderr)

    def test_the_authorize_budget_warning_is_production_prism_only(self) -> None:
        lab = self.run_check_env(MINING_LANES="prism", **{AUTHORIZE_BUDGET: "0"})
        self.assertNotIn(AUTHORIZE_BUDGET_WARNING, lab.stderr)
        self.assertIn("docker daemon is not reachable", lab.stderr)

        not_prism = self.authorize_budget_check(
            "0",
            MINING_LANES="ckpool",
            CKPOOL_IMAGE="registry.example.invalid/ckpool@sha256:" + "c" * 64,
            CKPOOL_GIT_REF="42" * 20,
            CKPOOL_STRATUM_PORT_HOST="0.0.0.0:3333",
            CKPOOL_MINDIFF="1024",
            CKPOOL_STARTDIFF="65536",
            QBIT_MINER_ADDRESS="sq1explicitminer",
        )
        self.assertNotIn(AUTHORIZE_BUDGET_WARNING, not_prism.stderr)
        self.assertIn("docker daemon is not reachable", not_prism.stderr)

        # Mainnet is production whatever QBIT_PRODUCTION says.
        mainnet = self.authorize_budget_check(
            "0",
            QBIT_PRODUCTION="0",
            QBIT_CHAIN="mainnet",
            QBIT_CHAIN_FLAG="-chain=main",
            QBIT_EXPECTED_GENESIS_HASH="11" * 32,
        )
        self.assertIn(AUTHORIZE_BUDGET_WARNING, mainnet.stderr)
        self.assertIn("docker daemon is not reachable", mainnet.stderr)


if __name__ == "__main__":
    unittest.main()
