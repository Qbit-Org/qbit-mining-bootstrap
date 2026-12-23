from __future__ import annotations

from collections import Counter
import contextlib
import dataclasses
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest import mock

from scripts import run_rust_test_shard as runner
from scripts.run_rust_test_shard import (
    COMPACT_SCALE, DURATION_LINE, DURATIONS_PATH, IGNORED, IGNORED_CARGO_ARGUMENTS, RETRY_LIMIT, RUN_LINE,
    Durations, failed_tests, fold_retry_manifest, key, load_durations, main, plan_shards, refresh_durations,
    retry_command, run_command, shard_commands, workspace_targets,
)


ROOT = Path(__file__).resolve().parents[1]
# The real one: the tests below replace subprocess.run where the runner calls it.
REAL_POPEN = subprocess.Popen
NATIVE_SCRIPT = ROOT / "test" / "prism-native-tests.sh"
CARGO_MANIFEST = ROOT / "Cargo.toml"
GATE_DOCUMENT = ROOT / "docs" / "prism-integration-test-gate.md"
# A gated list for the fixture below: one line, naming a target it has.
FIXTURE_GATED = "core::test::a_gated_case\n"
# What the fixture's checkout answers when asked what it is.
FIXTURE_TREE = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
FIXTURE_COMPILER = "rustc 1.98.1 (48a229cea 2026-09-01)\nbinary: rustc\nhost: x86_64-unknown-linux-gnu\nrelease: 1.98.1"
# The cargo arguments of the scale test's explicit run, beyond its target's.
SCALE_PROFILE = IGNORED_CARGO_ARGUMENTS[COMPACT_SCALE]


def fixture_metadata():
    packages = [
        {"id": "server", "name": "qbit-prism-server", "targets": [
            {"kind": [kind], "name": name}
            for kind, name in [
                ("lib", "qbit_prism_server"), ("bin", "qbit-prism-server"),
                ("test", "stratum_admission_postgres"),
                ("test", "observability_database"), ("test", "issued_job_dependency"),
                ("test", "new_contract"),
                ("test", "compact_runtime_scale"),
                ("custom-build", "build-script-build"),
            ]
        ]},
        {"id": "core", "name": "core", "targets": [
            {"kind": [kind], "name": kind} for kind in ("lib", "bin", "test", "bench", "example")
        ]},
        {"id": "dependency", "name": "dependency", "targets": [
            {"kind": ["lib"], "name": "dependency"}
        ]},
    ]
    return {"packages": packages, "workspace_members": ["server", "core"]}


def weights(seconds=None, default=20):
    return Durations(default, dict(seconds or {}), ("1",), "2026-12-01", "2026-12-01")


def commands(metadata, index, count, gated=frozenset(), durations=None):
    return shard_commands(plan_shards(metadata, count, durations or weights(), set(gated)), index)


def workspace(packages: dict) -> dict:
    """The `cargo metadata` of a workspace.

    `packages` maps a package name to its dependencies, as (name, kind,
    rename) with kind None, "dev" or "build", and its targets, as (kind, name).
    """
    return {
        "packages": [{
            "id": name, "name": name,
            "targets": [{"kind": [kind], "name": target} for kind, target in spec["targets"]],
            "dependencies": [
                {"name": dependency, "kind": kind, "rename": rename}
                for dependency, kind, rename in spec.get("deps", [])
            ],
        } for name, spec in packages.items()],
        "workspace_members": list(packages),
    }


def base_commands(metadata: dict) -> list[list[str]]:
    """Every command the workspace's targets need, written out as the base
    script built them: one ordinary command a target and, for a key of
    IGNORED, its --ignored command."""
    expected = []
    for package in metadata["packages"]:
        if package["id"] not in metadata["workspace_members"]:
            continue
        for target in package["targets"]:
            kind, name = target["kind"][0], target["name"]
            if kind == "custom-build":
                continue
            command = ["cargo", "test", "--locked", "-p", package["name"], f"--{kind}"] + ([] if kind == "lib" else [name])
            expected.append(command + ["--", "--nocapture"])
            if (package["name"], kind, name) in IGNORED:
                profile = ["--profile", "scale-test"] if (package["name"], kind, name) == COMPACT_SCALE else []
                expected.append(
                    command + profile + ["--", "--ignored", "--nocapture"] + IGNORED[package["name"], kind, name]
                )
    return expected


def ordinary_prefix(command: list[str]) -> list[str]:
    """An --ignored command's cargo arguments without those its selection adds: its target's ordinary ones."""
    prefix = command[:command.index("--")]
    for arguments in IGNORED_CARGO_ARGUMENTS.values():
        if prefix[-len(arguments):] == arguments:
            prefix = prefix[:-len(arguments)]
    return prefix


def ended(status: int = 0, output: str = "", effect=None, quiet: bool = False) -> types.SimpleNamespace:
    """What a command the runner starts does: print, act on its environment, end with a status.

    Under --prebuilt the harness puts cargo's `Running` line, naming the
    recorded binary, before the output of a command that has none (see
    announced()); `quiet` leaves it out, as a cargo told to be quiet does.
    """
    return types.SimpleNamespace(returncode=status, output=output, effect=effect, quiet=quiet)


def announced(metadata: dict, command: list[str], environment: dict, result):
    """The result of a --prebuilt shard's command, with the line cargo prints
    before it starts the command's test binary: the recorded one, unless the
    command's own output already names one or the command is quiet."""
    output = result.output if isinstance(getattr(result, "output", None), str) else ""
    if "RUSTC_WRAPPER" not in environment or getattr(result, "quiet", False) is True or "     Running " in output:
        return result
    try:
        binaries = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))["binaries"]
    except (OSError, ValueError, KeyError):
        return result
    package, kind = command[4], command[5][2:]
    name = command[6] if kind != "lib" else next(
        target["name"] for candidate in metadata["packages"] if candidate["name"] == package
        for target in candidate["targets"] if target["kind"] == ["lib"])
    binary = binaries.get(f"{package}::{kind}::{name} {'ignored' if '--ignored' in command else 'ordinary'}")
    if not isinstance(binary, str) or "/deps/" not in binary:
        return result
    return types.SimpleNamespace(returncode=result.returncode, effect=getattr(result, "effect", None),
                                 output=f"     Running tests/{name}.rs ({binary})\n" + output)


# The binary the fixture's build leaves for its `new_contract` test: what cargo says it started for that command.
CONTRACT_BINARY = "target/debug/deps/new_contract-test0123456789abcdef"


def libtest_failure(*failed: str, passed: int = 3, ignored: int = 0, before: str = "",
                    binary: str = CONTRACT_BINARY) -> str:
    """What `cargo test -- --nocapture` prints when its binary ran to its end and these tests failed."""
    lines = [f"     Running tests/new_contract.rs ({binary})", "",
             f"running {passed + len(failed) + ignored} tests"]
    lines += [f"test passes_{number} ... ok" for number in range(passed)]
    lines += [f"test {name} ... FAILED" for name in failed]
    if before:
        lines.append(before)
    lines += ["", "failures:", "", "failures:"] + [f"    {name}" for name in failed] + [
        "", f"test result: FAILED. {passed} passed; {len(failed)} failed; {ignored} ignored; 0 measured; 0 filtered out;"
        " finished in 1.50s", "", "error: test failed, to rerun pass `-p core --test test`", ""]
    return "\n".join(lines)


def libtest_pass(passed: int = 1, filtered: int = 7) -> str:
    return (f"\nrunning {passed} test{'s' * (passed != 1)}\n" + "test it ... ok\n" * passed
            + f"\ntest result: ok. {passed} passed; 0 failed; 0 ignored; 0 measured; {filtered} filtered out;"
            " finished in 0.25s\n\n")


class FakeProcess:
    """A process the runner started: it has printed into the file it was given, and it has ended."""

    pid = 4242

    def __init__(self, result, command: list[str], options: dict) -> None:
        self.returncode = result.returncode
        effect = getattr(result, "effect", None)
        if callable(effect):
            effect(command, options["env"])
        output = getattr(result, "output", "")
        if isinstance(output, str):
            options["stdout"].write(output.encode("utf-8"))
            options["stdout"].flush()

    def wait(self, timeout=None) -> int:
        return self.returncode

    def poll(self) -> int:
        return self.returncode


def ran(shards) -> Counter:
    """How often each target's ordinary command runs: (package, kind, name), the name empty for a library."""
    return Counter(
        (command[4], command[5][2:], "" if command[5] == "--lib" else command[6])
        for shard in shards for command in shard if "--ignored" not in command
    )


def durations_document(seconds=None, default=20):
    return {
        "default_seconds": default,
        "measured": {"first": "2026-12-01", "last": "2026-12-02", "logs": 1, "runs": ["1"]},
        "seconds": dict(seconds or {}),
    }


@contextlib.contextmanager
def shard_environment(metadata, gated=FIXTURE_GATED, durations=None, summary=False, environment=None):
    """Run `main` against a metadata fixture, with the data files and the checkout's root in a temporary directory.

    `run` is called for every command of a shard, with the command and the
    options the runner starts it with, and returns what the command does (see
    ended()); `tool` is called for cargo's own work (a build, a fetch).
    """
    with tempfile.TemporaryDirectory() as directory:
        durations_path = Path(directory) / "durations.json"
        if durations is not None:
            durations_path.write_text(durations if isinstance(durations, str) else json.dumps(durations), encoding="utf-8")
        gated_path = Path(directory) / "gated.txt"
        gated_path.write_text(gated, encoding="utf-8")
        # Not under GitHub Actions unless a test says so, wherever these tests themselves run.
        environment = {"GITHUB_RUN_ID": "77", "GITHUB_ACTIONS": ""} | (environment or {})
        if summary:
            environment["GITHUB_STEP_SUMMARY"] = str(Path(directory) / "summary.md")
        output = io.StringIO()
        root = Path(directory) / "checkout"
        root.mkdir()

        # What `git status` says of the checkout's tracked files: nothing changed, until a test says otherwise.
        checkout = types.SimpleNamespace(changes="", tree=FIXTURE_TREE)

        def answer(command, **options):
            if command[:2] == ["cargo", "metadata"]:
                return json.dumps(metadata)
            return {
                ("git", "rev-parse", "HEAD^{tree}"): checkout.tree + "\n",
                ("git", "status", "--porcelain", "--untracked-files=no"): checkout.changes,
                ("rustc", "-vV"): FIXTURE_COMPILER + "\n",
            }[tuple(command)]

        run = mock.Mock(return_value=ended())
        with (
            mock.patch.dict("os.environ", environment),
            mock.patch.object(runner, "DURATIONS_PATH", durations_path),
            mock.patch.object(runner, "GATED_LIST_PATH", gated_path),
            mock.patch.object(runner, "ROOT", root),
            mock.patch.object(runner, "PREBUILT_PATH", root / "target" / "prism-test-binaries.json"),
            mock.patch.object(runner.subprocess, "check_output", side_effect=answer) as check_output,
            mock.patch.object(runner.subprocess, "run", return_value=mock.Mock(returncode=0, stdout=b"")) as tool,
            mock.patch.object(runner.subprocess, "Popen", side_effect=lambda command, **options: FakeProcess(
                announced(metadata, command, options["env"], run(command, **options)), command, options)),
            contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()),
        ):
            if not summary:
                os.environ.pop("GITHUB_STEP_SUMMARY", None)
            yield mock.Mock(
                run=run, tool=tool, check_output=check_output, output=output, durations=durations_path,
                summary=Path(directory) / "summary.md", directory=Path(directory), root=root, checkout=checkout,
            )


def cargo_messages(metadata: dict, root: Path, command: list[str]) -> bytes:
    """The JSON messages of one `cargo test --no-run` build command, with the files cargo would have left.

    A library gives an rlib and a test binary, a binary the program and a
    test binary, a test or bench a test binary, an example the program.
    """
    if command[1] != "test":
        return b""
    package = next(package for package in metadata["packages"] if package["name"] == command[command.index("-p") + 1])
    profile = command[command.index("--profile") + 1] if "--profile" in command else "debug"
    only = command[command.index("--test") + 1] if "--test" in command else None
    lines = ["not a message"]

    def artifact(target: dict, test: bool, executable: str | None) -> None:
        if executable is not None:
            (root / executable).parent.mkdir(parents=True, exist_ok=True)
            (root / executable).write_text("binary", encoding="utf-8")
            # Built some time ago, each at its own second: what an unpacked archive restores.
            built = 1_600_000_000 + len(list((root / "target").rglob("*")))
            os.utime(root / executable, (built, built))
        lines.append(json.dumps({
            "reason": "compiler-artifact", "package_id": package["id"], "profile": {"test": test},
            "target": {"kind": target["kind"], "name": target["name"]},
            "executable": None if executable is None else str(root / executable),
        }))

    for target in package["targets"]:
        kind, name = target["kind"][0], target["name"]
        if kind == "custom-build" or (only is not None and name != only and kind != "bin"):
            continue
        harness = f"target/{profile}/deps/{name.replace('-', '_')}-{kind}0123456789abcdef"
        if kind == "lib":
            # A library is a file other targets link, and no program.
            library = root / f"target/{profile}/deps/lib{name}-lib0123456789abcdef.rlib"
            library.parent.mkdir(parents=True, exist_ok=True)
            library.write_text("library", encoding="utf-8")
            built = 1_600_000_000 + len(list((root / "target").rglob("*")))
            os.utime(library, (built, built))
            artifact(target, False, None)
        if kind == "bin":
            artifact(target, False, f"target/{profile}/{name}")
        if kind == "example":
            artifact(target, False, f"target/{profile}/examples/{name}")
        elif only is None or kind != "bin":
            artifact(target, True, harness)
    lines.append(json.dumps({"reason": "build-finished", "success": True}))
    return ("\n".join(lines) + "\n").encode("utf-8")


class RustTestShardTests(unittest.TestCase):
    def test_disjoint_shards_cover_all_targets_and_keep_ignored_runs_with_owner(self):
        metadata = fixture_metadata()
        expected = commands(metadata, 0, 1)
        shards = [commands(metadata, i, 4) for i in range(4)]
        self.assertCountEqual([cmd for shard in shards for cmd in shard], expected)
        ordinary = [cmd for cmd in expected if "--ignored" not in cmd]
        self.assertEqual(len(ordinary), 12)
        self.assertEqual(len({tuple(cmd) for cmd in ordinary}), 12)
        self.assertEqual(len(expected) - len(ordinary), len(IGNORED))
        for shard in shards:
            for command in shard:
                if "--ignored" in command:
                    # The optimized scale invocation belongs to the same target
                    # as its ordinary debug run; profile is not target identity.
                    self.assertIn(ordinary_prefix(command) + ["--", "--nocapture"], shard)
        scale = [cmd for cmd in expected if COMPACT_SCALE[2] in cmd]
        self.assertEqual(len(scale), 2)
        self.assertNotIn("--profile", scale[0])
        self.assertNotIn("--ignored", scale[0])
        self.assertEqual(scale[1], scale[0][:-2] + [
            "--profile", "scale-test", "--", "--ignored", "--nocapture", "--test-threads=1",
        ])
        # The shipped profile, with its thin LTO, builds none of the shards' commands.
        self.assertFalse([cmd for cmd in expected if "--release" in cmd])
        admission = next(cmd for cmd in expected if "--exact" in cmd)
        self.assertEqual(admission[-1], next(iter(IGNORED.values()))[-1])
        metadata["packages"].reverse()
        for package in metadata["packages"]:
            package["targets"].reverse()
        self.assertEqual(shards, [commands(metadata, i, 4) for i in range(4)])

    def test_every_target_from_metadata_runs_in_exactly_one_shard(self):
        # Packages of every relation to one another, targets of every kind,
        # weights from zero to heavy and none at all, and a gated list that
        # names one target: none of it decides whether a target runs.
        kinds = lambda name: [("lib", name.replace("-", "_")), ("bin", name), ("test", "cases"), ("example", "demo"), ("bench", "speed")]
        metadata = workspace({
            "qbit-prism-test-gate": {"targets": [("lib", "qbit_prism_test_gate"), ("test", "process")]},
            "uses-gate": {"deps": [("qbit-prism-test-gate", "dev", None)], "targets": kinds("uses-gate")},
            "apart": {"targets": kinds("apart")},
            "beside": {"deps": [("apart", None, "other-name"), ("outside-the-workspace", "dev", None)], "targets": kinds("beside")},
            "qbit-prism-server": {"targets": [(kind, name) for _, kind, name in IGNORED] + [("test", "unlisted")]},
        })
        metadata["packages"].append({"id": "outside", "name": "outside-the-workspace", "targets": [{"kind": ["lib"], "name": "outside"}]})
        targets = workspace_targets(metadata)
        self.assertEqual(len(targets), 2 + 5 + 5 + 5 + len(IGNORED) + 1)
        durations = weights({
            ("apart", "test", "cases"): 0, ("uses-gate", "lib", "uses_gate"): 900, ("beside", "bench", "speed"): 450,
            ("apart", "bin", "apart"): 3, ("qbit-prism-server", "test", "unlisted"): 0.4,
        }, default=7)
        gated = {("uses-gate", "cases")}
        for count in range(1, 8):
            with self.subTest(count=count):
                plan = plan_shards(metadata, count, durations, gated)
                self.assertEqual(Counter(target for shard in plan.shards for target in shard), Counter(targets))
                shards = [shard_commands(plan, index) for index in range(count) if plan.shards[index]]
                self.assertEqual(ran(shards), Counter(
                    (package, kind, "" if kind == "lib" else name) for package, kind, name in targets
                ))
        # With more shards than targets some shard is empty, and asking for it is an error.
        with self.assertRaisesRegex(ValueError, "no targets"):
            shard_commands(plan_shards(metadata, len(targets) + 1, durations, gated), len(targets))

    def test_the_shards_together_run_the_commands_of_every_target_and_no_other(self):
        # Compared with every command written out from the metadata as the
        # base script built them, so a target dropped for any reason shows.
        kinds = lambda name: [("lib", name.replace("-", "_")), ("bin", name), ("test", "cases")]
        metadata = workspace({
            "qbit-prism-test-gate": {"targets": [("lib", "qbit_prism_test_gate")]},
            "apart": {"targets": kinds("apart") + [("custom-build", "build-script-build")]},
            "uses-gate": {"deps": [("qbit-prism-test-gate", None, None)], "targets": kinds("uses-gate")},
            "qbit-prism-server": {"targets": [(kind, name) for _, kind, name in IGNORED] + [("test", "zz_last")]},
        })
        expected = base_commands(metadata)
        self.assertEqual(len(expected), 1 + 3 + 3 + 2 * len(IGNORED) + 1)
        for count, durations, gated in [
            (4, weights(), set()),
            (4, weights({("apart", "lib", "apart"): 0, ("apart", "test", "cases"): 0}), set()),
            (3, weights({("uses-gate", "test", "cases"): 600}), {("uses-gate", "cases")}),
            (2, weights({target: 5 for target in IGNORED}), {("qbit-prism-server", "zz_last")}),
            (1, weights(), {("apart", "apart")}),
        ]:
            with self.subTest(count=count, gated=gated):
                plan = plan_shards(metadata, count, durations, gated)
                shards = [shard_commands(plan, index) for index in range(count)]
                self.assertEqual(
                    sorted(command for shard in shards for command in shard), sorted(expected),
                )
                for index, shard in enumerate(shards):
                    # Name order, with an --ignored command right after its ordinary one.
                    ordinary = [command for command in shard if "--ignored" not in command]
                    self.assertEqual(
                        [(command[4], command[5][2:], "" if command[5] == "--lib" else command[6]) for command in ordinary],
                        [(package, kind, "" if kind == "lib" else name) for package, kind, name in plan.shards[index]],
                    )
                    self.assertEqual(plan.shards[index], sorted(plan.shards[index]))
                    for position, command in enumerate(shard):
                        if "--ignored" in command:
                            self.assertEqual(shard[position - 1], ordinary_prefix(command) + ["--", "--nocapture"])

    def test_every_target_named_in_the_gated_list_runs_in_exactly_one_shard(self):
        listed = [f"case_{index:02}" for index in range(9)] + ["hyphen-ated"]
        metadata = workspace({
            "app": {"targets": [("lib", "app"), ("bin", "app")] + [("test", name) for name in listed + ["unlisted"]]},
        })
        # The gated list names the crate, which spells a hyphen as an
        # underscore and is the same for a library and a binary of one name.
        gated = {("app", name.replace("-", "_")) for name in listed} | {("app", "app")}
        shards = [commands(metadata, i, 4, gated) for i in range(4)]
        self.assertEqual(ran(shards), Counter(
            [("app", "test", name) for name in listed + ["unlisted"]] + [("app", "lib", ""), ("app", "bin", "app")]
        ))
        # A line that names a binary no target builds is stale: an error
        # before anything runs, in the dry run too.
        with self.assertRaisesRegex(ValueError, "no workspace target: app::renamed, other::cases"):
            plan_shards(metadata, 4, weights(), gated | {("app", "renamed"), ("other", "cases")})
        # So is a list that is unsorted, repeats a line or is empty: the list
        # is read before the first command.
        for name, text in {
            "a stale line": "app::renamed::a_case\n",
            "unsorted": "app::case_01::b\napp::case_00::a\n",
            "a repeated line": "app::case_00::a\napp::case_00::a\n",
            "empty": "# nothing listed\n",
        }.items():
            with self.subTest(case=name), shard_environment(metadata, gated=text, durations=durations_document()) as shard:
                for arguments in ([], ["--dry-run"]):
                    with self.assertRaises(SystemExit) as stopped:
                        main(["--shard-index", "0", "--shard-count", "1"] + arguments)
                    self.assertEqual(stopped.exception.code, 2)
                self.assertEqual(shard.run.call_count, 0)
                self.assertNotIn("cargo test", shard.output.getvalue())

    def test_heavy_targets_spread_across_shards_and_loads_stay_balanced(self):
        # Round-robin over the sorted list put the server lib,
        # compact_runtime_scale and live_regtest on one shard (#647).
        durations = load_durations(DURATIONS_PATH)
        count = 4
        heaviest = sorted(durations.seconds, key=lambda target: (-durations.seconds[target], target))[:count]
        packages = {}
        for package, kind, name in list(durations.seconds) + [("qbit-prism-server", "test", f"new_{i}") for i in range(5)]:
            packages.setdefault(package, []).append({"kind": [kind], "name": name})
        metadata = {
            "packages": [{"id": name, "name": name, "targets": targets} for name, targets in packages.items()],
            "workspace_members": list(packages),
        }
        targets = workspace_targets(metadata)
        plan = plan_shards(metadata, count, durations, set())
        owners = {target: index for index, shard in enumerate(plan.shards) for target in shard}
        self.assertCountEqual(owners, targets)
        self.assertEqual(len({owners[target] for target in heaviest}), count)
        loads = [sum(durations.weight(target) for target in shard) for shard in plan.shards]
        self.assertEqual(loads, plan.loads)
        # Longest first to the lightest shard: no shard is more than one
        # target heavier than another.
        self.assertLessEqual(max(loads) - min(loads), max(durations.seconds.values()))
        self.assertEqual(durations.weight(("qbit-prism-server", "test", "new_0")), durations.default)
        # A shard runs its targets by name, the order every measured run
        # used: live_regtest's timing-sensitive tests ran slower in the two
        # runs that put it first in its shard.
        for index, shard in enumerate(plan.shards):
            self.assertEqual(shard, sorted(shard))
            ordinary = [command for command in shard_commands(plan, index) if "--ignored" not in command]
            self.assertEqual(
                [(command[4], command[5][2:], command[6]) for command in ordinary],
                [(package, kind, "--" if kind == "lib" else name) for package, kind, name in shard],
            )
        self.assertNotEqual(plan.shards[owners[heaviest[0]]][0], heaviest[0])
        self.assertLessEqual(
            max(loads) - min(loads), 0.1 * sum(loads) / count,
            "the checked-in weights no longer balance: refresh them",
        )

    def test_local_database_mode_selects_the_same_ignored_contracts(self):
        script = NATIVE_SCRIPT.read_text(encoding="utf-8").replace("\\\n", " ")
        database = script.split("\n  database)\n", 1)[1].split("\n    ;;", 1)[0]
        local = [shlex.split(line)[1:] for line in database.splitlines() if "--ignored" in line]
        ci = [cmd for cmd in commands(fixture_metadata(), 0, 1) if "--ignored" in cmd]
        self.assertEqual(len(ci), len(IGNORED))
        self.assertCountEqual(local, ci)
        # Neither builds the scale cases with the shipped profile, and the
        # profile both name is the one Cargo.toml defines: optimized as
        # release is, with neither its thin LTO nor its single codegen unit.
        self.assertFalse([cmd for cmd in local + ci if "--release" in cmd])
        scale = [cmd for cmd in local if COMPACT_SCALE[2] in cmd]
        self.assertEqual(len(scale), 1)
        self.assertEqual(scale[0][scale[0].index("--profile"):][:2], ["--profile", "scale-test"])
        self.assertEqual(SCALE_PROFILE, ["--profile", "scale-test"])
        manifest = CARGO_MANIFEST.read_text(encoding="utf-8")
        profiles = dict(re.findall(r"^\[profile\.([a-z-]+)\]\n((?:[a-z-]+ = .*\n)+)", manifest, flags=re.MULTILINE))
        self.assertEqual(profiles["scale-test"], 'inherits = "release"\nlto = false\ncodegen-units = 16\n')
        self.assertEqual(profiles["release"], 'lto = "thin"\ncodegen-units = 1\n')

    def test_bad_coordinates_empty_and_unknown_targets_fail_closed(self):
        for index, count in [(-1, 4), (4, 4), (0, 0), (0, -1), (12, 13)]:
            with self.subTest(index=index, count=count), self.assertRaises(ValueError):
                commands(fixture_metadata(), index, count)
        with self.assertRaises(ValueError):
            commands({"packages": [], "workspace_members": []}, 0, 1)
        metadata = fixture_metadata()
        metadata["packages"][0]["targets"][0]["kind"] = ["unknown"]
        with self.assertRaises(ValueError):
            workspace_targets(metadata)
        for arguments in (["--shard-index", "0"], ["--shard-count", "4"], [], ["--refresh-durations", "log", "--dry-run"],
                          ["--refresh-durations", "log", "--shard-index", "0", "--shard-count", "4"]):
            with self.subTest(arguments=arguments), shard_environment(fixture_metadata()) as shard:
                with self.assertRaises(SystemExit) as stopped:
                    main(arguments)
                self.assertEqual(stopped.exception.code, 2)
                self.assertEqual(shard.run.call_count, 0)

    def test_dry_run_and_execution_use_identical_commands(self):
        metadata = fixture_metadata()
        expected = commands(metadata, 2, 4, {("core", "test")})
        for dry_run in [True, False]:
            with shard_environment(metadata, durations=durations_document()) as shard:
                args = ["--shard-index", "2", "--shard-count", "4"]
                self.assertEqual(main(args + (["--dry-run"] if dry_run else [])), 0)
                self.assertEqual([call.args[0] for call in shard.run.call_args_list], [] if dry_run else expected)
                printed = [line for line in shard.output.getvalue().splitlines() if line.startswith("cargo ")]
                self.assertEqual(printed, [shlex.join(command) for command in expected])

    def test_the_dry_run_says_what_is_measured_and_what_is_defaulted(self):
        metadata = workspace({
            "app": {"targets": [("test", "measured"), ("test", "new")]},
            "apart": {"targets": [("lib", "apart")]},
        })
        document = durations_document({"app::test::measured": 300, "app::test::gone": 5}, default=40)
        document["spread"] = {"app::test::measured": {"fastest": 200, "slowest": 610, "samples": 7}}
        with shard_environment(metadata, gated="app::measured::a_case\n", durations=document) as shard:
            self.assertEqual(main(["--shard-index", "0", "--shard-count", "1", "--dry-run"]), 0)
            printed = shard.output.getvalue().splitlines()
        self.assertEqual(printed[:2], [
            "# shard 0 of 1: 3 of 3 targets, predicted 380 s", "# predicted seconds per shard: 380; spread 0",
        ])
        self.assertTrue(printed[2].startswith("# weights: ") and "2026-12-01 to 2026-12-02 in runs 1" in printed[2])
        self.assertEqual(printed[3:], [
            "# 2 of this shard's targets have no measurement and weigh the default 40 s",
            "# this shard's targets and their seconds:",
            "#   apart::lib::apart: 40 s (default, not measured)",
            "#   app::test::measured: 300 s (measured, 200 to 610 s over 7 samples)",
            "#   app::test::new: 40 s (default, not measured)",
            "cargo test --locked -p apart --lib -- --nocapture",
            "cargo test --locked -p app --test measured -- --nocapture",
            "cargo test --locked -p app --test new -- --nocapture",
        ])

    def test_job_summary_records_each_command_duration_even_on_failure(self):
        metadata = fixture_metadata()
        expected = commands(metadata, 2, 4, {("core", "test")})
        self.assertGreater(len(expected), 2)
        results = ["passed", "failed"] + ["passed"] * (len(expected) - 2)
        with shard_environment(metadata, durations=durations_document(), summary=True) as shard:
            shard.run.side_effect = [mock.Mock(returncode=101 * (result == "failed")) for result in results]
            self.assertEqual(main(["--shard-index", "2", "--shard-count", "4"]), 101)
            first = shard.summary.read_text(encoding="utf-8")
            self.assertEqual(main(["--shard-index", "2", "--shard-count", "4", "--dry-run"]), 0)
            self.assertEqual(shard.summary.read_text(encoding="utf-8"), first)
        lines = first.splitlines()
        table = lines.index("| Command | Seconds | Result |")
        self.assertEqual(lines[table + 1], "| --- | ---: | --- |")
        rows = lines[table + 2:table + 2 + len(expected)]
        for row, command, result in zip(rows, expected, results, strict=True):
            self.assertRegex(row, rf"^\| `{re.escape(shlex.join(command))}` \| \d+ \| {result} \|$")
        self.assertIn(f"failed with status 101: {shlex.join(expected[1])}", lines)
        self.assertFalse(any("left to" in line for line in lines))
        self.assertTrue(any(line.startswith("predicted seconds per shard: ") for line in lines))

    def test_a_failing_target_does_not_stop_the_shard(self):
        metadata = fixture_metadata()
        expected = commands(metadata, 0, 1, {("core", "test")})
        self.assertGreater(len(expected), 8)
        for statuses, exit_status in [
            ({2: 101, 5: 3}, 101), ({5: 3, 6: 101}, 3), ({len(expected) - 1: 7}, 7), ({0: 9}, 9),
            ({1: -9, 4: 5}, 1), ({}, 0),
        ]:
            with self.subTest(statuses=statuses), shard_environment(metadata, durations=durations_document()) as shard:
                shard.run.side_effect = [mock.Mock(returncode=statuses.get(index, 0)) for index in range(len(expected))]
                self.assertEqual(main(["--shard-index", "0", "--shard-count", "1"]), exit_status)
                self.assertEqual([call.args[0] for call in shard.run.call_args_list], expected)
                printed = shard.output.getvalue().splitlines()
            durations = [DURATION_LINE.fullmatch(line) for line in printed if line.startswith("rust-test-shard-duration:")]
            self.assertEqual(
                [matched[1] for matched in durations],
                ["failed" if index in statuses else "passed" for index in range(len(expected))],
            )
            closing = printed[printed.index(next(line for line in printed if line.startswith("rust-test-shard: shard 0 took"))):]
            self.assertTrue(closing[0].endswith(f"{len(statuses)} failed"), closing[0])
            self.assertEqual(closing[1:1 + len(statuses)], [
                f"rust-test-shard: failed with status {status}: {shlex.join(expected[index])}"
                for index, status in sorted(statuses.items())
            ])
            # These commands printed nothing: no test binary named a failed
            # test, so each failure stands and nothing was run again.
            rest = closing[1 + len(statuses):]
            self.assertEqual(len(rest), len(statuses) + bool(statuses))
            for line in rest[:-1]:
                self.assertTrue(line.startswith("rust-test-shard: NOT RETRIED "), line)
            if statuses:
                self.assertEqual(rest[-1], f"rust-test-shard: the shard fails: {len(statuses)} failures stand")

    def test_a_cargo_metadata_failure_ends_the_run_at_once(self):
        with shard_environment(fixture_metadata(), durations=durations_document()) as shard:
            shard.check_output.side_effect = subprocess.CalledProcessError(101, ["cargo"])
            self.assertEqual(main(["--shard-index", "0", "--shard-count", "1"]), 101)
            self.assertEqual(shard.run.call_count, 0)
            self.assertEqual(main(["--refresh-durations", str(shard.directory / "log")]), 101)
            self.assertEqual(json.loads(shard.durations.read_text(encoding="utf-8")), durations_document())

    def test_a_missing_or_malformed_durations_file_is_an_error(self):
        good = durations_document({"core::test::test": 30})
        cases = {
            "missing": None,
            "not JSON": "{",
            "not UTF-8": b"\xff\xfe",
            "a list": [],
            "no default": {name: value for name, value in good.items() if name != "default_seconds"},
            "no seconds": {name: value for name, value in good.items() if name != "seconds"},
            "no measured": {name: value for name, value in good.items() if name != "measured"},
            "no runs": good | {"measured": good["measured"] | {"runs": []}},
            "a bad date": good | {"measured": good["measured"] | {"first": "yesterday"}},
            "a text default": good | {"default_seconds": "20"},
            "a true default": good | {"default_seconds": True},
            "a zero default": good | {"default_seconds": 0},
            "a negative weight": good | {"seconds": {"core::test::test": -1}},
            "a null weight": good | {"seconds": {"core::test::test": None}},
            "a bad key": good | {"seconds": {"core::test": 5}},
            "a bad kind": good | {"seconds": {"core::unit::test": 5}},
            "seconds as a list": good | {"seconds": [5]},
            "an infinite weight": json.dumps(good).replace("30", "Infinity"),
            "a weight that is not a number": json.dumps(good).replace("30", "NaN"),
            "a spread that is a list": good | {"spread": []},
            "a spread of an unweighed target": good | {"spread": {"core::lib::lib": {"fastest": 1, "slowest": 90, "samples": 3}}},
            "a spread without its samples": good | {"spread": {"core::test::test": {"fastest": 1, "slowest": 90}}},
            "a spread of one sample": good | {"spread": {"core::test::test": {"fastest": 1, "slowest": 90, "samples": 1}}},
            "a spread with a text sample": good | {"spread": {"core::test::test": {"fastest": "1", "slowest": 90, "samples": 3}}},
            "a weight outside its spread": good | {"spread": {"core::test::test": {"fastest": 40, "slowest": 90, "samples": 3}}},
            "a repeated key": json.dumps(good).replace('"core::test::test": 30', '"core::test::test": 30, "core::test::test": 31'),
        }
        for name, document in cases.items():
            with self.subTest(case=name), shard_environment(fixture_metadata()) as shard:
                if isinstance(document, bytes):
                    shard.durations.write_bytes(document)
                elif document is not None:
                    shard.durations.write_text(document if isinstance(document, str) else json.dumps(document), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "durations"):
                    load_durations(shard.durations)
                for arguments in ([], ["--dry-run"]):
                    with self.assertRaises(SystemExit) as stopped:
                        main(["--shard-index", "0", "--shard-count", "1"] + arguments)
                    self.assertEqual(stopped.exception.code, 2)
                self.assertEqual(shard.run.call_count, 0)
                self.assertNotIn("cargo test", shard.output.getvalue())
        with shard_environment(fixture_metadata(), durations=good | {"seconds": {"core::test::test": 0}}) as shard:
            loaded = load_durations(shard.durations)
        self.assertEqual(loaded.weight(("core", "test", "test")), 0)
        self.assertEqual(loaded.weight(("core", "lib", "lib")), 20)
        self.assertEqual((loaded.runs, loaded.first, loaded.last), (("1",), "2026-12-01", "2026-12-02"))
        self.assertEqual(loaded.spread, {})
        spread = {"core::test::test": {"fastest": 12, "slowest": 95, "samples": 4}}
        with shard_environment(fixture_metadata(), durations=good | {"spread": spread}) as shard:
            self.assertEqual(load_durations(shard.durations).spread, {("core", "test", "test"): (12, 95, 4)})

    def test_the_checked_in_durations_name_their_runs(self):
        durations = load_durations(DURATIONS_PATH)
        document = json.loads(DURATIONS_PATH.read_text(encoding="utf-8"))
        self.assertGreaterEqual(len(durations.runs), 5)
        self.assertEqual(list(document["seconds"]), sorted(document["seconds"]))
        self.assertEqual(document["measured"]["runs"], sorted(document["measured"]["runs"]))
        for target in IGNORED:
            self.assertIn(target, durations.seconds)
        # The refresh writes the spread; the loader accepts what it wrote.
        self.assertEqual(
            {key(target): {"fastest": low, "slowest": high, "samples": count}
             for target, (low, high, count) in durations.spread.items()},
            document["spread"],
        )
        self.assertIn(("qbit-prism-server", "test", "live_regtest"), durations.spread)

    def refresh(self, logs: dict[str, list[str]], metadata=None):
        with tempfile.TemporaryDirectory() as directory:
            paths = []
            for name, lines in logs.items():
                paths.append(Path(directory) / name)
                paths[-1].write_text("".join(f"{line}\n" for line in lines), encoding="utf-8")
            target = Path(directory) / "durations.json"
            report = refresh_durations(paths, metadata or fixture_metadata(), target)
            text = target.read_text(encoding="utf-8")
            reversed_report = refresh_durations(paths[::-1], metadata or fixture_metadata(), target)
            self.assertEqual(target.read_text(encoding="utf-8"), text)
            self.assertEqual(reversed_report, report)
            self.assertEqual(load_durations(target).seconds, {
                tuple(name.split("::")): seconds for name, seconds in json.loads(text)["seconds"].items()
            })
            return json.loads(text), report

    def test_refresh_sums_both_runs_of_a_target_and_drops_unknown_targets(self):
        scale = key(COMPACT_SCALE)
        document, report = self.refresh({
            "a.log": [
                "rust-test-shard-run: run=11 shard=0/2 date=2026-12-03",
                "cargo test --locked -p core --lib -- --nocapture",
                "rust-test-shard-duration: passed 10.4 core::lib::lib ordinary",
                f"rust-test-shard-duration: passed 100.0 {scale} ordinary",
                "test output between the two",
                f"rust-test-shard-duration: passed 40.0 {scale} ignored",
                "rust-test-shard-duration: passed 99.0 core::test::deleted ordinary",
                # A test that ends its output without a newline glues the line to it.
                "test output without an endrust-test-shard-duration: passed 5.0 core::bin::bin ordinary",
                # An --ignored run of a target that has no such selection is not part of its weight.
                "rust-test-shard-duration: passed 500.0 core::bin::bin ignored",
            ],
            "b.log": [
                "rust-test-shard-run: run=12 shard=0/1 date=2026-12-01",
                "rust-test-shard-duration: passed 30.0 core::lib::lib ordinary",
                f"rust-test-shard-duration: passed 120.0 {scale} ordinary",
                f"rust-test-shard-duration: passed 60.0 {scale} ignored",
                "rust-test-shard-duration: passed 98.0 core::test::deleted ordinary",
            ],
            "c.log": [
                "rust-test-shard-run: run=11 shard=1/2 date=2026-12-03",
                "rust-test-shard-duration: passed 20.0 core::lib::lib ordinary",
                f"rust-test-shard-duration: passed 200.0 {scale} ordinary",
                f"rust-test-shard-duration: passed 70.0 {scale} ignored",
                "rust-test-shard-duration: passed 1.0 core::example::example ordinary.",
                "rust-test-shard-duration: passed 1.0 core::example::example ordinary trailing",
                "rust-test-shard-duration: passed fast core::example::example ordinary",
            ],
        })
        # Medians of 10.4, 30 and 20; of 140, 180 and 270; and the one 5.
        self.assertEqual(document["seconds"], {"core::bin::bin": 5, "core::lib::lib": 20, scale: 180})
        self.assertEqual(document["default_seconds"], 20)
        # 140, 180 and 270 s differ by more than a minute; 10.4, 30 and 20 s do not.
        self.assertEqual(document["spread"], {scale: {"fastest": 140, "slowest": 270, "samples": 3}})
        self.assertEqual(document["measured"], {"first": "2026-12-01", "last": "2026-12-03", "logs": 3, "runs": ["11", "12"]})
        self.assertIn("do not edit by hand", document["about"])
        self.assertTrue(report[0].startswith("wrote 3 of 12 workspace targets from 3 logs of 2 runs to "), report[0])
        self.assertEqual(report[1], "dropped 1 targets that no longer exist: core::test::deleted")
        self.assertTrue(report[2].startswith("9 workspace targets have no weight from these logs"), report[2])

    def test_refresh_ignores_the_duration_of_a_failed_command(self):
        scale = key(COMPACT_SCALE)
        header = "rust-test-shard-run: run={} shard=0/1 date=2026-12-03"
        document, report = self.refresh({
            "a.log": [
                header.format(21),
                "rust-test-shard-duration: failed 0.3 core::lib::lib ordinary",
                # The ordinary run passed and the --ignored run died: no sample.
                f"rust-test-shard-duration: passed 100.0 {scale} ordinary",
                f"rust-test-shard-duration: failed 1.0 {scale} ignored",
                "rust-test-shard-duration: failed 2.0 core::bin::bin ordinary",
                "rust-test-shard-duration: passed 8.0 core::test::test ordinary",
            ],
            "b.log": [
                header.format(22),
                "rust-test-shard-duration: passed 50.0 core::lib::lib ordinary",
                # A log cut off before the --ignored run gives no sample either.
                f"rust-test-shard-duration: passed 110.0 {scale} ordinary",
                "rust-test-shard-duration: passed 6.0 core::test::test ordinary",
            ],
            "c.log": [
                header.format(23),
                f"rust-test-shard-duration: passed 120.0 {scale} ordinary",
                f"rust-test-shard-duration: passed 30.0 {scale} ignored",
            ],
        })
        self.assertEqual(document["seconds"], {"core::lib::lib": 50, "core::test::test": 7, scale: 150})
        self.assertEqual(len(report), 2)
        self.assertTrue(report[1].startswith(
            "9 workspace targets have no weight from these logs and weigh the default: "
        ), report[1])
        self.assertIn(" core::bin::bin (only failed or incomplete runs)", report[1])
        self.assertNotIn("core::lib::lib", report[1])

    def test_refresh_says_whether_the_seconds_hold_builds(self):
        def log(run, shard, count, prebuilt):
            lines = [f"rust-test-shard-run: run={run} shard={shard}/{count} date=2026-12-03"]
            if prebuilt:
                lines.append("rust-test-shard: running the test binaries recorded in target/prism-test-binaries.json,"
                             " built from tree 4b825dc6; 3735 entries of target/debug share one modification time, and"
                             " nothing is compiled in this shard")
            return lines + [f"rust-test-shard-duration: passed 5.0 core::{'lib::lib' if shard == 0 else 'bin::bin'} ordinary"]

        together = "the ordinary and the --ignored command together, "
        for name, logs, said in [
            ("every shard built", {"a.log": log(7, 0, 2, False), "b.log": log(7, 1, 2, False)}, "builds included, as"),
            ("no shard built", {"a.log": log(7, 0, 2, True), "b.log": log(7, 1, 2, True)},
             "with no build in them (the shards ran test binaries built once), as"),
            ("one run of each", {"a.log": log(7, 0, 1, True), "b.log": log(8, 0, 2, False), "c.log": log(8, 1, 2, False)},
             "builds included in 2 of the 3 logs (the other shards ran test binaries built once), as"),
        ]:
            with self.subTest(case=name):
                document, _ = self.refresh(logs)
                self.assertIn(together + said + " the median over the shard logs", document["about"])
        # The line looked for is the one a shard prints: its log, read back.
        for prebuilt, said in [(True, "with no build in them"), (False, "builds included, as")]:
            with self.subTest(prebuilt=prebuilt), tempfile.TemporaryDirectory() as directory:
                printed = Shard({}, prebuilt=prebuilt).printed
                self.assertEqual(sum(line.startswith(runner.PREBUILT_NOTICE) for line in printed.splitlines()), prebuilt)
                log_path = Path(directory) / "shard.log"
                log_path.write_text(printed, encoding="utf-8")
                refresh_durations([log_path], fixture_metadata(), Path(directory) / "durations.json")
                about = json.loads((Path(directory) / "durations.json").read_text(encoding="utf-8"))["about"]
                self.assertIn(together + said, about)

    def test_refresh_refuses_logs_that_cannot_be_attributed_or_measure_nothing(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "durations.json"
            target.write_text("kept", encoding="utf-8")
            log = Path(directory) / "shard.log"
            for lines, message in [
                (["rust-test-shard-duration: passed 5.0 core::lib::lib ordinary"], "does not say which run"),
                (["rust-test-shard-run: run=1 shard=0/1 date=2026-12-03"], "no passed duration"),
                (["rust-test-shard-run: run=1 shard=0/1 date=2026-12-03",
                  "rust-test-shard-duration: failed 5.0 core::lib::lib ordinary"], "no passed duration"),
                (["rust-test-shard-run: run=1 shard=0/1 date=2026-12-03",
                  "rust-test-shard-duration: passed 5.0 core::test::deleted ordinary"], "no passed duration"),
                (["rust-test-shard-run: run=1 shard=0/1 date=2026-12-03",
                  "rust-test-shard-run: run=2 shard=0/1 date=2026-12-03",
                  "rust-test-shard-duration: passed 5.0 core::lib::lib ordinary"], "one shard at a time"),
                (["rust-test-shard-run: run=1 shard=4/4 date=2026-12-03",
                  "rust-test-shard-duration: passed 5.0 core::lib::lib ordinary"], "shard 4 of 4"),
            ]:
                log.write_text("".join(f"{line}\n" for line in lines), encoding="utf-8")
                with self.subTest(lines=lines), self.assertRaisesRegex(ValueError, message):
                    refresh_durations([log], fixture_metadata(), target)
                self.assertEqual(target.read_text(encoding="utf-8"), "kept")
            with self.assertRaisesRegex(ValueError, "cannot read the shard log"):
                refresh_durations([Path(directory) / "absent.log"], fixture_metadata(), target)
            self.assertEqual(target.read_text(encoding="utf-8"), "kept")

    def test_refresh_refuses_logs_that_do_not_cover_every_shard_of_a_run(self):
        # The file is rewritten whole: from the logs of two of four shards the
        # heavy target of a third would silently weigh the default.
        def log(run, shard, count, *targets):
            return [f"rust-test-shard-run: run={run} shard={shard}/{count} date=2026-12-03"] + [
                f"rust-test-shard-duration: passed 5.0 {target} ordinary" for target in targets
            ]
        cases = {
            "two of four shards": (
                {"a.log": log(7, 0, 4, "core::lib::lib"), "b.log": log(7, 2, 4, "core::bin::bin")},
                "do not cover run 7: of its 4 shards, 1 and 3 missing",
            ),
            "one run whole, another in part": (
                {"a.log": log(7, 0, 1, "core::lib::lib"), "b.log": log(8, 1, 2, "core::bin::bin")},
                "do not cover run 8: of its 2 shards, 0 missing",
            ),
            "one shard twice": (
                {"a.log": log(7, 0, 2, "core::lib::lib"), "b.log": log(7, 0, 2, "core::lib::lib"),
                 "c.log": log(7, 1, 2, "core::bin::bin")},
                "are both shard 0 of run 7",
            ),
            "logs that disagree on the number of shards": (
                {"a.log": log(7, 0, 2, "core::lib::lib"), "b.log": log(7, 1, 3, "core::bin::bin")},
                "disagree on its number of shards",
            ),
        }
        for name, (logs, message) in cases.items():
            with self.subTest(case=name), shard_environment(fixture_metadata(), durations=durations_document()) as shard:
                paths = []
                for file_name, lines in logs.items():
                    paths.append(shard.directory / file_name)
                    paths[-1].write_text("".join(f"{line}\n" for line in lines), encoding="utf-8")
                kept = shard.durations.read_text(encoding="utf-8")
                with self.assertRaisesRegex(ValueError, message):
                    refresh_durations(paths, fixture_metadata(), shard.durations)
                with self.assertRaises(SystemExit) as stopped:
                    main(["--refresh-durations"] + [str(path) for path in paths])
                self.assertEqual(stopped.exception.code, 2)
                self.assertEqual(shard.durations.read_text(encoding="utf-8"), kept)
        # Every shard of every run: accepted, in any order.
        document, report = self.refresh({
            "a.log": log(7, 1, 2, "core::bin::bin"), "b.log": log(8, 0, 1, "core::lib::lib"),
            "c.log": log(7, 0, 2, "core::lib::lib"),
        })
        self.assertEqual(document["seconds"], {"core::bin::bin": 5, "core::lib::lib": 5})
        self.assertEqual(document["measured"]["runs"], ["7", "8"])

    def test_refresh_names_every_workspace_target_it_has_no_weight_for(self):
        # The logs cover the run, and still not every target gets a weight:
        # one is new since the run, one failed, one line is unreadable.
        metadata = workspace({"app": {"targets": [
            ("lib", "app"), ("test", "measured"), ("test", "new_since_the_run"), ("test", "failed"),
            ("test", "garbled"), ("test", "zero"),
        ]}})
        document, report = self.refresh({"a.log": [
            "rust-test-shard-run: run=9 shard=0/1 date=2026-12-03",
            "rust-test-shard-duration: passed 300.0 app::test::measured ordinary",
            "rust-test-shard-duration: passed 0.2 app::test::zero ordinary",
            "rust-test-shard-duration: failed 4.0 app::test::failed ordinary",
            "rust-test-shard-duration: passed 4.0 app::test::garbled ordinary and more on the line",
            "rust-test-shard-duration: passed 8.0 app::lib::app ordinary",
        ]}, metadata)
        self.assertEqual(document["seconds"], {"app::lib::app": 8, "app::test::measured": 300, "app::test::zero": 0})
        self.assertEqual(report, [
            report[0],
            "3 workspace targets have no weight from these logs and weigh the default: app::test::failed (only failed"
            " or incomplete runs) app::test::garbled (no duration line) app::test::new_since_the_run (no duration line)",
        ])
        self.assertTrue(report[0].startswith("wrote 3 of 6 workspace targets from 1 logs of 1 runs to "), report[0])
        self.assertTrue(report[0].endswith("; default 8 s"), report[0])
        # A default is never zero: nothing would weigh anything.
        document, report = self.refresh({"a.log": [
            "rust-test-shard-run: run=9 shard=0/1 date=2026-12-03",
            "rust-test-shard-duration: passed 0.2 app::test::zero ordinary",
            "rust-test-shard-duration: passed 0.4 app::lib::app ordinary",
        ]}, metadata)
        self.assertEqual((document["seconds"], document["default_seconds"]), ({"app::lib::app": 0, "app::test::zero": 0}, 1))

    def test_a_shard_log_is_what_the_refresh_reads(self):
        metadata = fixture_metadata()
        expected = commands(metadata, 0, 1, {("core", "test")})
        failing = next(index for index, command in enumerate(expected) if command[5:7] == ["--test", "new_contract"])
        with shard_environment(metadata, durations=durations_document()) as shard:
            shard.run.side_effect = [mock.Mock(returncode=int(index == failing)) for index in range(len(expected))]
            self.assertEqual(main(["--shard-index", "0", "--shard-count", "1"]), 1)
            log = shard.directory / "shard.log"
            log.write_text(shard.output.getvalue(), encoding="utf-8")
            header = RUN_LINE.fullmatch(shard.output.getvalue().splitlines()[0])
            self.assertEqual((header[1], header[2], header[3]), ("77", "0", "1"))
            self.assertEqual(main(["--refresh-durations", str(log)]), 0)
            document = json.loads(shard.durations.read_text(encoding="utf-8"))
            self.assertEqual(shard.run.call_count, len(expected))
        measured = {tuple(name.split("::")) for name in document["seconds"]}
        self.assertEqual(measured, set(workspace_targets(metadata)) - {("qbit-prism-server", "test", "new_contract")})
        self.assertEqual(document["measured"]["runs"], ["77"])
        self.assertEqual(document["measured"]["first"], header[4])

class Shard:
    """One run of shard 0 of 1 of the fixture workspace."""

    def __init__(self, script: dict, arguments=(), environment=None, summary=True, prebuilt=False, prepare=None,
                 out_of_time=(), unpacked=False, after=None, took=None) -> None:
        """`script` maps a command's position (the retries follow the shard's
        commands) to what it does; the commands at `out_of_time` are reported
        as stopped at their time limit, whatever they did, and those in `took`
        as having taken that many seconds. `prebuilt` builds
        first and runs with --prebuilt, after `prepare`; `unpacked` adds
        --unpacked, as CI's shards run. `after` looks at the checkout once
        the run has ended, before it is removed."""
        metadata = fixture_metadata()
        self.expected = commands(metadata, 0, 1, {("core", "test")})
        self.environments: list[dict] = []
        # The time limit each command was started with: None but for a retry.
        self.limits: list[float | None] = []
        with shard_environment(metadata, durations=durations_document(), summary=summary, environment=environment) as shard:
            shard.tool.side_effect = lambda command, **options: mock.Mock(
                returncode=0, stdout=cargo_messages(metadata, shard.root, command))
            if prebuilt:
                assert main(["--build"]) == 0
                shard.tool.reset_mock()
                arguments = [*arguments, "--prebuilt"] + ["--unpacked"] * unpacked
            if prepare is not None:
                prepare(shard)

            def run(command, **options):
                self.environments.append(dict(options["env"]))
                return script.get(shard.run.call_count - 1, ended())

            shard.run.side_effect = run
            ran = runner.run_command

            def timed(command, environment, timeout=None):
                outcome = ran(command, environment, timeout)
                self.limits.append(timeout)
                at = shard.run.call_count - 1
                return dataclasses.replace(outcome, timed_out=at in out_of_time, seconds=(took or {}).get(at, outcome.seconds))

            try:
                with mock.patch.object(runner, "run_command", side_effect=timed):
                    self.status = main(["--shard-index", "0", "--shard-count", "1", *arguments])
            except SystemExit as stopped:
                self.status = f"stopped with {stopped.code}"
            if after is not None:
                after(shard)
            self.calls = [call.args[0] for call in shard.run.call_args_list]
            self.options = [call.kwargs for call in shard.run.call_args_list]
            self.tools = [call.args[0] for call in shard.tool.call_args_list]
            self.printed = shard.output.getvalue()
            self.lines = self.printed.splitlines()
            written = summary and shard.summary.exists()
            self.summary = shard.summary.read_text(encoding="utf-8").splitlines() if written else []

    def position(self, *arguments: str) -> int:
        """Where the command with these arguments is among the shard's commands."""
        found = [index for index, command in enumerate(self.expected)
                 if all(argument in command for argument in arguments)]
        assert len(found) == 1, (arguments, found)
        return found[0]

    def said(self, start: str) -> list[str]:
        return [line for line in self.lines if line.startswith(f"rust-test-shard: {start}")]


# Where the fixture's commands are among shard 0 of 1's (Shard.position), and how many there are.
CONTRACT = Shard({}).position("--test", "new_contract")
COUNT = len(Shard({}).expected)
NAME = "contracts::settles_once"
CONTRACT_KEY = "qbit-prism-server::test::new_contract"


class RetryTests(unittest.TestCase):
    def test_a_test_that_passes_on_retry_is_recorded_as_flaky(self):
        shard = Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(0, libtest_pass())})
        retry = shard.expected[CONTRACT][:-2] + ["--", "--nocapture", "--exact", NAME]
        # The shard's commands, all of them, then the one test again, alone.
        self.assertEqual(shard.calls, shard.expected + [retry])
        self.assertEqual(shard.status, 0)
        # The record names the test, its binary and both results, and is the
        # same line in the log and in the job summary.
        record = shard.said("FLAKY ")
        self.assertEqual(len(record), 1)
        self.assertRegex(record[0], rf"^rust-test-shard: FLAKY {NAME} of {CONTRACT_KEY} \(ordinary run\): failed in the"
                                    r" shard's run, passed when run again alone \(\d+ s\)$")
        heading = shard.summary.index("### FLAKY: failed in the shard's run, passed when run again alone")
        self.assertEqual(shard.summary[heading + 2], "- " + record[0].removeprefix("rust-test-shard: "))
        self.assertNotIn("### Failures that stand", shard.summary)
        self.assertEqual(shard.summary[-2], "the shard passes: each of the 1 tests that failed passed when run again"
                                            " alone, and is recorded as FLAKY above")
        self.assertEqual(shard.lines[-1], "rust-test-shard: " + shard.summary[-2])
        # The first run's output is kept, above the retry's, and the command
        # that failed is still a failed command with a failed duration.
        self.assertLess(shard.printed.index(f"test {NAME} ... FAILED"), shard.printed.index(shlex.join(retry)))
        self.assertIn(f"| `{shlex.join(shard.expected[CONTRACT])}` | 0 | failed |", shard.summary)
        self.assertIn(f"rust-test-shard: failed with status 101: {shlex.join(shard.expected[CONTRACT])}", shard.lines)
        durations = [DURATION_LINE.fullmatch(line) for line in shard.lines if line.startswith("rust-test-shard-duration:")]
        self.assertEqual([matched[1] for matched in durations], ["passed"] * CONTRACT + ["failed"]
                         + ["passed"] * (COUNT - CONTRACT - 1))
        # Only the retry runs in a process group of its own, which its time limit can stop whole.
        self.assertEqual([options["start_new_session"] for options in shard.options], [False] * COUNT + [True])
        # A line a server writes after the binary's result does not undo a retry's pass.
        late = Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(0, libtest_pass() + "server: stopped\n")})
        self.assertEqual((late.status, len(late.said("FLAKY "))), (0, 1))
        # Without a job summary the log alone carries the record.
        quiet = Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(0, libtest_pass())}, summary=False)
        self.assertEqual((quiet.status, len(quiet.said("FLAKY "))), (0, 1))

    def test_a_test_that_fails_twice_fails_the_shard(self):
        again = {
            "failed again": (ended(101, libtest_failure(NAME, passed=0)), "FAILED TWICE "),
            "matched no test": (ended(0, libtest_pass(passed=0)), "FAILED "),
            "ran more than the one test": (ended(0, libtest_pass(passed=2)), "FAILED "),
            "was killed": (ended(-9, "running 1 test\n"), "FAILED "),
            "failed without a result": (ended(101, "error: could not compile `core`\n"), "FAILED "),
            "named another test": (ended(101, libtest_failure("contracts::another", passed=0)), "FAILED "),
            "printed a pass and failed": (ended(1, libtest_pass()), "FAILED "),
        }
        for name, (result, start) in again.items():
            with self.subTest(retry=name):
                shard = Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: result})
                self.assertEqual(shard.status, 101)
                self.assertEqual(len(shard.calls), COUNT + 1)
                self.assertFalse(shard.said("FLAKY "))
                self.assertEqual(len(shard.said(start)), 1, shard.lines[-4:])
                self.assertIn(f"{NAME} of {CONTRACT_KEY} (ordinary run)", shard.said(start)[0])
                self.assertEqual(shard.lines[-1], "rust-test-shard: the shard fails: 1 failures stand")
                heading = shard.summary.index("### Failures that stand")
                self.assertEqual(shard.summary[heading + 2], "- " + shard.said(start)[0].removeprefix("rust-test-shard: "))
                self.assertFalse([line for line in shard.summary if line.startswith("### FLAKY")])
        # One test that passes its retry does not carry one that fails it.
        other = Shard({}).position("-p", "core", "--test")
        shard = Shard({other: ended(101, libtest_failure("first")), CONTRACT: ended(101, libtest_failure(NAME)),
                       COUNT: ended(0, libtest_pass()), COUNT + 1: ended(101, libtest_failure(NAME, passed=0))})
        self.assertEqual(shard.status, 101)
        self.assertEqual((len(shard.said("FLAKY first of core::test::test")), len(shard.said("FAILED TWICE "))), (1, 1))

    def test_a_crashed_binary_is_never_retried(self):
        rerun = "error: test failed, to rerun pass `-p core --test test`\n"
        signal = ("\nCaused by:\n  process didn't exit successfully: `/checkout/target/debug/deps/it-0123456789abcdef"
                  " --nocapture` (signal: 6, SIGABRT: process abort signal)\n")
        failure = libtest_failure(NAME)
        unknown = {
            "a signal": "running 4 tests\ntest a ... ok\n" + rerun + signal,
            "a signal after the summary of a process the test started": failure + signal,
            "a build failure": 'error[E0425]: cannot find value `x`\nerror: could not compile `core` (test "test")\n',
            "no output": "",
            "a time-out that cut the output off": failure.split("failures:")[0],
            "the summary of a process the test started, and none of its own":
                "running 40 tests\ntest a ... ok\n" + libtest_failure(NAME, passed=0).split("\n", 2)[2],
            "no line that counts the tests": failure.replace("running 4 tests\n", ""),
            "fewer names than failures": failure.replace("1 failed", "2 failed").replace("running 4", "running 5"),
            "a name that is no test path": libtest_failure("src/lib.rs - gate (line 3)"),
            "a line another process wrote into the list": failure.replace(f"    {NAME}\n", f"    {NAME}\nshutting down\n"),
            "a passing result under a failed status": libtest_pass() + rerun,
            "text after cargo's last line": failure + "warning: something else went wrong\n",
            "no list of failed tests": failure.replace(f"failures:\n    {NAME}\n", ""),
        }
        for name, output in unknown.items():
            with self.subTest(case=name):
                self.assertIsNone(failed_tests(output))
                shard = Shard({CONTRACT: ended(101, output), COUNT: ended(0, libtest_pass())})
                # Nothing was run again, and the failure stands.
                self.assertEqual(shard.calls, shard.expected)
                self.assertEqual(shard.status, 101)
                self.assertEqual(len(shard.said(f"NOT RETRIED {CONTRACT_KEY} (ordinary run): ")), 1)
                self.assertFalse(shard.said("FLAKY "))
                self.assertIn("### Failures that stand", shard.summary)
        # A status that is not cargo's for failed tests, whatever was
        # printed: cargo itself was killed, or ended some other way.
        for status, exit_status in [(-11, 1), (-9, 1), (1, 1), (2, 2), (137, 137)]:
            with self.subTest(status=status):
                shard = Shard({CONTRACT: ended(status, failure), COUNT: ended(0, libtest_pass())})
                self.assertEqual((shard.calls, shard.status), (shard.expected, exit_status))
                self.assertEqual(len(shard.said(f"NOT RETRIED {CONTRACT_KEY} (ordinary run): ")), 1)
        # What a binary that ran to its end prints is read: one test or several,
        # ignored tests counted, Windows line ends, and what libtest printed in
        # the two shards that failed on 2026-12-22.
        self.assertEqual(failed_tests(failure), [NAME])
        self.assertEqual(failed_tests(libtest_failure("b::two", "a::one", ignored=2)), ["b::two", "a::one"])
        self.assertEqual(failed_tests(failure.replace("\n", "\r\n")), [NAME])
        self.assertEqual(failed_tests(libtest_failure(NAME, before="thread 'x' panicked at src/lib.rs:1:1:\nboom")), [NAME])
        self.assertEqual(failed_tests(
            "running 1093 tests\ntest waiting::tests::untracked_work_marks_nothing ... ok\n\nfailures:\n\nfailures:\n"
            "    ledger::migration::table_locks::postgres_tests::a_migrate_names_the_holder\n\n"
            "test result: FAILED. 1089 passed; 1 failed; 3 ignored; 0 measured; 0 filtered out; finished in 609.86s\n\n"
            "error: test failed, to rerun pass `-p qbit-prism-server --lib`\n"
        ), ["ledger::migration::table_locks::postgres_tests::a_migrate_names_the_holder"])

    def test_more_failed_tests_than_the_limit_are_a_broken_change_and_none_is_retried(self):
        other = Shard({}).position("-p", "core", "--test")
        names = [f"case_{number}" for number in range(RETRY_LIMIT + 1)]
        # One more than the limit, in one binary or spread over two.
        for split in (0, 1):
            with self.subTest(split=split):
                script = {CONTRACT: ended(101, libtest_failure(*names[split:]))}
                if split:
                    script[other] = ended(101, libtest_failure(*names[:split]))
                shard = Shard(script)
                self.assertEqual(shard.calls, shard.expected)
                self.assertEqual(shard.status, 101)
                self.assertEqual(len(shard.said("NOT RETRIED ")), len(names))
                self.assertIn(f"in which {len(names)} tests failed, more than the {RETRY_LIMIT} a shard runs again",
                              shard.said("NOT RETRIED ")[0])
        # At the limit each is run again, in the order they failed.
        script = {CONTRACT: ended(101, libtest_failure(*names[:RETRY_LIMIT]))}
        script.update({COUNT + number: ended(0, libtest_pass()) for number in range(RETRY_LIMIT)})
        shard = Shard(script)
        self.assertEqual(shard.status, 0)
        self.assertEqual([command[-1] for command in shard.calls[COUNT:]], names[:RETRY_LIMIT])
        self.assertEqual(len(shard.said("FLAKY ")), RETRY_LIMIT)
        # A failure whose results are not known is not made good by a test that passes its retry.
        shard = Shard({other: ended(101, ""), CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(0, libtest_pass())})
        self.assertEqual((shard.status, len(shard.said("FLAKY ")), len(shard.said("NOT RETRIED "))), (101, 1, 1))
        self.assertEqual(shard.lines[-1], "rust-test-shard: the shard fails: 1 failures stand")

    def test_three_failed_tests_are_run_again_and_four_are_not(self):
        # The number itself, not the constant: one more than three failed
        # tests in a shard is a change that broke something.
        self.assertEqual(RETRY_LIMIT, 3)
        passes = {COUNT + number: ended(0, libtest_pass()) for number in range(4)}
        three = Shard({CONTRACT: ended(101, libtest_failure("one", "two", "three"))} | passes)
        self.assertEqual((three.status, len(three.calls) - COUNT, len(three.said("FLAKY "))), (0, 3, 3))
        four = Shard({CONTRACT: ended(101, libtest_failure("one", "two", "three", "four"))} | passes)
        self.assertEqual((four.status, four.calls, len(four.said("NOT RETRIED "))), (101, four.expected, 4))
        self.assertIn("in which 4 tests failed, more than the 3 a shard runs again", four.said("NOT RETRIED ")[0])
        # The document gives the same number in words.
        self.assertIn("more than three tests failed in the shard (`RETRY_LIMIT`)",
                      " ".join(GATE_DOCUMENT.read_text(encoding="utf-8").split()))

    def test_a_flaky_pass_is_a_warning_on_the_run_under_github_actions(self):
        other = Shard({}).position("-p", "core", "--test")
        script = {other: ended(101, libtest_failure("first")), CONTRACT: ended(101, libtest_failure(NAME)),
                  COUNT: ended(0, libtest_pass()), COUNT + 1: ended(0, libtest_pass())}
        shard = Shard(script, environment={"GITHUB_ACTIONS": "true"})
        self.assertEqual(shard.status, 0)
        # One annotation a flaky test, each the record's own line: the test, its binary, both results.
        records = [line.removeprefix("rust-test-shard: ") for line in shard.said("FLAKY ")]
        self.assertEqual(len(records), 2)
        self.assertEqual([line for line in shard.lines if line.startswith("::")],
                         [f"::warning title=A test passed only when run again::{record}" for record in records])
        self.assertIn(f"::FLAKY {NAME} of {CONTRACT_KEY} (ordinary run): failed in the shard's run, passed when run"
                      " again alone", shard.lines[shard.lines.index(next(line for line in shard.lines
                                                                         if line.startswith("::"))) + 1])
        # The record stays the log's last word.
        self.assertTrue(shard.lines[-1].startswith("rust-test-shard: the shard passes: "), shard.lines[-1])
        # Not outside GitHub Actions, where the line would be read as text.
        for environment in ({"GITHUB_ACTIONS": ""}, {"GITHUB_ACTIONS": "false"}, None):
            self.assertFalse([line for line in Shard(script, environment=environment).lines if line.startswith("::")])
        # Only a pass on the retry is a warning: a failure that stands fails the job, which says so itself.
        twice = Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(101, libtest_failure(NAME, passed=0))},
                      environment={"GITHUB_ACTIONS": "true"})
        self.assertEqual((twice.status, [line for line in twice.lines if line.startswith("::")]), (101, []))
        # A workflow command is one line, and % is its escape.
        self.assertEqual(runner.annotation("50% of a\r\nb"), "50%25 of a%0D%0Ab")

    def test_cargos_failure_status_without_a_result_is_no_result_in_the_run_or_in_the_retry(self):
        rerun = "error: test failed, to rerun pass `-p core --test test`\n"
        # A binary that left with libtest's status and without libtest's
        # summary: cargo adds no cause for that status, so its line stands alone.
        silent = "     Running tests/it.rs (target/debug/deps/it-0123456789abcdef)\n\nrunning 4 tests\ntest a ... ok\n" + rerun
        self.assertIsNone(failed_tests(silent))
        self.assertIsNone(failed_tests(rerun))
        # In the shard's run: the failure stands and nothing is run again.
        shard = Shard({CONTRACT: ended(101, silent), COUNT: ended(0, libtest_pass())})
        self.assertEqual((shard.calls, shard.status), (shard.expected, 101))
        self.assertEqual(len(shard.said(f"NOT RETRIED {CONTRACT_KEY} (ordinary run): the command ended with status 101"
                                        " and its test binary did not say which tests failed")), 1)
        # In the retry: not a pass, and not a second failure of the test
        # either, which only the binary's own result can say.
        for name, output in {"no result line": silent, "cargo's line alone": rerun, "nothing": ""}.items():
            with self.subTest(retry=name):
                shard = Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(101, output)})
                self.assertEqual(shard.status, 101)
                self.assertEqual(shard.said("FAILED "), [
                    f"rust-test-shard: FAILED {NAME} of {CONTRACT_KEY} (ordinary run): failed in the shard's run; run"
                    " again alone, the command ended with status 101 and no result for the test"])
                self.assertFalse(shard.said("FAILED TWICE ") + shard.said("FLAKY "))
        # With the binary's own result the same status is a second failure.
        shard = Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(101, libtest_failure(NAME, passed=0))})
        self.assertEqual(shard.said("FAILED "), [
            f"rust-test-shard: FAILED TWICE {NAME} of {CONTRACT_KEY} (ordinary run): failed in the shard's run, failed"
            " again when run again alone"])

    def test_a_retry_that_ran_out_of_time_is_not_a_pass_whatever_it_printed(self):
        # Stopped at its limit in the moment it ended: status 0 and a passing
        # result on the page, and still a run that did not end in its time.
        shard = Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(0, libtest_pass())}, out_of_time={COUNT})
        self.assertEqual((shard.status, len(shard.calls)), (101, COUNT + 1))
        self.assertFalse(shard.said("FLAKY "))
        self.assertEqual(len(shard.said(f"FAILED {NAME} of {CONTRACT_KEY} (ordinary run): failed in the shard's run; run"
                                        " again alone it did not end in ")), 1)
        self.assertTrue(shard.said("FAILED ")[0].endswith(" s and was stopped"), shard.said("FAILED "))
        self.assertEqual(shard.lines[-1], "rust-test-shard: the shard fails: 1 failures stand")
        self.assertFalse(runner.retry_passed(runner.Outcome(0, libtest_pass(), 1.0, timed_out=True)))
        self.assertTrue(runner.retry_passed(runner.Outcome(0, libtest_pass(), 1.0)))
        # The same retry in its time is the pass it printed.
        self.assertEqual(Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(0, libtest_pass())}).status, 0)

    def test_a_retry_keeps_the_selection_and_the_profile_of_its_command(self):
        scale = Shard({}).position("--profile")
        command = Shard({}).expected[scale]
        self.assertEqual(command[-3:], ["--ignored", "--nocapture", "--test-threads=1"])
        expected = command[:command.index("--")] + ["--", "--ignored", "--nocapture", "--exact", "scale::half_a_million"]
        self.assertEqual(retry_command(command, "scale::half_a_million"), expected)
        self.assertEqual(expected[:9], ["cargo", "test", "--locked", "-p", "qbit-prism-server", "--test",
                                        "compact_runtime_scale", "--profile", "scale-test"])
        shard = Shard({scale: ended(101, libtest_failure("scale::half_a_million")), COUNT: ended(0, libtest_pass())})
        self.assertEqual((shard.status, shard.calls[-1]), (0, expected))
        self.assertEqual(len(shard.said("FLAKY scale::half_a_million of qbit-prism-server::test::compact_runtime_scale"
                                        " (ignored run): ")), 1)
        # An ordinary run's test is not looked for among the ignored ones,
        # where the selection would match nothing.
        admission = Shard({}).position("--exact")
        self.assertEqual(retry_command(Shard({}).expected[admission], "a::b")[-4:], ["--ignored", "--nocapture", "--exact", "a::b"])
        self.assertNotIn("--ignored", retry_command(Shard({}).expected[CONTRACT], "a::b"))

    def test_a_retry_stopped_at_its_time_with_no_result_printed_is_not_a_pass(self):
        # Stopped before its binary printed a result, or anything: the status
        # of a killed command, or one read as 0, and no line to judge by.
        for status, output in ((-9, ""), (0, ""), (-9, "\nrunning 1 test\n"), (0, "\nrunning 1 test\ntest it ... ok\n")):
            with self.subTest(status=status, output=output):
                self.assertFalse(runner.retry_passed(runner.Outcome(status, output, 1.0, timed_out=True)))
                shard = Shard({CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(status, output)},
                              out_of_time={COUNT})
                self.assertEqual((shard.status, len(shard.calls)), (101, COUNT + 1))
                self.assertFalse(shard.said("FLAKY "))
                self.assertEqual(len(shard.said(f"FAILED {NAME} of {CONTRACT_KEY} (ordinary run): failed in the shard's"
                                                " run; run again alone it did not end in ")), 1)
                self.assertEqual(shard.lines[-1], "rust-test-shard: the shard fails: 1 failures stand")

    def test_a_retry_never_outlives_the_shards_time(self):
        script = {CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(0, libtest_pass())}
        # No time left for a retry: the failure stands, and says why.
        shard = Shard(script, arguments=["--time-limit-minutes", "0.5"])
        self.assertEqual((shard.calls, shard.status), (shard.expected, 101))
        self.assertEqual(len(shard.said(f"NOT RETRIED {NAME} of {CONTRACT_KEY} (ordinary run): failed in the shard's run,"
                                        " and the shard has no time left to run it again")), 1)
        # Time enough: it is run again.
        shard = Shard(script, arguments=["--time-limit-minutes", "50"])
        self.assertEqual((len(shard.calls), shard.status), (COUNT + 1, 0))
        for arguments in (["--time-limit-minutes", "0"], ["--time-limit-minutes", "-1"]):
            self.assertEqual(Shard(script, arguments=arguments).status, "stopped with 2")
        # A retry's own limit is the seconds its command took and a minute
        # more; it gets less when the shard has less left. Its command took
        # a thousand seconds, and the shard has five minutes in all.
        shard = Shard(script, took={CONTRACT: 1000.0})
        self.assertEqual(shard.limits, [None] * COUNT + [1060.0])
        shard = Shard(script, took={CONTRACT: 1000.0}, arguments=["--time-limit-minutes", "5"])
        self.assertEqual((shard.status, shard.limits[:COUNT]), (0, [None] * COUNT))
        self.assertTrue(240 < shard.limits[COUNT] <= 300, shard.limits[COUNT])
        self.assertEqual(len(shard.said(f"running {NAME} of {CONTRACT_KEY} (ordinary run) again, alone, for at most"
                                        f" {shard.limits[COUNT]:.0f} s")), 1)

    def test_a_command_past_its_time_is_stopped_with_everything_it_started(self):
        nap = "import time; time.sleep(40)"
        starter = ("import subprocess, sys; print(subprocess.Popen([sys.executable, '-c', "
                   f"{nap!r}], stdout=subprocess.DEVNULL).pid)")
        program = (
            "import subprocess, sys, time\n"
            f"nap = [sys.executable, '-c', {nap!r}]\n"
            # One in the command's own group; one that takes a session of its
            # own, as a server a test starts does; and one whose starter has
            # ended: nobody's child in the command's tree, and of its group.
            "group, session = subprocess.Popen(nap), subprocess.Popen(nap, start_new_session=True)\n"
            f"orphan = subprocess.run([sys.executable, '-c', {starter!r}], stdout=subprocess.PIPE, text=True).stdout\n"
            "print('started', group.pid, session.pid, orphan.strip(), flush=True)\n"
            "time.sleep(40)\n"
        )
        printed = io.StringIO()
        clock, below = time.monotonic, runner.descendants
        # A process of this test's, not of the command's: listed below the
        # command as if one of its processes had ended and another taken its
        # number. It did not start when that one did, and is left alone.
        bystander = subprocess.Popen([sys.executable, "-c", nap])

        def after_it_started() -> float:
            # The command's time is up once its "started" has reached the
            # log, however long the host took to get it there: by then it
            # has started its processes and said which. A limit in real
            # seconds would be a guess at that.
            return clock() + (10_000 if "started " in printed.getvalue() else 0)

        try:
            with contextlib.redirect_stdout(printed), mock.patch.object(runner.time, "monotonic", after_it_started), \
                    mock.patch.object(runner, "descendants",
                                      lambda root: below(root) + [(bystander.pid, "when another process started")]):
                outcome = run_command([sys.executable, "-c", program], dict(os.environ), timeout=5_000)
            self.assertEqual((outcome.timed_out, outcome.status), (True, -9))
            # What it printed before it was stopped was copied to the log and kept.
            self.assertEqual(outcome.output, printed.getvalue())
            started_by_it = [int(pid) for pid in outcome.output.split()[1:]]
            self.assertEqual(len(started_by_it), 3)

            def gone(pid: int) -> bool:
                # No longer there, or dead and not yet collected. It can vanish between two looks at it.
                try:
                    return "\nState:\tZ" in Path(f"/proc/{pid}/status").read_text()
                except (FileNotFoundError, ProcessLookupError):
                    return True

            for _ in range(600):
                if all(map(gone, started_by_it)):
                    break
                time.sleep(0.05)
            else:
                self.fail("a process the command started outlived it")
            self.assertIsNone(bystander.poll())
            self.assertFalse(gone(bystander.pid))
        finally:
            bystander.kill()
            bystander.wait()

    def test_a_retry_that_writes_faster_than_its_output_is_copied_is_stopped_at_its_time(self):
        # Four thousand bytes at once, into a log that takes a hundredth of a
        # second for each by a clock that nothing but this copying moves: no
        # real second is counted, and none before the command has written.
        # Its ten seconds are up a thousand bytes in, a hundred at a time.
        line = ("rust-test-shard: the last 2500 bytes this command wrote were not copied to the log: its time was up,"
                " and it wrote faster than they could be copied\n")
        # What it wrote last had no end of line, or had one: the line that
        # counts the rest starts on a line of its own, with none left empty.
        for piece, said_after in (("x" * 100, "\n" + line), ("x" * 99 + "\n", line)):
            with self.subTest(piece=piece[-1]):
                clock = types.SimpleNamespace(now=0.0, copied=0)

                def log(data: bytes) -> None:
                    clock.now += 0.01 * len(data)
                    clock.copied += len(data)

                said = io.StringIO()
                program = f"import os, time\nos.write(1, {piece.encode()!r} * 40)\ntime.sleep(40)\n"
                with mock.patch.object(runner, "echo", log), mock.patch.object(runner.time, "monotonic", lambda: clock.now), \
                        mock.patch.object(runner, "COPY_BYTES", 100), contextlib.redirect_stdout(said):
                    outcome = run_command([sys.executable, "-c", program], dict(os.environ), timeout=10)
                self.assertEqual((outcome.timed_out, outcome.status, outcome.cut), (True, -9, False))
                self.assertFalse(runner.retry_passed(outcome))
                # Stopped at its limit, with what it had written copied for the
                # five seconds after and no longer: five hundred bytes more, and
                # the rest counted. Not the forty seconds all of it would take.
                self.assertEqual((clock.copied, outcome.output), (1500, piece * 15))
                self.assertEqual(said.getvalue(), said_after)

    def test_a_command_that_ended_by_itself_is_copied_to_its_last_byte_however_long_that_takes(self):
        # The same four thousand bytes and the same slow log, from a command
        # that then ends: forty seconds of copying by that clock, with no
        # limit or far inside one. The five seconds are for a stopped command.
        program = "import os\nos.write(1, b'x' * 4000)\nos._exit(3)\n"
        for timeout in (None, 10_000):
            with self.subTest(timeout=timeout):
                clock = types.SimpleNamespace(now=0.0, copied=0)

                def log(data: bytes) -> None:
                    clock.now += 0.01 * len(data)
                    clock.copied += len(data)

                said = io.StringIO()
                with mock.patch.object(runner, "echo", log), mock.patch.object(runner.time, "monotonic", lambda: clock.now), \
                        mock.patch.object(runner, "COPY_BYTES", 100), contextlib.redirect_stdout(said):
                    outcome = run_command([sys.executable, "-c", program], dict(os.environ), timeout=timeout)
                self.assertEqual((outcome.timed_out, outcome.status, outcome.cut), (False, 3, False))
                self.assertEqual((clock.copied, outcome.output, said.getvalue()), (4000, "x" * 4000, ""))
                self.assertGreater(clock.now, 39)

    def test_a_command_that_writes_more_than_is_kept_is_in_the_log_whole_and_has_no_result_read(self):
        failure = libtest_failure(NAME)
        passing = f"     Running tests/new_contract.rs ({CONTRACT_BINARY})\n" + libtest_pass()
        self.assertTrue(len(passing) < 1000 < len(failure) + 2000)
        cases = {
            # The failed test's name is past what is kept.
            "failure at the end": ("x" * 2000 + "\n" + failure, 1000),
            # All of a failure's output is kept, to its last byte, and the command wrote on.
            "failure at the start": (failure + "x" * 2000, len(failure)),
            # A retry's passing result is kept; a later one may not have been.
            "pass at the start": (passing + "x" * 2000 + "\n", 1000),
        }
        for name, (text, kept) in cases.items():
            with self.subTest(name):
                note = (f"rust-test-shard: more than {kept} bytes of this command's output were copied to the log, and"
                        " no result is read from it: no test of it is run again, and as a retry it is not a pass\n")
                program = f"import sys\nsys.stdout.write({text!r})\n"
                printed = io.StringIO()
                with contextlib.redirect_stdout(printed), mock.patch.object(runner, "KEPT_BYTES", kept), \
                        mock.patch.object(runner, "COPY_BYTES", 300):
                    outcome = run_command([sys.executable, "-c", program], dict(os.environ))
                self.assertEqual((outcome.status, outcome.timed_out, outcome.cut), (0, False, True))
                # The log has every byte, and then the line, on a line of its own.
                self.assertEqual(printed.getvalue(), text + "\n" * (not text.endswith("\n")) + note)
                # This script has the start, and the line.
                self.assertEqual(outcome.output, text[:kept] + "\n" + note)
                self.assertIsNone(failed_tests(outcome.output))
                self.assertFalse(runner.retry_passed(outcome))
                # Cargo's line for the binary it started is at the start, and still read.
                self.assertEqual(runner.ran_binary(outcome.output), CONTRACT_BINARY if name != "failure at the end" else None)
                # The same output with room for all of it is read as it was written.
                printed = io.StringIO()
                with contextlib.redirect_stdout(printed), mock.patch.object(runner, "KEPT_BYTES", len(text)), \
                        mock.patch.object(runner, "COPY_BYTES", 300):
                    whole = run_command([sys.executable, "-c", program], dict(os.environ))
                self.assertEqual((whole.cut, whole.output, printed.getvalue()), (False, text, text))
        # What made those two unreadable is that they were cut, nothing in them.
        self.assertEqual(failed_tests(cases["failure at the start"][0][:len(failure)]), [NAME])
        self.assertTrue(runner.retry_passed(runner.Outcome(0, cases["pass at the start"][0], 1.0)))
        self.assertFalse(runner.retry_passed(runner.Outcome(0, cases["pass at the start"][0], 1.0, cut=True)))

    def test_a_command_that_has_ended_is_not_held_by_a_process_it_left_writing(self):
        # The process it leaves writes a byte a millisecond to the same
        # output, into a log slower than that: there is always more to copy.
        # It writes its first byte once the command has printed its line, and
        # the command ends once that byte is written: in that order, whichever
        # of the two the host runs first and for however long.
        wait = ("import os, sys, time\nend = time.monotonic() + 40\n"
                "def wait(path):\n    while not os.path.exists(path) and time.monotonic() < end:\n        time.sleep(0.001)\n")
        writer = (wait + "wait(sys.argv[1])\nos.write(1, b'x')\nopen(sys.argv[2], 'w').close()\n"
                  "while time.monotonic() < end:\n    os.write(1, b'x')\n    time.sleep(0.001)\n")
        program = (wait + "import subprocess\n"
                   f"left = subprocess.Popen([sys.executable, '-c', {writer!r}, sys.argv[1], sys.argv[2]])\n"
                   "print('ended', left.pid, flush=True)\nopen(sys.argv[1], 'w').close()\nwait(sys.argv[2])\n")
        left = None
        with tempfile.TemporaryDirectory() as directory:
            command = [sys.executable, "-c", program, str(Path(directory) / "printed"), str(Path(directory) / "writing")]
            try:
                with mock.patch.object(runner, "echo", lambda data: time.sleep(0.005)):
                    outcome = run_command(command, dict(os.environ))
                first, _, rest = outcome.output.partition("\n")
                self.assertEqual(first.split()[:1], ["ended"], outcome.output[:200])
                left = int(first.split()[1])
                # The command's end was seen while that process was still at it:
                # nothing waited for it.
                self.assertNotIn("\nState:\tZ", Path(f"/proc/{left}/status").read_text())
                self.assertEqual((outcome.timed_out, outcome.status), (False, 0))
                # What that process had written by then was copied, and is all there is after the command's line.
                self.assertEqual(set(rest), {"x"})
            finally:
                if left is not None:
                    with contextlib.suppress(OSError):
                        os.kill(left, 9)

    def test_a_commands_output_is_copied_in_order_and_returned(self):
        program = ("import sys\nprint('one', flush=True)\nprint('two', file=sys.stderr, flush=True)\n"
                   "sys.stdout.write('three without an end')\nsys.exit(7)\n")
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            outcome = run_command([sys.executable, "-c", program], dict(os.environ))
        self.assertEqual((outcome.status, outcome.timed_out), (7, False))
        self.assertEqual(outcome.output, "one\ntwo\nthree without an end")
        self.assertEqual(printed.getvalue(), outcome.output)

    def test_a_retried_gated_test_ends_as_one_executed_line_and_its_failed_line_is_in_the_record(self):
        gated = Shard({}).position("-p", "core", "--test")
        test_id = "core::test::a_gated_case"
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "manifest.txt"

            def first(lines: str):
                def effect(command, environment):
                    self.assertEqual(environment["PRISM_TEST_GATE_MANIFEST"], str(manifest))
                    with open(manifest, "a", encoding="utf-8") as handle:
                        handle.write(lines)
                return effect

            def retry(lines: str):
                def effect(command, environment):
                    # A file of its own: the first run's lines stay until its result is known.
                    self.assertNotEqual(environment["PRISM_TEST_GATE_MANIFEST"], str(manifest))
                    self.assertIn("failed" if "failed" in before else "executed", manifest.read_text(encoding="utf-8"))
                    Path(environment["PRISM_TEST_GATE_MANIFEST"]).write_text(lines, encoding="utf-8")
                return effect

            cases = [
                # (the first run's gate lines, the retry's result and lines, the manifest after, the exit status)
                (f"executed core::test::other\nfailed {test_id}\n", (0, libtest_pass(), f"executed {test_id}\n"),
                 f"executed core::test::other\nexecuted {test_id}\n", 0),
                (f"failed {test_id}\nexecuted core::test::other\n", (101, libtest_failure("a_gated_case", passed=0),
                                                                    f"failed {test_id}\n"),
                 f"failed {test_id}\nexecuted core::test::other\nfailed {test_id}\n", 101),
                (f"executed {test_id}\n", (0, libtest_pass(), f"executed {test_id}\n"),
                 f"executed {test_id}\nexecuted {test_id}\n", 0),
                # Passed, by returning early: its skip line takes the failed line's place, for the proof to refuse.
                (f"failed {test_id}\n", (0, libtest_pass(), f"skipped {test_id}\n"), f"skipped {test_id}\n", 0),
            ]
            for before, (status, output, lines), after, exit_status in cases:
                with self.subTest(before=before, lines=lines):
                    manifest.unlink(missing_ok=True)
                    shard = Shard(
                        {gated: ended(101, libtest_failure("a_gated_case"), first(before)), COUNT: ended(status, output, retry(lines))},
                        environment={"PRISM_TEST_GATE_MANIFEST": str(manifest)},
                    )
                    self.assertEqual(shard.status, exit_status)
                    self.assertEqual(manifest.read_text(encoding="utf-8"), after)
                    self.assertEqual(sorted(path.name for path in Path(directory).iterdir()), ["manifest.txt"])
                    kept = f"the gate manifest's `failed {test_id}` of the first run is recorded here"
                    self.assertEqual([kept in line for line in shard.said("FLAKY ")],
                                     [True] if status == 0 and "failed" in before else [False] * (status == 0))
            # The proof, on the first case's manifest: one executed id, nothing failed.
            from scripts.check_gate_manifest import check, read_manifest
            manifest.write_text(cases[0][2], encoding="utf-8")
            self.assertEqual(check(read_manifest(manifest), ["core::test::a_gated_case", "core::test::other"]), ([], []))
            # The lines of other tests are not touched, and a retry that wrote nothing adds nothing.
            manifest.write_text(f"failed {test_id}_2\nfailed {test_id}\n", encoding="utf-8")
            removed = fold_retry_manifest(manifest, Path(directory) / "absent", test_id, True)
            self.assertEqual((removed, manifest.read_text(encoding="utf-8")), ([f"failed {test_id}"], f"failed {test_id}_2\n"))
            self.assertEqual(fold_retry_manifest(manifest, Path(directory) / "absent", test_id, False), [])
        # A library's and a hyphenated binary's tests carry the crate's name, as the gate writes it.
        self.assertEqual(runner.gate_id(("qbit-prism-server", "lib", "qbit_prism_server"), "ledger::tests::one"),
                         "qbit-prism-server::qbit_prism_server::ledger::tests::one")
        self.assertEqual(runner.gate_id(("qbit-prism-server", "bin", "qbit-prism-server"), "tests::one"),
                         "qbit-prism-server::qbit_prism_server::tests::one")


if __name__ == "__main__":
    unittest.main()
