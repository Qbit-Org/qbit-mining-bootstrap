#!/usr/bin/env python3
"""Run a deterministic shard of workspace Rust targets in required integration CI.

Keep each test binary intact so its fixtures and process-wide locks retain
Cargo's normal semantics. Discover targets from Cargo so new suites join CI.
Every workspace target runs, in exactly one shard: a gated test can be written
in any of them, and scripts/check_gate_manifest.py proves from what the shards
executed that none was skipped. Documentation tests are not run: each
command names one library, binary, test, bench or example. The gated list is
read before anything runs, so a list that is missing, unsorted or repeats a
line, or a line that names a binary no target builds, stops the shard.

Balance. Targets go longest first to the lightest shard. The weights are the
measured seconds in test/prism-rust-shard-durations.json, which also names the
runs they came from; a target the file does not hold gets the default the file
states. The numbers are true of those runs only. To renew them, download the
`prism-gate-shard-<n>` artifacts of some green runs and run

    python3 scripts/run_rust_test_shard.py --refresh-durations <log> [<log> ...]

Each command prints one `rust-test-shard-duration:` line, which the shard log
keeps. A command's seconds include whatever it had to build first, and a
shard runs its targets by name: the build the shard's targets share lands on
the first of them, so a weight can hold a build that another target pays
after the next refresh.

Failures. Every command of the shard runs. The failures are printed together
at the end. Unless every failed test then passes when it is run again (next
paragraph), the exit status is that of the first failing command, or 1 when
a signal killed that command.

A failed test is run once more. When a command fails and its test binary ran
to its end and named the tests that failed, each of them is run again, alone,
with --exact, in a process of its own, after the shard's last command. A test
that then passes is FLAKY: the shard passes, and the test, its binary and both
results are printed and written to the job summary. A test that fails again
fails the shard. Nothing is run again when the binary's own results are not
known (a build failure, a crash, a signal, a retry that ran out of time), or
when more tests failed in the shard than RETRY_LIMIT: those failures stand.
The first run's output stays in the log above the retry's. A gated test's
retry writes its gate lines to a file of its own, which is then folded into
the shard's manifest (fold_retry_manifest).
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import datetime
import json
import math
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time

if __package__:
    from .check_gate_manifest import ManifestError, read_expected
else:
    from check_gate_manifest import ManifestError, read_expected


ROOT = Path(__file__).resolve().parents[1]
DURATIONS_PATH = ROOT / "test" / "prism-rust-shard-durations.json"
GATED_LIST_PATH = ROOT / "test" / "prism-gated-tests.txt"
KINDS = ("lib", "bin", "test", "bench", "example")
COMPACT_SCALE = ("qbit-prism-server", "test", "compact_runtime_scale")
# These ignored database contracts must be selected explicitly. Run each only
# on the shard that owns its ordinary test target; test/prism-native-tests.sh
# runs the same selections locally.
IGNORED = {
    ("qbit-prism-server", "test", "stratum_admission_postgres"): [
        "--exact",
        "ten_thousand_unsubscribed_connections_do_not_advance_postgres_sequence",
    ],
    ("qbit-prism-server", "test", "observability_database"): [],
    # Run the real scale cases serially under optimized runtime code; each
    # owns a private durable primary for its insert-LSN measurements.
    COMPACT_SCALE: ["--test-threads=1"],
    ("qbit-prism-server", "test", "issued_job_dependency"): ["--test-threads=2"],
}
# The cargo arguments an --ignored selection adds to its target's ordinary
# ones. The scale cases run optimized code built with [profile.scale-test] of
# Cargo.toml: release's optimisation without its thin LTO and single codegen
# unit, which the shipped binaries keep and this test does not measure.
IGNORED_CARGO_ARGUMENTS = {COMPACT_SCALE: ["--profile", "scale-test"]}

Target = tuple[str, str, str]

# A shard runs its failed tests again only when at most this many failed in
# it. Both shards that failed on 3.x.x on 2026-12-22 for a timing-sensitive
# test (runs 51091128657 and 51090465751) held one failed test, and each of the
# known timing-sensitive failures is a single test. Three leaves room for
# several of them to meet in one shard at a busy time; more failures than
# that are a change that broke something, and running each again would only
# delay saying so.
RETRY_LIMIT = 3
# A test run again alone gets the seconds its whole command took, and this
# much more: alone it cannot need longer than the binary that held it.
RETRY_MARGIN_SECONDS = 60
# The status `cargo test` ends with when a test binary it ran reported failed
# tests. Any other failing status is not a test's failure: cargo itself was
# killed, or could not start.
CARGO_TEST_FAILED = 101
SHARD_PREFIX = "rust-test-shard:"

# The gate's manifest (crates/qbit-prism-test-gate); a retry gets its own.
GATE_MANIFEST_VARIABLE = "PRISM_TEST_GATE_MANIFEST"

# The two lines a shard writes for the next refresh. Their format is fixed:
# --refresh-durations reads them back from the uploaded shard logs.
SPREAD_SECONDS = 60
RUN_PREFIX = "rust-test-shard-run:"
DURATION_PREFIX = "rust-test-shard-duration:"
RUN_LINE = re.compile(
    re.escape(RUN_PREFIX) + r" run=([A-Za-z0-9_.-]+) shard=(\d+)/(\d+) date=(\d{4}-\d{2}-\d{2})"
)
DURATION_LINE = re.compile(
    re.escape(DURATION_PREFIX)
    + r" (passed|failed) (\d+(?:\.\d+)?) ([A-Za-z0-9_-]+)::(" + "|".join(KINDS) + r")::([A-Za-z0-9_.-]+)"
    r" (ordinary|ignored)"
)
# A test may end its output without a newline, which glues the duration line
# to it: the refresh takes the record from the end of a line.
DURATION_AT_END = re.compile(DURATION_LINE.pattern + "$")
TARGET_KEY = re.compile(r"([A-Za-z0-9_-]+)::(" + "|".join(KINDS) + r")::([A-Za-z0-9_.-]+)")


def key(target: Target) -> str:
    return "::".join(target)


def shown(path: Path) -> str:
    """A path as messages print it: relative to the repository when inside it."""
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def workspace_targets(metadata: dict) -> list[Target]:
    targets = []
    for package in metadata["packages"]:
        if package["id"] not in metadata["workspace_members"]:
            continue
        for target in package["targets"]:
            kinds = target["kind"]
            if kinds == ["custom-build"]:
                continue
            if len(kinds) != 1 or kinds[0] not in KINDS:
                raise ValueError(f"unsupported target kind: {kinds}")
            targets.append((package["name"], kinds[0], target["name"]))
    return sorted(targets)


@dataclass(frozen=True)
class Durations:
    """The checked-in weights and where they were measured."""

    default: float
    seconds: dict[Target, float]
    runs: tuple[str, ...]
    first: str
    last: str
    # Targets whose samples differ widely: fastest, slowest, number of samples.
    spread: dict[Target, tuple[float, float, int]] = field(default_factory=dict)

    def weight(self, target: Target) -> float:
        return self.seconds.get(target, self.default)


def _unique_pairs(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError(f"repeats the key {name!r}")
        result[name] = value
    return result


def _seconds(value: object, what: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise ValueError(f"{what} must be a finite number of seconds, zero or more, not {value!r}")
    return float(value)


def load_durations(path: Path) -> Durations:
    """Read the weights. A missing, unreadable or malformed file is an error:
    there are no built-in weights to fall back to."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_pairs)
        if not isinstance(data, dict):
            raise ValueError("must hold one JSON object")
        for name in ("default_seconds", "measured", "seconds"):
            if name not in data:
                raise ValueError(f"has no {name!r}")
        default = _seconds(data["default_seconds"], "default_seconds")
        if default <= 0:
            # With no weight at all every target would go to the first shard.
            raise ValueError("default_seconds must be more than zero")
        measured = data["measured"]
        if not isinstance(measured, dict):
            raise ValueError("'measured' must be an object")
        runs = measured.get("runs")
        if not isinstance(runs, list) or not runs or not all(isinstance(run, str) and run for run in runs):
            raise ValueError("'measured.runs' must name at least one run")
        for name in ("first", "last"):
            try:
                datetime.date.fromisoformat(measured.get(name))
            except (TypeError, ValueError):
                raise ValueError(f"'measured.{name}' must be a YYYY-MM-DD date") from None
        if not isinstance(data["seconds"], dict):
            raise ValueError("'seconds' must be an object")
        seconds = {}
        for name, value in data["seconds"].items():
            matched = TARGET_KEY.fullmatch(name)
            if matched is None:
                raise ValueError(f"{name!r} is not a <package>::<kind>::<name> target")
            seconds[matched.groups()] = _seconds(value, name)
        # Optional: a file written before the refresh recorded it has none.
        if not isinstance(data.get("spread", {}), dict):
            raise ValueError("'spread' must be an object")
        spread = {}
        for name, entry in data.get("spread", {}).items():
            matched = TARGET_KEY.fullmatch(name)
            if matched is None or matched.groups() not in seconds:
                raise ValueError(f"'spread' names {name!r}, which 'seconds' does not hold")
            if not isinstance(entry, dict) or set(entry) != {"fastest", "slowest", "samples"}:
                raise ValueError(f"the spread of {name} must give fastest, slowest and samples")
            fastest = _seconds(entry["fastest"], f"the fastest sample of {name}")
            slowest = _seconds(entry["slowest"], f"the slowest sample of {name}")
            samples = entry["samples"]
            if isinstance(samples, bool) or not isinstance(samples, int) or samples < 2:
                raise ValueError(f"the spread of {name} must count at least two samples, not {samples!r}")
            if not fastest <= seconds[matched.groups()] <= slowest:
                raise ValueError(f"the weight of {name} must lie between its fastest and its slowest sample")
            spread[matched.groups()] = (fastest, slowest, samples)
    except OSError as error:
        raise ValueError(f"cannot read the shard durations {path}: {error.strerror or error}") from None
    except ValueError as error:  # includes json.JSONDecodeError and UnicodeDecodeError
        raise ValueError(f"shard durations {path}: {error}") from None
    return Durations(default, seconds, tuple(runs), measured["first"], measured["last"], spread)


def gated_binaries(path: Path) -> set[tuple[str, str]]:
    """Every `<package>::<binary>` the gated list names."""
    try:
        return {tuple(test_id.split("::")[:2]) for test_id in read_expected(path)}
    except (ManifestError, OSError, UnicodeDecodeError) as error:
        raise ValueError(f"gated list: {error}") from None


def crate_name(name: str) -> str:
    return name.replace("-", "_")


def check_gated_list(metadata: dict, gated: set[tuple[str, str]]) -> None:
    """Refuse a gated list that names a binary no workspace target builds.

    Such a line is stale: its test can never execute, and the proof would say
    so only after the shards have run.
    """
    known = {(package, crate_name(name)) for package, _, name in workspace_targets(metadata)}
    unknown = sorted(gated - known)
    if unknown:
        raise ValueError(
            "the gated list names a binary that is no workspace target: "
            + ", ".join("::".join(pair) for pair in unknown)
        )


@dataclass
class Plan:
    shards: list[list[Target]]
    loads: list[float]
    durations: Durations


def plan_shards(metadata: dict, count: int, durations: Durations, gated: set[tuple[str, str]]) -> Plan:
    if count < 1:
        raise ValueError("require shard-count > 0 and 0 <= shard-index < shard-count")
    check_gated_list(metadata, gated)
    loads = [0.0] * count
    shards: list[list[Target]] = [[] for _ in range(count)]
    for target in sorted(workspace_targets(metadata), key=lambda target: (-durations.weight(target), target)):
        lightest = min(range(count), key=lambda shard: (loads[shard], shard))
        loads[lightest] += durations.weight(target)
        shards[lightest].append(target)
    # A shard runs its targets by name, as it always has. Running each
    # shard's heaviest target first was tried, to keep the build a shard
    # shares on one target: in both CI runs that did so, live_regtest ran
    # first in its shard and its weighted_recipients tests took their slow
    # path (about 200 s more), against 3 of 17 runs in name order. No cause
    # was found, so the order stays the one that was measured.
    return Plan([sorted(shard) for shard in shards], loads, durations)


def target_commands(targets: list[Target]) -> list[tuple[Target, str, list[str]]]:
    """Each target's ordinary command and, for a key of IGNORED, its --ignored one, in the given order."""
    commands = []
    for package, kind, name in targets:
        command = ["cargo", "test", "--locked", "-p", package, f"--{kind}"]
        if kind != "lib":
            command.append(name)
        commands.append(((package, kind, name), "ordinary", command + ["--", "--nocapture"]))
        if (package, kind, name) in IGNORED:
            commands.append((
                (package, kind, name), "ignored",
                command + IGNORED_CARGO_ARGUMENTS.get((package, kind, name), [])
                + ["--", "--ignored", "--nocapture"] + IGNORED[package, kind, name],
            ))
    return commands


def shard_commands(plan: Plan, index: int) -> list[list[str]]:
    if not 0 <= index < len(plan.shards):
        raise ValueError("require shard-count > 0 and 0 <= shard-index < shard-count")
    if not plan.shards[index]:
        raise ValueError("shard contains no targets; reduce shard-count")
    return [command for _, _, command in target_commands(plan.shards[index])]


def describe_plan(plan: Plan, index: int, path: Path) -> list[str]:
    """What the shard will run and on which weights, for the dry run, the log and the job summary."""
    durations = plan.durations
    targets = plan.shards[index]
    defaulted = [target for target in targets if target not in durations.seconds]
    lines = [
        f"shard {index} of {len(plan.shards)}: {len(targets)} of {sum(map(len, plan.shards))} targets,"
        f" predicted {plan.loads[index]:.0f} s",
        "predicted seconds per shard: " + " ".join(f"{load:.0f}" for load in plan.loads)
        + f"; spread {max(plan.loads) - min(plan.loads):.0f}",
        f"weights: {shown(path)}, measured {durations.first} to {durations.last}"
        f" in runs {' '.join(durations.runs)}",
        f"{len(defaulted)} of this shard's targets have no measurement and weigh"
        f" the default {durations.default:.0f} s",
        "this shard's targets and their seconds:",
    ]
    for target in targets:
        source = "measured" if target in durations.seconds else "default, not measured"
        if target in durations.spread:
            # A median of two behaviours: say how far the samples lie apart.
            fastest, slowest, samples = durations.spread[target]
            source += f", {fastest:.0f} to {slowest:.0f} s over {samples} samples"
        lines.append(f"  {key(target)}: {durations.weight(target):.0f} s ({source})")
    return lines


@dataclass
class Outcome:
    """How one command ended and what it printed."""

    status: int
    output: str
    seconds: float
    timed_out: bool = False


def echo(data: bytes) -> None:
    """Copy a command's output to standard output, as the bytes it wrote where standard output takes bytes."""
    binary = getattr(sys.stdout, "buffer", None)
    if binary is None:
        sys.stdout.write(data.decode("utf-8", errors="replace"))
    else:
        sys.stdout.flush()
        binary.write(data)
    sys.stdout.flush()


def run_command(command: list[str], environment: dict[str, str], timeout: float | None = None) -> Outcome:
    """Run one command from the repository root; return its status and what it printed.

    Its standard output and standard error go to one file, which is copied to
    this process's standard output while the command runs: the log shows a
    test's output as it is written and in the order it was written, and the
    text is still here to read once the command has ended. A file and not a
    pipe, because a process the command leaves behind keeps a pipe open, and
    reading that pipe to its end would hold the shard up.

    With a timeout the command runs in a process group of its own, and the
    whole group is killed when the time is up: the servers a test started go
    with it. The command is also stopped when this process is interrupted.
    """
    started = time.monotonic()
    directory = tempfile.mkdtemp(prefix="rust-test-shard-")
    path = os.path.join(directory, "output")
    chunks: list[bytes] = []
    timed_out = False
    try:
        # Opened for appending: every write lands at the end, whichever
        # process makes it.
        with open(path, "ab") as sink, open(path, "rb") as source:
            def copy() -> None:
                for chunk in iter(lambda: source.read(1 << 16), b""):
                    chunks.append(chunk)
                    echo(chunk)

            process = subprocess.Popen(
                command, cwd=ROOT, env=environment, stdout=sink, stderr=subprocess.STDOUT,
                start_new_session=timeout is not None,
            )
            try:
                while True:
                    try:
                        process.wait(timeout=0.1)
                        break
                    except subprocess.TimeoutExpired:
                        copy()
                        if timeout is not None and time.monotonic() - started >= timeout:
                            timed_out = True
                            break
            finally:
                if process.poll() is None:
                    if timeout is None:
                        process.kill()
                    else:
                        try:
                            os.killpg(process.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                    process.wait()
            copy()
    finally:
        shutil.rmtree(directory, ignore_errors=True)
    return Outcome(
        process.returncode, b"".join(chunks).decode("utf-8", errors="replace"), time.monotonic() - started, timed_out,
    )


# What libtest and cargo print when a test binary ends. A test's name is its
# module path: anything else on such a line is not a name this script runs.
TEST_NAME = re.compile(r"[A-Za-z0-9_]+(?:::[A-Za-z0-9_]+)*")
RUNNING_LINE = re.compile(r"running (\d+) tests?")
RESULT_LINE = re.compile(
    r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out;"
    r" finished in \d+(?:\.\d+)?s"
)
RERUN_LINE = re.compile(r"error: test failed, to rerun pass `[^`]*`")


def _lines(output: str) -> list[str]:
    """The lines of a command's output, without the empty ones at its end."""
    lines = [line.rstrip("\r") for line in output.split("\n")]
    while lines and not lines[-1].strip():
        lines.pop()
    return lines


def failed_tests(output: str) -> list[str] | None:
    """The tests a failed `cargo test` command's binary named as failed, or
    None when the binary's own results are not known.

    They are known when the output ends as a test binary that ran to its end
    ends it: libtest's list of failed tests, its `test result: FAILED` line
    with as many failures as the list names, and then cargo's `error: test
    failed, to rerun pass` and nothing after it. Cargo prints that line alone
    only for a binary that exited with libtest's own status; after a signal,
    an abort or any other exit it adds the cause, and the output then does
    not end this way. Nor does it after a build failure, which has no result
    line. The first `running N tests` line must count the tests the result
    line accounts for, so the result is that of the binary cargo started and
    not of a process a test started. Anything else (a name that is no test
    path, a line written into the list by another process) is None: the
    failure stands and nothing is run again.
    """
    lines = _lines(output)
    if not lines or not RERUN_LINE.fullmatch(lines.pop()):
        return None
    while lines and not lines[-1].strip():
        lines.pop()
    result = RESULT_LINE.fullmatch(lines.pop()) if lines else None
    if result is None or result[1] != "FAILED" or not lines or lines.pop() != "":
        return None
    names = []
    while lines and lines[-1].startswith("    "):
        names.append(lines.pop()[4:])
    names.reverse()
    if not lines or lines[-1] != "failures:":
        return None
    passed, failed, ignored, measured = (int(result[group]) for group in (2, 3, 4, 5))
    if failed < 1 or len(names) != failed or len(set(names)) != failed:
        return None
    if not all(TEST_NAME.fullmatch(name) for name in names):
        return None
    running = next(filter(None, map(RUNNING_LINE.fullmatch, lines)), None)
    if running is None or int(running[1]) != passed + failed + ignored + measured:
        return None
    return names


def retry_passed(outcome: Outcome) -> bool:
    """Whether a retry ran its one test and the test passed.

    The command succeeded and the last result libtest printed is for exactly
    one passed test. A selection that matched no test also succeeds, with
    nothing run: it is not a pass. Lines after the result (a server the test
    started, saying it stops) do not undo it: cargo's status already says no
    selected test failed.
    """
    result = next(filter(None, map(RESULT_LINE.fullmatch, reversed(_lines(outcome.output)))), None)
    return (
        outcome.status == 0 and not outcome.timed_out and result is not None and result[1] == "ok"
        and (int(result[2]), int(result[3])) == (1, 0)
    )


def retry_command(command: list[str], test: str) -> list[str]:
    """The command that runs one test of `command`'s binary again, alone: the
    same cargo arguments, its profile among them, --ignored when the command
    selected the ignored tests, and the test by its exact name."""
    split = command.index("--")
    selection = ["--ignored"] if "--ignored" in command[split:] else []
    return command[:split] + ["--"] + selection + ["--nocapture", "--exact", test]


def gate_id(target: Target, test: str) -> str:
    """The id the gate gives a test of this target (crates/qbit-prism-test-gate, Site::test_id)."""
    return f"{target[0]}::{crate_name(target[2])}::{test}"


def fold_retry_manifest(manifest: Path, retry: Path, test_id: str, passed: bool) -> list[str]:
    """Fold the gate lines one test's retry wrote into the shard's manifest;
    return the lines of the first run that were taken out of it.

    The retry's lines are appended as the gate wrote them. When the retry
    passed, the `failed` lines the first run wrote for this test are taken out
    first and returned for the FLAKY record: the proof reads a `failed` line
    as a gated test that could not run, and the retry's lines now say whether
    this one did. A retry that did not pass takes nothing out. Nothing else
    writes the manifest meanwhile: the shard's last command has ended, and
    the retry wrote to its own file.
    """
    try:
        added = retry.read_text(encoding="utf-8", errors="surrogateescape")
    except FileNotFoundError:
        added = ""
    removed: list[str] = []
    if passed and manifest.exists():
        kept = []
        for line in manifest.read_text(encoding="utf-8", errors="surrogateescape").splitlines(keepends=True):
            if line.rstrip("\n") == f"failed {test_id}":
                removed.append(line.rstrip("\n"))
            else:
                kept.append(line)
        if removed:
            rewritten = manifest.with_name(manifest.name + ".rewritten")
            rewritten.write_text("".join(kept), encoding="utf-8", errors="surrogateescape")
            os.replace(rewritten, manifest)
    if added:
        with open(manifest, "a", encoding="utf-8", errors="surrogateescape") as handle:
            handle.write(added)
    retry.unlink(missing_ok=True)
    return removed


@dataclass
class Failure:
    """A command of the shard that failed."""

    target: Target
    run: str
    command: list[str]
    status: int
    seconds: float
    # The tests its binary named as failed; None when its results are not known.
    tests: list[str] | None


def run_shard(
    plan: Plan, index: int, summary: str | None, environment: dict[str, str], deadline: float | None = None,
) -> int:
    """Run every command of the shard, then each failed test once more, alone;
    return the shard's exit status.

    `deadline` is the time.monotonic() by which the shard must have ended: no
    retry starts with less than its margin left, and none runs past it.
    """
    commands = target_commands(plan.shards[index])

    def note(text: str) -> None:
        if summary:
            with open(summary, "a", encoding="utf-8") as handle:
                handle.write(text)

    def say(line: str) -> None:
        print(f"{SHARD_PREFIX} {line}", flush=True)

    note("| Command | Seconds | Result |\n| --- | ---: | --- |\n")
    failures: list[Failure] = []
    started_shard = time.monotonic()
    for target, run, command in commands:
        print(shlex.join(command), flush=True)
        outcome = run_command(command, environment)
        result = "passed" if outcome.status == 0 else "failed"
        if outcome.status != 0:
            tests = failed_tests(outcome.output) if outcome.status == CARGO_TEST_FAILED else None
            failures.append(Failure(target, run, command, outcome.status, outcome.seconds, tests))
        # A failed command's seconds are recorded as failed: it may have died
        # early, so the refresh never takes them as a weight.
        print(f"{DURATION_PREFIX} {result} {outcome.seconds:.1f} {key(target)} {run}", flush=True)
        note(f"| `{shlex.join(command)}` | {outcome.seconds:.0f} | {result} |\n")

    # The record: one line for each test that was run again and for each
    # failure that was not, the same in the log and in the summary.
    flaky: list[str] = []
    standing: list[str] = []
    again = [(failure, test) for failure in failures for test in failure.tests or []]
    for failure in failures:
        if failure.tests is None:
            standing.append(
                f"NOT RETRIED {key(failure.target)} ({failure.run} run): the command ended with status"
                f" {failure.status} and its test binary did not say which tests failed (a build failure, a crash"
                " or a signal), and running it again would not make that a pass"
            )
    for failure, test in again:
        name = f"{test} of {key(failure.target)} ({failure.run} run)"
        if len(again) > RETRY_LIMIT:
            standing.append(
                f"NOT RETRIED {name}: failed in the shard's run, in which {len(again)} tests failed, more than the"
                f" {RETRY_LIMIT} a shard runs again"
            )
            continue
        timeout = failure.seconds + RETRY_MARGIN_SECONDS
        if deadline is not None:
            left = deadline - time.monotonic()
            if left < RETRY_MARGIN_SECONDS:
                standing.append(
                    f"NOT RETRIED {name}: failed in the shard's run, and the shard has no time left to run it again"
                )
                continue
            timeout = min(timeout, left)
        command = retry_command(failure.command, test)
        say(f"running {name} again, alone, for at most {timeout:.0f} s")
        print(shlex.join(command), flush=True)
        retry_environment = dict(environment)
        manifest = environment.get(GATE_MANIFEST_VARIABLE, "").strip()
        if manifest:
            # The retry's gate lines go to a file of their own, so the first
            # run's stay as they are until the retry's result is known.
            retry_manifest = Path(manifest + ".retry")
            retry_manifest.unlink(missing_ok=True)
            retry_environment[GATE_MANIFEST_VARIABLE] = str(retry_manifest)
        outcome = run_command(command, retry_environment, timeout=timeout)
        passed = retry_passed(outcome)
        removed = fold_retry_manifest(Path(manifest), retry_manifest, gate_id(failure.target, test), passed) if manifest else []
        if passed:
            line = f"FLAKY {name}: failed in the shard's run, passed when run again alone ({outcome.seconds:.0f} s)"
            if removed:
                line += (
                    "; the gate manifest's " + ", ".join(f"`{entry}`" for entry in removed)
                    + " of the first run is recorded here, and the manifest now holds the retry's lines in its place"
                )
            flaky.append(line)
        elif outcome.timed_out:
            standing.append(
                f"FAILED {name}: failed in the shard's run; run again alone it did not end in {timeout:.0f} s and"
                " was stopped"
            )
        elif outcome.status == CARGO_TEST_FAILED and failed_tests(outcome.output) == [test]:
            standing.append(f"FAILED TWICE {name}: failed in the shard's run, failed again when run again alone")
        else:
            standing.append(
                f"FAILED {name}: failed in the shard's run; run again alone, the command ended with status"
                f" {outcome.status} and no result for the test"
            )

    total = time.monotonic() - started_shard
    closing = [
        f"shard {index} took {total:.0f} s for {len(commands)} commands, predicted {plan.loads[index]:.0f} s;"
        f" {len(failures)} failed"
    ]
    closing.extend(f"failed with status {failure.status}: {shlex.join(failure.command)}" for failure in failures)
    closing.extend(flaky + standing)
    failed = bool(standing)
    if failures and not failed:
        closing.append(
            f"the shard passes: each of the {len(flaky)} tests that failed passed when run again alone, and is"
            " recorded as FLAKY above"
        )
    elif failed:
        closing.append(f"the shard fails: {len(standing)} failures stand")
    for line in closing:
        say(line)
    note("\n" + "".join(f"{line}\n\n" for line in closing[:1 + len(failures)]))
    if flaky:
        note("### FLAKY: failed in the shard's run, passed when run again alone\n\n")
        note("".join(f"- {line}\n" for line in flaky) + "\n")
    if standing:
        note("### Failures that stand\n\n" + "".join(f"- {line}\n" for line in standing) + "\n")
    if failures:
        note(f"{closing[-1]}\n\n")
    if not failed:
        return 0
    return failures[0].status if failures[0].status > 0 else 1


def refresh_durations(logs: list[Path], metadata: dict, path: Path) -> list[str]:
    """Rewrite the weights from shard logs; return what to tell the caller.

    A target's sample in one log is its ordinary command plus, for a key of
    IGNORED, its --ignored command. A sample with a failed or missing command
    is dropped. The weight is the median of the samples across the logs.
    A target whose slowest sample is a minute or more over its fastest is
    also listed under "spread", so the file says where a median hides two
    behaviours.

    The logs must be one per shard and cover every shard of each run they
    come from: the file is rewritten whole, so a refresh from part of a run
    would leave the targets of the other shards at the default weight.
    Nothing is written when they do not. Every workspace target that still
    gets no weight (new since the runs, failed in them, or without a readable
    duration line) is named in the report.
    """
    samples: dict[Target, list[float]] = {}
    covered: dict[str, dict[int, Path]] = {}
    shard_counts: dict[str, set[int]] = {}
    dates: set[str] = set()
    rejected: set[Target] = set()
    for log in logs:
        try:
            lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError as error:
            raise ValueError(f"cannot read the shard log {log}: {error.strerror or error}") from None
        headers = [matched for matched in map(RUN_LINE.fullmatch, lines) if matched]
        if not headers:
            raise ValueError(f"{log} has no '{RUN_PREFIX}' line, so it does not say which run it measured")
        if len(headers) > 1:
            raise ValueError(f"{log} has {len(headers)} '{RUN_PREFIX}' lines; give the log of one shard at a time")
        run, index, count = headers[0][1], int(headers[0][2]), int(headers[0][3])
        if index >= count:
            raise ValueError(f"{log} says it is shard {index} of {count}")
        if index in covered.setdefault(run, {}):
            raise ValueError(f"{covered[run][index]} and {log} are both shard {index} of run {run}")
        covered[run][index] = log
        shard_counts.setdefault(run, set()).add(count)
        dates.add(headers[0][4])
        seen: dict[Target, dict[str, list[tuple[str, float]]]] = {}
        for matched in filter(None, map(DURATION_AT_END.search, lines)):
            target = (matched[3], matched[4], matched[5])
            seen.setdefault(target, {}).setdefault(matched[6], []).append((matched[1], float(matched[2])))
        for target, by_run in seen.items():
            needed = ["ordinary"] + (["ignored"] if target in IGNORED else [])
            results = [by_run.get(run, []) for run in needed]
            if all(len(result) == 1 and result[0][0] == "passed" for result in results):
                samples.setdefault(target, []).append(sum(result[0][1] for result in results))
            else:
                rejected.add(target)
    for run in sorted(covered):
        if len(shard_counts[run]) > 1:
            raise ValueError(f"the logs of run {run} disagree on its number of shards")
        count = next(iter(shard_counts[run]))
        absent = sorted(set(range(count)) - set(covered[run]))
        if absent:
            raise ValueError(
                f"the logs do not cover run {run}: of its {count} shards, {' and '.join(map(str, absent))}"
                " missing; a refresh from part of a run would leave their targets without a weight"
            )
    runs = set(covered)
    existing = set(workspace_targets(metadata))
    seconds = {
        key(target): round(statistics.median(values))
        for target, values in samples.items() if target in existing
    }
    if not seconds:
        raise ValueError("the logs hold no passed duration of a workspace target; nothing was written")
    data = {
        "about": (
            "Seconds per target in the prism-native-postgres shards of ci.yml: the ordinary and the"
            " --ignored command together, builds included, as the median over the shard logs of the"
            " runs below; \"spread\" lists the targets whose samples differ by a minute or more."
            " True of those runs only. Rewritten by"
            " `python3 scripts/run_rust_test_shard.py --refresh-durations <shard logs>`;"
            " do not edit by hand."
        ),
        # At least one second: a default of zero would weigh nothing.
        "default_seconds": max(1, round(statistics.median(seconds.values()))),
        "measured": {
            "first": min(dates),
            "last": max(dates),
            "logs": len(logs),
            "runs": sorted(runs),
        },
        "seconds": dict(sorted(seconds.items())),
        "spread": {
            key(target): {"fastest": round(min(values)), "slowest": round(max(values)), "samples": len(values)}
            for target, values in sorted(samples.items())
            if target in existing and max(values) - min(values) >= SPREAD_SECONDS
        },
    }
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    gone = sorted(key(target) for target in samples if target not in existing)
    unweighed = sorted(key(target) for target in existing if key(target) not in seconds)
    report = [
        f"wrote {len(seconds)} of {len(existing)} workspace targets from {len(logs)} logs of {len(runs)} runs"
        f" to {shown(path)}; default {data['default_seconds']} s",
    ]
    if gone:
        report.append(f"dropped {len(gone)} targets that no longer exist: " + " ".join(gone))
    if unweighed:
        report.append(
            f"{len(unweighed)} workspace targets have no weight from these logs and weigh the default: "
            + " ".join(
                name + (" (only failed or incomplete runs)" if TARGET_KEY.fullmatch(name).groups() in rejected
                        else " (no duration line)")
                for name in unweighed
            )
        )
    return report


def main(argv: list[str] | None = None) -> int:
    started = time.monotonic()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--shard-index", type=int)
    parser.add_argument("--shard-count", type=int)
    parser.add_argument("--dry-run", action="store_true", help="print the plan and the commands without running tests")
    parser.add_argument(
        "--refresh-durations", nargs="+", type=Path, metavar="LOG",
        help=f"rewrite {shown(DURATIONS_PATH)} from these shard logs instead of running a shard",
    )
    parser.add_argument(
        "--time-limit-minutes", type=float, metavar="MINUTES",
        help="the minutes this run may take in all: no failed test is run again past them",
    )
    args = parser.parse_args(argv)
    refresh = args.refresh_durations is not None
    coordinates = [args.shard_index is not None, args.shard_count is not None]
    limited = args.time_limit_minutes is not None
    if (refresh and (any(coordinates) or args.dry_run or limited)) or (not refresh and not all(coordinates)):
        parser.error("give --shard-index and --shard-count, or --refresh-durations alone")
    if args.time_limit_minutes is not None and not args.time_limit_minutes > 0:
        parser.error("--time-limit-minutes must be more than zero")
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    try:
        metadata = json.loads(subprocess.check_output(
            ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"],
            cwd=ROOT, text=True,
        ))
        if refresh:
            for line in refresh_durations(args.refresh_durations, metadata, DURATIONS_PATH):
                print(line)
            return 0
        plan = plan_shards(metadata, args.shard_count, load_durations(DURATIONS_PATH), gated_binaries(GATED_LIST_PATH))
        commands = shard_commands(plan, args.shard_index)
        description = describe_plan(plan, args.shard_index, DURATIONS_PATH)
        if args.dry_run:
            for line in description:
                print(f"# {line}")
            for command in commands:
                print(shlex.join(command))
            return 0
        today = datetime.datetime.now(datetime.timezone.utc).date().isoformat()
        run = os.environ.get("GITHUB_RUN_ID") or "local"
        # Flush each line: cargo writes to the same pipe, and the log keeps the order.
        print(f"{RUN_PREFIX} run={run} shard={args.shard_index}/{args.shard_count} date={today}", flush=True)
        for line in description:
            print(f"# {line}", flush=True)
        if summary:
            with open(summary, "a", encoding="utf-8") as handle:
                handle.write("```\n" + "\n".join(description) + "\n```\n\n")
        deadline = None if args.time_limit_minutes is None else started + args.time_limit_minutes * 60
        return run_shard(plan, args.shard_index, summary, dict(os.environ), deadline)
    except ValueError as error:
        parser.error(str(error))
    except subprocess.CalledProcessError as error:
        return error.returncode if error.returncode > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
