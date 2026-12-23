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
keeps. Without --prebuilt a command's seconds include whatever it had to build
first, and a shard runs its targets by name: the build the shard's targets
share lands on the first of them, so a weight can hold a build that another
target pays after the next refresh. With --prebuilt they hold no build.

Failures. Every command of the shard runs. The failures are printed together
at the end. Unless every failed test then passes when it is run again (next
paragraph), the exit status is that of the first failing command, or 1 when
a signal killed that command.

A failed test is run once more. When a command fails and its test binary ran
to its end and named the tests that failed, each of them is run again, alone,
with --exact, in a process of its own, after the shard's last command. A test
that then passes is FLAKY: the shard passes, and the test, its binary and both
results are printed and written to the job summary, and under GitHub Actions
as a warning annotation on the run. A test that fails again fails the shard.
Nothing is run again when the binary's own results are not known (a build
failure, a crash, a signal, a retry that ran out of time), or when more tests
failed in the shard than RETRY_LIMIT: those failures stand.
The first run's output stays in the log above the retry's. A gated test's
retry writes its gate lines to a file of its own, which is then folded into
the shard's manifest (fold_retry_manifest).

Build once. `--build` builds every test binary the shards run, and what the
tests build themselves, into target/, and writes target/prism-test-binaries.json:
the tree, the checkout's path, the compiler and the host they were built on,
and each command's binary. It stops at the first build that fails. With
--shard-count it also writes, for each shard, the list of what only other
shards run (target/prism-test-binaries.shard-<n>.exclude), so that a shard
can be sent target/ without it. A shard run with `--prebuilt` builds nothing:
it refuses a record made of another tree, path, compiler or host, or one of
whose binaries is missing, then runs the same `cargo test` commands with a
compiler wrapper that refuses to compile. Cargo starts each binary itself, so
it has the directory and the variables `cargo test` gives it. A command that
makes cargo ask for a compile stops the shard there: the commands after it
are reported as not run. Both refuse a checkout with uncommitted changes to
tracked files: the record names the tree of the commit checked out.

`--prebuilt` alone changes nothing under target/: cargo still judges what is
stale, and what it finds stale it is refused. A checkout made after the build
has newer files than an unpacked target/ for that reason alone, and there
cargo would find everything stale. `--unpacked` says that this is such a
checkout: after checking that every file in the build's profile directories
is as --build recorded it, the shard gives those directories, and no other
part of target/, one modification time. It is for --build's archive, unpacked
once into a new checkout; CI's shards pass it. It refuses the record of a
build whose profile directories already held files when it started, since
those would get the new time with the build's own; and it checks the
checkout and the files once more after fetching the dependencies' sources,
right before it gives the time. --build for its part reads the checkout
again when its builds have ended, and records nothing if it changed.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import datetime
import json
import math
import os
from pathlib import Path
import platform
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
# A command stopped at its time limit may have written more than was copied
# to the log by then. That much longer is it still copied; what is left after
# that is counted and said, not copied: it wrote faster than the log takes it.
DRAIN_SECONDS = 5
# The most that is copied to the log between two looks at the clock.
COPY_BYTES = 1 << 16
# Of a command's output this much is kept for this script to read; all of it
# goes to the log. What is read is at both ends: cargo's `Running` line and
# the binary's `running N tests` first, the result and the failed tests'
# names last. So the start is kept, and a command that writes more than this
# has no result here: no test of it is run again, and as a retry it is not a
# pass. Memory then does not grow with what a command writes. 64 MiB; the
# longest output of a command in run 51206044987 was 160 KB.
KEPT_BYTES = 1 << 26
# The status `cargo test` ends with when a test binary it ran reported failed
# tests. Any other failing status is not a test's failure: cargo itself was
# killed, or could not start.
CARGO_TEST_FAILED = 101
SHARD_PREFIX = "rust-test-shard:"
# How a --prebuilt shard's log says what it ran. --refresh-durations looks for
# it: the seconds of such a shard's commands hold no build.
PREBUILT_NOTICE = f"{SHARD_PREFIX} running the test binaries recorded in"

# What --build writes and --prebuilt reads.
PREBUILT_PATH = ROOT / "target" / "prism-test-binaries.json"
# Builds that tests start themselves, with the cargo that built them, and
# expect to find done: build_server() in crates/qbit-prism-load/tests (seven
# files, one command). --build runs each, so a shard that compiles nothing
# still finds it fresh; tests/test_run_rust_test_shard_prebuilt.py reads the commands
# out of the test sources and fails when one is not listed here.
TEST_TIME_BUILDS = [
    ["cargo", "build", "--locked", "-p", "qbit-prism-load", "-p", "qbit-prism-server", "--bin", "qbit-prism-server"],
]
# How cargo prints is what this script reads: its `Running` line names the
# binary it started, and its `error: test failed` line ends a failed run. In
# colour those lines carry escape codes, quiet has no `Running` line, and
# verbose words it otherwise, so the commands get these whatever the caller
# or cargo's configuration says; the environment outranks the configuration.
CARGO_DISPLAY = {"CARGO_TERM_COLOR": "never", "CARGO_TERM_QUIET": "false", "CARGO_TERM_VERBOSE": "false"}
# The file a --prebuilt shard's compiler wrapper writes each refusal to.
REFUSED_VARIABLE = "RUST_TEST_SHARD_REFUSED_COMPILES"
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
    # It wrote more than KEPT_BYTES: `output` is the start of it and a line that says so.
    cut: bool = False


def echo(data: bytes) -> None:
    """Copy a command's output to standard output, as the bytes it wrote where standard output takes bytes."""
    binary = getattr(sys.stdout, "buffer", None)
    if binary is None:
        sys.stdout.write(data.decode("utf-8", errors="replace"))
    else:
        sys.stdout.flush()
        binary.write(data)
    sys.stdout.flush()


def process_born(pid: int) -> str | None:
    """When a process started, as /proc counts it: with its number, which process it is. None when it is gone."""
    try:
        return Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace").rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        return None


def descendants(root: int) -> list[tuple[int, str]]:
    """Every process below `root` by parentage, whatever its group or session, each with when it started."""
    children: dict[int, list[tuple[int, str]]] = {}
    try:
        entries = [entry for entry in os.listdir("/proc") if entry.isdigit()]
    except OSError:
        return []
    for entry in entries:
        try:
            fields = Path(f"/proc/{entry}/stat").read_text(encoding="utf-8", errors="replace").rsplit(")", 1)[1].split()
            children.setdefault(int(fields[1]), []).append((int(entry), fields[19]))
        except (OSError, IndexError, ValueError):
            continue
    found, queue = [], list(children.get(root, []))
    while queue:
        found.append(queue.pop())
        queue.extend(children.get(found[-1][0], []))
    return found


def run_command(command: list[str], environment: dict[str, str], timeout: float | None = None) -> Outcome:
    """Run one command from the repository root; return its status and what it printed.

    Its standard output and standard error go to one file, which is copied to
    this process's standard output while the command runs: the log shows a
    test's output as it is written and in the order it was written, and the
    text is still here to read once the command has ended. A file and not a
    pipe, because a process the command leaves behind keeps a pipe open, and
    reading that pipe to its end would hold the shard up.

    With a timeout the command runs in a process group of its own, and the
    clock is read between every two pieces copied: a command that writes
    faster than its output is copied does not put off the look at its time.
    Once it is stopped, what it had written is copied for DRAIN_SECONDS more
    and the rest is counted in a line of its own. The first KEPT_BYTES of
    the output are returned, and a command that wrote more is marked. When the
    time is up the whole group is killed, and with it every process then
    found below the command in another group: a server a test started in a
    session of its own. What is not found is a process that has left the
    tree, a daemon whose starter has exited, as a PostgreSQL started through
    pg_ctl has: it stays until the job ends. Finding those would take making
    this process the reaper of every orphan below it, which changes whose
    child the orphans of every test are. The command is also stopped when
    this process is interrupted.
    """
    started = time.monotonic()
    directory = tempfile.mkdtemp(prefix="rust-test-shard-")
    path = os.path.join(directory, "output")
    kept = bytearray()
    # The last byte copied to the log: what this script says next starts on a line of its own.
    last = b"\n"
    timed_out = False
    try:
        # Opened for appending: every write lands at the end, whichever
        # process makes it.
        with open(path, "ab") as sink, open(path, "rb") as source:
            def copy(until: float | None = None) -> None:
                """Copy what had been written when this was called, and no
                more, and with `until` stop at that time with the rest left
                for the next copy. A process that writes without pause, the
                command or one it left behind, never lets the end of the file
                be reached, and one that writes faster than this copies makes
                each copy longer than the last; the command's time limit and
                its end are looked at only between two copies."""
                nonlocal last
                end = os.fstat(source.fileno()).st_size
                while source.tell() < end and (until is None or time.monotonic() < until):
                    chunk = source.read(min(COPY_BYTES, end - source.tell()))
                    if not chunk:
                        return
                    kept.extend(chunk[:KEPT_BYTES - len(kept)])
                    last = chunk[-1:]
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
                        copy(None if timeout is None else started + timeout)
                        if timeout is not None and time.monotonic() - started >= timeout:
                            timed_out = True
                            break
            finally:
                if process.poll() is None:
                    if timeout is None:
                        process.kill()
                    else:
                        # Looked up while their parents still live: killing
                        # the group first would cut them loose from the tree.
                        below = descendants(process.pid)
                        try:
                            os.killpg(process.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                        for pid, born in below:
                            # The same process still, not another with its number.
                            if process_born(pid) == born:
                                try:
                                    os.kill(pid, signal.SIGKILL)
                                except ProcessLookupError:
                                    pass
                    process.wait()
            # A command that ended by itself is copied to its last byte. One
            # stopped at its limit has no more time than the drain's.
            copy(time.monotonic() + DRAIN_SECONDS if timed_out else None)
            copied = source.tell()
            left = os.fstat(source.fileno()).st_size - copied
    finally:
        shutil.rmtree(directory, ignore_errors=True)
    output = kept.decode("utf-8", errors="replace")
    cut = copied > len(kept)
    notes = []
    if timed_out and left > 0:
        notes.append(
            f"{SHARD_PREFIX} the last {left} bytes this command wrote were not copied to the log: its time was up, and"
            " it wrote faster than they could be copied"
        )
    if cut:
        notes.append(
            f"{SHARD_PREFIX} more than {KEPT_BYTES} bytes of this command's output were copied to the log, and no"
            " result is read from it: no test of it is run again, and as a retry it is not a pass"
        )
        # What is kept ends with that line, and so not as a test binary's output ends.
        output += f"\n{notes[-1]}\n"
    if notes and last != b"\n":
        # The command's last line had no end.
        print(flush=True)
    for note in notes:
        print(note, flush=True)
    return Outcome(process.returncode, output, time.monotonic() - started, timed_out, cut)


# What libtest and cargo print when a test binary ends. A test's name is its
# module path: anything else on such a line is not a name this script runs.
TEST_NAME = re.compile(r"[A-Za-z0-9_]+(?:::[A-Za-z0-9_]+)*")
RUNNING_LINE = re.compile(r"running (\d+) tests?")
RESULT_LINE = re.compile(
    r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out;"
    r" finished in \d+(?:\.\d+)?s"
)
RERUN_LINE = re.compile(r"error: test failed, to rerun pass `[^`]*`")
# Cargo's line before it starts a test binary: `Running tests/x.rs (target/debug/deps/x-<hash>)`.
RAN_LINE = re.compile(r"^\s+Running (?:unittests )?\S+ \((.+)\)$", flags=re.MULTILINE)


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


def ran_binary(output: str) -> str | None:
    """The test binary cargo says it started for a command, as cargo spells
    its path; None when cargo started none (a build that was refused, an
    example, which has no tests)."""
    matched = RAN_LINE.search(output)
    return matched[1] if matched else None


def retry_passed(outcome: Outcome) -> bool:
    """Whether a retry ran its one test and the test passed.

    The command succeeded and the last result libtest printed is for exactly
    one passed test. A selection that matched no test also succeeds, with
    nothing run: it is not a pass. Lines after the result (a server the test
    started, saying it stops) do not undo it: cargo's status already says no
    selected test failed. A command that wrote more than is kept of it is
    not a pass: its last result may be in what was not kept.
    """
    result = next(filter(None, map(RESULT_LINE.fullmatch, reversed(_lines(outcome.output)))), None)
    return (
        outcome.status == 0 and not outcome.timed_out and not outcome.cut and result is not None and result[1] == "ok"
        and (int(result[2]), int(result[3])) == (1, 0)
    )


def annotation(text: str) -> str:
    """Text as the message of a GitHub Actions workflow command, which is one line and takes % as an escape."""
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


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


def refused_crates(path: Path) -> list[str]:
    """The crates a --prebuilt shard's compiler wrapper refused to compile so far, each once."""
    try:
        return list(dict.fromkeys(path.read_text(encoding="utf-8", errors="replace").split()))
    except FileNotFoundError:
        return []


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
    plan: Plan, index: int, summary: str | None, environment: dict[str, str],
    refused: Path | None = None, deadline: float | None = None, binaries: dict | None = None,
) -> int:
    """Run every command of the shard, then each failed test once more, alone;
    return the shard's exit status.

    `refused` is the file a --prebuilt shard's compiler wrapper writes to, and
    `binaries` the record's binary for each command: the shard stops at the
    command that made cargo ask for a compile, and at one for which cargo
    started another binary than the recorded one. `deadline` is the
    time.monotonic() by which the shard must have ended: no retry starts with
    less than its margin left, and none runs past it.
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
    # Why a --prebuilt shard stopped before its last command, when it did.
    stopped: str | None = None
    ran = 0
    started_shard = time.monotonic()
    for target, run, command in commands:
        print(shlex.join(command), flush=True)
        outcome = run_command(command, environment)
        ran += 1
        result = "passed" if outcome.status == 0 else "failed"
        if outcome.status != 0:
            tests = failed_tests(outcome.output) if outcome.status == CARGO_TEST_FAILED else None
            failures.append(Failure(target, run, command, outcome.status, outcome.seconds, tests))
        # A failed command's seconds are recorded as failed: it may have died
        # early, so the refresh never takes them as a weight.
        print(f"{DURATION_PREFIX} {result} {outcome.seconds:.1f} {key(target)} {run}", flush=True)
        note(f"| `{shlex.join(command)}` | {outcome.seconds:.0f} | {result} |\n")
        compiles = refused_crates(refused) if refused is not None else []
        expected = (binaries or {}).get(f"{key(target)} {run}")
        started = ran_binary(outcome.output)
        if compiles:
            stopped = (
                f"cargo asked to compile {', '.join(compiles)}, and a shard that runs prebuilt test binaries"
                f" compiles nothing; {len(commands) - ran} of {len(commands)} commands were not run. The binaries"
                " --build left are not fresh for this checkout, or a test built something --build does not"
                " (TEST_TIME_BUILDS)"
            )
        elif expected is not None and started is not None and (
                os.path.realpath(ROOT / started) != os.path.realpath(ROOT / expected)):
            # Cargo found a binary to run without building, and not the one
            # --build recorded: it is looking somewhere else (a build target
            # named in its configuration). Whatever that binary did is not
            # this shard's result.
            stopped = (
                f"cargo started {started} for this command, and the record names {expected}: the shard is not"
                f" running the binaries --build recorded; {len(commands) - ran} of {len(commands)} commands were"
                " not run"
            )
        elif expected is not None and started is None and outcome.status == 0 and "/deps/" in expected:
            # A test binary ran, or the command would not have succeeded, and
            # cargo did not say which. Not known is not the recorded one.
            stopped = (
                f"cargo did not say which binary it started for this command, so it cannot be held to the recorded"
                f" {expected}; {len(commands) - ran} of {len(commands)} commands were not run"
            )
        if stopped:
            break
    # Not run is its own result: neither passed nor failed.
    for _, _, command in commands[ran:]:
        note(f"| `{shlex.join(command)}` | | not run |\n")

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
        if stopped:
            standing.append(f"NOT RETRIED {name}: failed in the shard's run, and the shard stopped before its end")
            continue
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
        f"shard {index} took {total:.0f} s for {ran} commands, predicted {plan.loads[index]:.0f} s;"
        f" {len(failures)} failed"
    ]
    closing.extend(f"failed with status {failure.status}: {shlex.join(failure.command)}" for failure in failures)
    if stopped:
        closing.append(f"stopped after {shlex.join(commands[ran - 1][2])}: {stopped}")
    closing.extend(flaky + standing)
    failed = bool(standing or stopped)
    if failures and not failed:
        closing.append(
            f"the shard passes: each of the {len(flaky)} tests that failed passed when run again alone, and is"
            " recorded as FLAKY above"
        )
    elif failed:
        closing.append(f"the shard fails: {len(standing) + bool(stopped)} failures stand")
    if environment.get("GITHUB_ACTIONS") == "true":
        # The log and the summary are one job's; an annotation shows on the run's own page.
        for line in flaky:
            print(f"::warning title=A test passed only when run again::{annotation(line)}", flush=True)
    for line in closing:
        say(line)
    note("\n" + "".join(f"{line}\n\n" for line in closing[:1 + len(failures) + bool(stopped)]))
    if flaky:
        note("### FLAKY: failed in the shard's run, passed when run again alone\n\n")
        note("".join(f"- {line}\n" for line in flaky) + "\n")
    if standing:
        note("### Failures that stand\n\n" + "".join(f"- {line}\n" for line in standing) + "\n")
    if failures or stopped:
        note(f"{closing[-1]}\n\n")
    if not failed:
        return 0
    first = failures[0].status if failures else 1
    return first if first > 0 else 1


# A --prebuilt shard's compiler wrapper. Cargo asks the compiler what it is
# before it reads its fingerprints, so those questions are answered; any other
# call is a compile, which is written down and refused.
REFUSER = f"""#!/bin/sh
for argument in "$@"; do
  case "$argument" in
    -vV|-V|--version|--print|--print=*) exec "$@" ;;
  esac
done
crate=unknown
previous=
for argument in "$@"; do
  if [ "$previous" = --crate-name ]; then crate="$argument"; fi
  previous="$argument"
done
printf '%s\\n' "$crate" >> "${{{REFUSED_VARIABLE}}}"
echo "{SHARD_PREFIX} refused to compile $crate: this shard runs test binaries built once and compiles nothing" >&2
exit 1
"""

# What a prebuilt binary is tied to, and how a difference is worded.
PREBUILT_IDENTITY = {
    "tree": "the tree they were built from",
    "workspace": "the path of the checkout they were built in, which the binaries hold",
    "compiler": "the compiler that built them",
    "host": "the system they were built on",
}


def checkout_identity() -> dict[str, str]:
    """This checkout and host, as PREBUILT_IDENTITY names them.

    The tree is that of the commit checked out, so a checkout with
    uncommitted changes to tracked files is refused: its files are not that
    tree's. --build would record binaries as built from a tree they were not
    built from; --prebuilt with --unpacked would run binaries that lack the
    changes and, by giving them a new modification time (freshen), leave
    cargo taking the changed files as built, in later runs too. Untracked
    files are not looked at: one that adds a target is a target the record
    does not hold.
    The binaries hold the checkout's path (env!("CARGO_MANIFEST_DIR"),
    env!("CARGO_BIN_EXE_...")) and link the system's C library, so neither
    may differ.
    """
    def output(command: list[str]) -> str:
        return subprocess.check_output(command, cwd=ROOT, text=True).strip()

    # Two columns of state, a space, the path: staged and unstaged changes both count.
    changed = subprocess.check_output(
        ["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT, text=True,
    ).splitlines()
    if changed:
        named = ", ".join(f"{line[:2].strip()} {line[3:]}" for line in changed[:5]) + (
            f" and {len(changed) - 5} more" if len(changed) > 5 else "")
        raise ValueError(
            f"this checkout has uncommitted changes to tracked files ({named}): --build and --prebuilt take its"
            " files to be the tree of the commit checked out, which the record of the test binaries names;"
            " commit the changes or put them aside"
        )

    try:
        release = platform.freedesktop_os_release()
        system = f"{release.get('ID', '')} {release.get('VERSION_ID', '')}".strip()
    except OSError:
        system = platform.system()
    return {
        "tree": output(["git", "rev-parse", "HEAD^{tree}"]),
        "workspace": str(ROOT),
        "compiler": output(["rustc", "-vV"]),
        "host": " ".join([system, platform.machine(), *platform.libc_ver()]).strip(),
    }


# What turns a `cargo test` command into its build: build and do not run,
# and name what was built in JSON messages on standard output, with the
# compiler's own messages still readable on standard error.
BUILD_ONLY = ["--no-run", "--message-format=json-render-diagnostics"]


def package_build(package: str) -> list[str]:
    """The `cargo test` command that selects every target of one package."""
    return ["cargo", "test", "--locked", "-p", package, "--all-targets"]


def build_commands(metadata: dict) -> list[list[str]]:
    """What --build runs, in order.

    Each package's targets in one command, so cargo builds them side by side;
    selecting one package at a time resolves its dependencies' features as
    the shards' commands do, each of which names one package. Then every
    command of the shards whose cargo arguments differ from its target's
    ordinary ones (the scale test's profile), then what the tests build
    themselves. --no-run builds a test binary without running it.
    """
    targets = workspace_targets(metadata)
    commands = [package_build(package) + BUILD_ONLY for package in sorted({package for package, _, _ in targets})]
    for target, run, command in target_commands(targets):
        if run == "ignored" and target in IGNORED_CARGO_ARGUMENTS:
            commands.append(command[:command.index("--")] + BUILD_ONLY)
    return commands + [list(command) for command in TEST_TIME_BUILDS]


def built_binaries(messages: str, package_id: str) -> dict[tuple[str, str], str]:
    """The executable cargo's JSON messages report for each (kind, name)
    target of one package: its test binary where cargo built one, else the
    program itself (an example, or a binary that is not tested)."""
    found: dict[tuple[str, str], tuple[bool, str]] = {}
    for line in messages.splitlines():
        if not line.startswith("{"):
            continue
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if message.get("reason") != "compiler-artifact" or message.get("package_id") != package_id:
            continue
        kinds = message.get("target", {}).get("kind", [])
        if not message.get("executable") or len(kinds) != 1:
            continue
        name = (kinds[0], message["target"]["name"])
        harness = bool(message.get("profile", {}).get("test"))
        if name not in found or (harness and not found[name][0]):
            found[name] = (harness, message["executable"])
    return {name: executable for name, (_, executable) in found.items()}


def profile_directory(relative: str) -> str:
    """target/<profile>, where cargo keeps everything it built with one profile."""
    return "/".join(Path(relative).parts[:2])


def profile_directories(binaries: dict) -> list[str]:
    """The profile directories that hold a record's binaries: all --build builds into."""
    return sorted({profile_directory(relative) for relative in binaries.values() if isinstance(relative, str)})


def build_directories(commands: list[list[str]]) -> list[str]:
    """The profile directories these cargo commands build into: target/debug
    unless a command names a profile. True of cargo's own target directory
    and of a build for the host, which require_default_target() and
    build_prebuilt() hold cargo to."""
    return sorted({
        "target/" + (command[command.index("--profile") + 1] if "--profile" in command else "debug")
        for command in commands
    })


def in_target(built: str, metadata: dict) -> str:
    """A path cargo reports under its target directory, as target/... of the
    checkout: relative to cargo's own spelling of that directory, which may
    reach it through a link that ROOT's spelling does not go through."""
    return "target/" + os.path.relpath(built, metadata.get("target_directory") or ROOT / "target")


def require_default_target(metadata: dict, environment: dict[str, str]) -> None:
    """Refuse a cargo that does not build in target/<profile> of this checkout.

    --build and --prebuilt keep the record in target/, and look in its
    profile directories for what earlier builds left, what changed since and
    what gets a new time. With CARGO_TARGET_DIR or build.target-dir set,
    cargo builds elsewhere and those looks would miss it; cargo's metadata
    says where. With a build target named, cargo builds one directory
    deeper, in target/<target>/<profile>. CARGO_BUILD_TARGET is refused here.
    One named in cargo's configuration files is not read here: --build finds
    it at its first build, whose binaries are not where it builds, and a
    --prebuilt shard at its first command, for which cargo starts another
    binary than the recorded one or asks to compile.
    """
    named = environment.get("CARGO_BUILD_TARGET", "").strip()
    if named:
        raise ValueError(
            f"CARGO_BUILD_TARGET is {named}: cargo then builds in target/{named}/<profile>, and --build and"
            " --prebuilt work with a build for the host in target/<profile> only; unset it"
        )
    target = metadata.get("target_directory")
    # The same place by either name: cargo and this script may spell a path through a link differently.
    if target is not None and os.path.realpath(target) != os.path.realpath(ROOT / "target"):
        raise ValueError(
            f"cargo's target directory is {target}, not {ROOT / 'target'}: --build and --prebuilt work in cargo's"
            " own target directory only; unset CARGO_TARGET_DIR and build.target-dir"
        )


def snapshot(directories: list[str]) -> dict[str, list[int]]:
    """The size and the modification time, in whole seconds, of everything
    but the directories under these directories of the checkout: files and
    links. Whole seconds: an archive keeps no finer time."""
    files = {}
    for directory in directories:
        for parent, folders, names in os.walk(ROOT / directory):
            # A link to a directory is listed among the directories, and is an entry all the same.
            for name in names + [folder for folder in folders if os.path.islink(os.path.join(parent, folder))]:
                state = os.lstat(os.path.join(parent, name))
                files[os.path.relpath(os.path.join(parent, name), ROOT)] = [state.st_size, state.st_mtime_ns // 10**9]
    return dict(sorted(files.items()))


def exclude_path(path: Path, shard: int) -> Path:
    """Where --build lists the binaries shard `shard` does not run, beside the record."""
    return path.with_name(f"{path.stem}.shard-{shard}.exclude")


def build_prebuilt(
    metadata: dict, identity: dict[str, str], path: Path, summary: str | None, plan: Plan | None = None,
) -> int:
    """Build what the shards run and write the record of it; return the
    status of the first build that failed, and stop there.

    A build failure is printed once, by the compiler, in this job; no record
    is written, so no shard can run on what an earlier build left.

    With a plan, also write one list a shard: the binaries that only other
    shards' commands run, and the directory of a profile none of its commands
    is built with (the scale test's), one path a line, for `tar
    --exclude-from`. A test binary is most of what a shard downloads, and a
    shard runs a quarter of them; everything else in a profile's directory
    every shard that uses the profile needs, because cargo checks all that a
    command depends on before it runs the command.
    """
    for stale in [path, *path.parent.glob(f"{path.stem}.shard-*.exclude")]:
        stale.unlink(missing_ok=True)
    package_ids = {package["name"]: package["id"] for package in metadata["packages"]}
    builds = build_commands(metadata)
    # What earlier builds left where this one builds. Cargo keeps what it can
    # of it, this build's commands may not touch all of it, and the record
    # cannot tell the two apart: it says so, and --unpacked refuses it.
    leftover = [
        directory for directory in build_directories(builds)
        if (ROOT / directory).is_dir() and any((ROOT / directory).iterdir())
    ]
    if leftover:
        print(
            f"{SHARD_PREFIX} {' and '.join(leftover)} already hold files of earlier builds; the record will say so,"
            " and a shard run with --unpacked refuses such a record", flush=True,
        )
    # What each `cargo test` build reported, by the command without BUILD_ONLY.
    built_by: dict[tuple[str, ...], dict[tuple[str, str], str]] = {}
    rows = []
    started_all = time.monotonic()
    for command in builds:
        print(shlex.join(command), flush=True)
        started = time.monotonic()
        # Cargo's progress and the compiler's messages go to the log; its
        # JSON messages, which name the binaries, are read here.
        finished = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, check=False)
        seconds = time.monotonic() - started
        rows.append(f"| `{shlex.join(command)}` | {seconds:.0f} | {'built' if finished.returncode == 0 else 'failed'} |\n")
        if finished.returncode != 0:
            print(
                f"{SHARD_PREFIX} the build failed with status {finished.returncode}: {shlex.join(command)};"
                " nothing was recorded, and no shard can run", flush=True,
            )
            if summary:
                with open(summary, "a", encoding="utf-8") as handle:
                    handle.write("| Build | Seconds | Result |\n| --- | ---: | --- |\n" + "".join(rows))
            return finished.returncode if finished.returncode > 0 else 1
        print(f"{SHARD_PREFIX} built in {seconds:.1f} s: {shlex.join(command)}", flush=True)
        if command[-len(BUILD_ONLY):] == BUILD_ONLY:
            messages = finished.stdout.decode("utf-8", errors="replace") if isinstance(finished.stdout, bytes) else ""
            package = command[command.index("-p") + 1]
            reported = {
                name: in_target(built, metadata) for name, built in built_binaries(messages, package_ids[package]).items()
            }
            astray = sorted(
                relative for relative in reported.values() if profile_directory(relative) not in build_directories(builds)
            )
            if astray:
                # A build for a target named in cargo's configuration
                # (build.target) goes to target/<target>/<profile>, where
                # nothing here looks. Said at the first build, not the last.
                raise ValueError(
                    f"cargo built {astray[0]}, which is not in {' or '.join(build_directories(builds))}: --build works"
                    " with a build for the host in cargo's own target directory only; take build.target out of"
                    " cargo's configuration. Nothing was recorded"
                )
            built_by[tuple(command[:-len(BUILD_ONLY)])] = reported

    # The builds took minutes. A record made now names the tree read before
    # them: if the checkout is another commit's by now, or has uncommitted
    # changes (checkout_identity refuses those), some binary may hold source
    # that is not that tree's. A change made and undone meanwhile is not seen.
    if checkout_identity() != identity:
        print(
            f"{SHARD_PREFIX} the checkout is not the one this build started from (another commit, compiler or"
            " path); nothing was recorded", flush=True,
        )
        return 1
    tested = {
        (package["name"], target["kind"][0], target["name"]):
            target["kind"][0] in ("bin", "example") or target.get("test", True)
        for package in metadata["packages"] if package["id"] in metadata["workspace_members"]
        for target in package["targets"] if target["kind"] != ["custom-build"]
    }
    record: dict[str, str | None] = {}
    missing = []
    for target, run, command in target_commands(workspace_targets(metadata)):
        package, kind, name = target
        # The command's own build when --build ran one, else its package's.
        own = tuple(command[:command.index("--")])
        built = built_by.get(own, built_by.get(tuple(package_build(package)), {})).get((kind, name))
        if built is None:
            if tested[target]:
                missing.append(f"{key(target)} {run}")
            record[f"{key(target)} {run}"] = None
            continue
        record[f"{key(target)} {run}"] = built
    if missing:
        print(f"{SHARD_PREFIX} cargo reported no test binary for: {', '.join(missing)}; nothing was recorded", flush=True)
        return 1
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({
        "about": (
            "The test binaries `python3 scripts/run_rust_test_shard.py --build` built, for shards run with"
            " --prebuilt: each command's binary, and what the binaries are tied to."
        ),
        **identity,
        "binaries": dict(sorted(record.items())),
        # What --unpacked holds an unpacked target/ to: see require_as_built().
        "leftover": leftover,
        "files": snapshot(profile_directories(record)),
    }, indent=2) + "\n", encoding="utf-8")
    files = {ROOT / relative for relative in record.values() if relative is not None}
    megabytes = sum(file.stat().st_size for file in files if file.is_file()) / 1e6
    total = time.monotonic() - started_all
    closing = (
        f"built {len(files)} binaries for {len(record)} commands in {total:.0f} s; the binaries hold"
        f" {megabytes:.0f} MB; recorded in {shown(path)}"
    )
    built = {relative for relative in record.values() if relative is not None}
    for shard, targets in enumerate(plan.shards if plan is not None else []):
        own = {record[f"{key(target)} {run}"] for target, run, _ in target_commands(targets)} - {None}
        unused = {profile_directory(relative) for relative in built} - {profile_directory(relative) for relative in own}
        others = sorted(unused | {relative for relative in built - own if profile_directory(relative) not in unused})
        exclude_path(path, shard).write_text("".join(f"{relative}\n" for relative in others), encoding="utf-8")
    if plan is not None:
        closing += f"; {len(plan.shards)} lists of what each shard does not run are beside it"
    print(f"{SHARD_PREFIX} {closing}", flush=True)
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write("| Build | Seconds | Result |\n| --- | ---: | --- |\n" + "".join(rows) + f"\n{closing}\n\n")
    return 0


def read_prebuilt(path: Path, identity: dict[str, str], commands: list[tuple[Target, str, list[str]]]) -> dict:
    """Return the record of prebuilt binaries; refuse one that is not this
    checkout's or does not hold every binary these commands run.

    Each difference is an error, never a reason to build or to leave a
    command out. Under --unpacked cargo itself would not notice a tree that
    differs: the shard gives the build's files one modification time
    (freshen), after which cargo's own comparison of sources with what it
    built says nothing.
    """
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except OSError as error:
        raise ValueError(
            f"cannot read the record of the prebuilt test binaries, {shown(path)}: {error.strerror or error};"
            " --build writes it, and a shard run with --prebuilt builds nothing"
        ) from None
    except ValueError:
        raise ValueError(f"the record of the prebuilt test binaries, {shown(path)}, is not JSON") from None
    if not isinstance(record, dict) or not isinstance(record.get("binaries"), dict):
        raise ValueError(f"the record of the prebuilt test binaries, {shown(path)}, names no binaries")
    for name, what in PREBUILT_IDENTITY.items():
        if record.get(name) != identity[name]:
            raise ValueError(
                f"the prebuilt test binaries are not this checkout's: {what} is {record.get(name)!r}, and here it"
                f" is {identity[name]!r}"
            )
    missing = []
    for target, run, _ in commands:
        name = f"{key(target)} {run}"
        if name not in record["binaries"]:
            missing.append(f"{name} (not in the record)")
        elif record["binaries"][name] is not None and not (ROOT / str(record["binaries"][name])).is_file():
            missing.append(f"{name} ({record['binaries'][name]})")
    if missing:
        raise ValueError(
            "prebuilt test binaries are missing: " + ", ".join(missing)
            + "; a shard run with --prebuilt builds nothing"
        )
    return record


def changed_since_build(record: dict) -> list[str]:
    """What in the record's profile directories is not as --build left it:
    a file --build did not record, or one of another size or time.

    A file --build rebuilt, cargo rebuilt after it, or anything else wrote
    there since is what --unpacked must not give a new time: cargo would then
    take it as built from this checkout. A file that is absent is not named:
    a shard is sent target/ without what only other shards run, and
    read_prebuilt() has already required the binaries this shard runs.
    """
    recorded = record.get("files")
    if not isinstance(recorded, dict):
        raise ValueError(
            f"the record of the prebuilt test binaries, {shown(PREBUILT_PATH)}, does not list the files --build"
            " left, which --unpacked checks: run --build again"
        )
    return [
        f"{name} ({'changed since' if name in recorded else 'not there when'} --build ended)"
        for name, state in snapshot(profile_directories(record["binaries"])).items() if recorded.get(name) != state
    ]


def require_as_built(record: dict) -> None:
    """Refuse to give an unpacked target/ a new time unless everything that would get it is this build's own.

    Two things can be there that are not: files an earlier build left in the
    profile directories before --build started, which the record lists with
    the build's own and says so; and files changed or added since --build
    ended (changed_since_build). Either would look built from this checkout
    afterwards, to this shard and to every later cargo run.
    """
    leftover = record.get("leftover")
    if leftover != []:
        raise ValueError(
            f"the record of the prebuilt test binaries, {shown(PREBUILT_PATH)}, "
            + ("does not say whether --build started in empty profile directories" if not isinstance(leftover, list)
               else f"is of a build that started with files of earlier builds in {' and '.join(map(str, leftover))}")
            + ": --unpacked would give those a new modification time with the build's own. Run --build where its"
            " profile directories do not exist yet; without --unpacked cargo judges for itself what is stale"
        )
    changed = changed_since_build(record)
    if changed:
        raise ValueError(
            f"{shown(PREBUILT_PATH.parent)} is not as --build left it: " + ", ".join(changed[:5])
            + (f" and {len(changed) - 5} more" if len(changed) > 5 else "")
            + ". --unpacked is for --build's archive unpacked into a new checkout, once: a new modification"
            " time on these files would make cargo take them as built from this checkout. Unpack the archive"
            " again or run --build again; without --unpacked cargo judges for itself what is stale"
        )


def freshen(directories: list[Path]) -> int:
    """Give everything under these directories one modification time, now; return how many entries that was.

    Cargo rebuilds what looks older than its sources. A checkout made after
    the build has newer sources than an unpacked target/, and cargo would
    build everything again; with one time on all that --build built, not
    before any source, nothing of it is older than a source or than another
    part of it. The compiler wrapper turns anything cargo still wants to
    build into an error. The registry sources must be in place first (cargo
    fetch): they are unpacked with the time of the unpacking.

    Only the build's own profile directories, and only after
    require_as_built() found nothing in them but what --build built: anything
    else (a release build of some earlier commit in another directory, a unit
    an earlier build left in these) would be made to look built from this
    checkout, to every later cargo run.
    """
    stamp = time.time()
    count = 0
    for directory in directories:
        for parent, _, files in os.walk(directory):
            for name in [parent] + [os.path.join(parent, file) for file in files]:
                os.utime(name, (stamp, stamp), follow_symlinks=False)
                count += 1
    return count


def prebuilt_environment(directory: Path, environment: dict[str, str]) -> tuple[dict[str, str], Path]:
    """The environment of a --prebuilt shard's commands, and the file its
    compiler wrapper writes refusals to: the given environment, the gate's
    variables among them, with cargo's compiler wrapper set."""
    wrapper = directory / "refuse-to-compile"
    wrapper.write_text(REFUSER, encoding="utf-8")
    wrapper.chmod(0o755)
    refused = directory / "refused-compiles"
    refused.write_text("", encoding="utf-8")
    return {**environment, "RUSTC_WRAPPER": str(wrapper), REFUSED_VARIABLE: str(refused)}, refused


def refresh_durations(logs: list[Path], metadata: dict, path: Path) -> list[str]:
    """Rewrite the weights from shard logs; return what to tell the caller.

    A target's sample in one log is its ordinary command plus, for a key of
    IGNORED, its --ignored command. A sample with a failed or missing command
    is dropped. The weight is the median of the samples across the logs. The
    file's own description says whether those seconds hold builds: a shard
    run with --prebuilt builds nothing and says so in its log.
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
    built: list[bool] = []
    covered: dict[str, dict[int, Path]] = {}
    shard_counts: dict[str, set[int]] = {}
    dates: set[str] = set()
    rejected: set[Target] = set()
    for log in logs:
        try:
            lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError as error:
            raise ValueError(f"cannot read the shard log {log}: {error.strerror or error}") from None
        # A shard that ran test binaries built once says so, and built nothing.
        built.append(not any(line.startswith(PREBUILT_NOTICE) for line in lines))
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
    if all(built):
        builds = "builds included"
    elif not any(built):
        builds = "with no build in them (the shards ran test binaries built once)"
    else:
        builds = (
            f"builds included in {sum(built)} of the {len(built)} logs (the other shards ran test binaries built"
            " once)"
        )
    data = {
        "about": (
            "Seconds per target in the prism-native-postgres shards of ci.yml: the ordinary and the"
            f" --ignored command together, {builds}, as the median over the shard logs of the"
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
        "--build", action="store_true",
        help=f"build every test binary the shards run, without running one, and record them in {shown(PREBUILT_PATH)};"
             " with --shard-count, also list for each shard the binaries it does not run; refuses a checkout with"
             " uncommitted changes to tracked files",
    )
    parser.add_argument(
        "--prebuilt", action="store_true",
        help="run the shard on the binaries --build left in target/ and compile nothing; like --build, refuses a"
             " checkout with uncommitted changes to tracked files",
    )
    parser.add_argument(
        "--unpacked", action="store_true",
        help="with --prebuilt: target/ is --build's archive, unpacked into a checkout made after the build. The"
             " shard checks that the build's files are as recorded and gives them one modification time, without"
             " which cargo finds them older than the checkout. Once, and not for a target/ used since the build",
    )
    parser.add_argument(
        "--time-limit-minutes", type=float, metavar="MINUTES",
        help="the minutes this run may take in all: no failed test is run again past them",
    )
    args = parser.parse_args(argv)
    refresh = args.refresh_durations is not None
    coordinates = [args.shard_index is not None, args.shard_count is not None]
    shard_only = args.prebuilt or args.unpacked or args.time_limit_minutes is not None
    if (
        (refresh and (any(coordinates) or args.dry_run or args.build or shard_only))
        or (args.build and (coordinates[0] or shard_only))
        or (not refresh and not args.build and not all(coordinates))
    ):
        parser.error(
            "give --shard-index and --shard-count, or --build (with --shard-count for the shards' lists),"
            " or --refresh-durations alone"
        )
    if args.time_limit_minutes is not None and not args.time_limit_minutes > 0:
        parser.error("--time-limit-minutes must be more than zero")
    if args.unpacked and not args.prebuilt:
        parser.error("--unpacked says where --prebuilt's target/ came from: give both")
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
        if args.build or args.prebuilt:
            require_default_target(metadata, dict(os.environ))
        if args.build:
            # The plan first: a bad count, list or weights file stops the build before it starts.
            plan = None if args.shard_count is None else plan_shards(
                metadata, args.shard_count, load_durations(DURATIONS_PATH), gated_binaries(GATED_LIST_PATH))
            if args.dry_run:
                for command in build_commands(metadata):
                    print(shlex.join(command))
                return 0
            return build_prebuilt(metadata, checkout_identity(), PREBUILT_PATH, summary, plan)
        plan = plan_shards(metadata, args.shard_count, load_durations(DURATIONS_PATH), gated_binaries(GATED_LIST_PATH))
        commands = shard_commands(plan, args.shard_index)
        description = describe_plan(plan, args.shard_index, DURATIONS_PATH)
        identity = None
        if args.prebuilt:
            identity = checkout_identity()
            record = read_prebuilt(PREBUILT_PATH, identity, target_commands(plan.shards[args.shard_index]))
            built = [ROOT / directory for directory in profile_directories(record["binaries"])]
            if args.unpacked:
                require_as_built(record)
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
        if identity is None:
            return run_shard(plan, args.shard_index, summary, dict(os.environ) | CARGO_DISPLAY, deadline=deadline)
        stamped = "no file under it was given a new time"
        if args.unpacked:
            # The registry's sources first, then one time on what --build
            # built, then the commands: see freshen(). The fetch is the
            # download every `cargo test` makes on a new runner, for this
            # host's target only.
            host = next(line.split(": ", 1)[1] for line in identity["compiler"].splitlines() if line.startswith("host: "))
            fetch = ["cargo", "fetch", "--locked", "--target", host]
            print(shlex.join(fetch), flush=True)
            status = subprocess.run(fetch, cwd=ROOT, check=False).returncode
            if status != 0:
                print(f"{SHARD_PREFIX} cannot fetch the dependencies' sources (status {status}); nothing was run", flush=True)
                return status if status > 0 else 1
            # Both again, now that the fetch is over and right before the
            # files get their time: the fetch can take minutes, in which a
            # source can be edited or another cargo can write to target/.
            # What changes between this look and the time given is not seen:
            # nothing locks a checkout.
            if checkout_identity() != identity:
                raise ValueError(
                    "the checkout changed while the dependencies' sources were fetched (another commit, compiler or"
                    " path): no file was given a new time and nothing was run"
                )
            require_as_built(record)
            stamped = (
                f"{freshen(built)} entries of {' and '.join(shown(directory) for directory in built)} share one"
                " modification time"
            )
        scratch = tempfile.mkdtemp(prefix="rust-test-shard-prebuilt-")
        try:
            environment, refused = prebuilt_environment(Path(scratch), dict(os.environ) | CARGO_DISPLAY)
            print(
                f"{PREBUILT_NOTICE} {shown(PREBUILT_PATH)}, built from tree {identity['tree']}; {stamped}, and nothing"
                " is compiled in this shard", flush=True,
            )
            return run_shard(plan, args.shard_index, summary, environment, refused, deadline, record["binaries"])
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
    except ValueError as error:
        parser.error(str(error))
    except subprocess.CalledProcessError as error:
        return error.returncode if error.returncode > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
