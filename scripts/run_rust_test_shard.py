#!/usr/bin/env python3
"""Run a deterministic shard of the workspace's gated Rust targets in required integration CI.

Keep each test binary intact so its fixtures and process-wide locks retain
Cargo's normal semantics. Discover targets from Cargo so new suites join CI.

Selection. A shard runs a target when it can hold a test that goes through the
integration gate (crates/qbit-prism-test-gate): a line of
test/prism-gated-tests.txt names its `<package>::<binary>`, it is a key of
IGNORED, or its sources can reach the gate crate. Every other target runs in
full in the `Rust tests` job and is left to it.

The script reads source text; it does not compile. From a target's root file
it follows each `mod name;` to a file of that name, each literal `path`
attribute and each literal `include!`, inside the workspace, and looks in the
files it reached for the name of the gate crate, of a workspace library that
links the gate and names it, or of a library that is itself not proven. A
target is left out only when every one of those steps could be followed and
none of the names was found. It is "not proven", and stays in the shards,
when a step could not be followed: a `mod` or `path` made by a macro, a
computed or imported `include!`, a `path` literal with an escape, a module
with no file, a file outside the workspace, a file that cannot be read or
lexed. What a procedural macro or a build script generates is not read at
all; no workspace crate is a procedural macro or has a build script today.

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
at the end and the exit status is that of the first failing command.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import datetime
import functools
import json
import math
import os
from pathlib import Path
import re
import shlex
import statistics
import subprocess
import time

if __package__:
    from .check_gate_manifest import ManifestError, read_expected
else:
    from check_gate_manifest import ManifestError, read_expected


ROOT = Path(__file__).resolve().parents[1]
DURATIONS_PATH = ROOT / "test" / "prism-rust-shard-durations.json"
GATED_LIST_PATH = ROOT / "test" / "prism-gated-tests.txt"
GATE_PACKAGE = "qbit-prism-test-gate"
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

Target = tuple[str, str, str]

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
TARGET_KEY = re.compile(r"([A-Za-z0-9_-]+)::(" + "|".join(KINDS) + r")::([A-Za-z0-9_.-]+)")

# Module discovery reads raw text, comments and strings included, so it can
# only find too much: a `mod` line in a comment adds a file, never drops one.
# It reads the text a second time with comments blanked, because a comment
# may stand between the tokens of a declaration. With the literals emptied as
# well, every `mod` must be a plain declaration; one that is not, such as
# `mod $name` in a macro, leaves the target unproven.
LEXEME = re.compile(r'''//|/\*|"|'|(?<![A-Za-z0-9_])[bc]?r#*"''')
MODULE = re.compile(r"\bmod\s+(?:r#)?([A-Za-z_][A-Za-z0-9_]*)\s*([;{])")
STRAY_MODULE = re.compile(r"(?<![A-Za-z0-9_#.])mod\b(?!\s+(?:r#)?[A-Za-z_][A-Za-z0-9_]*\s*[;{])")
# `use std::include as other;` gives the macro a name the walk does not know.
IMPORTED_INCLUDE = re.compile(r"\buse\b[^;]*\binclude\b")
PATH_LITERAL = re.compile(r'\bpath\s*=\s*(?:"([^"]*)"|r(#*)"(.*?)"\2)')
# `#[path = $p]` in a macro: the file is whatever the macro is given. Read
# with the literals emptied, so a literal path shows as `path = ""`.
COMPUTED_PATH = re.compile(r'#\s*!?\s*\[[^\]]*\bpath\s*=(?!\s*")')
INCLUDE = re.compile(r'\binclude\s*!\s*[(\[{]\s*(?:"([^"\\]*)"\s*[)\]}])?')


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


def target_sources(root_file: Path, workspace: Path | None = None) -> tuple[dict[Path, str], list[str]]:
    """The text of every file a target can compile, and what could not be followed.

    A superset of the real module tree: every `mod name;` is looked up beside
    the file and under each inline module of that file, every `path = "..."`
    literal that names a file is read, and so is every literal `include!`.
    The second value lists what the walk could not follow: a comment or
    literal that does not end, a `mod` that is not a plain declaration, a
    computed `include!`, a `use` of the include macro, a `path` attribute that
    is not a literal, a `path` literal with an escape, a
    file it could not read, a declared module with neither a file of its name
    nor a `path` literal that led to one. A target with any such entry is not
    proven free of gated tests. Nothing outside `workspace` is followed: a
    module kept there then counts as one without a file.
    """
    texts: dict[Path, str] = {}
    unproven: list[str] = []
    seen: set[tuple[Path, Path]] = set()
    # A file can be read under more than one module directory; a declaration
    # counts as found when any of them holds its file.
    missing: dict[Path, set[str]] = {}
    pending = [(root_file, root_file.parent)]
    while pending:
        path, module_dir = pending.pop()
        try:
            path, module_dir = path.resolve(), module_dir.resolve()
        except OSError as error:
            unproven.append(f"{shown(path)} could not be resolved: {error.strerror or error}")
            continue
        if (path, module_dir) in seen:
            continue
        seen.add((path, module_dir))
        if path not in texts:
            try:
                texts[path] = path.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError) as error:
                unproven.append(f"{shown(path)} could not be read: {error.strerror if isinstance(error, OSError) else 'not UTF-8'}")
                continue
        lexed = blank_comments(texts[path])
        if lexed is None:
            unproven.append(f"{shown(path)} has a comment or a literal that does not end")
            lexed = ("", "")
        blanked, code = lexed
        if STRAY_MODULE.search(code):
            unproven.append(f"{shown(path)} has a `mod` that is not a plain declaration")
        if IMPORTED_INCLUDE.search(code):
            unproven.append(f"{shown(path)} imports the include macro, perhaps under another name")
        if COMPUTED_PATH.search(code):
            unproven.append(f"{shown(path)} has a `path` attribute that is not a literal")
        text = texts[path] + "\n" + blanked
        declared = {name for name, ending in MODULE.findall(text) if ending == ";"}
        inline = {name for name, ending in MODULE.findall(text) if ending == "{"}
        # A declaration inside `mod a { ... }` lives under a/; a `path` literal
        # is relative to the file's directory, or to such an inline directory.
        directories = [module_dir, path.parent]
        literals = []
        for plain, _, raw in PATH_LITERAL.findall(text):
            if "\\" in plain:
                # An escape may spell any path; this walk does not decode it.
                unproven.append(f"{shown(path)} has a path literal with an escape")
            else:
                literals.append(plain or raw)
        followed = set()
        # Resolved before they are compared: `one/../one` is `one`, and the
        # list must end.
        for directory in directories:
            for name in sorted(inline):
                candidate = (directory / name).resolve()
                if candidate.is_dir() and candidate not in directories:
                    directories.append(candidate)
            for literal in literals:
                candidate = (directory / literal).resolve()
                if workspace is not None and not candidate.is_relative_to(workspace):
                    continue
                if candidate.is_dir():
                    if candidate not in directories:
                        directories.append(candidate)
                elif candidate.is_file():
                    # A file named by `path` resolves its own modules like a mod.rs.
                    followed.add(literal)
                    pending.append((candidate, candidate.parent))
                    pending.append((candidate, candidate.with_suffix("")))
        found = set()
        for name in sorted(declared):
            for directory in directories:
                if directory == path.parent and directory != module_dir:
                    continue  # Only `path` literals start from the file's own directory.
                for candidate in (directory / f"{name}.rs", directory / name / "mod.rs"):
                    if candidate.is_file():
                        found.add(name)
                        pending.append((candidate, directory / name))
        # A declaration without a file of its own name is one that a `path`
        # literal names: each needs a literal that led to a file.
        absent = missing.get(path, declared) - found
        missing[path] = set() if len(absent) <= len(followed) else absent
        for literal in INCLUDE.findall(text):
            candidate = (path.parent / literal).resolve()
            outside = workspace is not None and not candidate.is_relative_to(workspace)
            if not literal or outside or not candidate.is_file():
                unproven.append(f"{shown(path)} includes a file that could not be found")
                continue
            for directory in (module_dir, candidate.parent, candidate.with_suffix("")):
                pending.append((candidate, directory))
    for path, names in sorted(missing.items()):
        unproven.extend(f"module {name} of {shown(path)} has no file" for name in sorted(names))
    return texts, unproven


@functools.lru_cache(maxsize=None)
def blank_comments(text: str) -> tuple[str, str] | None:
    """Rust source with each comment replaced by a space, once with its
    literals kept and once with them emptied; None when a comment or a
    literal does not end.

    Block comments nest, and a comment opener inside a string or character
    literal is not one, so literals are stepped over whole.
    """
    parts = []
    literals = []
    cursor = 0
    while matched := LEXEME.search(text, cursor):
        start, end = matched.span()
        parts.append(text[cursor:start])
        opener = matched.group()
        if opener == "//":
            end = text.find("\n", end)
            end = len(text) if end < 0 else end
            parts.append(" ")
        elif opener == "/*":
            depth = 1
            while depth:
                closing, nested = text.find("*/", end), text.find("/*", end)
                if closing < 0:
                    return None
                depth += 1 if 0 <= nested < closing else -1
                end = (nested if 0 <= nested < closing else closing) + 2
            parts.append(" ")
        elif opener == "'":
            # A character literal, or a lifetime, which has no closing quote.
            if text[end:end + 1] == "\\":
                end = text.find("'", end + 2)
                if end < 0:
                    return None
                end += 1
            elif text[end + 1:end + 2] == "'":
                end += 2
            literals.append(len(parts))
            parts.append(text[start:end])
        else:
            if opener == '"':
                while end < len(text) and text[end] != '"':
                    end += 2 if text[end] == "\\" else 1
                end = end + 1 if end < len(text) else -1
            else:
                closing = '"' + "#" * opener.count("#")
                end = text.find(closing, end)
                end = end + len(closing) if end >= 0 else -1
            if end < 0:
                return None
            literals.append(len(parts))
            parts.append(text[start:end])
        cursor = end
    parts.append(text[cursor:])
    kept = "".join(parts)
    for index in literals:
        parts[index] = '""'
    return kept, "".join(parts)


def mentions(texts: dict[Path, str], names: set[str]) -> bool:
    if not names:
        return False
    pattern = re.compile(r"\b(?:" + "|".join(sorted(map(re.escape, names))) + r")\b")
    return any(pattern.search(text) for text in texts.values())


@dataclass
class Selection:
    """Why each target runs in the shards, and the targets left to `Rust tests`."""

    reasons: dict[Target, str] = field(default_factory=dict)
    left_out: list[Target] = field(default_factory=list)


def select_targets(metadata: dict, gated: set[tuple[str, str]]) -> Selection:
    packages = {
        package["name"]: package for package in metadata["packages"]
        if package["id"] in metadata["workspace_members"]
    }
    targets = workspace_targets(metadata)
    known = {(package, crate_name(name)) for package, _, name in targets}
    unknown = sorted(gated - known)
    if unknown:
        raise ValueError(
            "the gated list names a binary that is no workspace target: "
            + ", ".join("::".join(pair) for pair in unknown)
        )

    workspace = Path(metadata["workspace_root"]).resolve() if metadata.get("workspace_root") else None
    sources: dict[Target, tuple[dict[Path, str], list[str]]] = {}
    libraries: dict[str, Target] = {}
    for package in packages.values():
        for target in package["targets"]:
            if target["kind"] == ["custom-build"]:
                continue
            identity = (package["name"], target["kind"][0], target["name"])
            if target["kind"] == ["lib"]:
                libraries[package["name"]] = identity
            if target.get("src_path"):
                sources[identity] = target_sources(Path(target["src_path"]), workspace)
            else:
                sources[identity] = ({}, ["cargo metadata gives no source path"])

    def names(package: dict, dependency: str) -> set[str]:
        """What `package`'s sources call the library of `dependency`."""
        found = {crate_name(libraries[dependency][2])} if dependency in libraries else set()
        for entry in package.get("dependencies", []):
            if entry["name"] == dependency and entry.get("rename"):
                found.add(crate_name(entry["rename"]))
        return found

    def dependencies(package: dict, kinds: tuple) -> list[str]:
        return sorted({
            entry["name"] for entry in package.get("dependencies", [])
            if entry["name"] in packages and entry.get("kind") in kinds
        })

    # A library hands the gate on when it can link it outside its own tests
    # and names it: a test elsewhere can then be gated without naming the
    # gate crate itself.
    carriers = {GATE_PACKAGE} & set(packages)
    grown = True
    while grown:
        grown = False
        for name, package in packages.items():
            if name in carriers or name not in libraries:
                continue
            texts, unproven = sources[libraries[name]]
            for dependency in dependencies(package, (None,)):
                if dependency in carriers and (unproven or mentions(texts, names(package, dependency))):
                    carriers.add(name)
                    grown = True
                    break

    # A library that is not proven may hand on what the walk could not follow
    # in it: a macro that wraps `include!` or a `path` module expands in the
    # crate that calls it, and a re-exported `include` is the macro itself.
    # Whoever names such a library is therefore not proven either, and so on
    # through the libraries that name those.
    opaque = {name: sources[library][1][0] for name, library in libraries.items() if sources[library][1]}
    grown = True
    while grown:
        grown = False
        for name, package in packages.items():
            if name in opaque or name not in libraries:
                continue
            for dependency in dependencies(package, (None,)):
                if dependency in opaque and mentions(sources[libraries[name]][0], names(package, dependency)):
                    opaque[name] = f"its library names {dependency}, which is not proven"
                    grown = True
                    break

    selection = Selection()
    for target in targets:
        package = packages[target[0]]
        texts, unproven = sources[target]
        reason = None
        if (target[0], crate_name(target[2])) in gated:
            reason = "the gated list names it"
        elif target in IGNORED:
            reason = "it has an --ignored selection"
        elif GATE_PACKAGE not in packages:
            reason = f"not proven: {GATE_PACKAGE} is not in the workspace"
        elif unproven:
            reason = "not proven: " + unproven[0]
        elif target[0] in carriers and target == libraries.get(target[0]):
            reason = "it is the gate crate" if target[0] == GATE_PACKAGE else "its library hands the gate crate on"
        else:
            reachable = [target[0]] if target[0] in carriers else []
            reachable += [name for name in dependencies(package, (None, "dev")) if name in carriers]
            for dependency in sorted(set(reachable), key=lambda name: (name != GATE_PACKAGE, name)):
                if mentions(texts, names(package, dependency)):
                    reason = (
                        "its sources name the gate crate" if dependency == GATE_PACKAGE
                        else f"its sources name {dependency}, which hands the gate crate on"
                    )
                    break
            if reason is None:
                reachable = [target[0]] if target != libraries.get(target[0]) else []
                reachable += dependencies(package, (None, "dev"))
                for dependency in sorted(set(reachable) & set(opaque)):
                    if mentions(texts, names(package, dependency)):
                        reason = f"not proven: its sources name {dependency}, whose library is not proven"
                        break
        if reason is None:
            selection.left_out.append(target)
        else:
            selection.reasons[target] = reason
    return selection


@dataclass
class Plan:
    shards: list[list[Target]]
    loads: list[float]
    selection: Selection
    durations: Durations


def plan_shards(metadata: dict, count: int, durations: Durations, gated: set[tuple[str, str]]) -> Plan:
    if count < 1:
        raise ValueError("require shard-count > 0 and 0 <= shard-index < shard-count")
    selection = select_targets(metadata, gated)
    loads = [0.0] * count
    shards: list[list[Target]] = [[] for _ in range(count)]
    for target in sorted(selection.reasons, key=lambda target: (-durations.weight(target), target)):
        lightest = min(range(count), key=lambda shard: (loads[shard], shard))
        loads[lightest] += durations.weight(target)
        shards[lightest].append(target)
    # A shard runs its targets by name, as it always has. Running each
    # shard's heaviest target first was tried, to keep the build a shard
    # shares on one target: in both CI runs that did so, live_regtest ran
    # first in its shard and its weighted_recipients tests took their slow
    # path (about 200 s more), against 3 of 17 runs in name order. No cause
    # was found, so the order stays the one that was measured.
    return Plan([sorted(shard) for shard in shards], loads, selection, durations)


def target_commands(targets: list[Target]) -> list[tuple[Target, str, list[str]]]:
    """Each target's ordinary command and, for a key of IGNORED, its --ignored one, in the given order."""
    commands = []
    for package, kind, name in targets:
        command = ["cargo", "test", "--locked", "-p", package, f"--{kind}"]
        if kind != "lib":
            command.append(name)
        commands.append(((package, kind, name), "ordinary", command + ["--", "--nocapture"]))
        if (package, kind, name) in IGNORED:
            profile = ["--release"] if (package, kind, name) == COMPACT_SCALE else []
            commands.append((
                (package, kind, name), "ignored",
                command + profile + ["--", "--ignored", "--nocapture"] + IGNORED[package, kind, name],
            ))
    return commands


def shard_commands(plan: Plan, index: int) -> list[list[str]]:
    if not 0 <= index < len(plan.shards):
        raise ValueError("require shard-count > 0 and 0 <= shard-index < shard-count")
    if not plan.shards[index]:
        raise ValueError("shard contains no targets; reduce shard-count")
    return [command for _, _, command in target_commands(plan.shards[index])]


def describe_plan(plan: Plan, index: int, path: Path) -> list[str]:
    """What the shard will run and why, for the dry run, the log and the job summary."""
    durations = plan.durations
    targets = plan.shards[index]
    defaulted = [target for target in targets if target not in durations.seconds]
    selected = [target for shard in plan.shards for target in shard]
    lines = [
        f"shard {index} of {len(plan.shards)}: {len(targets)} of {len(selected)} selected targets,"
        f" predicted {plan.loads[index]:.0f} s",
        "predicted seconds per shard: " + " ".join(f"{load:.0f}" for load in plan.loads)
        + f"; spread {max(plan.loads) - min(plan.loads):.0f}",
        f"weights: {shown(path)}, measured {durations.first} to {durations.last}"
        f" in runs {' '.join(durations.runs)}",
        f"{len(defaulted)} of this shard's targets have no measurement and weigh"
        f" the default {durations.default:.0f} s",
        "this shard's targets, their seconds and why they run here:",
    ]
    for target in targets:
        source = "measured" if target in durations.seconds else "default, not measured"
        if target in durations.spread:
            # A median of two behaviours: say how far the samples lie apart.
            fastest, slowest, samples = durations.spread[target]
            source += f", {fastest:.0f} to {slowest:.0f} s over {samples} samples"
        lines.append(
            f"  {key(target)}: {durations.weight(target):.0f} s ({source}); {plan.selection.reasons[target]}"
        )
    lines.append(
        f"left to the Rust tests job: {len(plan.selection.left_out)} targets that the gated list does not"
        " name, that have no --ignored selection and whose sources cannot reach the gate crate"
    )
    lines.extend(f"  {key(target)}" for target in plan.selection.left_out)
    return lines


def run_shard(plan: Plan, index: int, summary: str | None) -> int:
    """Run every command of the shard; return the first failing command's status."""
    commands = target_commands(plan.shards[index])

    def note(text: str) -> None:
        if summary:
            with open(summary, "a", encoding="utf-8") as handle:
                handle.write(text)

    note("| Command | Seconds | Result |\n| --- | ---: | --- |\n")
    failures: list[tuple[list[str], int]] = []
    started_shard = time.monotonic()
    for target, run, command in commands:
        print(shlex.join(command), flush=True)
        started = time.monotonic()
        status = subprocess.run(command, cwd=ROOT, check=False).returncode
        seconds = time.monotonic() - started
        result = "passed" if status == 0 else "failed"
        if status != 0:
            failures.append((command, status))
        # A failed command's seconds are recorded as failed: it may have died
        # early, so the refresh never takes them as a weight.
        print(f"{DURATION_PREFIX} {result} {seconds:.1f} {key(target)} {run}", flush=True)
        note(f"| `{shlex.join(command)}` | {seconds:.0f} | {result} |\n")
    total = time.monotonic() - started_shard
    closing = [
        f"shard {index} took {total:.0f} s for {len(commands)} commands, predicted {plan.loads[index]:.0f} s;"
        f" {len(failures)} failed"
    ]
    closing.extend(f"failed with status {status}: {shlex.join(command)}" for command, status in failures)
    for line in closing:
        print(f"rust-test-shard: {line}", flush=True)
    note("\n" + "".join(f"{line}\n\n" for line in closing))
    if not failures:
        return 0
    return failures[0][1] if failures[0][1] > 0 else 1


def refresh_durations(logs: list[Path], metadata: dict, path: Path) -> list[str]:
    """Rewrite the weights from shard logs; return what to tell the caller.

    A target's sample in one log is its ordinary command plus, for a key of
    IGNORED, its --ignored command. A sample with a failed or missing command
    is dropped. The weight is the median of the samples across the logs.
    A target whose slowest sample is a minute or more over its fastest is
    also listed under "spread", so the file says where a median hides two
    behaviours.
    """
    samples: dict[Target, list[float]] = {}
    runs: set[str] = set()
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
        for header in headers:
            runs.add(header[1])
            dates.add(header[4])
        seen: dict[Target, dict[str, list[tuple[str, float]]]] = {}
        for matched in filter(None, map(DURATION_LINE.fullmatch, lines)):
            target = (matched[3], matched[4], matched[5])
            seen.setdefault(target, {}).setdefault(matched[6], []).append((matched[1], float(matched[2])))
        for target, by_run in seen.items():
            needed = ["ordinary"] + (["ignored"] if target in IGNORED else [])
            results = [by_run.get(run, []) for run in needed]
            if all(len(result) == 1 and result[0][0] == "passed" for result in results):
                samples.setdefault(target, []).append(sum(result[0][1] for result in results))
            else:
                rejected.add(target)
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
        "default_seconds": round(statistics.median(seconds.values())),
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
    unmeasured = sorted(key(target) for target in rejected if target in existing and key(target) not in seconds)
    report = [
        f"wrote {len(seconds)} targets from {len(logs)} logs of {len(runs)} runs to {shown(path)};"
        f" default {data['default_seconds']} s",
    ]
    if gone:
        report.append(f"dropped {len(gone)} targets that no longer exist: " + " ".join(gone))
    if unmeasured:
        report.append(
            f"{len(unmeasured)} targets have only failed or incomplete runs in these logs and stay unmeasured: "
            + " ".join(unmeasured)
        )
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--shard-index", type=int)
    parser.add_argument("--shard-count", type=int)
    parser.add_argument("--dry-run", action="store_true", help="print the plan and the commands without running tests")
    parser.add_argument(
        "--refresh-durations", nargs="+", type=Path, metavar="LOG",
        help=f"rewrite {shown(DURATIONS_PATH)} from these shard logs instead of running a shard",
    )
    args = parser.parse_args(argv)
    refresh = args.refresh_durations is not None
    coordinates = [args.shard_index is not None, args.shard_count is not None]
    if (refresh and (any(coordinates) or args.dry_run)) or (not refresh and not all(coordinates)):
        parser.error("give --shard-index and --shard-count, or --refresh-durations alone")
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
        summary = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary:
            with open(summary, "a", encoding="utf-8") as handle:
                handle.write("```\n" + "\n".join(description) + "\n```\n\n")
        return run_shard(plan, args.shard_index, summary)
    except ValueError as error:
        parser.error(str(error))
    except subprocess.CalledProcessError as error:
        return error.returncode if error.returncode > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
