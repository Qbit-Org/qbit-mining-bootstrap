from __future__ import annotations

from collections import Counter
import contextlib
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
import unittest
from unittest import mock

from scripts import run_rust_test_shard as runner
from scripts.check_deleted_test_map import rust_code
from scripts.run_rust_test_shard import (
    COMPACT_SCALE, DURATION_LINE, DURATIONS_PATH, GATE_PACKAGE, IGNORED, RUN_LINE, Durations, key,
    load_durations, main, plan_shards, refresh_durations, select_targets, shard_commands, target_sources,
    workspace_targets,
)
from scripts.rust_test_reachability import RustReachability, cargo_test_targets


ROOT = Path(__file__).resolve().parents[1]
NATIVE_SCRIPT = ROOT / "test" / "prism-native-tests.sh"
GATE = "qbit_prism_test_gate"
# The fixture below gives no source paths, so nothing in it is proven free of
# gated tests and every target runs in the shards.
FIXTURE_GATED = "core::test::a_gated_case\n"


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


def build_workspace(root: Path, packages: dict) -> dict:
    """Write a workspace's sources and return its `cargo metadata`.

    `packages` maps a package name to its dependencies, as (name, kind,
    rename), and its targets: (kind, name) to the files of that target, the
    first of which is its root.
    """
    metadata = {"packages": [], "workspace_members": []}
    for name, spec in packages.items():
        targets = []
        for (kind, target), files in spec["targets"].items():
            for relative, text in files.items():
                path = root / name / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text, encoding="utf-8")
            targets.append({"kind": [kind], "name": target, "src_path": str(root / name / next(iter(files)))})
        metadata["packages"].append({
            "id": name, "name": name, "targets": targets,
            "dependencies": [
                {"name": dependency, "kind": kind, "rename": rename}
                for dependency, kind, rename in spec.get("deps", [])
            ],
        })
        metadata["workspace_members"].append(name)
    return metadata


def gate_package():
    return {GATE_PACKAGE: {"targets": {("lib", GATE): {"src/lib.rs": "pub fn database_url() {}\n"}}}}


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
def shard_environment(metadata, gated=FIXTURE_GATED, durations=None, summary=False):
    """Run `main` against a metadata fixture, with the two data files in a temporary directory."""
    with tempfile.TemporaryDirectory() as directory:
        durations_path = Path(directory) / "durations.json"
        if durations is not None:
            durations_path.write_text(durations if isinstance(durations, str) else json.dumps(durations), encoding="utf-8")
        gated_path = Path(directory) / "gated.txt"
        gated_path.write_text(gated, encoding="utf-8")
        environment = {"GITHUB_RUN_ID": "77"}
        if summary:
            environment["GITHUB_STEP_SUMMARY"] = str(Path(directory) / "summary.md")
        output = io.StringIO()
        with (
            mock.patch.dict("os.environ", environment),
            mock.patch.object(runner, "DURATIONS_PATH", durations_path),
            mock.patch.object(runner, "GATED_LIST_PATH", gated_path),
            mock.patch.object(runner.subprocess, "check_output", return_value=json.dumps(metadata)) as check_output,
            mock.patch.object(runner.subprocess, "run", return_value=mock.Mock(returncode=0)) as run,
            contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()),
        ):
            if not summary:
                os.environ.pop("GITHUB_STEP_SUMMARY", None)
            yield mock.Mock(
                run=run, check_output=check_output, output=output, durations=durations_path,
                summary=Path(directory) / "summary.md", directory=Path(directory),
            )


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
                    prefix = [arg for arg in command[:command.index("--")] if arg != "--release"]
                    self.assertIn(prefix + ["--", "--nocapture"], shard)
        scale = [cmd for cmd in expected if COMPACT_SCALE[2] in cmd]
        self.assertEqual(len(scale), 2)
        self.assertNotIn("--release", scale[0])
        self.assertNotIn("--ignored", scale[0])
        self.assertEqual(scale[1], scale[0][:-2] + [
            "--release", "--", "--ignored", "--nocapture", "--test-threads=1",
        ])
        admission = next(cmd for cmd in expected if "--exact" in cmd)
        self.assertEqual(admission[-1], next(iter(IGNORED.values()))[-1])
        metadata["packages"].reverse()
        for package in metadata["packages"]:
            package["targets"].reverse()
        self.assertEqual(shards, [commands(metadata, i, 4) for i in range(4)])

        # In a workspace with sources, every key of IGNORED is proven free of the gate crate and is
        # not in the gated list; only its --ignored selection keeps it.
        clean = "#[test]\nfn passes() {}\n"
        with tempfile.TemporaryDirectory() as directory:
            server = {
                (kind, name): {f"tests/{name}.rs": clean} for _, kind, name in IGNORED
            } | {("test", "ungated"): {"tests/ungated.rs": clean}, ("test", "listed"): {"tests/listed.rs": clean}}
            metadata = build_workspace(Path(directory), gate_package() | {
                "qbit-prism-server": {"deps": [(GATE_PACKAGE, "dev", None)], "targets": server},
            })
            gated = {("qbit-prism-server", "listed")}
            selection = select_targets(metadata, gated)
            self.assertEqual(selection.left_out, [("qbit-prism-server", "test", "ungated")])
            for target in IGNORED:
                self.assertEqual(selection.reasons[target], "it has an --ignored selection")
            shards = [commands(metadata, i, 3, gated) for i in range(3)]
        for target in IGNORED:
            owners = [index for index, shard in enumerate(shards) if any(target[2] in command for command in shard)]
            self.assertEqual(len(owners), 1, target)
            runs = [command for command in shards[owners[0]] if target[2] in command]
            self.assertEqual(["--ignored" in command for command in runs], [False, True])
        self.assertFalse(any("ungated" in command for shard in shards for command in shard))

    def test_a_target_that_uses_the_gate_but_lists_no_test_still_runs_in_the_shards(self):
        clean = "#[test]\nfn passes() {}\n"
        gated = f"fn url() {{ {GATE}::database_url(); }}\n"
        tests = {
            "direct": {"tests/direct.rs": f"use {GATE} as gate;\n"},
            "by_path": {
                "tests/by_path.rs": '#[path = "support/database.rs"]\nmod database;\n',
                "tests/support/database.rs": gated,
            },
            "by_raw_path": {
                "tests/by_raw_path.rs": '#[path = r#"support/raw.rs"#]\nmod raw;\n',
                "tests/support/raw.rs": gated,
            },
            "by_module": {
                "tests/by_module/main.rs": "mod helper;\n",
                "tests/by_module/helper.rs": "#[cfg(unix)]\nmod deeper;\n",
                "tests/by_module/helper/deeper.rs": gated,
            },
            "by_inline_module": {
                "tests/by_inline_module/main.rs": "mod outer {\n    mod inner;\n}\n",
                "tests/by_inline_module/outer/inner.rs": gated,
            },
            "by_path_from_a_module": {
                "tests/by_path_from_a_module/main.rs": "mod helper;\n",
                "tests/by_path_from_a_module/helper.rs": '#[path = "../shared/fixture.rs"]\nmod fixture;\n',
                # A file named by `path` finds its own modules beside itself.
                "tests/shared/fixture.rs": "mod beside;\n",
                "tests/shared/beside.rs": gated,
            },
            "by_commented_module": {
                "tests/by_commented_module/main.rs": "mod /* shared fixture */ helper;\nmod // and this one\n    other;\n",
                "tests/by_commented_module/helper.rs": clean,
                "tests/by_commented_module/other.rs": gated,
            },
            # Block comments nest, and a comment opener inside a literal is not one.
            "by_nested_comment": {
                "tests/by_nested_comment.rs": 'include /* outer /* inner */ outer */ !("support/nested.rs");\n',
                "tests/support/nested.rs": gated,
            },
            "by_comment_after_a_literal": {
                "tests/by_comment_after_a_literal/main.rs":
                    'const OPENER: &str = "/*";\nconst QUOTE: char = \'"\';\nmod /* note */ helper;\n',
                "tests/by_comment_after_a_literal/helper.rs": gated,
            },
            "by_comment_after_a_url": {
                "tests/by_comment_after_a_url/main.rs":
                    'const URL: &str = "https://example.com"; mod /* shared fixture */ helper;\n',
                "tests/by_comment_after_a_url/helper.rs": gated,
            },
            "aliased_include": {
                "tests/aliased_include.rs": 'use std::include as shared;\nshared!("support/aliased.rs");\n',
                "tests/support/aliased.rs": gated,
            },
            "unterminated_comment": {"tests/unterminated_comment.rs": "fn passes() {}\n/* never closed\n"},
            "by_include": {
                "tests/by_include.rs": 'include!("support/included.rs");\n',
                "tests/support/included.rs": gated,
            },
            "by_carrier": {"tests/by_carrier.rs": "use carrier::fixture;\n"},
            "by_early_relay": {"tests/by_early_relay.rs": "use early_relay::early;\n"},
            "by_murky": {"tests/by_murky.rs": "use murky::thing;\n"},
            # The macro decides the file; a file of the module's own name must not stand in for it.
            "macro_path": {
                "tests/macro_path.rs":
                    "macro_rules! helper_at { ($p:literal) => { #[path = $p] mod macro_helper; } }\n"
                    'helper_at!("support/macro_gated.rs");\n',
                "tests/support/macro_gated.rs": gated,
                "tests/macro_helper.rs": clean,
            },
            "by_second_carrier": {"tests/by_second_carrier.rs": "use relay::fixture;\n"},
            "by_rename": {"tests/by_rename.rs": "use gate_alias::database_url;\n"},
            "macro_module": {"tests/macro_module.rs": "macro_rules! declare { ($name:ident) => { mod $name; } }\n"},
            "computed_include": {"tests/computed_include.rs": 'include!(concat!(env!("OUT_DIR"), "/made.rs"));\n'},
            "missing_module": {"tests/missing_module.rs": "mod nowhere;\n"},
            # Rust reads the escape as a slash; the walk does not decode it.
            "escaped_path": {
                "tests/escaped_path.rs": '#[path = "support\\x2fescaped.rs"]\nmod escaped;\n',
                "tests/support/escaped.rs": gated,
                # A file of the module's own name must not stand in for it.
                "tests/escaped.rs": clean,
            },
            "path_to_nowhere": {"tests/path_to_nowhere.rs": '#[path = "support/absent.rs"]\nmod helper;\n'},
            # One literal leads to a file; it cannot stand for both modules.
            "one_path_two_modules": {
                "tests/one_path_two_modules.rs": '#[path = "support/clean.rs"]\nmod first;\nmod second;\n',
                "tests/support/clean.rs": clean,
            },
            "unreadable": {"tests/unreadable.rs": "mod binary;\n", "tests/binary.rs": ""},
            # Proven free of the gate: each names only crates that cannot hand it on.
            "plain": {
                "tests/plain/main.rs": '#[path = "../shared_clean/fixture.rs"]\nmod fixture;\nmod clean;\n',
                # Words in a literal, a field and a method are not declarations.
                "tests/plain/clean.rs": clean + 'const NOTE: &str = "a mod in prose; use std::include;";\n'
                                              + "struct Plan { include: bool }\nfn path(p: &Plan) -> bool { p.include }\n",
                "tests/shared_clean/fixture.rs": "mod beside;\n",
                "tests/shared_clean/beside.rs": clean,
            },
            "uses_a_plain_library": {"tests/uses_a_plain_library.rs": "use plain::thing;\nuse app::thing;\n"},
            "uses_a_dev_only_library": {"tests/uses_a_dev_only_library.rs": "use dev_only::thing;\n"},
        }
        with tempfile.TemporaryDirectory() as directory:
            files = {("test", name): sources for name, sources in tests.items()}
            metadata = build_workspace(Path(directory), gate_package() | {
                # Hands on what `carrier` hands on, and comes before it: one
                # pass over the packages does not find this.
                "early-relay": {
                    "deps": [("carrier", None, None)],
                    "targets": {("lib", "early_relay"): {"src/lib.rs": "pub use carrier::fixture as early;\n"}},
                },
                # Links a library that hands the gate on and cannot be read
                # through: it may hand it on without naming it.
                "murky": {
                    "deps": [("carrier", None, None)],
                    "targets": {("lib", "murky"): {
                        "src/lib.rs": "macro_rules! declare { ($name:ident) => { mod $name; } }\npub fn thing() {}\n",
                    }},
                },
                # Links the gate outside its tests and names it: it hands the gate on.
                "carrier": {
                    "deps": [(GATE_PACKAGE, None, None)],
                    "targets": {("lib", "carrier"): {"src/lib.rs": f"pub use {GATE} as fixture;\n"}},
                },
                # Hands on what `carrier` hands on.
                "relay": {
                    "deps": [("carrier", None, None)],
                    "targets": {("lib", "relay"): {"src/lib.rs": "pub use carrier::fixture;\n"}},
                },
                # Its library is built without its dev-dependencies, so a test
                # elsewhere cannot reach the gate through it.
                "dev-only": {
                    "deps": [(GATE_PACKAGE, "dev", None)],
                    "targets": {("lib", "dev_only"): {
                        "src/lib.rs": f"#[cfg(test)]\nmod tests {{ use {GATE} as gate; }}\n",
                    }},
                },
                "plain": {"targets": {("lib", "plain"): {"src/lib.rs": "pub fn thing() {}\n"}}},
                "app": {
                    "deps": [
                        (GATE_PACKAGE, "dev", None), (GATE_PACKAGE, "dev", "gate-alias"), ("carrier", "dev", None),
                        ("early-relay", "dev", None), ("murky", "dev", None),
                        ("relay", "dev", None), ("plain", None, None), ("dev-only", None, None),
                    ],
                    "targets": {
                        ("lib", "app"): {"src/lib.rs": "pub fn thing() {}\n"},
                        ("bin", "app-tool"): {"src/main.rs": "fn main() { app::thing(); }\n"},
                    } | files,
                },
            })
            (Path(directory) / "app" / "tests" / "binary.rs").write_bytes(b"\xff\xfe")
            selection = select_targets(metadata, set())
            shards = [commands(metadata, i, 4) for i in range(4)]
        self.assertEqual(selection.left_out, [
            ("app", "bin", "app-tool"), ("app", "lib", "app"), ("app", "test", "plain"),
            ("app", "test", "uses_a_dev_only_library"), ("app", "test", "uses_a_plain_library"),
            ("plain", "lib", "plain"),
        ])
        reasons = {name: selection.reasons[package, kind, name] for package, kind, name in selection.reasons}
        for name in ("direct", "by_path", "by_raw_path", "by_module", "by_inline_module", "by_path_from_a_module",
                     "by_commented_module", "by_nested_comment", "by_comment_after_a_literal", "by_comment_after_a_url",
                     "by_include",
                     "by_rename", "dev_only"):
            self.assertEqual(reasons[name], "its sources name the gate crate", name)
        self.assertEqual(reasons["by_carrier"], "its sources name carrier, which hands the gate crate on")
        self.assertEqual(reasons["by_second_carrier"], "its sources name relay, which hands the gate crate on")
        self.assertEqual(reasons["by_early_relay"], "its sources name early-relay, which hands the gate crate on")
        self.assertEqual(reasons["early_relay"], "its library hands the gate crate on")
        self.assertEqual(reasons["by_murky"], "its sources name murky, which hands the gate crate on")
        self.assertIn("has a `mod` that is not a plain declaration", reasons["murky"])
        self.assertEqual(reasons["carrier"], "its library hands the gate crate on")
        self.assertEqual(reasons["relay"], "its library hands the gate crate on")
        self.assertEqual(reasons[GATE], "it is the gate crate")
        for name, why in [
            ("macro_module", "has a `mod` that is not a plain declaration"),
            ("computed_include", "includes a file that could not be found"),
            ("missing_module", "module nowhere of"), ("unreadable", "could not be read"),
            ("escaped_path", "has a path literal with an escape"), ("path_to_nowhere", "module helper of"),
            ("one_path_two_modules", "module first of"),
            ("unterminated_comment", "has a comment or a literal that does not end"),
            ("aliased_include", "imports the include macro"),
            ("macro_path", "has a `path` attribute that is not a literal"),
        ]:
            self.assertTrue(reasons[name].startswith("not proven: "), name)
            self.assertIn(why, reasons[name])
        self.assertEqual(ran(shards), Counter(
            (package, kind, "" if kind == "lib" else name) for package, kind, name in selection.reasons
        ))
        self.assertEqual(len(selection.reasons), 32)

    def test_a_library_that_is_not_proven_keeps_whoever_names_it_in_the_shards(self):
        # The library has the gate only as a dev-dependency, so it does not
        # hand the gate on; what it hands on is a way to pull in a file the
        # walk cannot see from the caller. Each form expands, or is used, in
        # the crate that names the library.
        clean = "#[test]\nfn passes() {}\n"
        gated = f"fn url() {{ {GATE}::database_url(); }}\n"
        wrappers = {
            "a macro that wraps include!":
                "#[macro_export]\nmacro_rules! fixture { ($f:literal) => { include!($f); } }\n",
            "a macro that wraps a path module":
                "#[macro_export]\nmacro_rules! fixture { ($p:literal) => { #[path = $p] mod fixture; } }\n",
            "a re-exported include": "pub use std::include as fixture;\n",
        }
        for form, wrapper in wrappers.items():
            with self.subTest(form=form), tempfile.TemporaryDirectory() as directory:
                metadata = build_workspace(Path(directory), gate_package() | {
                    # `far` names `mid`, which names `app`: listed first, so
                    # one pass over the packages does not reach `far`.
                    "far": {
                        "deps": [("mid", None, None)],
                        "targets": {("lib", "far"): {"src/lib.rs": "pub use mid::fixture;\n"}},
                    },
                    "mid": {
                        "deps": [("app", None, None)],
                        "targets": {("lib", "mid"): {"src/lib.rs": "pub use app::fixture;\n"}},
                    },
                    "app": {"deps": [(GATE_PACKAGE, "dev", None)], "targets": {
                        # A file of the module's own name, so only the macro's `path` is unknown.
                        ("lib", "app"): {"src/lib.rs": wrapper, "src/fixture.rs": clean},
                        ("test", "caller"): {
                            "tests/caller.rs": 'app::fixture!("support/gated.rs");\n',
                            "tests/support/gated.rs": gated,
                        },
                        ("test", "quiet"): {"tests/quiet.rs": clean},
                        ("bin", "tool"): {"src/main.rs": "fn main() {}\n"},
                    }},
                    "other": {
                        "deps": [(GATE_PACKAGE, "dev", None), ("app", "dev", None), ("far", "dev", None),
                                 ("bystander", None, None)],
                        "targets": {
                            ("test", "direct"): {"tests/direct.rs": 'use app::fixture;\nfixture!("gated.rs");\n'},
                            ("test", "through"): {"tests/through.rs": 'far::fixture!("gated.rs");\n'},
                            ("test", "apart"): {"tests/apart.rs": "use bystander::thing;\n"},
                        },
                    },
                    "bystander": {"targets": {("lib", "bystander"): {"src/lib.rs": "pub fn thing() {}\n"}}},
                })
                selection = select_targets(metadata, set())
                self.assertEqual(selection.left_out, [
                    ("app", "bin", "tool"), ("app", "test", "quiet"), ("bystander", "lib", "bystander"),
                    ("other", "test", "apart"),
                ])
                reasons = selection.reasons
                self.assertTrue(reasons["app", "lib", "app"].startswith("not proven: "))
                self.assertNotIn("whose library", reasons["app", "lib", "app"])
                named = "not proven: its sources name {}, whose library is not proven"
                self.assertEqual(reasons["app", "test", "caller"], named.format("app"))
                self.assertEqual(reasons["other", "test", "direct"], named.format("app"))
                self.assertEqual(reasons["mid", "lib", "mid"], named.format("app"))
                self.assertEqual(reasons["far", "lib", "far"], named.format("mid"))
                self.assertEqual(reasons["other", "test", "through"], named.format("far"))

    def test_the_module_walk_ends_and_stays_inside_the_workspace(self):
        gated = f"fn url() {{ {GATE}::database_url(); }}\n"
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as elsewhere:
            (Path(elsewhere) / "helper.rs").write_text(gated, encoding="utf-8")
            outside = os.path.relpath(Path(elsewhere) / "helper.rs", Path(directory) / "app" / "tests")
            metadata = build_workspace(Path(directory), gate_package() | {
                "app": {"deps": [(GATE_PACKAGE, "dev", None)], "targets": {
                    # Two inline modules with directories of their own: each
                    # literal applies to every directory found, so unresolved
                    # paths (`one/../one`) would multiply without end.
                    ("test", "inline_paths"): {
                        "tests/inline_paths/main.rs":
                            '#[path = "../one"]\nmod one { mod first; }\n#[path = "../two"]\nmod two { mod second; }\n',
                        "tests/one/first.rs": "#[test]\nfn passes() {}\n",
                        "tests/two/second.rs": gated,
                    },
                    ("test", "leaves_the_workspace"): {
                        "tests/leaves_the_workspace.rs": f'#[path = "{outside}"]\nmod helper;\n',
                    },
                    ("test", "includes_from_outside"): {
                        "tests/includes_from_outside.rs": f'include!("{outside}");\n',
                    },
                }},
            })
            metadata["workspace_root"] = directory
            calls = []
            is_dir = Path.is_dir

            def counted(path):
                calls.append(path)
                self.assertLess(len(calls), 2000, "the module walk does not end")
                return is_dir(path)

            with mock.patch.object(Path, "is_dir", counted):
                selection = select_targets(metadata, set())
        self.assertEqual(selection.left_out, [])
        self.assertEqual(selection.reasons["app", "test", "inline_paths"], "its sources name the gate crate")
        self.assertIn("module helper of", selection.reasons["app", "test", "leaves_the_workspace"])
        self.assertIn("includes a file that could not be found", selection.reasons["app", "test", "includes_from_outside"])

    def test_a_workspace_without_the_gate_crate_proves_nothing(self):
        with tempfile.TemporaryDirectory() as directory:
            metadata = build_workspace(Path(directory), {
                "plain": {"targets": {("lib", "plain"): {"src/lib.rs": "pub fn thing() {}\n"}}},
            })
            selection = select_targets(metadata, set())
        self.assertEqual(selection.left_out, [])
        self.assertEqual(
            selection.reasons["plain", "lib", "plain"], f"not proven: {GATE_PACKAGE} is not in the workspace",
        )

    def test_every_target_named_in_the_gated_list_runs_in_exactly_one_shard(self):
        clean = "#[test]\nfn passes() {}\n"
        listed = [f"case_{index:02}" for index in range(9)] + ["hyphen-ated"]
        with tempfile.TemporaryDirectory() as directory:
            targets = {("test", name): {f"tests/{name}.rs": clean} for name in listed + ["unlisted"]}
            metadata = build_workspace(Path(directory), gate_package() | {
                "app": {"targets": {("lib", "app"): {"src/lib.rs": clean}, ("bin", "app"): {"src/main.rs": clean}} | targets},
            })
            # The gated list names the crate, which spells a hyphen as an
            # underscore and is the same for a library and a binary of one name.
            gated = {("app", name.replace("-", "_")) for name in listed} | {("app", "app")}
            shards = [commands(metadata, i, 4, gated) for i in range(4)]
            selection = select_targets(metadata, gated)
            with self.assertRaisesRegex(ValueError, "app::renamed"):
                select_targets(metadata, gated | {("app", "renamed")})
        self.assertEqual(selection.left_out, [("app", "test", "unlisted")])
        for target in set(selection.reasons) - {(GATE_PACKAGE, "lib", GATE)}:
            self.assertEqual(selection.reasons[target], "the gated list names it")
        self.assertEqual(ran(shards), Counter(
            [("app", "test", name) for name in listed]
            + [("app", "lib", ""), ("app", "bin", "app"), (GATE_PACKAGE, "lib", "")]
        ))

    def test_the_module_walk_finds_every_file_the_reachability_proof_finds(self):
        # scripts/rust_test_reachability.py accepts only what it can prove
        # reachable; the walk here must find at least as much, on the real tree.
        proven: dict[tuple[str, str, str], set[Path]] = {}
        for target, path, _, _ in RustReachability(ROOT, rust_code).visited:
            proven.setdefault(target, set()).add(path)
        roots = dict(cargo_test_targets(ROOT))
        self.assertGreater(len(roots), 100)
        for target, root in roots.items():
            texts, _ = target_sources(root)
            self.assertEqual(proven[target] - set(texts), set(), target)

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

    def test_the_dry_run_says_what_is_measured_what_is_defaulted_and_what_is_left_out(self):
        clean = "#[test]\nfn passes() {}\n"
        with tempfile.TemporaryDirectory() as directory:
            metadata = build_workspace(Path(directory), gate_package() | {
                "app": {"deps": [(GATE_PACKAGE, "dev", None)], "targets": {
                    ("test", "measured"): {"tests/measured.rs": f"use {GATE};\n"},
                    ("test", "new"): {"tests/new.rs": f"use {GATE};\n"},
                    ("test", "ungated"): {"tests/ungated.rs": clean},
                    ("lib", "app"): {"src/lib.rs": clean},
                }},
            })
            document = durations_document({"app::test::measured": 300, "app::test::gone": 5}, default=40)
            document["spread"] = {"app::test::measured": {"fastest": 200, "slowest": 610, "samples": 7}}
            with shard_environment(metadata, gated="app::measured::a_case\n", durations=document) as shard:
                self.assertEqual(main(["--shard-index", "0", "--shard-count", "1", "--dry-run"]), 0)
                printed = shard.output.getvalue().splitlines()
        self.assertIn("# shard 0 of 1: 3 of 3 selected targets, predicted 380 s", printed)
        self.assertIn("# predicted seconds per shard: 380; spread 0", printed)
        self.assertIn("# 2 of this shard's targets have no measurement and weigh the default 40 s", printed)
        self.assertIn(
            "#   app::test::measured: 300 s (measured, 200 to 610 s over 7 samples); the gated list names it", printed,
        )
        self.assertIn("#   app::test::new: 40 s (default, not measured); its sources name the gate crate", printed)
        self.assertTrue(any(line.startswith("# weights: ") and "2026-12-01 to 2026-12-02 in runs 1" in line for line in printed))
        left = printed.index(
            "# left to the Rust tests job: 2 targets that the gated list does not name, that have no"
            " --ignored selection and whose sources cannot reach the gate crate"
        )
        self.assertEqual(printed[left + 1:left + 3], ["#   app::lib::app", "#   app::test::ungated"])
        self.assertFalse(any("ungated" in line for line in printed if line.startswith("cargo ")))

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
        self.assertTrue(any(line.startswith("left to the Rust tests job: 0 targets") for line in lines))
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
            self.assertEqual(closing[1:], [
                f"rust-test-shard: failed with status {status}: {shlex.join(expected[index])}"
                for index, status in sorted(statuses.items())
            ])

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
                "rust-test-shard-run: run=11 shard=0/4 date=2026-12-03",
                "cargo test --locked -p core --lib -- --nocapture",
                "rust-test-shard-duration: passed 10.4 core::lib::lib ordinary",
                f"rust-test-shard-duration: passed 100.0 {scale} ordinary",
                "test output between the two",
                f"rust-test-shard-duration: passed 40.0 {scale} ignored",
                "rust-test-shard-duration: passed 99.0 core::test::deleted ordinary",
                "rust-test-shard-duration: passed 5.0 core::bin::bin ordinary",
                # An --ignored run of a target that has no such selection is not part of its weight.
                "rust-test-shard-duration: passed 500.0 core::bin::bin ignored",
            ],
            "b.log": [
                "rust-test-shard-run: run=12 shard=1/4 date=2026-12-01",
                "rust-test-shard-duration: passed 30.0 core::lib::lib ordinary",
                f"rust-test-shard-duration: passed 120.0 {scale} ordinary",
                f"rust-test-shard-duration: passed 60.0 {scale} ignored",
                "rust-test-shard-duration: passed 98.0 core::test::deleted ordinary",
            ],
            "c.log": [
                "rust-test-shard-run: run=11 shard=1/4 date=2026-12-03",
                "rust-test-shard-duration: passed 20.0 core::lib::lib ordinary",
                f"rust-test-shard-duration: passed 200.0 {scale} ordinary",
                f"rust-test-shard-duration: passed 70.0 {scale} ignored",
                " rust-test-shard-duration: passed 1.0 core::example::example ordinary",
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
        self.assertEqual(report[1], "dropped 1 targets that no longer exist: core::test::deleted")

    def test_refresh_ignores_the_duration_of_a_failed_command(self):
        scale = key(COMPACT_SCALE)
        header = "rust-test-shard-run: run={} shard=0/4 date=2026-12-03"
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
        self.assertEqual(
            report[1:],
            ["1 targets have only failed or incomplete runs in these logs and stay unmeasured: core::bin::bin"],
        )

    def test_refresh_refuses_logs_that_cannot_be_attributed_or_measure_nothing(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "durations.json"
            target.write_text("kept", encoding="utf-8")
            log = Path(directory) / "shard.log"
            for lines, message in [
                (["rust-test-shard-duration: passed 5.0 core::lib::lib ordinary"], "does not say which run"),
                (["rust-test-shard-run: run=1 shard=0/4 date=2026-12-03"], "no passed duration"),
                (["rust-test-shard-run: run=1 shard=0/4 date=2026-12-03",
                  "rust-test-shard-duration: failed 5.0 core::lib::lib ordinary"], "no passed duration"),
                (["rust-test-shard-run: run=1 shard=0/4 date=2026-12-03",
                  "rust-test-shard-duration: passed 5.0 core::test::deleted ordinary"], "no passed duration"),
            ]:
                log.write_text("".join(f"{line}\n" for line in lines), encoding="utf-8")
                with self.subTest(lines=lines), self.assertRaisesRegex(ValueError, message):
                    refresh_durations([log], fixture_metadata(), target)
                self.assertEqual(target.read_text(encoding="utf-8"), "kept")
            with self.assertRaisesRegex(ValueError, "cannot read the shard log"):
                refresh_durations([Path(directory) / "absent.log"], fixture_metadata(), target)
            self.assertEqual(target.read_text(encoding="utf-8"), "kept")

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


if __name__ == "__main__":
    unittest.main()
