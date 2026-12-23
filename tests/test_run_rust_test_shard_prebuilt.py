"""The shard runner's tests of its build-once modes: --build, --prebuilt and --unpacked.

A module of their own, beside tests/test_run_rust_test_shard.py, whose
fixtures, fake build and fake commands they use: one file with all of the
runner's tests had a diff too large for a review to be shown it.
"""

from __future__ import annotations

import contextlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from scripts import run_rust_test_shard as runner
from scripts.run_rust_test_shard import (
    COMPACT_SCALE, TEST_TIME_BUILDS, build_commands, failed_tests, freshen, key, load_durations, main, plan_shards,
    shard_commands, target_commands, workspace_targets,
)
# The helpers only, and no test of that module: unittest runs the tests it
# finds among a module's own names.
from tests.test_run_rust_test_shard import (
    CONTRACT, CONTRACT_BINARY, CONTRACT_KEY, COUNT, FIXTURE_COMPILER, FIXTURE_TREE, GATE_DOCUMENT, NAME, REAL_POPEN,
    ROOT, Shard, cargo_messages, durations_document, ended, fixture_metadata, libtest_failure, libtest_pass,
    shard_environment,
)


class PrebuiltTests(unittest.TestCase):
    GATE = {"PRISM_TEST_REQUIRE_INTEGRATION": "1", "PRISM_TEST_GATE_MANIFEST": "/tmp/gate/manifest-3.txt",
            "PRISM_TEST_LOG": "/tmp/gate/tests-3.log", "PRISM_TEST_DATABASE_URL": "postgresql://example/prism_test",
            "PRISM_TEST_PG_BIN_DIR": "/usr/lib/postgresql/16/bin", "GITHUB_JOB": "prism-native-postgres"}

    def test_the_build_builds_what_the_shards_run_and_records_each_commands_binary(self):
        metadata = fixture_metadata()
        builds = build_commands(metadata)
        with shard_environment(metadata, durations=durations_document(), summary=True) as shard:
            shard.tool.side_effect = lambda command, **options: mock.Mock(
                returncode=0, stdout=cargo_messages(metadata, shard.root, command))
            self.assertEqual(main(["--build", "--dry-run"]), 0)
            self.assertEqual(shard.tool.call_count, 0)
            self.assertEqual(shard.output.getvalue().splitlines(), [shlex.join(command) for command in builds])
            self.assertEqual(main(["--build"]), 0)
            self.assertEqual([call.args[0] for call in shard.tool.call_args_list], builds)
            self.assertEqual(shard.run.call_count, 0)
            record = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))
            summary = shard.summary.read_text(encoding="utf-8").splitlines()
            root = shard.root
            identity = runner.checkout_identity()
        # A build of each package, one at a time as the shards' commands select
        # them, then the commands whose build differs, then what tests build.
        self.assertEqual(builds[:2], [
            ["cargo", "test", "--locked", "-p", package, "--all-targets", "--no-run",
             "--message-format=json-render-diagnostics"] for package in ("core", "qbit-prism-server")])
        self.assertEqual(builds[2], ["cargo", "test", "--locked", "-p", "qbit-prism-server", "--test",
                                     "compact_runtime_scale", "--profile", "scale-test", "--no-run",
                                     "--message-format=json-render-diagnostics"])
        self.assertEqual(builds[3:], TEST_TIME_BUILDS)
        # Every command of every shard has a binary in the record, or none to have.
        every = target_commands(workspace_targets(metadata))
        self.assertEqual(sorted(record["binaries"]), sorted(f"{key(target)} {run}" for target, run, _ in every))
        binaries = record["binaries"]
        deps = "target/debug/deps"
        self.assertEqual(binaries["core::lib::lib ordinary"], f"{deps}/lib-lib0123456789abcdef")
        # A binary's unit tests, not the program; an example, which has none, is the program.
        self.assertEqual(binaries["qbit-prism-server::bin::qbit-prism-server ordinary"],
                         f"{deps}/qbit_prism_server-bin0123456789abcdef")
        self.assertEqual(binaries["core::example::example ordinary"], "target/debug/examples/example")
        # The scale test's two commands run two binaries: its profile's and the ordinary one.
        scale = key(COMPACT_SCALE)
        self.assertEqual(binaries[f"{scale} ordinary"], f"{deps}/compact_runtime_scale-test0123456789abcdef")
        self.assertEqual(binaries[f"{scale} ignored"], "target/scale-test/deps/compact_runtime_scale-test0123456789abcdef")
        # The other explicit selections run their target's ordinary binary.
        self.assertEqual(binaries["qbit-prism-server::test::observability_database ignored"],
                         binaries["qbit-prism-server::test::observability_database ordinary"])
        # What the binaries are tied to.
        self.assertEqual({name: record[name] for name in runner.PREBUILT_IDENTITY}, identity)
        self.assertEqual((record["workspace"], record["tree"], record["compiler"]), (str(root), FIXTURE_TREE, FIXTURE_COMPILER))
        self.assertIn("| `" + shlex.join(builds[0]) + "` | 0 | built |", summary)
        # Twelve targets and the scale profile's second binary; four more commands select ignored tests.
        self.assertTrue(summary[-2].startswith("built 13 binaries for 16 commands in "), summary[-2])

    def test_a_shard_is_sent_target_without_the_binaries_only_other_shards_run(self):
        metadata = fixture_metadata()
        count = 3
        with shard_environment(metadata, durations=durations_document()) as shard:
            shard.tool.side_effect = lambda command, **options: mock.Mock(
                returncode=0, stdout=cargo_messages(metadata, shard.root, command))
            self.assertEqual(main(["--build", "--shard-count", str(count)]), 0)
            record = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))["binaries"]
            plan = plan_shards(metadata, count, load_durations(shard.durations), {("core", "test")})
            lists = [runner.exclude_path(runner.PREBUILT_PATH, index).read_text(encoding="utf-8").splitlines()
                     for index in range(count)]
            self.assertEqual(sorted(path.name for path in runner.PREBUILT_PATH.parent.glob("*.exclude")),
                             [f"prism-test-binaries.shard-{index}.exclude" for index in range(count)])
            every = set(record.values())
            scale_binary = record[f"{key(COMPACT_SCALE)} ignored"]
            self.assertEqual(scale_binary.split("/")[:2], ["target", "scale-test"])
            owners = []
            for index, excluded in enumerate(lists):
                own = {record[f"{key(target)} {run}"] for target, run, _ in target_commands(plan.shards[index])}
                self.assertTrue(own)
                self.assertEqual(excluded, sorted(excluded))
                if scale_binary in own:
                    # Only binaries, none of them one this shard runs: the
                    # libraries and the programs stay for every shard.
                    owners.append(index)
                    self.assertEqual(excluded, sorted(every - own))
                else:
                    # And the whole directory of the profile it builds nothing with.
                    self.assertEqual(excluded, sorted((every - own - {scale_binary}) | {"target/scale-test"}))
                for path in excluded:
                    self.assertTrue((shard.root / path).exists(), path)
                    self.assertNotIn(path, own)
                self.assertNotIn("target/debug", excluded)
                self.assertNotIn("target/debug/qbit-prism-server", excluded)
            # The scale test's two binaries go to its one shard, and no other gets its profile's directory.
            self.assertEqual(len(owners), 1)
            self.assertEqual(len([path for path in every - set(lists[owners[0]]) if "compact_runtime_scale" in path]), 2)
            # Each binary is kept for exactly one shard.
            kept = [{path for path in every - set(excluded) if not path.startswith("target/scale-test/")
                     or "target/scale-test" not in excluded} for excluded in lists]
            self.assertEqual(sorted(path for own in kept for path in own), sorted(every))
            # A shard unpacked without them runs; another shard's binaries would be missed.
            for path in lists[1]:
                if (shard.root / path).is_dir():
                    shutil.rmtree(shard.root / path)
                elif (shard.root / path).exists():
                    (shard.root / path).unlink()
            # As CI's shards run: the files that are absent are no change to what --build left.
            self.assertEqual(main(["--shard-index", "1", "--shard-count", str(count), "--prebuilt", "--unpacked"]), 0)
            self.assertEqual([call.args[0] for call in shard.run.call_args_list], shard_commands(plan, 1))
            with self.assertRaises(SystemExit) as stopped:
                main(["--shard-index", "0", "--shard-count", str(count), "--prebuilt", "--unpacked"])
            self.assertEqual(stopped.exception.code, 2)
            # A build without a count writes no lists, and removes those an earlier build left.
            self.assertEqual(main(["--build"]), 0)
            self.assertEqual(list(runner.PREBUILT_PATH.parent.glob("*.exclude")), [])
            # A count the plan refuses stops the build before it starts.
            shard.tool.reset_mock()
            with self.assertRaises(SystemExit) as stopped:
                main(["--build", "--shard-count", "0"])
            self.assertEqual((stopped.exception.code, shard.tool.call_count), (2, 0))

    def test_a_build_that_fails_stops_there_and_leaves_no_record(self):
        metadata = fixture_metadata()
        builds = build_commands(metadata)
        for failing, status, exit_status in [(0, 101, 101), (1, 101, 101), (len(builds) - 1, 2, 2), (1, -9, 1)]:
            with self.subTest(failing=failing), shard_environment(metadata, durations=durations_document(), summary=True) as shard:
                # A record an earlier build left must not outlive a failed one.
                runner.PREBUILT_PATH.parent.mkdir()
                runner.PREBUILT_PATH.write_text("{}", encoding="utf-8")
                shard.tool.side_effect = lambda command, **options: mock.Mock(
                    returncode=status if shard.tool.call_count - 1 == failing else 0,
                    stdout=cargo_messages(metadata, shard.root, command))
                self.assertEqual(main(["--build"]), exit_status)
                # Once: the builds after it did not run.
                self.assertEqual([call.args[0] for call in shard.tool.call_args_list], builds[:failing + 1])
                self.assertFalse(runner.PREBUILT_PATH.exists())
                printed = shard.output.getvalue().splitlines()
                self.assertEqual(printed[-1], f"rust-test-shard: the build failed with status {status}:"
                                              f" {shlex.join(builds[failing])}; nothing was recorded, and no shard can run")
                self.assertIn(f"| `{shlex.join(builds[failing])}` | 0 | failed |",
                              shard.summary.read_text(encoding="utf-8").splitlines())
        # A build that succeeds and reports no binary for a command's target is no build to run on.
        with shard_environment(metadata, durations=durations_document()) as shard:
            shard.tool.return_value = mock.Mock(returncode=0, stdout=b"")
            self.assertEqual(main(["--build"]), 1)
            self.assertFalse(runner.PREBUILT_PATH.exists())
            self.assertIn("cargo reported no test binary for: core::bench::bench ordinary", shard.output.getvalue())

    def test_fanned_out_binaries_run_with_the_gates_environment(self):
        script = {CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(0, libtest_pass())}
        plain = Shard(script, environment=self.GATE)
        seen = {}

        def look(command, environment):
            # While the shard runs: the wrapper is there to be run.
            wrapper = Path(environment["RUSTC_WRAPPER"])
            seen["wrapper"] = os.access(wrapper, os.X_OK) and wrapper.read_text(encoding="utf-8")

        prebuilt = Shard(script | {0: ended(0, "", look)}, environment=self.GATE, prebuilt=True, unpacked=True)
        # The same commands, the retry among them, with or without --prebuilt: cargo starts each binary.
        self.assertEqual(prebuilt.calls, plain.calls)
        self.assertEqual((prebuilt.status, plain.status, len(prebuilt.calls)), (0, 0, COUNT + 1))
        for shard in (plain, prebuilt):
            for environment in shard.environments[:COUNT]:
                # Every variable the gate reads reaches every command as the job set it.
                self.assertEqual({name: environment.get(name) for name in self.GATE}, self.GATE)
                self.assertEqual(environment["GITHUB_RUN_ID"], "77")
            # The retry differs in one variable: its gate lines go to a file of its own.
            retry = shard.environments[COUNT]
            self.assertEqual({name: retry.get(name) for name in self.GATE} | {"PRISM_TEST_GATE_MANIFEST": None},
                             self.GATE | {"PRISM_TEST_GATE_MANIFEST": None})
            self.assertEqual(retry["PRISM_TEST_GATE_MANIFEST"], "/tmp/gate/manifest-3.txt.retry")
        # Only --prebuilt adds to it: the wrapper that refuses to compile, and where it writes.
        for environment in plain.environments:
            self.assertNotIn("RUSTC_WRAPPER", environment)
            self.assertNotIn(runner.REFUSED_VARIABLE, environment)
        for environment in prebuilt.environments:
            self.assertEqual(set(environment) - set(plain.environments[0]), {"RUSTC_WRAPPER", runner.REFUSED_VARIABLE})
            self.assertEqual(environment["RUSTC_WRAPPER"], prebuilt.environments[0]["RUSTC_WRAPPER"])
        self.assertEqual(seen["wrapper"], runner.REFUSER)
        self.assertEqual(plain.tools, [])
        # The scratch directory with the wrapper does not outlive the shard.
        self.assertFalse(Path(prebuilt.environments[0]["RUSTC_WRAPPER"]).parent.exists())

    def test_cargo_prints_plainly_whatever_the_caller_asked_and_a_binary_it_does_not_name_is_not_taken_on_trust(self):
        script = {CONTRACT: ended(101, libtest_failure(NAME)), COUNT: ended(0, libtest_pass())}
        asked = {"CARGO_TERM_COLOR": "always", "CARGO_TERM_QUIET": "true", "CARGO_TERM_VERBOSE": "true"}
        # The lines this script reads (which binary cargo started, that a test
        # run failed) are cargo's, and cargo words them by these settings.
        for shard in (Shard(script, environment=asked), Shard(script, environment=asked, prebuilt=True, unpacked=True),
                      Shard(script)):
            self.assertEqual((shard.status, len(shard.environments)), (0, COUNT + 1))
            for environment in shard.environments:
                self.assertEqual({name: environment.get(name) for name in asked}, runner.CARGO_DISPLAY)
        self.assertEqual(runner.CARGO_DISPLAY, {"CARGO_TERM_COLOR": "never", "CARGO_TERM_QUIET": "false",
                                                "CARGO_TERM_VERBOSE": "false"})
        # In colour neither line would be read.
        coloured = "\x1b[1m\x1b[92m     Running\x1b[0m tests/new_contract.rs (target/debug/deps/x-0123456789abcdef)\n"
        self.assertIsNone(runner.ran_binary(coloured))
        self.assertEqual(runner.ran_binary(coloured.replace("\x1b[1m\x1b[92m", "").replace("\x1b[0m", "")),
                         "target/debug/deps/x-0123456789abcdef")
        self.assertEqual(runner.ran_binary("     Running unittests src/lib.rs (target/debug/deps/lib-0123456789abcdef)\n"),
                         "target/debug/deps/lib-0123456789abcdef")
        self.assertIsNone(failed_tests(libtest_failure(NAME).replace("error: test failed", "\x1b[91merror\x1b[0m: test failed")))
        # A command that succeeded without cargo saying which binary it
        # started: under --prebuilt that is not known to be the recorded one,
        # and the shard stops, failing.
        shard = Shard({CONTRACT: ended(0, libtest_pass(passed=4), quiet=True)}, prebuilt=True, unpacked=True)
        self.assertEqual((shard.calls, shard.status), (shard.expected[:CONTRACT + 1], 1))
        self.assertEqual(len(shard.said(
            f"stopped after {shlex.join(shard.expected[CONTRACT])}: cargo did not say which binary it started for this"
            f" command, so it cannot be held to the recorded {CONTRACT_BINARY}; {COUNT - CONTRACT - 1} of {COUNT}"
            " commands were not run")), 1)
        # An example has no test binary to start, and its command says nothing of one: no reason to stop.
        example = Shard({}).position("-p", "core", "--example")
        shard = Shard({example: ended(0, "    Finished `test` profile\n", quiet=True)}, prebuilt=True, unpacked=True)
        self.assertEqual((shard.calls, shard.status), (shard.expected, 0))
        # A shard that builds for itself has no record to hold cargo to.
        shard = Shard({CONTRACT: ended(0, libtest_pass(passed=4), quiet=True)})
        self.assertEqual((shard.calls, shard.status), (shard.expected, 0))

    def test_only_an_unpacked_target_is_given_a_new_time_and_only_where_the_build_built(self):
        seen = {}

        def times(root: Path) -> dict[str, int]:
            return {str(path.relative_to(root)): path.lstat().st_mtime_ns
                    for path in sorted((root / "target").rglob("*"))}

        def other_builds(shard):
            # What a developer's target/ also holds: a release build of some
            # earlier commit, and a profile --build knows nothing of.
            for name in ("release/qbit-prism-server", "release/deps/libqbit_prism_server.rlib", "other/deps/tool"):
                (shard.root / "target" / name).parent.mkdir(parents=True, exist_ok=True)
                (shard.root / "target" / name).write_text("built from an earlier commit", encoding="utf-8")
                os.utime(shard.root / "target" / name, (1_500_000_000, 1_500_000_000))
            seen["root"] = shard.root
            seen["before"] = times(shard.root)

        def look(command, environment):
            seen["during"] = times(seen["root"])

        built = ("debug", "scale-test")
        mine = lambda name: name.split("/")[1] in built
        # Unpacked into a new checkout: the files --build built are older than
        # the checkout for that reason alone, and get one time, now.
        started = time.time_ns()
        shard = Shard({0: ended(0, "", look)}, prebuilt=True, unpacked=True, prepare=other_builds)
        self.assertEqual(shard.status, 0)
        before, during = seen["before"], seen["during"]
        self.assertEqual(set(before), set(during))
        stamps = {during[name] for name in during if mine(name)}
        self.assertEqual(len(stamps), 1)
        self.assertGreaterEqual(stamps.pop(), started - 10**9)
        self.assertGreater(len({before[name] for name in before if mine(name)}), 12)
        self.assertGreater(sum(map(mine, during)), 13)
        # Nothing else under target/ is touched: the release build of an
        # earlier commit is not made to look built from this checkout, nor
        # another profile, nor the record.
        elsewhere = [name for name in during if not mine(name)]
        self.assertEqual({name: during[name] for name in elsewhere}, {name: before[name] for name in elsewhere})
        for name in ("target/release/qbit-prism-server", "target/release/deps/libqbit_prism_server.rlib",
                     "target/other/deps/tool", "target/prism-test-binaries.json"):
            self.assertIn(name, elsewhere)
        # The dependencies' sources are fetched before the files get their
        # time, and before the first command; nothing else is asked of cargo.
        self.assertEqual(shard.tools, [["cargo", "fetch", "--locked", "--target", "x86_64-unknown-linux-gnu"]])
        said = "entries of target/debug and target/scale-test share one modification time"
        self.assertLess(shard.printed.index("cargo fetch --locked"), shard.printed.index(said))
        self.assertLess(shard.printed.index(said), shard.printed.index(shlex.join(shard.calls[0])))
        # Without --unpacked no file anywhere gets a new time, and nothing is
        # fetched: cargo judges what is stale, and the wrapper refuses to build it.
        seen.clear()
        shard = Shard({0: ended(0, "", look)}, prebuilt=True, prepare=other_builds)
        self.assertEqual((shard.status, shard.tools), (0, []))
        self.assertEqual(seen["during"], seen["before"])
        self.assertIn("RUSTC_WRAPPER", shard.environments[0])
        self.assertEqual(len(shard.said("running the test binaries recorded in target/prism-test-binaries.json, built from"
                                        f" tree {FIXTURE_TREE}; no file under it was given a new time, and nothing is"
                                        " compiled in this shard")), 1)
        # --unpacked says where --prebuilt's target/ came from, and nothing
        # without it: a shard that builds for itself is not run under it.
        for arguments in (["--shard-index", "0", "--shard-count", "1", "--unpacked"], ["--build", "--unpacked"],
                          ["--refresh-durations", "log", "--unpacked"]):
            with self.subTest(arguments=arguments), \
                    shard_environment(fixture_metadata(), durations=durations_document()) as environment:
                with self.assertRaises(SystemExit) as stopped:
                    main(arguments)
                self.assertEqual((stopped.exception.code, environment.run.call_count), (2, 0))
                # The same shard without the flag runs: the flag alone was the reason.
                if "--shard-index" in arguments:
                    self.assertEqual(main(arguments[:-1]), 0)

    def test_an_unpacked_target_that_is_not_as_the_build_left_it_is_refused(self):
        binary = "target/debug/deps/new_contract-test0123456789abcdef"
        library = "target/debug/deps/libqbit_prism_server-lib0123456789abcdef.rlib"
        seen = {}

        def times(shard) -> dict[str, int]:
            return {str(path.relative_to(shard.root)): path.lstat().st_mtime_ns
                    for path in sorted((shard.root / "target").rglob("*"))}

        def changed(how):
            def prepare(shard):
                how(shard.root)
                seen["before"] = times(shard)
            return prepare

        def rebuilt(root):
            # As `cargo test` leaves a test binary it built again, after an edit since put aside.
            (root / binary).write_text("binary of an edit", encoding="utf-8")

        def same_size_later(root):
            (root / binary).write_text("BINARY", encoding="utf-8")
            os.utime(root / binary, (1_700_000_000, 1_700_000_000))

        def another_size_at_its_second(root):
            second = (root / binary).lstat().st_mtime_ns // 10**9
            (root / binary).write_text("another binary", encoding="utf-8")
            os.utime(root / binary, (second, second))

        def library_rebuilt(root):
            os.utime(root / library, (1_700_000_000, 1_700_000_000))

        def added(root):
            (root / "target/debug/deps/libnew-0123456789abcdef.rlib").write_text("new", encoding="utf-8")

        def no_list(root):
            record = json.loads((root / "target/prism-test-binaries.json").read_text(encoding="utf-8"))
            del record["files"]
            (root / "target/prism-test-binaries.json").write_text(json.dumps(record), encoding="utf-8")

        @contextlib.contextmanager
        def built():
            with shard_environment(fixture_metadata(), durations=durations_document()) as environment:
                environment.tool.side_effect = lambda command, **options: mock.Mock(
                    returncode=0, stdout=cargo_messages(fixture_metadata(), environment.root, command))
                self.assertEqual(main(["--build"]), 0)
                yield environment, json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))

        with built() as (environment, record):
            # Every file of the build's directories, a library no command runs
            # among them, with its size and its second: an archive keeps no finer time.
            self.assertEqual(record["files"][library][0], 7)
            self.assertEqual(record["files"][binary][0], 6)
            self.assertEqual(set(record["files"]), {str(path.relative_to(environment.root))
                                                    for path in (environment.root / "target").rglob("*")
                                                    if path.is_file() and path.name != "prism-test-binaries.json"})
            self.assertEqual(record["leftover"], [])
            self.assertEqual(runner.changed_since_build(record), [])
            runner.require_as_built(record)
            # A fraction of a second is not a change: what an archive drops.
            os.utime(environment.root / binary, ns=(record["files"][binary][1] * 10**9 + 987_654_321,) * 2)
            self.assertEqual(runner.changed_since_build(record), [])

        for name, how, message in [
            ("a binary built again", rebuilt, f"{binary} (changed since --build ended)"),
            ("a binary of the same size, later", same_size_later, f"{binary} (changed since --build ended)"),
            ("a binary of another size, at its recorded second", another_size_at_its_second,
             f"{binary} (changed since --build ended)"),
            ("a library built again", library_rebuilt, f"{library} (changed since --build ended)"),
            ("a file --build did not leave", added, "libnew-0123456789abcdef.rlib (not there when --build ended)"),
            ("a record without the files", no_list, "does not list the files --build left"),
        ]:
            with self.subTest(case=name):
                for arguments in ([], ["--dry-run"]):
                    seen.clear()
                    shard = Shard({}, arguments=arguments, prebuilt=True, unpacked=True, prepare=changed(how),
                                  after=lambda shard: seen.update(after=times(shard)))
                    # Refused before anything: no command, no fetch, and no file given a time.
                    self.assertEqual((shard.status, shard.calls, shard.tools), ("stopped with 2", [], []))
                    self.assertGreater(len(seen["before"]), 13)
                    self.assertEqual(seen["after"], seen["before"])
                # What is wrong is said: by name where a file is, and that file alone.
                with built() as (environment, record):
                    how(environment.root)
                    record = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))
                    if "files" in record:
                        found = runner.changed_since_build(record)
                        self.assertEqual((len(found), message in found[0]), (1, True), found)
                    with self.assertRaisesRegex(ValueError, re.escape(message)):
                        runner.require_as_built(record)
                # Without --unpacked the shard gives no file a time, so it has
                # nothing to refuse here: cargo judges the change for itself.
                if how is not no_list:
                    seen.clear()
                    shard = Shard({}, prebuilt=True, prepare=changed(how),
                                  after=lambda shard: seen.update(after=times(shard)))
                    self.assertEqual((shard.status, shard.tools), (0, []))
                    self.assertEqual(seen["after"], seen["before"])
        # A second run with --unpacked on one target/ is such a change: the first gave the files its own time.
        with built() as (environment, record):
            arguments = ["--shard-index", "0", "--shard-count", "1", "--prebuilt", "--unpacked"]
            self.assertEqual(main(arguments), 0)
            ran = environment.run.call_count
            with self.assertRaises(SystemExit) as stopped:
                main(arguments)
            self.assertEqual((stopped.exception.code, environment.run.call_count), (2, ran))

    def test_a_build_beside_files_of_earlier_builds_says_so_and_is_not_for_unpacking(self):
        metadata = fixture_metadata()
        self.assertEqual(runner.build_directories(build_commands(metadata)), ["target/debug", "target/scale-test"])
        arguments = ["--shard-index", "0", "--shard-count", "1", "--prebuilt"]
        for earlier, leftover in [
            (["target/debug/deps/libold_unit-89abcdef01234567.rmeta"], ["target/debug"]),
            (["target/scale-test/.fingerprint/old-unit/lib-old"], ["target/scale-test"]),
            (["target/debug/build/old/output", "target/scale-test/deps/old"], ["target/debug", "target/scale-test"]),
            # Another profile's files are not where this build builds; an empty directory holds nothing.
            (["target/release/qbit-prism-server", "target/debug/"], []),
            ([], []),
        ]:
            with self.subTest(earlier=earlier), shard_environment(metadata, durations=durations_document()) as shard:
                shard.tool.side_effect = lambda command, **options: mock.Mock(
                    returncode=0, stdout=cargo_messages(metadata, shard.root, command))
                for name in earlier:
                    path = shard.root / name
                    if name.endswith("/"):
                        path.mkdir(parents=True)
                        continue
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text("a unit of an earlier commit", encoding="utf-8")
                    os.utime(path, (1_500_000_000, 1_500_000_000))
                # The build goes on, and its record says what it found.
                self.assertEqual(main(["--build"]), 0)
                record = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))
                self.assertEqual(record["leftover"], leftover)
                said = [line for line in shard.output.getvalue().splitlines() if "already hold files of earlier builds" in line]
                self.assertEqual(len(said), bool(leftover))
                asked = shard.tool.call_count
                before = {path: path.lstat().st_mtime_ns for path in (shard.root / "target").rglob("*")}
                if leftover:
                    # The earlier unit is in the record with the build's own,
                    # and would get the new time with them: refused, before
                    # any fetch, command or time.
                    self.assertTrue(all(name in record["files"] for name in earlier if name.startswith(tuple(leftover))))
                    with self.assertRaises(SystemExit) as stopped:
                        main(arguments + ["--unpacked"])
                    self.assertEqual((stopped.exception.code, shard.run.call_count, shard.tool.call_count), (2, 0, asked))
                    self.assertEqual({path: path.lstat().st_mtime_ns for path in before}, before)
                    with self.assertRaisesRegex(ValueError, "started with files of earlier builds in "
                                                            + " and ".join(leftover)):
                        runner.require_as_built(record)
                else:
                    self.assertEqual(main(arguments + ["--unpacked"]), 0)
                    shard.run.reset_mock()
            # In the checkout that built, without --unpacked, the same record runs: no file gets a time.
            if leftover:
                with shard_environment(metadata, durations=durations_document()) as shard:
                    shard.tool.side_effect = lambda command, **options: mock.Mock(
                        returncode=0, stdout=cargo_messages(metadata, shard.root, command))
                    (shard.root / earlier[0]).parent.mkdir(parents=True, exist_ok=True)
                    (shard.root / earlier[0]).write_text("a unit of an earlier commit", encoding="utf-8")
                    self.assertEqual(main(["--build"]), 0)
                    self.assertEqual(main(arguments), 0)
        # A record that does not say is not taken as clean.
        with shard_environment(metadata, durations=durations_document()) as shard:
            shard.tool.side_effect = lambda command, **options: mock.Mock(
                returncode=0, stdout=cargo_messages(metadata, shard.root, command))
            self.assertEqual(main(["--build"]), 0)
            record = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))
            del record["leftover"]
            runner.PREBUILT_PATH.write_text(json.dumps(record), encoding="utf-8")
            with self.assertRaises(SystemExit) as stopped:
                main(arguments + ["--unpacked"])
            self.assertEqual((stopped.exception.code, shard.run.call_count), (2, 0))
            with self.assertRaisesRegex(ValueError, "does not say whether --build started in empty profile directories"):
                runner.require_as_built(record)

    def test_a_cargo_that_builds_elsewhere_than_this_checkouts_target_is_refused(self):
        arguments = ["--shard-index", "0", "--shard-count", "1", "--prebuilt"]

        def metadata_for(root: Path, target: str | None) -> dict:
            metadata = fixture_metadata()
            if target is not None:
                metadata["target_directory"] = target.format(root=root)
            return metadata

        # CARGO_TARGET_DIR or build.target-dir: cargo's metadata says where it
        # builds. Elsewhere, the record, the files of earlier builds and what
        # would get a new time are not where this script looks for them.
        for target, refused in [("{root}/target", False), (None, False), ("{root}/target/ci", True),
                                ("/somewhere/else/target", True), ("{root}", True)]:
            with self.subTest(target=target), shard_environment(fixture_metadata(), durations=durations_document()) as shard:
                metadata = metadata_for(shard.root, target)
                shard.check_output.side_effect = lambda command, **options: (
                    json.dumps(metadata) if command[:2] == ["cargo", "metadata"] else
                    {"git": lambda: FIXTURE_TREE + "\n" if command[1] == "rev-parse" else "",
                     "rustc": lambda: FIXTURE_COMPILER + "\n"}[command[0]]())
                shard.tool.side_effect = lambda command, **options: mock.Mock(
                    returncode=0, stdout=cargo_messages(metadata, shard.root, command))
                if not refused:
                    self.assertEqual(main(["--build"]), 0)
                    self.assertEqual(main(arguments + ["--unpacked"]), 0)
                    continue
                # A record is there, from a build in this checkout's target/:
                # what is refused below is where cargo builds now, not a
                # record that is missing.
                elsewhere, metadata = metadata, metadata_for(shard.root, "{root}/target")
                self.assertEqual(main(["--build"]), 0)
                metadata, asked = elsewhere, shard.tool.call_count
                for mode in (["--build"], ["--build", "--dry-run"], arguments, arguments + ["--unpacked"],
                             arguments + ["--dry-run"]):
                    with self.assertRaises(SystemExit) as stopped:
                        main(mode)
                    # Before any build, fetch or command.
                    self.assertEqual((stopped.exception.code, shard.tool.call_count, shard.run.call_count), (2, asked, 0))
                # The record of the earlier build is still there: a build that is refused removes nothing.
                self.assertTrue(runner.PREBUILT_PATH.exists())
                with self.assertRaisesRegex(ValueError, "cargo's target directory is .*: --build and --prebuilt work in"
                                                        " cargo's own target directory only"):
                    runner.require_default_target(metadata, {})
                # A shard that builds for itself, and the refresh, are not held to it.
                self.assertEqual(main(["--shard-index", "0", "--shard-count", "1"]), 0)
        # A build target named: the target directory is the same and the
        # binaries go one directory deeper, target/<target>/debug.
        # CARGO_BUILD_TARGET says so before anything starts: both modes
        # refuse it, and the record of an earlier build stays.
        triple = "x86_64-unknown-linux-gnu"
        with shard_environment(fixture_metadata(), durations=durations_document()) as shard:
            shard.tool.side_effect = lambda command, **options: mock.Mock(
                returncode=0, stdout=cargo_messages(fixture_metadata(), shard.root, command))
            self.assertEqual(main(["--build"]), 0)
            asked = shard.tool.call_count
            with mock.patch.dict("os.environ", {"CARGO_BUILD_TARGET": triple}):
                for mode in (["--build"], arguments, arguments + ["--unpacked"], arguments + ["--dry-run"]):
                    with self.assertRaises(SystemExit) as stopped:
                        main(mode)
                    self.assertEqual((stopped.exception.code, shard.tool.call_count, shard.run.call_count), (2, asked, 0))
                self.assertTrue(runner.PREBUILT_PATH.exists())
                with self.assertRaisesRegex(ValueError, f"CARGO_BUILD_TARGET is {triple}: cargo then builds in"
                                                        f" target/{triple}/<profile>"):
                    runner.require_default_target(fixture_metadata(), dict(os.environ))
                # A shard that builds for itself is not held to it.
                self.assertEqual(main(["--shard-index", "0", "--shard-count", "1"]), 0)
            # Set and empty is not set.
            with mock.patch.dict("os.environ", {"CARGO_BUILD_TARGET": " "}):
                self.assertEqual(main(["--build"]), 0)
        # Named in cargo's configuration files, only cargo knows: --build
        # sees it in where its first build put its binaries, stops there and
        # records nothing.
        with shard_environment(fixture_metadata(), durations=durations_document()) as shard:
            def deeper(command, **options):
                messages = cargo_messages(fixture_metadata(), shard.root, command).decode("utf-8")
                return mock.Mock(returncode=0, stdout=messages.replace(
                    f"{shard.root}/target/", f"{shard.root}/target/{triple}/").encode("utf-8"))

            shard.tool.side_effect = deeper
            with self.assertRaises(SystemExit) as stopped:
                main(["--build", "--shard-count", "2"])
            self.assertEqual((stopped.exception.code, shard.tool.call_count), (2, 1))
            self.assertEqual(list(runner.PREBUILT_PATH.parent.glob("prism-test-binaries*")), [])
        # And a --prebuilt shard sees it at its first command that runs a
        # binary: cargo started one that is not the recorded one. The shard
        # stops there and fails, whatever that binary did.
        strayed = f"target/{triple}/debug/deps/new_contract-test0123456789abcdef"
        for status, output in [(0, f"     Running tests/new_contract.rs ({strayed})\n" + libtest_pass(passed=4)),
                               (101, libtest_failure(NAME, binary=strayed))]:
            with self.subTest(status=status):
                shard = Shard({CONTRACT: ended(status, output), COUNT: ended(0, libtest_pass())}, prebuilt=True, unpacked=True)
                self.assertEqual(shard.calls, shard.expected[:CONTRACT + 1])
                self.assertEqual(shard.status, status or 1)
                self.assertEqual(len(shard.said(
                    f"stopped after {shlex.join(shard.expected[CONTRACT])}: cargo started {strayed} for this command,"
                    f" and the record names {CONTRACT_BINARY}: the shard is not running the binaries --build recorded;"
                    f" {COUNT - CONTRACT - 1} of {COUNT} commands were not run")), 1)
                self.assertEqual(shard.lines[-1].split(": ", 1)[1].split(":")[0], "the shard fails")
                self.assertFalse(shard.said("FLAKY "))
        # The recorded binary by another spelling is the recorded binary.
        shard = Shard({CONTRACT: ended(0, f"     Running tests/new_contract.rs (./target/debug/../debug/deps/"
                                          f"{CONTRACT_BINARY.rsplit('/', 1)[1]})\n" + libtest_pass(passed=4))},
                      prebuilt=True, unpacked=True)
        self.assertEqual((shard.status, shard.calls), (0, shard.expected))
        # A shard that builds for itself has no record to hold cargo to.
        shard = Shard({CONTRACT: ended(0, f"     Running tests/new_contract.rs ({strayed})\n" + libtest_pass(passed=4))})
        self.assertEqual((shard.status, shard.calls), (0, shard.expected))

    def test_a_target_directory_reached_through_a_link_is_this_checkouts_all_the_same(self):
        # target/ is a link to a larger disk, and cargo is told that disk's
        # name: the same place by either name. The build's record names its
        # binaries under target/, where the link leads to them.
        with shard_environment(fixture_metadata(), durations=durations_document()) as shard:
            big = shard.directory / "big" / "target"
            big.mkdir(parents=True)
            os.symlink(big, shard.root / "target")
            metadata = fixture_metadata() | {"target_directory": str(big)}
            shard.check_output.side_effect = lambda command, **options: (
                json.dumps(metadata) if command[:2] == ["cargo", "metadata"] else
                {"git": lambda: FIXTURE_TREE + "\n" if command[1] == "rev-parse" else "",
                 "rustc": lambda: FIXTURE_COMPILER + "\n"}[command[0]]())

            def as_cargo_spells_it(command, **options):
                messages = cargo_messages(metadata, shard.root, command).decode("utf-8")
                return mock.Mock(returncode=0, stdout=messages.replace(f"{shard.root}/target/", f"{big}/").encode("utf-8"))

            shard.tool.side_effect = as_cargo_spells_it
            self.assertEqual(main(["--build", "--shard-count", "2"]), 0)
            record = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))
            self.assertEqual(record["binaries"]["qbit-prism-server::test::new_contract ordinary"], CONTRACT_BINARY)
            self.assertTrue(all(name.startswith(("target/debug/", "target/scale-test/")) for name in record["files"]))
            self.assertTrue((big / "debug/deps/new_contract-test0123456789abcdef").is_file())
            # The shard runs on it, and takes cargo's spelling of the binary it started for the recorded one.
            shard.run.side_effect = lambda command, **options: ended(
                0, f"     Running tests/new_contract.rs ({big}/debug/deps/new_contract-test0123456789abcdef)\n"
                + libtest_pass(passed=4)) if "new_contract" in command else ended()
            self.assertEqual(main(["--shard-index", "0", "--shard-count", "1", "--prebuilt", "--unpacked"]), 0)
            self.assertEqual(shard.run.call_count, COUNT)

    def test_a_link_under_the_builds_directories_is_an_entry_like_a_file(self):
        with shard_environment(fixture_metadata(), durations=durations_document()) as shard:
            shard.tool.side_effect = lambda command, **options: mock.Mock(
                returncode=0, stdout=cargo_messages(fixture_metadata(), shard.root, command))
            self.assertEqual(main(["--build"]), 0)
            record = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))
            self.assertEqual(runner.changed_since_build(record), [])
            # Added since the build: a link to a file, and one to a directory.
            deps = shard.root / "target/debug/deps"
            os.symlink(deps / "absent", deps / "a-link")
            os.symlink(shard.root, shard.root / "target/debug/a-directory")
            self.assertEqual(runner.changed_since_build(record), [
                "target/debug/a-directory (not there when --build ended)",
                "target/debug/deps/a-link (not there when --build ended)"])
            with self.assertRaises(SystemExit) as stopped:
                main(["--shard-index", "0", "--shard-count", "1", "--prebuilt", "--unpacked"])
            self.assertEqual((stopped.exception.code, shard.run.call_count), (2, 0))

    def test_the_checkout_and_the_files_are_looked_at_again_right_before_they_get_their_time(self):
        metadata = fixture_metadata()
        arguments = ["--shard-index", "0", "--shard-count", "1", "--prebuilt", "--unpacked"]

        def edited(shard):
            shard.checkout.changes = " M crates/qbit-prism-server/src/lib.rs\n"

        def another_commit(shard):
            shard.checkout.tree = "5c9f3a1e" * 5

        def written_by_another_cargo(shard):
            (shard.root / "target/debug/deps/libanalysed-0123456789abcdef.rmeta").write_text("metadata", encoding="utf-8")

        def rebuilt_by_another_cargo(shard):
            os.utime(shard.root / "target/debug/deps/libqbit_prism_server-lib0123456789abcdef.rlib",
                     (1_700_000_000, 1_700_000_000))

        # While the dependencies' sources are fetched, which can take minutes.
        for name, meanwhile in [("a source edited", edited), ("another commit checked out", another_commit),
                                ("a file written under target/", written_by_another_cargo),
                                ("a file rebuilt under target/", rebuilt_by_another_cargo), ("nothing", None)]:
            with self.subTest(during_the_fetch=name), shard_environment(metadata, durations=durations_document()) as shard:
                def tool(command, **options):
                    if command[:2] == ["cargo", "fetch"] and meanwhile is not None:
                        meanwhile(shard)
                    return mock.Mock(returncode=0, stdout=cargo_messages(metadata, shard.root, command))

                shard.tool.side_effect = tool
                self.assertEqual(main(["--build"]), 0)
                # The files: a directory's own time moves when a file is written into it.
                before = {path: path.lstat().st_mtime_ns for path in (shard.root / "target").rglob("*") if path.is_file()}
                if meanwhile is None:
                    self.assertEqual(main(arguments), 0)
                    self.assertNotEqual({path: path.lstat().st_mtime_ns for path in before}, before)
                    continue
                with self.assertRaises(SystemExit) as stopped:
                    main(arguments)
                # The fetch ran; nothing after it did, and no file got a time.
                self.assertEqual((stopped.exception.code, shard.run.call_count), (2, 0))
                self.assertEqual(shard.tool.call_args_list[-1].args[0][:2], ["cargo", "fetch"])
                after = {path: path.lstat().st_mtime_ns for path in before
                         if meanwhile is not rebuilt_by_another_cargo or "libqbit_prism_server" not in path.name}
                self.assertEqual(after, {path: before[path] for path in after})

    def test_a_build_reads_the_checkout_again_when_its_builds_have_ended(self):
        metadata = fixture_metadata()
        last = build_commands(metadata)[-1]
        for name, change, exit_status in [
            ("another commit checked out", lambda shard: setattr(shard.checkout, "tree", "5c9f3a1e" * 5), 1),
            ("a source edited and left so", lambda shard: setattr(shard.checkout, "changes", " M crates/x/src/lib.rs\n"), 2),
        ]:
            # During the first build and during the last: any time before the record is written.
            for during in (build_commands(metadata)[0], last):
                with self.subTest(case=name, during=during[4]), \
                        shard_environment(metadata, durations=durations_document()) as shard:
                    def tool(command, **options):
                        if command == during:
                            change(shard)
                        return mock.Mock(returncode=0, stdout=cargo_messages(metadata, shard.root, command))

                    shard.tool.side_effect = tool
                    try:
                        status = main(["--build", "--shard-count", "2"])
                    except SystemExit as stopped:
                        status = stopped.code
                    # Every build ran; the binaries may hold what the tree read at the start does not: no record.
                    self.assertEqual(status, exit_status)
                    self.assertEqual([call.args[0] for call in shard.tool.call_args_list], build_commands(metadata))
                    self.assertEqual(list(runner.PREBUILT_PATH.parent.glob("prism-test-binaries*")), [])
                    if exit_status == 1:
                        self.assertEqual(shard.output.getvalue().splitlines()[-1],
                                         "rust-test-shard: the checkout is not the one this build started from (another"
                                         " commit, compiler or path); nothing was recorded")

    def test_a_missing_prebuilt_binary_fails_the_shard(self):
        scale = "target/scale-test/deps/compact_runtime_scale-test0123456789abcdef"

        def without(binary: str):
            return lambda shard: (shard.root / binary).unlink()

        def unrecorded(shard):
            record = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))
            del record["binaries"]["core::lib::lib ordinary"]
            runner.PREBUILT_PATH.write_text(json.dumps(record), encoding="utf-8")

        cases = {
            "a binary is gone": (without("target/debug/deps/lib-lib0123456789abcdef"), "core::lib::lib ordinary"),
            "the scale profile's binary is gone": (without(scale), f"{key(COMPACT_SCALE)} ignored ({scale})"),
            "a command is not in the record": (unrecorded, "core::lib::lib ordinary (not in the record)"),
            "there is no record": (lambda shard: runner.PREBUILT_PATH.unlink(), "cannot read the record"),
            "the record is not JSON": (lambda shard: runner.PREBUILT_PATH.write_text("{", encoding="utf-8"), "is not JSON"),
            "the record names no binaries": (lambda shard: runner.PREBUILT_PATH.write_text("[]", encoding="utf-8"),
                                             "names no binaries"),
        }
        for name, (prepare, message) in cases.items():
            for arguments in ([], ["--dry-run"]):
                with self.subTest(case=name, arguments=arguments):
                    shard = Shard({}, arguments=arguments, prebuilt=True, prepare=prepare)
                    # Not built, not left out: nothing runs, and nothing is fetched to build with.
                    self.assertEqual((shard.status, shard.calls, shard.tools), ("stopped with 2", [], []))
        # A binary cargo finds not fresh: it asks its compiler wrapper, which
        # is run here as cargo runs it. The shard stops at that command.
        refusals = {}

        def wrapped(environment, *arguments):
            # As cargo runs its compiler wrapper: the compiler, then the compiler's
            # arguments. The compiler here prints its arguments and compiles nothing.
            compiler = [sys.executable, "-c", "import sys; print(' '.join(sys.argv[1:]))"]
            process = REAL_POPEN([environment["RUSTC_WRAPPER"], *compiler, *arguments], env=environment,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            printed, errors = process.communicate()
            return process.returncode, printed, errors

        def compile_asked(command, environment):
            refusals["question"] = wrapped(environment, "-vV")
            refusals["probe"] = wrapped(environment, "-", "--crate-name", "___", "--print=file-names")
            for crate in ("qbit_prism_server", "new_contract", "qbit_prism_server"):
                refusals[crate] = wrapped(environment, "--crate-name", crate, "--edition=2021", "src/lib.rs",
                                          "--crate-type", "lib")

        shard = Shard({CONTRACT: ended(101, libtest_failure(NAME), compile_asked), COUNT: ended(0, libtest_pass())},
                      prebuilt=True)
        # Cargo's questions about the compiler are answered; a compile is refused and nothing is run for it.
        self.assertEqual(refusals["question"], (0, "-vV\n", ""))
        self.assertEqual(refusals["probe"], (0, "- --crate-name ___ --print=file-names\n", ""))
        self.assertEqual(refusals["new_contract"], (1, "", "rust-test-shard: refused to compile new_contract: this shard"
                                                    " runs test binaries built once and compiles nothing\n"))
        self.assertEqual(shard.calls, shard.expected[:CONTRACT + 1])
        self.assertEqual(shard.status, 101)
        self.assertEqual(len(shard.said(
            f"stopped after {shlex.join(shard.expected[CONTRACT])}: cargo asked to compile qbit_prism_server, new_contract,"
            f" and a shard that runs prebuilt test binaries compiles nothing; {COUNT - CONTRACT - 1} of {COUNT}"
            " commands were not run.")), 1)
        # Not run is not passed and not failed, and a test of the stopped shard is not run again.
        # The summary's rows after the build's: the shard's own table.
        table = shard.summary[shard.summary.index("| Command | Seconds | Result |"):]
        rows = [line for line in table if line.startswith("| `cargo ")]
        self.assertEqual([re.search(r"\| ([a-z ]+) \|$", row)[1] for row in rows],
                         ["passed"] * CONTRACT + ["failed"] + ["not run"] * (COUNT - CONTRACT - 1))
        self.assertEqual(len(shard.said(f"NOT RETRIED {NAME} of {CONTRACT_KEY} (ordinary run): failed in the shard's run,"
                                        " and the shard stopped before its end")), 1)
        self.assertEqual(shard.lines[-1], "rust-test-shard: the shard fails: 2 failures stand")
        # A command that passed although a build inside it was refused still stops the shard.
        shard = Shard({2: ended(0, "", lambda command, environment: Path(environment[runner.REFUSED_VARIABLE]).write_text("ring\n"))},
                      prebuilt=True)
        self.assertEqual((shard.calls, shard.status), (shard.expected[:3], 1))
        # The fetch failing is a failure too, before anything runs.
        with shard_environment(fixture_metadata(), durations=durations_document()) as environment:
            environment.tool.side_effect = lambda command, **options: mock.Mock(
                returncode=0 if command[1] != "fetch" else 101, stdout=cargo_messages(fixture_metadata(), environment.root, command))
            self.assertEqual(main(["--build"]), 0)
            self.assertEqual(main(["--shard-index", "0", "--shard-count", "1", "--prebuilt", "--unpacked"]), 101)
            self.assertEqual(environment.run.call_count, 0)

    def test_prebuilt_binaries_of_another_tree_path_compiler_or_host_are_refused(self):
        def changed(name: str):
            def prepare(shard):
                record = json.loads(runner.PREBUILT_PATH.read_text(encoding="utf-8"))
                record[name] = record[name] + " "
                runner.PREBUILT_PATH.write_text(json.dumps(record), encoding="utf-8")
            return prepare

        self.assertEqual(sorted(runner.PREBUILT_IDENTITY), ["compiler", "host", "tree", "workspace"])
        for name in runner.PREBUILT_IDENTITY:
            with self.subTest(differs=name):
                shard = Shard({}, prebuilt=True, prepare=changed(name))
                self.assertEqual((shard.status, shard.calls, shard.tools), ("stopped with 2", [], []))
        # Its own record is accepted, and the modes do not mix.
        self.assertEqual(Shard({}, prebuilt=True).status, 0)
        for arguments in (["--build", "--prebuilt"], ["--build", "--shard-index", "0"], ["--build", "--time-limit-minutes", "5"],
                          ["--refresh-durations", "log", "--build"], ["--prebuilt"],
                          ["--refresh-durations", "log", "--prebuilt"]):
            with self.subTest(arguments=arguments), shard_environment(fixture_metadata()) as shard:
                with self.assertRaises(SystemExit) as stopped:
                    main(arguments)
                self.assertEqual(stopped.exception.code, 2)
                self.assertEqual((shard.run.call_count, shard.tool.call_count), (0, 0))

    def test_a_checkout_with_uncommitted_changes_is_refused_by_the_build_and_by_a_prebuilt_shard(self):
        metadata = fixture_metadata()
        changes = " M crates/qbit-prism-server/src/lib.rs\nM  scripts/run_rust_test_shard.py\n"
        status = ["git", "status", "--porcelain", "--untracked-files=no"]
        shard_arguments = ["--shard-index", "0", "--shard-count", "1", "--prebuilt", "--unpacked"]
        with shard_environment(metadata, durations=durations_document()) as shard:
            shard.tool.side_effect = lambda command, **options: mock.Mock(
                returncode=0, stdout=cargo_messages(metadata, shard.root, command))

            def stopped(arguments) -> int:
                with self.assertRaises(SystemExit) as stop:
                    main(arguments)
                return stop.exception.code

            # A build of a checkout that is not its commit's tree would record
            # binaries under a tree they were not built from: nothing is built.
            shard.checkout.changes = changes
            self.assertEqual(stopped(["--build", "--shard-count", "2"]), 2)
            self.assertEqual((shard.tool.call_count, runner.PREBUILT_PATH.exists()), (0, False))
            with self.assertRaisesRegex(ValueError, r"uncommitted changes to tracked files \(M crates/qbit-prism-server"
                                                    r"/src/lib\.rs, M scripts/run_rust_test_shard\.py\): --build and"
                                                    r" --prebuilt"):
                runner.checkout_identity()
            # What is asked of git is the state of the tracked files, the staged ones among them.
            self.assertIn(mock.call(status, cwd=shard.root, text=True), shard.check_output.call_args_list)
            # Clean, it builds; the shard runs on that build.
            shard.checkout.changes = ""
            self.assertEqual(main(["--build"]), 0)
            self.assertEqual(main(shard_arguments), 0)
            ran, asked = shard.run.call_count, shard.tool.call_count
            # Edited, with nothing else to refuse the shard for: the files
            # under target/ are as built. The edit is reason enough, with
            # --unpacked and without it.
            shard.checkout.changes = changes
            self.assertEqual((stopped(shard_arguments), stopped(shard_arguments[:-1])), (2, 2))
            self.assertEqual((shard.run.call_count, shard.tool.call_count), (ran, asked))
            # Edited after the build: the shard does not run the old binaries
            # for the new files, and does not give target/ a time later than
            # the edit, after which cargo would take the edit as built.
            target = shard.root / "target"
            for number, path in enumerate(sorted(target.rglob("*"))):
                os.utime(path, (1_600_000_000 + number, 1_600_000_000 + number))
            times = {path: path.lstat().st_mtime_ns for path in target.rglob("*")}
            shard.checkout.changes = changes
            for arguments in (shard_arguments, shard_arguments + ["--dry-run"]):
                with self.subTest(arguments=arguments):
                    self.assertEqual(stopped(arguments), 2)
                    self.assertEqual((shard.run.call_count, shard.tool.call_count), (ran, asked))
                    self.assertEqual({path: path.lstat().st_mtime_ns for path in target.rglob("*")}, times)
            # Many changes are counted, not all listed.
            shard.checkout.changes = "".join(f" M file_{number}\n" for number in range(8))
            with self.assertRaisesRegex(ValueError, r"\(M file_0, M file_1, M file_2, M file_3, M file_4 and 3 more\)"):
                runner.checkout_identity()
            # A shard that builds for itself is not asked: cargo sees its changes.
            self.assertEqual(main(["--shard-index", "0", "--shard-count", "1"]), 0)
        # Both say so where they are described.
        self.assertIn("Both refuse a checkout with uncommitted changes to tracked files", " ".join(runner.__doc__.split()))
        document = " ".join(GATE_DOCUMENT.read_text(encoding="utf-8").split())
        self.assertIn("refuse a checkout with uncommitted changes to tracked files", document)

    def test_every_build_a_test_starts_is_built_before_the_shards_run(self):
        # A test that starts cargo itself finds its build done in a shard only
        # if --build ran the same command. Read them out of the test sources.
        started = re.compile(r'Command::new\(env!\("CARGO"\)\).*?\.args\(\[(.*?)\]\)', flags=re.DOTALL)
        found: dict[tuple[str, ...], list[str]] = {}
        for path in sorted((ROOT / "crates").glob("*/tests/**/*.rs")):
            for arguments in started.findall(path.read_text(encoding="utf-8")):
                found.setdefault(("cargo", *re.findall(r'"([^"]*)"', arguments)), []).append(path.name)
        self.assertEqual(set(found), {tuple(command) for command in TEST_TIME_BUILDS}, found)
        self.assertGreaterEqual(sum(map(len, found.values())), 7)
        for command in TEST_TIME_BUILDS:
            self.assertIn(command, build_commands(fixture_metadata()))
            self.assertEqual(command[:3], ["cargo", "build", "--locked"])

    def test_freshen_gives_everything_one_time_not_before_now(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "target"
            (root / "debug" / "deps").mkdir(parents=True)
            for number, name in enumerate(["debug/deps/old", "debug/deps/new", "debug/future", "record.json"]):
                (root / name).write_text("x", encoding="utf-8")
                os.utime(root / name, (1_000_000_000 + number * 10**9, 1_000_000_000 + number * 10**9))
            os.symlink(root / "absent", root / "debug" / "dangling")
            before = time.time()
            other = Path(directory) / "release"
            other.mkdir()
            os.utime(other, (1_000_000_000, 1_000_000_000))
            self.assertEqual(freshen([root / "debug", root / "record.json"]), 6)
            self.assertEqual(other.lstat().st_mtime, 1_000_000_000)
            self.assertEqual(freshen([root]), 8)
            times = {path.lstat().st_mtime for path in [root, *root.rglob("*")]}
            self.assertEqual(len(times), 1)
            self.assertGreaterEqual(times.pop(), before - 1)

    def test_this_module_has_no_test_class_but_this_one(self):
        # A test class imported from the module of the helpers would be found
        # here too, and its tests run a second time.
        self.assertEqual(sorted(name for name, value in globals().items()
                                if isinstance(value, type) and issubclass(value, unittest.TestCase)), ["PrebuiltTests"])


if __name__ == "__main__":
    unittest.main()
