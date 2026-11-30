import copy
import importlib.util
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


spec = importlib.util.spec_from_file_location(
    "ha_qualification", Path(__file__).resolve().parents[1] / "scripts/prism_ha_qualification.py")
qualification = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qualification)


# Runs the wrapper's real entry point with one hook that sends the wrapper a real
# signal at a chosen step, so each interleaving with start-up happens every time
# instead of when a slow machine lines it up. It also records the started child.
HOOKED_ENTRY_POINT = r'''
import json, os, pathlib, runpy, signal, subprocess, sys

script, step, signum, started, sigint = sys.argv[1:6]
signum, started = int(signum), pathlib.Path(started)
sys.argv = [script] + sys.argv[6:]
# Ctrl-C as from an interactive shell, or ignored as by a caller that ignores it,
# whatever disposition the test process inherited.
signal.signal(signal.SIGINT, signal.SIG_IGN if sigint == "ignored" else signal.default_int_handler)
real_popen, real_dumps = subprocess.Popen, json.dumps
fired = []


def interrupt(at):
    if at == step and not fired:
        fired.append(at)
        os.kill(os.getpid(), signum)  # delivered to this process before kill() returns


def popen(command, *args, **kwargs):
    functional = "--out" in command  # the functional child, not git or pg_ctl
    if command[:2] == ["git", "rev-parse"]:
        interrupt("before-ownership")
    if functional:
        interrupt("before-fork")
    process = real_popen(command, *args, **kwargs)
    if functional:
        started.write_text(str(process.pid))
        interrupt("after-fork")
    return process


def dumps(value, *args, **kwargs):
    text = real_dumps(value, *args, **kwargs)
    if isinstance(value, dict) and "owned_parent" in value:
        if value["cleanup"].get("state") != "not yet verified":
            interrupt("census-final")
        else:
            interrupt("census-before-start" if value["process_pid"] is None else "census-before-wait")
    return text


subprocess.Popen, json.dumps = popen, dumps
runpy.run_path(script, run_name="__main__")
'''


def write_fixture_binary(path, finish=False, on_stop=0, on_status=0, status_to_group=False):
    """One executable that serves as the functional example and as pg_ctl.

    finish: the example passes at once instead of waiting to be stopped.
    on_stop: signal the example sends the wrapper when the wrapper stops it.
    on_status: signal `pg_ctl status` sends the wrapper during clean-up.
    status_to_group: send it to the wrapper's whole process group, as a
    terminal's Ctrl-C does; the wrapper must lead its own group.
    """
    path.write_text(
        f"#!{sys.executable}\n"
        "import json, os, pathlib, signal, sys, time\n"
        f"FINISH, ON_STOP, ON_STATUS = {finish!r}, {int(on_stop)}, {int(on_status)}\n"
        f"STATUS_TO_GROUP = {status_to_group!r}\n"
        "if '--out' not in sys.argv:\n"
        "    # pg_ctl -D <data> status: the fixture cluster has no server running.\n"
        "    wrapper = os.getppid()\n"
        "    if ON_STATUS and STATUS_TO_GROUP:\n"
        "        if os.getpgid(wrapper) != wrapper:\n"
        "            sys.exit(97)  # never signal a group the wrapper does not lead\n"
        "        os.killpg(wrapper, ON_STATUS)\n"
        "    elif ON_STATUS:\n"
        "        os.kill(wrapper, ON_STATUS)\n"
        "    sys.exit(3)\n"
        "data = pathlib.Path(os.environ['TMPDIR']) / 'prism-load-fixture' / 'primary'\n"
        "data.mkdir(parents=True)\n"
        "(data / 'PG_VERSION').write_text('16')\n"
        "out = pathlib.Path(sys.argv[sys.argv.index('--out') + 1])\n"
        "out.mkdir()\n"
        "if FINISH:\n"
        "    (out / 'ha-functional.json').write_text(json.dumps(\n"
        "        {'result': 'passed', 'cleanup': {'complete': True}}))\n"
        "    sys.exit(0)\n"
        "def stop(signum, _frame):\n"
        "    os.kill(os.getppid(), ON_STOP)\n"
        "    signal.signal(signum, signal.SIG_DFL)\n"
        "    os.kill(os.getpid(), signum)\n"
        "if ON_STOP:\n"
        "    signal.signal(signal.SIGTERM, stop)\n"
        "(out / 'ready').touch()\n"
        "time.sleep(60)\n")
    path.chmod(0o700)


def process_exists(pid):
    try:
        os.kill(pid, 0)
    except (ProcessLookupError, PermissionError):  # gone, or the PID is now another user's
        return False
    return True


def retained_owned_parent(out):
    """The /tmp/b281-* parent a failed run left behind, if its census names one."""
    try:
        owned = Path(json.loads((out / "resource-census.json").read_text())["owned_parent"])
    except (OSError, ValueError, KeyError):
        return None
    if owned.parent == Path("/tmp") and owned.name.startswith("b281-") and owned.is_dir() \
            and not owned.is_symlink():
        return owned
    return None


def rendered_fixture():
    env = qualification.fixture_environment()
    services = {}
    for index, name in enumerate(qualification.FRONTENDS, 1):
        services[name] = {
            "environment": {
                "PRISM_INSTANCE_ID": env[f"PRISM_HA_INSTANCE_ID_{index}"],
                "QBIT_RPC_URL": env[f"PRISM_HA_RPC_URL_{index}"],
                "PRISM_AUDIT_PORT": env["PRISM_HA_AUDIT_PORT"],
                "PRISM_AUDIT_BIND": env["PRISM_HA_AUDIT_BIND"],
                "PRISM_DATABASE_URL": env["PRISM_DATABASE_URL"],
                "PRISM_STRATUM_PORT": "3340",
                "PRISM_STRATUM_HIGHDIFF_PORT": env["PRISM_STRATUM_HIGHDIFF_PORT"],
            },
            "ports": [
                {"host_ip": "127.0.0.1", "target": 3340, "published": str(18440 if index == 1 else 18443)},
                {"host_ip": "127.0.0.1", "target": 18441, "published": str(18441 if index == 1 else 18444)},
                {"host_ip": "127.0.0.1", "target": 18446, "published": str(18442 if index == 1 else 18445)},
            ],
        }
    return {"services": services}


class QualificationTests(unittest.TestCase):
    def test_inherited_secrets_and_external_docker_target_are_not_interpolated(self):
        with patch.dict(os.environ, {"PRISM_DATABASE_URL": "secret", "QBIT_RPC_URL": "secret",
                                     "DOCKER_HOST": "tcp://external.invalid:2375"}):
            env = qualification.fixture_environment()
        self.assertNotIn("secret", json.dumps(env))
        self.assertNotIn("DOCKER_HOST", env)
        self.assertNotIn("QBIT_RPC_URL", env)

    def test_projection_omits_all_non_allowlisted_environment(self):
        document = rendered_fixture()
        document["services"][qualification.FRONTENDS[0]]["environment"]["SIGNING_SECRET"] = "secret"
        result = qualification.check_render(document, qualification.fixture_environment())
        self.assertNotIn("secret", json.dumps(result))
        self.assertNotIn("postgresql", json.dumps(result))
        self.assertEqual(len(result), 2)

    def test_wrong_writer_instance_rpc_health_and_port_fail(self):
        document = rendered_fixture()
        for key in ("PRISM_INSTANCE_ID", "QBIT_RPC_URL", "PRISM_DATABASE_URL", "PRISM_AUDIT_PORT", "PRISM_AUDIT_BIND", "PRISM_STRATUM_HIGHDIFF_PORT"):
            with self.subTest(key=key):
                bad = copy.deepcopy(document)
                bad["services"][qualification.FRONTENDS[1]]["environment"][key] = "secret"
                with self.assertRaisesRegex(ValueError, "differs from fixture") as raised:
                    qualification.check_render(bad, qualification.fixture_environment())
                self.assertNotIn("secret", str(raised.exception))
        document["services"][qualification.FRONTENDS[1]]["ports"][0]["host_ip"] = "0.0.0.0"
        with self.assertRaisesRegex(ValueError, "loopback ports"):
            qualification.check_render(document, qualification.fixture_environment())

    def test_high_difficulty_and_unexpected_exposed_ports_fail(self):
        document = rendered_fixture()
        document["services"][qualification.FRONTENDS[1]]["ports"][2]["host_ip"] = "0.0.0.0"
        with self.assertRaisesRegex(ValueError, "loopback ports"):
            qualification.check_render(document, qualification.fixture_environment())
        document = rendered_fixture()
        document["services"][qualification.FRONTENDS[0]]["ports"].append(
            {"host_ip": "0.0.0.0", "target": 5432, "published": "5432"})
        with self.assertRaisesRegex(ValueError, "loopback ports"):
            qualification.check_render(document, qualification.fixture_environment())

    def test_render_never_prints_failure_stdout_or_stderr(self):
        failure = subprocess.CompletedProcess([], 1, "secret config", "secret diagnostics")
        with patch.object(qualification.subprocess, "run", return_value=failure) as call:
            with self.assertRaisesRegex(RuntimeError, "withheld") as raised:
                qualification.render()
        self.assertNotIn("secret", str(raised.exception))
        self.assertIn(os.devnull, call.call_args.args[0])

    def test_cleanup_only_stops_the_exact_owned_data_directory(self):
        with tempfile.TemporaryDirectory() as parent:
            root = Path(parent) / "owned"
            data = root / "prism-load-unique" / "primary"
            data.mkdir(parents=True)
            (data / "PG_VERSION").write_text("16")
            with patch.object(qualification.subprocess, "run", side_effect=[
                subprocess.CompletedProcess([], 0), subprocess.CompletedProcess([], 0),
                subprocess.CompletedProcess([], 3),
            ]) as call:
                result = qualification.cleanup_owned(root, Path("/fixture/bin"))
            self.assertTrue(result["owned_parent_removed"])
            self.assertEqual(len(call.call_args_list), 3)
            for args in call.call_args_list:
                self.assertEqual(args.args[0][:3], ["/fixture/bin/pg_ctl", "-D", str(data)])

    def test_unknown_exit_keeps_owned_directory(self):
        with tempfile.TemporaryDirectory() as parent:
            root = Path(parent) / "owned"
            data = root / "prism-load-unique" / "primary"
            data.mkdir(parents=True)
            (data / "PG_VERSION").write_text("16")
            with patch.object(qualification.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)):
                with self.assertRaisesRegex(RuntimeError, "unverified"):
                    qualification.cleanup_owned(root, Path("/fixture/bin"))
            self.assertTrue(data.exists())

    def test_symlink_and_unknown_entries_are_never_cleaned(self):
        with tempfile.TemporaryDirectory() as parent:
            root = Path(parent) / "owned"
            root.mkdir()
            outside = Path(parent) / "outside"
            outside.mkdir()
            (root / "prism-load-other").symlink_to(outside)
            with patch.object(qualification.subprocess, "run") as call:
                with self.assertRaisesRegex(RuntimeError, "unexpected entry"):
                    qualification.cleanup_owned(root, Path("/fixture/bin"))
            call.assert_not_called()
            self.assertTrue(outside.exists())

    def test_partial_initialization_has_no_running_postmaster(self):
        with tempfile.TemporaryDirectory() as parent:
            root = Path(parent) / "owned"
            data = root / "prism-load-unique" / "primary"
            data.mkdir(parents=True)
            with patch.object(qualification.subprocess, "run") as call:
                qualification.cleanup_owned(root, Path("/fixture/bin"))
            call.assert_not_called()
            self.assertFalse(root.exists())

    def test_wrapper_records_ownership_before_start_and_sets_explicit_locale(self):
        with tempfile.TemporaryDirectory() as parent:
            base = Path(parent)
            binary = base / "pg_ctl"
            binary.write_text("fixture")
            binary.chmod(0o700)
            owned = base / "owned"
            owned.mkdir()
            args = SimpleNamespace(example_bin=binary, runtime_tests=binary, ack_tests=binary,
                                   pg_bin_dir=base, out=base / "evidence")

            def launch(command, **kwargs):
                self.assertTrue((args.out / "resource-census.json").is_file())
                self.assertEqual(kwargs["env"]["LC_ALL"], "C")
                self.assertEqual(kwargs["env"]["TMPDIR"], str(owned))
                self.assertNotIn("PRISM_DATABASE_URL", kwargs["env"])
                self.assertTrue(kwargs["start_new_session"])
                functional = args.out / "functional"
                functional.mkdir()
                (functional / "ha-functional.json").write_text(json.dumps({
                    "result": "passed", "cleanup": {"complete": True},
                }))
                return SimpleNamespace(pid=42, returncode=0, communicate=lambda **kw: ("", ""), poll=lambda: 0)

            with patch.object(qualification.tempfile, "mkdtemp", return_value=str(owned)), \
                    patch.object(qualification.subprocess, "Popen", side_effect=launch), \
                    patch.object(qualification.subprocess, "run", side_effect=[
                        subprocess.CompletedProcess([], 0, "a" * 40), subprocess.CompletedProcess([], 0, ""),
                    ]):
                result = qualification.run(args)
            self.assertEqual(result["functional"], "passed")
            census = json.loads((args.out / "resource-census.json").read_text())
            self.assertEqual(census["process_exit"], 0)
            self.assertTrue(census["cleanup"]["owned_parent_removed"])
            self.assertFalse(owned.exists())

    def test_failed_process_start_still_cleans_and_records_unknown_exit(self):
        with tempfile.TemporaryDirectory() as parent:
            base = Path(parent)
            binary = base / "pg_ctl"
            binary.write_text("fixture")
            binary.chmod(0o700)
            owned = base / "owned"
            owned.mkdir()
            args = SimpleNamespace(example_bin=binary, runtime_tests=binary, ack_tests=binary,
                                   pg_bin_dir=base, out=base / "evidence")
            with patch.object(qualification.tempfile, "mkdtemp", return_value=str(owned)), \
                    patch.object(qualification.subprocess, "Popen", side_effect=OSError("start failed")), \
                    patch.object(qualification.subprocess, "run", side_effect=[
                        subprocess.CompletedProcess([], 0, "a" * 40), subprocess.CompletedProcess([], 0, ""),
                    ]):
                with self.assertRaisesRegex(OSError, "start failed"):
                    qualification.run(args)
            census = json.loads((args.out / "resource-census.json").read_text())
            self.assertIsNone(census["process_exit"])
            self.assertTrue(census["cleanup"]["owned_parent_removed"])
            self.assertFalse(owned.exists())

    def test_wrapper_sigterm_stops_owned_child_and_records_cleanup(self):
        with tempfile.TemporaryDirectory() as parent:
            base = Path(parent)
            binary = base / "pg_ctl"
            binary.write_text(
                f"#!{sys.executable}\n"
                "import pathlib, sys, time\n"
                "out = pathlib.Path(sys.argv[sys.argv.index('--out') + 1])\n"
                "out.mkdir()\n"
                "(out / 'ready').touch()\n"
                "time.sleep(60)\n")
            binary.chmod(0o700)
            out = base / "evidence"
            process = subprocess.Popen([
                sys.executable, str(qualification.ROOT / "scripts/prism_ha_qualification.py"),
                "run", "--example-bin", str(binary), "--runtime-tests", str(binary),
                "--ack-tests", str(binary), "--pg-bin-dir", str(base), "--out", str(out),
            ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                deadline = time.monotonic() + 10
                while not (out / "functional" / "ready").exists():
                    self.assertIsNone(process.poll(), "fixture wrapper exited before readiness")
                    self.assertLess(time.monotonic(), deadline, "fixture readiness timed out")
                    time.sleep(0.01)
                process.send_signal(signal.SIGTERM)
                process.communicate(timeout=10)
                self.assertNotEqual(process.returncode, 0)
                census = json.loads((out / "resource-census.json").read_text())
                self.assertEqual(census["process_exit"], -signal.SIGTERM)
                self.assertIn("interrupted", census["failure"])
                self.assertTrue(census["cleanup"]["owned_parent_removed"])
                self.assertFalse(Path(census["owned_parent"]).exists())
                with self.assertRaises(ProcessLookupError):
                    os.kill(census["process_pid"], 0)
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.communicate(timeout=10)

    def run_hooked_wrapper(self, base, step="none", signum=signal.SIGTERM, after_start=None,
                           sigint="default"):
        """Run the real entry point to completion; fail if its functional child survives it.

        Returns the exit status, stderr, the evidence directory and the started child PID.
        """
        binary = base / "pg_ctl"
        out = base / "evidence"
        started = base / "started-pid"
        entry = base / "entry.py"
        entry.write_text(HOOKED_ENTRY_POINT)
        # Its own process group, so a group-wide signal can never reach this test.
        process = subprocess.Popen([
            sys.executable, str(entry), str(qualification.ROOT / "scripts/prism_ha_qualification.py"),
            step, str(int(signum)), str(started), sigint,
            "run", "--example-bin", str(binary), "--runtime-tests", str(binary),
            "--ack-tests", str(binary), "--pg-bin-dir", str(base), "--out", str(out),
        ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True)
        leaked = False
        try:
            if after_start:
                after_start(process, out)
            _, stderr = process.communicate(timeout=60)
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=10)
            child = int(started.read_text()) if started.exists() else None
            if child is not None and process_exists(child):
                leaked = True
                os.killpg(child, signal.SIGKILL)  # the fixture's own session; leave nothing behind
            retained = retained_owned_parent(out)
            if retained is not None:
                # After this test's assertions, never instead of them.
                self.addCleanup(shutil.rmtree, retained, True)
        self.assertFalse(leaked, "the wrapper left its functional child running")
        return process.returncode, stderr, out, child

    def assert_interruption_recorded(self, returncode, stderr, out):
        census = json.loads((out / "resource-census.json").read_text())
        self.assertIsNotNone(census["failure"], "the census does not record the interruption")
        self.assertIn("interrupted", census["failure"])
        self.assertTrue(census["cleanup"]["owned_parent_removed"])
        self.assertFalse(Path(census["owned_parent"]).exists())
        # The run ends through the wrapper's own failure check, after the final census.
        self.assertEqual(returncode, 1, stderr)
        self.assertIn("functional run failed or cleanup is unverified", stderr)
        return census

    def test_signal_at_each_start_up_step_stops_the_owned_child_and_records_it(self):
        # Each step was a window where the signal unwound the wrapper outside its
        # guarded wait: the census kept failure unset, and from inside Popen the
        # child was never stopped. "census-before-wait" is the CI failure in
        # https://github.com/Qbit-Org/qbit-mining-bootstrap/actions/runs/46480626047.
        for signum in (signal.SIGTERM, signal.SIGINT):
            for step in ("census-before-start", "before-fork", "after-fork", "census-before-wait"):
                with self.subTest(signal=signum.name, step=step), tempfile.TemporaryDirectory() as parent:
                    base = Path(parent)
                    write_fixture_binary(base / "pg_ctl")
                    returncode, stderr, out, child = self.run_hooked_wrapper(base, step, signum)
                    census = self.assert_interruption_recorded(returncode, stderr, out)
                    if step == "census-before-start":
                        # Interrupted before the start: nothing was started.
                        self.assertIsNone(child)
                        self.assertIsNone(census["process_pid"])
                        self.assertIsNone(census["process_exit"])
                        self.assertFalse((base / "evidence" / "functional").exists())
                    else:
                        self.assertEqual(census["process_pid"], child)
                        self.assertEqual(census["process_exit"], -signal.SIGTERM)

    def test_signal_before_anything_is_owned_stops_the_wrapper_at_once(self):
        for signum in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(signal=signum.name), tempfile.TemporaryDirectory() as parent:
                base = Path(parent)
                write_fixture_binary(base / "pg_ctl")
                returncode, stderr, out, child = self.run_hooked_wrapper(base, "before-ownership", signum)
                # Unwound at the signal, as before: no evidence, owned parent or child exists.
                self.assertNotEqual(returncode, 0)
                self.assertIn("KeyboardInterrupt", stderr)
                self.assertFalse(out.exists())
                self.assertIsNone(child)

    def test_signal_during_the_final_census_write_does_not_report_success(self):
        for signum in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(signal=signum.name), tempfile.TemporaryDirectory() as parent:
                base = Path(parent)
                write_fixture_binary(base / "pg_ctl", finish=True)
                returncode, stderr, out, child = self.run_hooked_wrapper(base, "census-final", signum)
                # After the last read of the flag: the wrapper unwinds instead of
                # exiting 0, and the census it finished still says what happened.
                self.assertNotEqual(returncode, 0)
                self.assertIn("KeyboardInterrupt", stderr)
                census = json.loads((out / "resource-census.json").read_text())
                self.assertEqual(census["process_pid"], child)
                self.assertEqual(census["process_exit"], 0)
                self.assertTrue(census["cleanup"]["owned_parent_removed"])

    def test_ctrl_c_ignored_by_the_caller_stays_ignored(self):
        with tempfile.TemporaryDirectory() as parent:
            base = Path(parent)
            write_fixture_binary(base / "pg_ctl", finish=True)
            returncode, stderr, out, child = self.run_hooked_wrapper(
                base, "census-before-wait", signal.SIGINT, sigint="ignored")
            self.assertEqual(returncode, 0, stderr)
            census = json.loads((out / "resource-census.json").read_text())
            self.assertEqual(census["process_pid"], child)
            self.assertEqual(census["process_exit"], 0)
            self.assertIsNone(census["failure"])
            self.assertTrue(census["cleanup"]["owned_parent_removed"])

    def test_signal_during_cleanup_is_recorded_without_interrupting_cleanup(self):
        # "group" is a terminal's Ctrl-C, or a TERM sent to the whole process group:
        # it also reaches every child in the wrapper's group, so clean-up's pg_ctl
        # must not be one of them.
        for signum in (signal.SIGTERM, signal.SIGINT):
            for to_group in (False, True):
                with self.subTest(signal=signum.name, group=to_group), \
                        tempfile.TemporaryDirectory() as parent:
                    base = Path(parent)
                    # The child passes; pg_ctl status, run by clean-up, signals the wrapper.
                    write_fixture_binary(base / "pg_ctl", finish=True, on_status=signum,
                                         status_to_group=to_group)
                    returncode, stderr, out, child = self.run_hooked_wrapper(base)
                    census = self.assert_interruption_recorded(returncode, stderr, out)
                    self.assertEqual(census["process_pid"], child)
                    self.assertEqual(census["process_exit"], 0)
                    self.assertEqual(census["failure"], "wrapper was interrupted")
                    self.assertEqual([entry["state"] for entry in census["cleanup"]["remaining_clusters"]],
                                     ["stopped"])

    def test_second_signal_does_not_interrupt_the_stop_or_cleanup(self):
        def interrupt_when_ready(process, out):
            deadline = time.monotonic() + 10
            while not (out / "functional" / "ready").exists():
                self.assertIsNone(process.poll(), "fixture wrapper exited before readiness")
                self.assertLess(time.monotonic(), deadline, "fixture readiness timed out")
                time.sleep(0.01)
            process.send_signal(signal.SIGTERM)

        for signum in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(signal=signum.name), tempfile.TemporaryDirectory() as parent:
                base = Path(parent)
                # After the first TERM, the stopped child and then pg_ctl status signal again.
                write_fixture_binary(base / "pg_ctl", on_stop=signum, on_status=signum)
                returncode, stderr, out, child = self.run_hooked_wrapper(base, after_start=interrupt_when_ready)
                census = self.assert_interruption_recorded(returncode, stderr, out)
                self.assertEqual(census["process_pid"], child)
                self.assertEqual(census["process_exit"], -signal.SIGTERM)
                self.assertEqual(census["failure"], "functional process exceeded deadline or was interrupted")
                self.assertEqual([entry["state"] for entry in census["cleanup"]["remaining_clusters"]],
                                 ["stopped"])

    def test_diagnostic_copy_failure_preserves_original_interruption(self):
        with tempfile.TemporaryDirectory() as parent:
            base = Path(parent)
            binary = base / "pg_ctl"
            binary.write_text("fixture")
            binary.chmod(0o700)
            owned = base / "owned"
            cluster = owned / "prism-load-fixture"
            cluster.mkdir(parents=True)
            (cluster / "primary.log").write_text("fixture diagnostics")
            args = SimpleNamespace(example_bin=binary, runtime_tests=binary, ack_tests=binary,
                                   pg_bin_dir=base, out=base / "evidence")
            process = SimpleNamespace(pid=42, returncode=-signal.SIGTERM, poll=lambda: -signal.SIGTERM,
                                      communicate=Mock(side_effect=[KeyboardInterrupt(), ("", "")]))
            with patch.object(qualification.tempfile, "mkdtemp", return_value=str(owned)), \
                    patch.object(qualification.subprocess, "Popen", return_value=process), \
                    patch.object(qualification.os, "killpg") as kill, \
                    patch.object(qualification.shutil, "copyfile", side_effect=OSError("copy failed")), \
                    patch.object(qualification.subprocess, "run", side_effect=[
                        subprocess.CompletedProcess([], 0, "a" * 40), subprocess.CompletedProcess([], 0, ""),
                    ]):
                with self.assertRaisesRegex(RuntimeError, "functional run failed"):
                    qualification.run(args)
            kill.assert_called_once_with(42, signal.SIGTERM)
            census = json.loads((args.out / "resource-census.json").read_text())
            self.assertIn("interrupted", census["failure"])
            self.assertIn("diagnostics", census["failure"])
            self.assertTrue(census["cleanup"]["owned_parent_removed"])


if __name__ == "__main__":
    unittest.main()
