"""The PromQL scenario check loads only the alert rules each scenario asserts (#976).

It still evaluates every rule on every scenario's series, in a pass of its
own. A stand-in for promtool records every file it is handed, so these tests
read what reaches promtool, not what the script meant to write. They need no
promtool; the lint job runs the script against the real one.
"""

from __future__ import annotations

from collections import Counter
import contextlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from scripts import test_prism_alert_promql as promql
from scripts.generate_prism_alerts import SCRAPE_CARRIED_TITLES
from scripts.prism_failed_scrape_scenarios import check_failed_scrape_scenarios
from scripts.prism_pool_wait_scenarios import TITLE as POOL_WAIT_TITLE, pool_wait_tests


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "test_prism_alert_promql.py"
FIXTURE = json.loads((ROOT / "tests/fixtures/prism-alert-scenarios.json").read_text())
RULES = [rule for path in ("docs/prism-native-alert-rules.json", "docs/prism-postgres-alert-rules.json")
         for rule in json.loads((ROOT / path).read_text())["rules"]]
EXPRESSIONS = {rule["title"]: rule["expr"].replace("__NETWORK__", "mainnet") for rule in RULES}
FAKE_PROMTOOL = '''#!{python}
"""Stands in for promtool: records what it is handed, and fails or hangs on request."""
import json, os, pathlib, sys, time

record = pathlib.Path(os.environ["FAKE_PROMTOOL_RECORD"])
command, paths = sys.argv[1:3], sys.argv[3:]
files = {{}}
for path in paths:
    files[path] = json.loads(pathlib.Path(path).read_text())
    for rule_file in files[path].get("rule_files", []):
        files[rule_file] = json.loads(pathlib.Path(rule_file).read_text())
names = [test["name"] for path in paths for test in files[path].get("tests", [])]
entry = {{"command": command, "paths": paths, "files": files, "pid": os.getpid()}}
(record / f"{{os.getpid()}}.part").write_text(json.dumps(entry))
os.replace(record / f"{{os.getpid()}}.part", record / f"{{os.getpid()}}.json")
if os.environ.get("FAKE_PROMTOOL_FAIL") in names:
    print("  FAILED:\\n    name: " + os.environ["FAKE_PROMTOOL_FAIL"] + ",\\n    output of the failing process")
    sys.exit(1)
if os.environ.get("FAKE_PROMTOOL_UNEVALUATED") in names:
    # As promtool reports a rule that cannot be evaluated: the rule and the second, not the test.
    print("  FAILED:\\n    rule: " + os.environ["FAKE_PROMTOOL_UNEVALUATED_RULE"]
          + ", time: 0s, err: vector cannot contain metrics with the same labelset")
    sys.exit(1)
if os.environ.get("FAKE_PROMTOOL_HANG") in names:
    time.sleep(60)
if command == ["test", "rules"]:
    print("  SUCCESS")
'''


def is_running(pid: int, promtool: Path) -> bool:
    """Whether the stand-in started as pid still runs (a recycled pid is another program)."""
    try:
        return str(promtool).encode() in Path(f"/proc/{pid}/cmdline").read_bytes()
    except FileNotFoundError:
        return False


def expected_alert_rule(title: str) -> dict:
    """The alert rule of a published rule, derived here from the rule files alone."""
    rule = next(rule for rule in RULES if rule["title"] == title)
    alert = {"alert": title, "expr": f"({EXPRESSIONS[title]}) > 0", "for": rule["for"]}
    if title == POOL_WAIT_TITLE:
        alert["labels"] = {"severity": rule["severity"], "service": rule["service"], **rule["labels"]}
    return alert


def assertions(test: dict) -> Counter:
    return Counter(json.dumps([kind, check], sort_keys=True)
                   for kind in ("promql_expr_test", "alert_rule_test") for check in test.get(kind, []))


def fixture_assertions(scenario: dict) -> Counter:
    """What one fixture scenario asserts, derived here from the fixture and the rule files alone."""
    at = scenario.get("eval_time", "6m")
    expected = Counter()
    for title, value in scenario["expect"].items():
        expected[json.dumps(["promql_expr_test", {
            "expr": "sum(" + EXPRESSIONS[title] + ")", "eval_time": at,
            "exp_samples": [] if value is None else [{"labels": "{}", "value": value}],
        }], sort_keys=True)] += 1
    for title, active in scenario.get("alerts", {}).items():
        labels = active if isinstance(active, list) else ([{}] if active else [])
        expected[json.dumps(["alert_rule_test", {
            "alertname": title, "eval_time": at,
            "exp_alerts": [{"exp_labels": label, "exp_annotations": {}} for label in labels],
        }], sort_keys=True)] += 1
    return expected


class PromtoolStandIn(unittest.TestCase):
    """A directory with a stand-in promtool and the record of its invocations."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.record = self.directory / "record"
        self.record.mkdir()
        self.work = self.directory / "work"
        self.work.mkdir()
        self.promtool = self.directory / "promtool"
        self.promtool.write_text(FAKE_PROMTOOL.format(python=sys.executable))
        self.promtool.chmod(0o755)
        environment = mock.patch.dict(os.environ, {"FAKE_PROMTOOL_RECORD": str(self.record)})
        environment.start()
        self.addCleanup(environment.stop)
        pool_rule = next(rule for rule in RULES if rule["title"] == POOL_WAIT_TITLE)
        self.pool_alert, self.pool_tests = pool_wait_tests(pool_rule, EXPRESSIONS[POOL_WAIT_TITLE])
        self.tests = promql.scenario_tests(FIXTURE, EXPRESSIONS) + self.pool_tests
        self.alerts = promql.alert_rules(RULES, EXPRESSIONS, self.pool_alert)

    def invocations(self, *command: str) -> list[dict]:
        entries = [json.loads(path.read_text()) for path in sorted(self.record.glob("*.json"))]
        return [entry for entry in entries if entry["command"] == list(command)]

    def handed(self, stem: str = "scenarios-") -> list[tuple[dict, dict, dict]]:
        """Each test file of one kind handed to `promtool test rules`, with the rule file it names."""
        files = []
        for entry in self.invocations("test", "rules"):
            for path in entry["paths"]:
                if Path(path).name.startswith(stem):
                    document = entry["files"][path]
                    (rule_file,) = document["rule_files"]
                    files.append((document, entry["files"][rule_file], entry))
        return files

    def whole_run(self, *arguments: str) -> tuple[int | str | None, str, str]:
        """The script's main without a filter; the two phases that need promtool's own answers stand aside."""
        with mock.patch.object(promql, "check_pool_wait_negative_control"), \
                mock.patch.object(promql, "check_failed_scrape_scenarios", return_value=(0, 0)):
            return self.main(*arguments)

    def write_suites(self) -> list[tuple[Path, list[dict], list[dict]]]:
        return [(promql.write_suite(self.work, f"suite-{index:02}", rules, tests), rules, tests)
                for index, (rules, tests) in enumerate(promql.suites(self.tests, self.alerts))]

    def main(self, *arguments: str) -> tuple[int | str | None, str, str]:
        """Run the script's main in this process: its exit code, stdout and stderr."""
        stdout, stderr, code = io.StringIO(), io.StringIO(), 0
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            try:
                promql.main(["--promtool", str(self.promtool), *arguments])
            except SystemExit as exit:
                code = exit.code
        return code, stdout.getvalue(), stderr.getvalue()


class GroupingTests(PromtoolStandIn):
    def run_scenarios(self) -> list[dict]:
        with contextlib.redirect_stdout(io.StringIO()):
            return promql.run_scenarios(str(self.promtool), self.work, self.tests, self.alerts, 2)

    def test_every_scenario_and_assertion_of_the_fixture_reaches_promtool_exactly_once(self) -> None:
        returned = self.run_scenarios()
        handed = [test for document, _, _ in self.handed() for test in document["tests"]]
        names = Counter(test["name"] for test in handed)
        self.assertEqual(names, Counter([scenario["name"] for scenario in FIXTURE]
                                        + [test["name"] for test in self.pool_tests]))
        by_name = {test["name"]: test for test in handed}
        for scenario in FIXTURE:
            with self.subTest(scenario=scenario["name"]):
                test = by_name[scenario["name"]]
                self.assertEqual(assertions(test), fixture_assertions(scenario))
                self.assertEqual({row["series"]: row["values"] for row in test["input_series"]},
                                 {metric: value if isinstance(value, str) else f"{value}+0x360"
                                  for metric, value in scenario["series"].items()})
                self.assertEqual(len(test["input_series"]), len(scenario["series"]))
        for test in self.pool_tests:
            with self.subTest(scenario=test["name"]):
                self.assertEqual(by_name[test["name"]], test)
        # The count line is printed from what this returns.
        self.assertEqual(Counter(json.dumps(test, sort_keys=True) for test in returned),
                         Counter(json.dumps(test, sort_keys=True) for test in handed))
        self.assertEqual(sum(len(test["promql_expr_test"]) for test in returned),
                         sum(len(scenario["expect"]) for scenario in FIXTURE)
                         + sum(len(test["promql_expr_test"]) for test in self.pool_tests))
        self.assertEqual(sum(len(test.get("alert_rule_test", [])) for test in returned),
                         sum(len(scenario.get("alerts", {})) for scenario in FIXTURE)
                         + sum(len(test["alert_rule_test"]) for test in self.pool_tests))

    def test_each_loaded_alert_rule_keeps_its_expression_and_dwell(self) -> None:
        self.run_scenarios()
        loaded_anywhere = set()
        for document, rule_file, _ in self.handed():
            self.assertEqual(document["evaluation_interval"], "1s")
            (group,) = rule_file["groups"]
            loaded = [rule["alert"] for rule in group["rules"]]
            for rule in group["rules"]:
                with self.subTest(alert=rule["alert"]):
                    self.assertEqual(rule, expected_alert_rule(rule["alert"]))
            for test in document["tests"]:
                with self.subTest(scenario=test["name"]):
                    self.assertEqual(test["interval"], "1s")
                    # The alerts the scenario asserts, and no others.
                    self.assertEqual(sorted(loaded),
                                     sorted({check["alertname"] for check in test.get("alert_rule_test", [])}))
            loaded_anywhere.update(loaded)
        self.assertEqual(loaded_anywhere, {title for scenario in FIXTURE for title in scenario.get("alerts", {})}
                         | {POOL_WAIT_TITLE})
        self.assertIn("0s", {rule["for"] for rule in RULES})
        self.assertGreater(len({rule["for"] for rule in RULES}), 1)

    def test_scenarios_that_assert_the_same_alerts_share_one_test_file(self) -> None:
        self.run_scenarios()
        sets = [frozenset(rule["alert"] for rule in rule_file["groups"][0]["rules"])
                for _, rule_file, _ in self.handed()]
        self.assertEqual(len(sets), len(set(sets)))
        self.assertEqual(len(sets), len({frozenset(scenario.get("alerts", {})) for scenario in FIXTURE}
                                        | {frozenset({POOL_WAIT_TITLE})}))
        # One promtool process per file, so the files can run side by side.
        self.assertTrue(all(len(entry["paths"]) == 1 for entry in self.invocations("test", "rules")))
        self.assertEqual(len(self.invocations("test", "rules")), len(sets))

    def test_every_expression_is_syntax_checked(self) -> None:
        # A filtered run asserts one alert; the syntax check still covers every rule.
        code, _, stderr = self.main("--scenario-filter", "^pool wait: missing target$")
        self.assertEqual((code, stderr), (0, ""))
        (check,) = self.invocations("check", "rules")
        (path,) = check["paths"]
        rules = [rule for group in check["files"][path]["groups"] for rule in group["rules"]]
        self.assertEqual(sorted(rule["expr"] for rule in rules if "record" in rule), sorted(EXPRESSIONS.values()))
        self.assertEqual(len(EXPRESSIONS), len(RULES))
        self.assertEqual(sorted((rule for rule in rules if "alert" in rule), key=lambda rule: rule["alert"]),
                         sorted(map(expected_alert_rule, EXPRESSIONS), key=lambda rule: rule["alert"]))
        self.assertEqual(len(rules), 2 * len(RULES))

    def test_a_rule_file_that_promtool_rejects_fails_the_run(self) -> None:
        self.promtool.write_text("#!/bin/sh\nexit 1\n")
        with self.assertRaises(subprocess.CalledProcessError):
            self.main("--scenario-filter", "^pool wait: missing target$")


class UnloadedAlertTests(PromtoolStandIn):
    def test_a_scenario_is_refused_when_its_rule_file_lacks_an_asserted_alert(self) -> None:
        suites = self.write_suites()
        refused = 0
        for path, rules, tests in suites:
            # As planned, every file loads what its scenarios assert.
            self.assertEqual(promql.refuse_unloaded_alerts(path), tests)
            for omitted in rules:
                quiet = [test["name"] for test in tests for check in test["alert_rule_test"]
                         if check["alertname"] == omitted["alert"] and not check["exp_alerts"]]
                if not quiet:
                    continue
                with self.subTest(omitted=omitted["alert"], file=path.name):
                    slim = promql.write_suite(self.work, "slim", [rule for rule in rules if rule != omitted], tests)
                    stdout = io.StringIO()
                    with self.assertRaises(SystemExit) as refusal, contextlib.redirect_stdout(stdout):
                        promql.run_test_files(str(self.promtool), [slim], 1)
                    self.assertIn("refusing to run", str(refusal.exception.code))
                    self.assertIn(omitted["alert"], str(refusal.exception.code))
                    # The file is refused at the first scenario that asserts the alert.
                    self.assertTrue(any(repr(test["name"]) in str(refusal.exception.code) for test in tests
                                        if omitted["alert"] in promql.asserted_alerts(test)))
                    refused += 1
        # promtool would have passed each of these "must not fire" assertions unevaluated.
        self.assertGreater(refused, 30)
        self.assertEqual(self.invocations("test", "rules"), [], "a refused file reached promtool")

    def test_one_unloaded_alert_stops_every_file_before_any_process_starts(self) -> None:
        suites = self.write_suites()
        path, rules, tests = next(suite for suite in suites if len(suite[1]) > 1)
        promql.write_suite(self.work, path.name.removesuffix("-tests.yml"), rules[1:], tests)
        with self.assertRaises(SystemExit), contextlib.redirect_stdout(io.StringIO()):
            promql.run_test_files(str(self.promtool), [suite[0] for suite in suites], 2)
        self.assertEqual(self.invocations("test", "rules"), [])

    def test_a_scenario_that_asserts_an_alert_no_rule_defines_is_refused(self) -> None:
        tests = promql.scenario_tests([{"name": "typo", "series": {}, "expect": {},
                                        "alerts": {"PrismNoSuchAlert": False}}], EXPRESSIONS)
        with self.assertRaises(SystemExit) as refusal:
            promql.suites(tests, self.alerts)
        self.assertIn("PrismNoSuchAlert", str(refusal.exception.code))

    def test_the_negative_control_is_refused_without_its_alert(self) -> None:
        tests = [dict(test, alert_rule_test=[dict(check, alertname="PrismRenamed")
                                             for check in test["alert_rule_test"]])
                 for test in self.pool_tests]
        with self.assertRaises(SystemExit) as refusal, contextlib.redirect_stdout(io.StringIO()):
            promql.check_pool_wait_negative_control(str(self.promtool), self.work, self.pool_alert,
                                                    EXPRESSIONS[POOL_WAIT_TITLE], tests)
        self.assertIn("PrismRenamed", str(refusal.exception.code))
        self.assertEqual(self.invocations("test", "rules"), [])


class FilterTests(PromtoolStandIn):
    def test_a_filtered_run_says_it_was_filtered(self) -> None:
        code, stdout, stderr = self.main("--scenario-filter", "^pool wait: ")
        self.assertEqual((code, stderr), (0, ""))
        last = stdout.splitlines()[-1]
        self.assertTrue(last.startswith("FILTERED RUN, not the whole suite"), last)
        self.assertIn(f"left out {len(FIXTURE)} of {len(self.tests)} scenarios", last)
        self.assertIn("the pool-wait negative control and the failed-scrape suite", last)
        self.assertIn(f"every rule was evaluated on the series of the {len(self.pool_tests)} scenarios run alone", last)
        self.assertIn(f"; {len(self.pool_tests)} scenarios; ", last)
        self.assertIn(f"{len(RULES)} expressions; ", last)
        # Nothing of the whole suite's count line: no phase that was not run is reported.
        self.assertNotIn("failed-scrape scenarios passed", stdout)
        self.assertNotIn("negative-control runs failed", stdout)
        handed = [test["name"] for document, _, _ in self.handed() for test in document["tests"]]
        self.assertEqual(sorted(handed), sorted(test["name"] for test in self.pool_tests))
        # The rules are evaluated on nothing the filter left out.
        evaluated = {json.dumps(row, sort_keys=True) for document, _, _ in self.handed("evaluation-")
                     for test in document["tests"] for row in test["input_series"]}
        self.assertTrue(evaluated)
        self.assertLessEqual(evaluated, {json.dumps(row, sort_keys=True) for test in self.pool_tests
                                         for row in test["input_series"]})
        self.assertEqual(len(self.handed("evaluation-")), len(RULES))

    def test_a_filter_matches_anywhere_in_a_scenario_name(self) -> None:
        name = FIXTURE[0]["name"]
        code, stdout, _ = self.main("--scenario-filter", name[1:-1].replace("(", r"\(").replace(")", r"\)"))
        self.assertEqual(code, 0)
        handed = [test["name"] for document, _, _ in self.handed() for test in document["tests"]]
        self.assertIn(name, handed)
        self.assertIn(f"left out {len(self.tests) - len(handed)} of {len(self.tests)} scenarios",
                      stdout.splitlines()[-1])

    def test_a_filter_that_matches_no_scenario_is_an_error(self) -> None:
        code, stdout, stderr = self.main("--scenario-filter", "no scenario has this name")
        self.assertEqual(code, 2)
        self.assertIn("matches none of", stderr)
        self.assertEqual(self.invocations("test", "rules"), [])

    def test_a_filter_that_is_not_a_regular_expression_is_an_error(self) -> None:
        code, _, stderr = self.main("--scenario-filter", "(")
        self.assertEqual(code, 2)
        self.assertIn("not a regular expression", stderr)


class ProcessTests(PromtoolStandIn):
    def test_one_failing_promtool_process_fails_the_run(self) -> None:
        failing = next(scenario["name"] for scenario in FIXTURE if scenario.get("alerts"))
        temporary = self.directory / "tmp"
        temporary.mkdir()
        # Run as CI runs it: the script as a file, importing its siblings by bare name.
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "--promtool", str(self.promtool), "--jobs", "2"],
            cwd=ROOT, text=True, capture_output=True, check=False,
            env={**os.environ, "TMPDIR": str(temporary), "FAKE_PROMTOOL_FAIL": failing},
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        files = len(promql.suites(self.tests, self.alerts))
        self.assertIn(f"1 of {files} promtool test processes failed", result.stderr)
        self.assertIn(f"name: {failing},", result.stderr)
        self.assertIn("output of the failing process", result.stderr)
        self.assertEqual(result.stdout.count("FAILED"), 1, result.stdout)
        self.assertNotIn("expressions;", result.stdout)
        # Every other file was still run, and nothing after the scenarios was.
        self.assertEqual(len(self.invocations("test", "rules")), files)
        self.assertNotIn("rules evaluated without error", result.stdout)
        self.assertTrue(all("scenarios-" in path for entry in self.invocations("test", "rules")
                            for path in entry["paths"]))
        self.assertEqual([entry for entry in self.invocations("test", "rules")
                          if is_running(entry["pid"], self.promtool)], [])
        self.assertEqual(list(temporary.iterdir()), [])

    def test_no_promtool_process_outlives_a_run_that_is_cut_short(self) -> None:
        suites = self.write_suites()
        hanging = suites[0][2][0]["name"]
        real_popen, calls, lock = subprocess.Popen, [], threading.Lock()

        def popen(*arguments, **keywords):
            with lock:
                calls.append(arguments)
                first = len(calls) == 1
            if first:
                return real_popen(*arguments, **keywords)
            # The first process is running by the time the second cannot start.
            deadline = time.monotonic() + 20
            while not self.invocations("test", "rules"):
                self.assertLess(time.monotonic(), deadline, "the first process never started")
                time.sleep(0.01)
            raise OSError("cannot start another process")

        started = time.monotonic()
        with mock.patch.dict(os.environ, {"FAKE_PROMTOOL_HANG": hanging}), \
                mock.patch.object(promql.subprocess, "Popen", popen), \
                contextlib.redirect_stdout(io.StringIO()), self.assertRaises(OSError):
            promql.run_test_files(str(self.promtool), [suite[0] for suite in suites], 2)
        self.assertLess(time.monotonic() - started, 30, "waited for the hanging process instead of stopping it")
        (entry,) = self.invocations("test", "rules")
        self.assertFalse(is_running(entry["pid"], self.promtool))
        # Nothing was started after the failure.
        self.assertEqual(len(calls), 2)

    def test_a_failed_process_is_reported_when_promtool_cannot_then_be_started(self) -> None:
        suites = self.write_suites()
        failing = suites[0][2][0]["name"]
        real_popen, calls, lock, refused = subprocess.Popen, [], threading.Lock(), threading.Event()

        class Lingering(real_popen):
            """The failed process's result reaches the runner only after promtool could not be started."""

            def communicate(self, *arguments, **keywords):
                result = super().communicate(*arguments, **keywords)
                refused.wait(60)
                time.sleep(0.2)
                return result

        def popen(*arguments, **keywords):
            with lock:
                calls.append(arguments)
                first = len(calls) == 1
            if first:
                return Lingering(*arguments, **keywords)
            # The first process has failed by the time the second cannot start.
            deadline = time.monotonic() + 20
            while not self.invocations("test", "rules"):
                self.assertLess(time.monotonic(), deadline, "the first process never started")
                time.sleep(0.01)
            refused.set()
            raise OSError("cannot start another process")

        stdout, stderr = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, {"FAKE_PROMTOOL_FAIL": failing}), \
                mock.patch.object(promql.subprocess, "Popen", popen), \
                contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr), \
                self.assertRaisesRegex(OSError, "cannot start another process"):
            promql.run_test_files(str(self.promtool), [suite[0] for suite in suites], 2)
        self.assertIn(f"name: {failing},", stderr.getvalue())
        self.assertIn("output of the failing process", stderr.getvalue())
        self.assertIn("exited 1", stderr.getvalue())
        self.assertEqual(stdout.getvalue().count("FAILED"), 1)
        self.assertEqual(len(calls), 2)

    def test_a_process_stopped_when_the_run_is_cut_short_is_not_reported_as_a_failure(self) -> None:
        suites = self.write_suites()
        real_popen, calls, lock = subprocess.Popen, [], threading.Lock()

        def popen(*arguments, **keywords):
            with lock:
                calls.append(arguments)
                first = len(calls) == 1
            if first:
                return real_popen(*arguments, **keywords)
            deadline = time.monotonic() + 20
            while not self.invocations("test", "rules"):
                self.assertLess(time.monotonic(), deadline, "the first process never started")
                time.sleep(0.01)
            raise OSError("cannot start another process")

        stdout, stderr = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, {"FAKE_PROMTOOL_HANG": suites[0][2][0]["name"]}), \
                mock.patch.object(promql.subprocess, "Popen", popen), \
                contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr), \
                self.assertRaises(OSError):
            promql.run_test_files(str(self.promtool), [suite[0] for suite in suites], 2)
        self.assertEqual((stdout.getvalue(), stderr.getvalue()), ("", ""))

    def test_the_process_count_is_derived_and_one_flag_caps_it(self) -> None:
        observed = []

        def run_scenarios(promtool, path, tests, alerts, jobs):
            observed.append(jobs)
            return tests

        with mock.patch.object(promql, "run_evaluations", lambda *arguments: (0, 0)), \
                mock.patch.object(promql, "run_scenarios", run_scenarios):
            with mock.patch.object(promql, "usable_cpus", lambda: 6):
                for arguments in (["--jobs", "2"], ["--jobs", "64"], []):
                    self.main("--scenario-filter", "^pool wait: missing target$", *arguments)
            self.main("--scenario-filter", "^pool wait: missing target$")
        self.assertEqual(observed[:3], [2, 6, 6])
        self.assertEqual(observed[3], promql.usable_cpus())
        self.assertGreaterEqual(observed[3], 1)
        code, _, stderr = self.main("--jobs", "0")
        self.assertEqual(code, 2)
        self.assertIn("must be at least 1", stderr)


def reads(expression: str, series: str) -> bool:
    """Whether a selector of the expression can return this input series, worked out here on its own.

    Only a selector that names the series' metric can, and not one that
    requires, with `label="value"`, a label value the series does not have.
    """
    metric, _, rest = series.partition("{")
    labels = dict(re.findall(r'(\w+)="([^"]*)"', rest))
    for selector in re.finditer(r"(?<![\w:])" + re.escape(metric) + r"(?![\w:])(\{[^}]*\})?", expression):
        required = re.findall(r'(\w+)="([^"]+)"', selector.group(1) or "")
        if all(labels.get(label) == value for label, value in required):
            return True
    return False


class EvaluationPassTests(PromtoolStandIn):
    """Every rule is evaluated on every scenario's series, asserted there or not."""

    def test_every_rule_is_evaluated_each_second_on_every_scenarios_series(self) -> None:
        code, stdout, stderr = self.whole_run()
        self.assertEqual((code, stderr), (0, ""))
        files = {}
        for document, rule_file, _ in self.handed("evaluation-"):
            self.assertEqual(document["evaluation_interval"], "1s")
            (group,) = rule_file["groups"]
            record, alert = group["rules"]
            # The rule as it was loaded for every scenario: as written, and as its alert with its dwell.
            self.assertEqual(alert, expected_alert_rule(alert["alert"]))
            self.assertEqual(record, {"record": "prism_contract_" + alert["alert"].replace(" ", "_"),
                                      "expr": EXPRESSIONS[alert["alert"]]})
            self.assertNotIn(alert["alert"], files)
            files[alert["alert"]] = document["tests"]
        self.assertEqual(sorted(files), sorted(EXPRESSIONS))
        for title, expression in EXPRESSIONS.items():
            evaluated = {}
            for test in files[title]:
                self.assertEqual(test["interval"], "1s")
                self.assertNotIn("alert_rule_test", test)
                # promtool evaluates the rules up to the latest of these; the expression needs no series.
                self.assertTrue(all(check["expr"] == "vector(1)" for check in test["promql_expr_test"]))
                rows = frozenset((row["series"], row["values"]) for row in test["input_series"])
                self.assertEqual(len(rows), len(test["input_series"]))
                self.assertNotIn(rows, evaluated, "the same series twice for one rule")
                evaluated[rows] = {check["eval_time"] for check in test["promql_expr_test"]}
            for scenario in self.tests:
                with self.subTest(rule=title, scenario=scenario["name"]):
                    readable = frozenset((row["series"], row["values"]) for row in scenario["input_series"]
                                         if reads(expression, row["series"]))
                    self.assertIn(readable, evaluated)
                    self.assertLessEqual({check["eval_time"] for kind in ("promql_expr_test", "alert_rule_test")
                                          for check in scenario.get(kind, [])}, evaluated[readable])
        # Rules that no scenario asserts are among them, and each reads series of some scenario.
        unasserted = set(EXPRESSIONS) - {title for scenario in FIXTURE for title in scenario.get("alerts", {})}
        self.assertTrue(unasserted)
        self.assertIn(f"{len(RULES)} rules evaluated without error on the series each reads of "
                      f"{len(self.tests)} scenarios", stdout)

    def test_a_rule_that_cannot_be_evaluated_fails_the_run_and_names_the_rule_and_a_scenario(self) -> None:
        # A rule no scenario asserts, failing on the series of a scenario that asserts others.
        unasserted = sorted(set(EXPRESSIONS) - {title for test in self.tests
                                                for title in promql.asserted_alerts(test)})
        title, scenario = next((title, test["name"]) for title in unasserted for test in self.tests
                               if any(reads(EXPRESSIONS[title], row["series"]) for row in test["input_series"]))
        tests = next(tests for rules, tests in promql.evaluation_suites(EXPRESSIONS, self.alerts, self.tests)
                     if rules[1]["alert"] == title)
        failing = next(test["name"] for test in tests if f": {scenario}" in test["name"])
        self.assertTrue(failing.startswith(f"{title} is evaluated on the series it reads of: {scenario}"), failing)
        with mock.patch.dict(os.environ, {"FAKE_PROMTOOL_UNEVALUATED": failing,
                                          "FAKE_PROMTOOL_UNEVALUATED_RULE": title}):
            code, stdout, stderr = self.whole_run()
        file = next(Path(path).name for entry in self.invocations("test", "rules") for path in entry["paths"]
                    if failing in [test["name"] for test in entry["files"][path]["tests"]]
                    and len(entry["files"][path]["tests"]) > 1)
        self.assertEqual(code, f"1 of {len(RULES)} promtool test processes failed: {file}")
        self.assertIn(f"rule: {title}, time: 0s, err: vector cannot contain metrics with the same labelset", stderr)
        self.assertIn(f"FAILED    0.0 s  {title} on ", re.sub(r" +\d+\.\d s", "    0.0 s", stdout))
        # promtool's own report does not name the test: the file's tests are run again one at a time.
        self.assertIn(f"{file}, run one test at a time, fails in 1 of {len(tests)}:\n{failing}:\n", stderr)
        self.assertEqual(stderr.count(scenario), 1)
        self.assertNotIn("rules evaluated without error", stdout)
        self.assertNotIn("expressions;", stdout)

    def test_a_series_a_rule_can_read_is_never_withheld_from_it(self) -> None:
        def found(expression):
            return promql.selectors("a rule", expression)

        for expression, series, readable in [
            ('up{job="a"}', 'up{job="a",instance="one"}', True),
            ('up{job="a"}', 'up{job="b",instance="one"}', False),
            ('up{job="a"}', 'up{instance="one"}', False),
            ('up{job="a"}', 'down{job="a"}', False),
            ('rate(up[5m])', 'up{job="b"}', True),
            ('up', 'up', True),
            ('up{job="a"} or up{instance="one"}', 'up{job="b",instance="one"}', True),
            # Only `label="value"` with a value can rule a series out.
            ('up{job=~"a"}', 'up{job="b"}', True),
            ('up{job!="a"}', 'up{job="a"}', True),
            ('up{job=""}', 'up{instance="one"}', True),
            ('up{job="a", instance=~"o.*"}', 'up{job="a",instance="two"}', True),
            ('up {job="a"}', 'up{job="b"}', None),
            # In doubt the rule gets the series.
            ('up{job="a\\"b"}', 'up{job="c"}', True),
            ('up{job="a"}', 'up{job="b\\"c"}', True),
            ('up{job="a"}', '{__name__="up",job="b"}', True),
            ('sum by (up) (other{job="a"})', 'up{job="b"}', True),
        ]:
            with self.subTest(expression=expression, series=series):
                if readable is None:
                    with self.assertRaises(SystemExit):
                        found(expression)
                else:
                    self.assertEqual(promql.can_read(found(expression), series), readable)

    def test_a_rule_that_cannot_be_evaluated_alone_is_refused(self) -> None:
        for expression in ('{job="a"} > 0', 'a or{job="x"}', 'a > bool{job="x"}', 'up{__name__=~"u.*"}',
                           'ALERTS{alertname="Other"}', 'ALERTS_FOR_STATE > 0', 'prism_contract_Other > 0',
                           'label_replace(up, "a", "{", "", "")'):
            with self.subTest(expression=expression), self.assertRaises(SystemExit) as refusal:
                promql.evaluation_suites({"PrismOther": expression}, {"PrismOther": {}}, self.tests)
            self.assertIn("PrismOther", str(refusal.exception.code))
        # None of the published rules is.
        self.assertEqual(len(promql.evaluation_suites(EXPRESSIONS, self.alerts, self.tests)), len(RULES))


class FailedScrapeTests(PromtoolStandIn):
    """The failed-scrape suite, with its files spread over processes that answer as promtool would."""

    def as_promtool(self, answer=None, drop=None):
        """One process per file; a file fails every test when its rule is not the published one."""
        def test_rules(paths):
            results = []
            for path in paths:
                document = json.loads(Path(path).read_text())
                (rule_file,) = document["rule_files"]
                (rule,) = json.loads(Path(rule_file).read_text())["groups"][0]["rules"]
                self.assertEqual({check["alertname"] for test in document["tests"]
                                  for check in test["alert_rule_test"]} - {rule["alert"]}, set())
                published = expected_alert_rule(rule["alert"])
                self.assertEqual(rule["for"], published["for"])
                differs = rule["expr"] != published["expr"]
                names = [test["name"] for test in document["tests"]] if differs else []
                result = ([path], 1 if names else 0,
                          "".join(f"  FAILED:\n    name: {name},\n        got:[]\n" for name in names))
                if answer:
                    result = answer(path, differs, result)
                if result is not None:
                    results.append(result)
            return results
        return test_rules

    def check(self, test_rules) -> tuple[int, int]:
        directory = Path(tempfile.mkdtemp(dir=self.work)) / "failed-scrape"
        with contextlib.redirect_stdout(io.StringIO()):
            return check_failed_scrape_scenarios(str(self.promtool), directory, RULES, test_rules)

    def test_each_control_process_must_fail_exactly_where_its_rule_differs(self) -> None:
        scenarios, controls = self.check(self.as_promtool())
        self.assertGreater(scenarios, len(SCRAPE_CARRIED_TITLES))
        self.assertGreater(controls, len(SCRAPE_CARRIED_TITLES))

    def test_a_control_that_passes_where_its_rule_differs_is_an_error(self) -> None:
        def passes(path, differs, result):
            return ([path], 0, "") if differs and "control-0" in str(path) else result
        with self.assertRaisesRegex(AssertionError, "did not fail exactly where the expressions differ"):
            self.check(self.as_promtool(passes))

    def test_a_control_that_fails_where_its_rule_is_unchanged_is_an_error(self) -> None:
        unchanged = []

        def fails(path, differs, result):
            if differs or "control-" not in str(path):
                return result
            unchanged.append(path)
            return ([path], 1, "  FAILED:\n    name: some scenario,\n        got:[]\n")
        with self.assertRaisesRegex(AssertionError, "unexpected \\['some scenario'\\]"):
            self.check(self.as_promtool(fails))
        self.assertTrue(unchanged, "no variant leaves a rule unchanged")

    def test_a_control_process_that_dies_has_not_failed_as_required(self) -> None:
        def killed(path, differs, result):
            return ([path], -9, result[2]) if differs and "control-" in str(path) else result
        with self.assertRaisesRegex(AssertionError, "did not fail exactly where the expressions differ"):
            self.check(self.as_promtool(killed))

    def test_a_failed_scrape_scenario_that_fails_is_an_error(self) -> None:
        def fails(path, differs, result):
            return result if "control-" in str(path) else ([path], 1, "output of the failing process")
        with self.assertRaisesRegex(AssertionError, "output of the failing process"):
            self.check(self.as_promtool(fails))

    def test_a_failed_scrape_file_that_no_process_ran_has_not_passed(self) -> None:
        for control in (False, True):
            with self.subTest(dropped="a control's file" if control else "a scenario file"):
                dropped = []

                def drops(path, differs, result, control=control, dropped=dropped):
                    if ("control-" in str(path)) == control and not dropped:
                        dropped.append(path)
                        return None
                    return result
                with self.assertRaisesRegex(AssertionError, "not each run once"):
                    self.check(self.as_promtool(drops))
                self.assertEqual(len(dropped), 1)


if __name__ == "__main__":
    unittest.main()
