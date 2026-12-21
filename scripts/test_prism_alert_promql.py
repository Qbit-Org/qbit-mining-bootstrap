#!/usr/bin/env python3
"""Check the authored PromQL and unknown/stale/availability contracts with promtool.

promtool evaluates every rule a test file loads once per simulated second, and
no rule reads another rule's result. So each scenario is run against a rule
file that loads the alert rules it asserts and no others; scenarios that
assert the same alerts share one test file, and the test files, the
failed-scrape suite's included, run in parallel promtool processes.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time

if __package__:
    from .prism_failed_scrape_scenarios import check_failed_scrape_scenarios
    from .prism_pool_wait_scenarios import (
        NEGATIVE_CONTROL_SCENARIOS, TITLE as POOL_WAIT_TITLE,
        old_pool_wait_expression, pool_wait_tests,
    )
else:
    from prism_failed_scrape_scenarios import check_failed_scrape_scenarios
    from prism_pool_wait_scenarios import (
        NEGATIVE_CONTROL_SCENARIOS, TITLE as POOL_WAIT_TITLE,
        old_pool_wait_expression, pool_wait_tests,
    )

ROOT = Path(__file__).resolve().parents[1]
RULE_FILES = ("docs/prism-native-alert-rules.json", "docs/prism-postgres-alert-rules.json")
# Pending-versus-firing assertions depend on this and on every rule's dwell.
EVALUATION_INTERVAL = "1s"


def load(path):
    return json.loads((ROOT / path).read_text())


def load_rules():
    return [rule for path in RULE_FILES for rule in load(path)["rules"]]


def rule_expressions(rules):
    return {rule["title"]: rule["expr"].replace("__NETWORK__", "mainnet") for rule in rules}


def scenario_tests(scenarios, expressions):
    """One promtool test per scenario of the fixture."""
    tests = []
    for scenario in scenarios:
        tests.append({
            "name": scenario["name"], "interval": "1s",
            "input_series": [{"series": metric, "values": value if isinstance(value, str) else f"{value}+0x360"}
                             for metric, value in scenario["series"].items()],
            "promql_expr_test": [{
                "expr": "sum(" + expressions[name] + ")", "eval_time": scenario.get("eval_time", "6m"),
                "exp_samples": [] if value is None else [{"labels": "{}", "value": value}],
            } for name, value in scenario["expect"].items()],
        })
        if "alerts" in scenario:
            tests[-1]["alert_rule_test"] = [{
                "eval_time": scenario.get("eval_time", "6m"), "alertname": name,
                "exp_alerts": [{"exp_labels": labels, "exp_annotations": {}}
                               for labels in (active if isinstance(active, list) else ([{}] if active else []))],
            } for name, active in scenario["alerts"].items()]
    return tests


def alert_rules(rules, expressions, pool_alert):
    """Every rule as an alert rule with its dwell, by alert name.

    A scenario may assert pending versus firing for any of them; the pool-wait
    rule is the one pool_wait_tests built, with its labels.
    """
    alerts = {POOL_WAIT_TITLE: pool_alert}
    for rule in rules:
        if rule["title"] == POOL_WAIT_TITLE:
            continue
        assert rule["evaluator"] == "gt" and rule["threshold"] == 0
        alerts[rule["title"]] = {"alert": rule["title"], "expr": f"({expressions[rule['title']]}) > 0",
                                 "for": rule["for"]}
    return alerts


def syntax_checked_rules(expressions, alerts):
    """Every expression as it is written and as its alert rule: what `promtool check rules` parses."""
    return {"groups": [{"name": "prism-contract", "rules": [
        *({"record": "prism_contract_" + name.replace(" ", "_"), "expr": expr}
          for name, expr in expressions.items()),
        *alerts.values(),
    ]}]}


def asserted_alerts(test):
    return frozenset(check["alertname"] for check in test.get("alert_rule_test", []))


def seconds(duration):
    """A promtool eval_time in seconds, for ordering work only; 0 when it has another form."""
    match = re.fullmatch(r"(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?", duration)
    return sum(int(value or 0) * unit for value, unit in zip(match.groups(), (3600, 60, 1))) if match else 0


def evaluations(rules, tests):
    """About how many rule evaluations and queries promtool makes for these tests."""
    return sum((len(rules) + 1) * max((seconds(check["eval_time"]) for kind in ("promql_expr_test", "alert_rule_test")
                                       for check in test.get(kind, [])), default=0) for test in tests)


def suites(tests, alerts):
    """The tests grouped by the alerts they assert, each group with exactly those alert rules.

    The longest group comes first so the parallel run ends as early as it can.
    """
    grouped = {}
    for test in tests:
        grouped.setdefault(asserted_alerts(test), []).append(test)
    unknown = sorted(set().union(*grouped) - set(alerts))
    if unknown:
        raise SystemExit("scenarios assert alerts that no rule defines: " + ", ".join(unknown))
    planned = [([alerts[name] for name in sorted(names)], group) for names, group in grouped.items()]
    return sorted(planned, key=lambda suite: evaluations(*suite), reverse=True)


def write_suite(directory, stem, rules, tests):
    """One rule file and the one test file that loads it; returns the test file."""
    rules_path, tests_path = directory / f"{stem}-rules.yml", directory / f"{stem}-tests.yml"
    # JSON is valid YAML; no Python YAML dependency is needed by this check.
    rules_path.write_text(json.dumps({"groups": [{"name": "prism-contract", "rules": rules}]}))
    tests_path.write_text(json.dumps({"rule_files": [str(rules_path)],
                                      "evaluation_interval": EVALUATION_INTERVAL, "tests": tests}))
    return tests_path


def loaded_alerts(rule_files):
    return {rule["alert"] for rule_file in rule_files
            for group in json.loads(Path(rule_file).read_text())["groups"]
            for rule in group["rules"] if "alert" in rule}


def refuse_unloaded_alerts(tests_path):
    """Return the tests of a promtool test file, or exit if one asserts an alert its rule files do not load.

    promtool passes an alert assertion that expects no alert when the alert
    rule is not loaded at all: "not evaluated" would read as "evaluated and
    quiet". The files are read back as promtool is given them.
    """
    document = json.loads(Path(tests_path).read_text())
    loaded = loaded_alerts(document["rule_files"])
    for test in document["tests"]:
        missing = sorted(asserted_alerts(test) - loaded)
        if missing:
            raise SystemExit(
                f"refusing to run {Path(tests_path).name}: scenario {test['name']!r} asserts "
                f"{', '.join(missing)}, which its rule file does not load; promtool would pass "
                "every assertion that the alert is not active without evaluating it")
    return document["tests"]


def usable_cpus():
    try:
        return len(os.sched_getaffinity(0))
    except AttributeError:  # not Linux
        return os.cpu_count() or 1


def describe(tests):
    names = sorted(set().union(*map(asserted_alerts, tests)))
    return (f"{len(tests)} scenario{'' if len(tests) == 1 else 's'} asserting "
            + (", ".join(names) if names else "no alert"))


def run_promtool_tests(promtool, tests_paths, jobs, finished=None):
    """Run `promtool test rules` once per test file, at most `jobs` processes at a time.

    Nothing starts if any file asserts an alert its rule file does not load.
    Every file runs even after one has failed, so one run reports every
    failing scenario. Returns (file, its tests as handed to promtool, exit
    status, output) per file, in the order given; finished(tests, exit
    status, seconds) is called as each process ends. No process outlives this
    call, however it ends.
    """
    handed = {path: refuse_unloaded_alerts(path) for path in tests_paths}
    running, lock, stopping = set(), threading.Lock(), threading.Event()

    def run(path):
        started = time.monotonic()
        with lock:
            if stopping.is_set():
                return None
            try:
                process = subprocess.Popen([promtool, "test", "rules", str(path)], text=True,
                                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            except BaseException:
                # promtool cannot be started: start no other.
                stopping.set()
                raise
            running.add(process)
        try:
            output, _ = process.communicate()
        finally:
            # Reached with the process still alive only if communicate was
            # interrupted; it is then killed below before this call returns.
            if process.poll() is not None:
                with lock:
                    running.discard(process)
        return process.returncode, output, time.monotonic() - started

    results = {}
    executor = ThreadPoolExecutor(max_workers=jobs)
    try:
        futures = {executor.submit(run, path): path for path in tests_paths}
        for future in as_completed(futures):
            if future.result() is None:
                continue  # not started: another could not be, and its future raises that error here
            returncode, output, elapsed = future.result()
            results[futures[future]] = (returncode, output)
            if finished:
                finished(handed[futures[future]], returncode, elapsed)
    finally:
        with lock:
            stopping.set()
            for process in running:
                process.kill()
        executor.shutdown(wait=True, cancel_futures=True)
        for process in running:
            process.wait()
    return [(path, handed[path], *results[path]) for path in tests_paths]


def run_test_files(promtool, tests_paths, jobs):
    """Run the test files in parallel and return the tests handed to promtool, all of which passed.

    Otherwise prints each failed process's output and exits non-zero.
    """
    def finished(tests, returncode, elapsed):
        print(f"  {'ok    ' if returncode == 0 else 'FAILED'} {elapsed:6.1f} s  {describe(tests)}", flush=True)

    results = run_promtool_tests(promtool, tests_paths, jobs, finished)
    failures = [result for result in results if result[2] != 0]
    if failures:
        for path, tests, returncode, output in failures:
            print(f"promtool test rules {path.name} ({describe(tests)}) exited {returncode}:\n{output}",
                  file=sys.stderr, flush=True)
        raise SystemExit(f"{len(failures)} of {len(tests_paths)} promtool test processes failed: "
                         + ", ".join(path.name for path, _, _, _ in failures))
    return [test for _, tests, _, _ in results for test in tests]


def one_process_per_file(promtool, jobs):
    """For the failed-scrape suite: each of its files in a process of its own, `jobs` at a time."""
    def test_rules(paths):
        return [([path], returncode, output)
                for path, _, returncode, output in run_promtool_tests(promtool, paths, jobs)]
    return test_rules


def check_rules(promtool, path, expressions, alerts):
    """`promtool check rules` over every expression; returns how many it was given."""
    rules_path = path / "rules.yml"
    rules_path.write_text(json.dumps(syntax_checked_rules(expressions, alerts)))
    subprocess.run([promtool, "check", "rules", str(rules_path)], check=True)
    return sum("record" in rule for group in json.loads(rules_path.read_text())["groups"]
               for rule in group["rules"])


def run_scenarios(promtool, path, tests, alerts, jobs):
    """Run the tests against only the alert rules each asserts; returns those handed to promtool."""
    return run_test_files(promtool, [write_suite(path, f"scenarios-{index:02}", rules, group)
                                     for index, (rules, group) in enumerate(suites(tests, alerts))], jobs)


def check_pool_wait_negative_control(promtool, path, alert, expression, tests):
    """The original guards must fail these otherwise passing positive cases."""
    old_alert = dict(alert, expr=f"({old_pool_wait_expression(expression)}) > 0")
    negative_tests = [{key: value for key, value in test.items() if key != "promql_expr_test"}
                      for test in tests if test["name"] in NEGATIVE_CONTROL_SCENARIOS]
    assert len(negative_tests) == len(NEGATIVE_CONTROL_SCENARIOS)
    rules_path, tests_path = path / "old-pool-rule.yml", path / "old-pool-tests.yml"
    rules_path.write_text(json.dumps({"groups": [{"name": "old-pool-rule", "rules": [old_alert]}]}))
    tests_path.write_text(json.dumps({"rule_files": [str(rules_path)],
                                     "evaluation_interval": EVALUATION_INTERVAL, "tests": negative_tests}))
    subprocess.run([promtool, "check", "rules", str(rules_path)], check=True)
    refuse_unloaded_alerts(tests_path)
    result = subprocess.run([promtool, "test", "rules", str(tests_path)],
                            capture_output=True, text=True)
    output = result.stdout + result.stderr
    # The same inputs and expectations have already passed with the new rule;
    # only its expression changes. Do not accept a parser or process failure.
    assert result.returncode == 1 and re.search(r"got:\s*\[\]", output) and all(
        name in output for name in NEGATIVE_CONTROL_SCENARIOS
    ), "old pool rule did not produce the expected false negatives:\n" + output
    print(f"Original pool rule fails {len(negative_tests)} required positive scenarios, as expected")


@contextmanager
def timed(phase):
    started = time.monotonic()
    yield
    print(f"{phase}: {time.monotonic() - started:.1f} s", flush=True)


def positive(text):
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def regex(text):
    try:
        return re.compile(text)
    except re.error as error:
        raise argparse.ArgumentTypeError(f"not a regular expression: {error}") from error


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--promtool", default=shutil.which("promtool"))
    parser.add_argument("--scenarios", type=Path,
                        default=ROOT / "tests/fixtures/prism-alert-scenarios.json")
    parser.add_argument("--scenario-filter", type=regex, metavar="REGEX",
                        help="for iterating: run only the scenarios whose name the expression matches anywhere, "
                             "and neither the pool-wait negative control nor the failed-scrape suite; "
                             "the last line then says what was left out")
    parser.add_argument("--jobs", type=positive, metavar="N",
                        help="run at most N promtool processes at once (default, and the most used: "
                             "one per CPU this process may run on)")
    args = parser.parse_args(argv)
    if not args.promtool:
        parser.error("install promtool or pass --promtool /path/to/promtool")
    rules = load_rules()
    expressions = rule_expressions(rules)
    pool_rule = next(rule for rule in rules if rule["title"] == POOL_WAIT_TITLE)
    pool_alert, pool_tests = pool_wait_tests(pool_rule, expressions[POOL_WAIT_TITLE])
    tests = scenario_tests(json.loads(args.scenarios.read_text()), expressions) + pool_tests
    selected = [test for test in tests
                if args.scenario_filter is None or args.scenario_filter.search(test["name"])]
    if not selected:
        parser.error(f"--scenario-filter {args.scenario_filter.pattern!r} matches none of {len(tests)} scenarios")
    alerts = alert_rules(rules, expressions, pool_alert)
    jobs = min(usable_cpus(), args.jobs or usable_cpus())
    with tempfile.TemporaryDirectory(prefix="prism-alert-promql-") as directory:
        path = Path(directory)
        with timed("check rules"):
            checked = check_rules(args.promtool, path, expressions, alerts)
        with timed("scenarios"):
            ran = run_scenarios(args.promtool, path, selected, alerts, jobs)
        if args.scenario_filter is None:
            with timed("pool-wait negative control"):
                check_pool_wait_negative_control(args.promtool, path, pool_alert,
                                                 expressions[POOL_WAIT_TITLE], pool_tests)
            # #909: every rule quiet on no data rides over a failed scrape.
            with timed("failed-scrape suite"):
                failed_scrape, controls = check_failed_scrape_scenarios(
                    args.promtool, path / "failed-scrape", rules, one_process_per_file(args.promtool, jobs))
    # Counted from the tests handed to promtool, not from the fixture.
    counts = (f"{checked} expressions; {len(ran)} scenarios; "
              f"{sum(len(test['promql_expr_test']) for test in ran)} expression assertions; "
              f"{sum(len(test.get('alert_rule_test', [])) for test in ran)} alert assertions passed")
    if args.scenario_filter is None:
        print(f"{counts}; {failed_scrape} failed-scrape scenarios passed and "
              f"{controls} negative-control runs failed as expected")
    else:
        print(f"FILTERED RUN, not the whole suite: --scenario-filter {args.scenario_filter.pattern!r} left out "
              f"{len(tests) - len(ran)} of {len(tests)} scenarios, the pool-wait negative control and "
              f"the failed-scrape suite; {counts}")


if __name__ == "__main__":
    main()
