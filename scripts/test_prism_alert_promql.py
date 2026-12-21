#!/usr/bin/env python3
"""Check the authored PromQL and unknown/stale/availability contracts with promtool.

promtool evaluates every rule a test file loads once per simulated second, and
no rule reads another rule's result. So each scenario is run against a rule
file that loads the alert rules it asserts and no others; scenarios that
assert the same alerts share one test file.

promtool also fails a test when a rule it loaded cannot be evaluated, asserted
or not. That is kept by a pass of its own: every rule is evaluated, each
second, on the series it can read of every scenario (evaluation_suites).

The test files of both, and the failed-scrape suite's, run in parallel
promtool processes.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import shutil
import signal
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
IDENTIFIER = re.compile(r"[A-Za-z_:][A-Za-z0-9_:]*")
# Label matchers and input-series labels in their plain form: no escapes in a value.
MATCHER = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)\s*(=~|!~|!=|=)\s*"([^"\\]*)"')
SELECTOR_MATCHERS = re.compile(r'\{((?:\s*' + MATCHER.pattern + r'\s*,?)*)\s*\}')
LABEL = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="([^"\\]*)"')
SERIES_LABELS = re.compile(r'(?:\s*' + LABEL.pattern + r'\s*,?)*\s*')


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


def recording_rule(title, expression):
    return {"record": "prism_contract_" + title.replace(" ", "_"), "expr": expression}


def syntax_checked_rules(expressions, alerts):
    """Every expression as it is written and as its alert rule: what `promtool check rules` parses."""
    return {"groups": [{"name": "prism-contract", "rules": [
        *(recording_rule(title, expression) for title, expression in expressions.items()),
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


def parsed_series(series):
    """(metric, labels) of a promtool input series, or None if it is not plainly `metric{label="value",...}`."""
    match = re.fullmatch(r"\s*([A-Za-z_:][A-Za-z0-9_:]*)\s*(?:\{(.*)\})?\s*", series, re.S)
    if not match or not SERIES_LABELS.fullmatch(match.group(2) or ""):
        return None
    return match.group(1), dict(LABEL.findall(match.group(2) or ""))


def selectors(title, expression):
    """Per name in a rule's expression, the labels each of its selectors requires by `label="value"`.

    A series can reach the rule only through a selector that names its metric
    and whose required labels it has; every other series is invisible to the
    rule. A name that is not followed by plain matchers requires nothing, so
    it lets every series of that metric through. This holds when each
    selector names its metric, which is checked here: an expression that
    selects by `__name__` or with a bare `{...}`, or reads what the rules
    themselves write (ALERTS, a recorded series), is refused, because
    evaluating that rule alone on part of an input would not be what
    evaluating every rule on the whole input was.
    """
    found = {}
    for match in IDENTIFIER.finditer(expression):
        matchers = SELECTOR_MATCHERS.match(expression, match.end())
        found.setdefault(match.group(), []).append(
            {label: value for label, operator, value in MATCHER.findall(matchers.group(1))
             if operator == "=" and value} if matchers else {})
    if ("__name__" in found or re.search(r"(?<![A-Za-z0-9_:])\{", expression)
            or re.search(r"(?<![A-Za-z0-9_:])(?:and|or|unless|atan2|bool)\{", expression)
            or any(name.startswith(("ALERTS", "prism_contract_")) for name in found)):
        raise SystemExit(f"{title}: its expression selects series without naming a metric, or reads "
                         "another rule's result; the pass that evaluates each rule alone, on the series "
                         "it can read, cannot stand for evaluating it with every rule on every series")
    return found


def can_read(found, series):
    """Whether a rule with these selectors can read this input series; yes when in doubt."""
    parsed = parsed_series(series)
    if parsed is None:
        return True
    metric, labels = parsed
    return any(all(labels.get(label) == value for label, value in required.items())
               for required in found.get(metric, []))


def evaluation_suites(expressions, alerts, tests):
    """Per rule, a test for each distinct set of series the rule can read among the tests' inputs.

    promtool fails a test when a rule it loaded cannot be evaluated, whether
    or not the test asserts that rule; with every rule loaded for every
    scenario, a rule that failed on any scenario's series at any second
    failed the run. Here each rule is loaded alone, as the recording rule and
    the alert rule it always was, and evaluated every second, as before, on
    those of each scenario's series that it can read (selectors, can_read).
    Its selectors return the same samples from those as from the whole input,
    so it evaluates to the same result or the same error at every instant.
    Scenarios that give a rule the same series are evaluated once, up to the
    latest time any of them is evaluated: promtool evaluates up to the latest
    eval_time of a test, so each test carries its scenarios' eval_times on an
    expression that needs no series.
    """
    suites = []
    for title, expression in expressions.items():
        found = selectors(title, expression)
        inputs = {}
        for test in tests:
            rows = tuple(sorted((row["series"], row["values"]) for row in test["input_series"]
                                if can_read(found, row["series"])))
            scenarios, times = inputs.setdefault((test["interval"], rows), ([], set()))
            scenarios.append(test["name"])
            times.update(check["eval_time"] for kind in ("promql_expr_test", "alert_rule_test")
                         for check in test.get(kind, []))
        suites.append(([recording_rule(title, expression), alerts[title]], [{
            "name": f"{title} is evaluated on the series it reads of: {scenarios[0]}"
                    + (f" (and of {len(scenarios) - 1} more with the same)" if len(scenarios) > 1 else ""),
            "interval": interval,
            "input_series": [{"series": series, "values": values} for series, values in rows],
            "promql_expr_test": [{"expr": "vector(1)", "eval_time": at, "exp_samples": [{"labels": "{}", "value": 1}]}
                                 for at in sorted(times)],
        } for (interval, rows), (scenarios, times) in inputs.items()]))
    return suites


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
    status, output) per file, in the order given; finished(file, exit
    status, output, seconds) is called for each process that ended by itself,
    also when promtool then cannot be started again and this call raises. No
    process outlives this call, however it ends.
    """
    handed = {path: refuse_unloaded_alerts(path) for path in tests_paths}
    running, killed, lock, stopping = set(), set(), threading.Lock(), threading.Event()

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
        return process, output, time.monotonic() - started

    def stop():
        with lock:
            stopping.set()
            killed.update(running)
            for process in running:
                process.kill()

    results, error = {}, None
    executor = ThreadPoolExecutor(max_workers=jobs)
    try:
        futures = {executor.submit(run, path): path for path in tests_paths}
        for future in as_completed(futures):
            try:
                ended = future.result()
            except Exception as raised:
                # promtool could not be started. Stop the rest, and go on
                # collecting: what the processes that had ended said is still
                # the diagnosis, and is handed on before the error leaves.
                error = error or raised
                stop()
                continue
            if ended is None:
                continue  # never started
            process, output, elapsed = ended
            if process in killed and process.returncode == -signal.SIGKILL:
                continue  # stopped here: not a result
            results[futures[future]] = (process.returncode, output)
            if finished:
                finished(futures[future], process.returncode, output, elapsed)
    finally:
        stop()
        executor.shutdown(wait=True, cancel_futures=True)
        for process in running:
            process.wait()
    if error is not None:
        raise error
    return [(path, handed[path], *results[path]) for path in tests_paths]


def run_test_files(promtool, tests_paths, jobs, describe=describe, diagnose=None):
    """Run the test files in parallel and return the tests handed to promtool, all of which passed.

    Otherwise prints each failed process's output, and what diagnose(file)
    adds to it, and exits non-zero. The output of a process that failed is
    printed even if the run is then cut short, say because promtool could not
    be started again.
    """
    handed = {path: json.loads(Path(path).read_text())["tests"] for path in tests_paths}
    failures = []

    def finished(path, returncode, output, elapsed):
        if returncode:
            failures.append((path, returncode, output))
        print(f"  {'ok    ' if returncode == 0 else 'FAILED'} {elapsed:6.1f} s  {describe(handed[path])}", flush=True)

    try:
        results = run_promtool_tests(promtool, tests_paths, jobs, finished)
    finally:
        for path, returncode, output in failures:
            print(f"promtool test rules {path.name} ({describe(handed[path])}) exited {returncode}:\n{output}",
                  file=sys.stderr, flush=True)
    if failures:
        for path, _, _ in failures if diagnose else ():
            print(diagnose(path), file=sys.stderr, flush=True)
        raise SystemExit(f"{len(failures)} of {len(tests_paths)} promtool test processes failed: "
                         + ", ".join(path.name for path, _, _ in failures))
    return [test for _, tests, _, _ in results for test in tests]


def one_process_per_file(promtool, jobs):
    """For the failed-scrape suite: each of its files in a process of its own, `jobs` at a time."""
    def test_rules(paths):
        ended = []
        try:
            return [([path], returncode, output)
                    for path, _, returncode, output in run_promtool_tests(
                        promtool, paths, jobs, lambda *result: ended.append(result))]
        except BaseException:
            # Cut short: nothing will judge these, so print the ones that did not pass.
            for path, returncode, output, _ in ended:
                if returncode:
                    print(f"promtool test rules {path.name} exited {returncode} before the run was cut short "
                          f"(a negative control is meant to exit 1):\n{output}", file=sys.stderr, flush=True)
            raise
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


def describe_evaluations(tests):
    return f"{tests[0]['name'].split(' is evaluated on ')[0]} on {len(tests)} distinct sets of series"


def name_failed_evaluations(promtool, tests_path, jobs):
    """Which of a rule's tests fail: promtool names the rule that cannot be evaluated and the second, not the test.

    Each test of the file is run again in a process of its own; a test's name
    carries the rule and a scenario whose series it is.
    """
    document = json.loads(tests_path.read_text())
    singles = []
    for index, test in enumerate(document["tests"]):
        singles.append(tests_path.with_name(f"{tests_path.stem}-{index:03}.yml"))
        singles[-1].write_text(json.dumps(dict(document, tests=[test])))
    failed = [f"{tests[0]['name']}:\n{output}"
              for _, tests, returncode, output in run_promtool_tests(promtool, singles, jobs) if returncode]
    return (f"{tests_path.name}, run one test at a time, fails in {len(failed)} of {len(singles)}:\n"
            + "\n".join(failed))


def run_evaluations(promtool, path, expressions, alerts, tests, jobs):
    """Evaluate every rule on every test's series; returns how many rules and how many evaluations of one."""
    # The longest first, as for the scenarios.
    planned = sorted(evaluation_suites(expressions, alerts, tests),
                     key=lambda suite: evaluations(*suite), reverse=True)
    ran = run_test_files(promtool, [write_suite(path, f"evaluation-{index:02}", rules, group)
                                    for index, (rules, group) in enumerate(planned)], jobs, describe_evaluations,
                         lambda failed: name_failed_evaluations(promtool, failed, jobs))
    return len(planned), len(ran)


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
                             "evaluate every rule on their series alone, and run neither the pool-wait negative "
                             "control nor the failed-scrape suite; the last line then says what was left out")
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
        with timed("every rule evaluated on every scenario's series"):
            evaluated, inputs = run_evaluations(args.promtool, path, expressions, alerts, ran, jobs)
        print(f"{evaluated} rules evaluated without error on the series each reads of {len(ran)} scenarios "
              f"({inputs} distinct sets of series)", flush=True)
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
              f"the failed-scrape suite, and every rule was evaluated on the series of the {len(ran)} "
              f"scenarios run alone; {counts}")


if __name__ == "__main__":
    main()
