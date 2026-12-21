#!/usr/bin/env python3
"""#909: promtool regressions for the rules that read a frontend's series over a failed scrape.

Each rule in SCRAPE_CARRIED_TITLES gets inputs that make it fire on one
frontend scraped every 15 seconds, as deployed, and evaluated every second.
A failed scrape is what Prometheus writes for one: up=0 and a staleness
marker on every other series of the target. promtool applies Prometheus's
alerting semantics, where a series missing from one evaluation ends a
pending or firing alert; that is Grafana's behaviour when the frontend is the
rule's only series, the case #909 is about. The negative controls run the
regressions against the expressions without the carry (as before #909) and
with only the snapshot gate carried (as #907 carried one rule), and require
each to fail exactly where its expression differs from the carried one.
"""

import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

if __package__:
    from .generate_prism_alerts import ROOT, SCRAPE_CARRIED_TITLES, SCRAPE_SECONDS, scrape_uncarried
else:
    from generate_prism_alerts import ROOT, SCRAPE_CARRIED_TITLES, SCRAPE_SECONDS, scrape_uncarried

IDENTITY = {"job": "qbit-prism", "network": "mainnet"}
# Every firing input below holds from this scrape on, so a dwell that starts
# at the first evaluation that can see it has started by then.
FIRST = 15
SNAPSHOT_GATE = frozenset({"qbit_prism_metrics_snapshot_available", "qbit_prism_metrics_snapshot_stale"})
VARIANTS = {
    "without the carry": lambda expr: scrape_uncarried(expr),
    "with only the snapshot gate carried": lambda expr: scrape_uncarried(expr, keep=SNAPSHOT_GATE),
}


def gauge(value):
    return lambda second: value


def counter(per_second):
    return lambda second: per_second * second


def histogram(name, per_second, above, below, **labels):
    """Observations at per_second, all in (above, below]."""
    rows = [(name + "_bucket", dict(labels, le=above), gauge(0)),
            (name + "_bucket", dict(labels, le=below), counter(per_second)),
            (name + "_bucket", dict(labels, le="+Inf"), counter(per_second)),
            (name + "_count", labels, counter(per_second))]
    return rows


def database(value=1):
    return ("qbit_prism_collector_available", {"collector": "database"}, gauge(value))


# Per rule: the series of one frontend that make it fire (beside up and the
# snapshot gauges, which every frontend reports), the labels of its alert
# beyond the frontend's own (or `aggregate`, its alert's labels when it sums
# frontends), the readings that clear it, and for the cluster-wide sums a
# second frontend and which of the two fails a scrape.
SPECS = {
    "PRISM Connected Clients": dict(
        series=[("qbit_prism_connections", {}, gauge(3))], aggregate={},
        clear={"qbit_prism_connections": 12},
        peer=([("qbit_prism_connections", {}, gauge(3))], "two")),
    "PrismShareAckP99High": dict(
        series=histogram("qbit_prism_share_ack_seconds", 10, "0.5", "5")),
    "PrismLandingAckP99Slow": dict(
        series=[("qbit_prism_share_ack_slow_landing_windows", {"p99_above_seconds": "2"}, gauge(3))],
        labels={"p99_above_seconds": "2"}, clear={"qbit_prism_share_ack_slow_landing_windows": 0}),
    "PrismLandingAckP99High": dict(
        series=[("qbit_prism_share_ack_slow_landing_windows", {"p99_above_seconds": "10"}, gauge(1))],
        labels={"p99_above_seconds": "10"}, clear={"qbit_prism_share_ack_slow_landing_windows": 0}),
    "PrismPoolResubmissionRejectRatioHigh": dict(
        series=[("qbit_prism_accepted_shares_total", {}, counter(50)),
                ("qbit_prism_rejections_total", {"reason_id": "stale-job"}, counter(10))],
        aggregate={"network": "mainnet"},
        # The idle peer has no shares, so the sums are the active frontend's.
        peer=([("qbit_prism_accepted_shares_total", {}, gauge(0)),
               ("qbit_prism_rejections_total", {"reason_id": "stale-job"}, gauge(0))], "one")),
    "PrismTimeToUsableWorkHigh": dict(
        series=[("qbit_prism_stratum_oldest_pending_initial_job_seconds", {}, gauge(20)),
                ("qbit_prism_stratum_pending_initial_jobs", {}, gauge(1))],
        clear={"qbit_prism_stratum_oldest_pending_initial_job_seconds": 5}),
    "PrismCurrentWorkGapHigh": dict(
        series=[("qbit_prism_stratum_current_tip_coverage_gap_seconds", {}, gauge(20)),
                ("qbit_prism_authorized_clients", {}, gauge(1))],
        clear={"qbit_prism_stratum_current_tip_coverage_gap_seconds": 0}),
    "PrismSemanticWorkCoverageLoss": dict(
        series=[("qbit_prism_stratum_semantic_current_work_ratio", {}, gauge(0.4)),
                ("qbit_prism_authorized_clients", {}, gauge(1))],
        clear={"qbit_prism_stratum_semantic_current_work_ratio": 1}),
    "PrismSemanticWorkCoverageLossCritical": dict(
        series=[("qbit_prism_stratum_semantic_current_work_ratio", {}, gauge(0.4)),
                ("qbit_prism_authorized_clients", {}, gauge(1))],
        clear={"qbit_prism_stratum_semantic_current_work_ratio": 1}),
    "PrismWorkRefreshStalledCritical": dict(
        series=[("qbit_prism_work_refresh_stalled_seconds", {}, gauge(200))],
        clear={"qbit_prism_work_refresh_stalled_seconds": 1}),
    "PrismWorkMetricsUnavailable": dict(
        series=[("qbit_prism_stratum_semantic_current_work_ratio", {}, gauge(-1)),
                ("qbit_prism_stratum_oldest_pending_initial_job_seconds", {}, gauge(-1))],
        clear={"qbit_prism_stratum_semantic_current_work_ratio": 1,
               "qbit_prism_stratum_oldest_pending_initial_job_seconds": 0}),
    "PrismBlockCandidateBacklog": dict(
        series=[("qbit_prism_block_candidates_pending", {}, gauge(3)), database()],
        clear={"qbit_prism_block_candidates_pending": 0}),
    "PrismBlockCandidateBacklogCritical": dict(
        series=[("qbit_prism_block_candidates_pending", {}, gauge(6)), database()],
        clear={"qbit_prism_block_candidates_pending": 0}),
    "PrismBlockCandidateOldestPending": dict(
        series=[("qbit_prism_block_candidate_oldest_pending_seconds", {}, gauge(100)), database()],
        clear={"qbit_prism_block_candidate_oldest_pending_seconds": 0}),
    "PrismBlockCandidateOldestPendingCritical": dict(
        series=[("qbit_prism_block_candidate_oldest_unacknowledged_seconds", {}, gauge(100)),
                ("qbit_prism_block_candidate_oldest_pending_seconds", {}, gauge(100)), database()],
        clear={"qbit_prism_block_candidate_oldest_unacknowledged_seconds": 0,
               "qbit_prism_block_candidate_oldest_pending_seconds": 0}),
    "PrismBlockCandidateStuck": dict(
        series=[("qbit_prism_block_candidate_oldest_pending_seconds", {}, gauge(2000)), database()],
        clear={"qbit_prism_block_candidate_oldest_pending_seconds": 0}),
    "PrismBlockCandidateLandingFailed": dict(
        series=[("qbit_prism_block_candidate_oldest_landing_failed_seconds", {}, gauge(100)), database()],
        clear={"qbit_prism_block_candidate_oldest_landing_failed_seconds": 0}),
    "PrismBlockCandidateLandingFailedCritical": dict(
        series=[("qbit_prism_block_candidate_oldest_landing_failed_seconds", {}, gauge(400)), database()],
        clear={"qbit_prism_block_candidate_oldest_landing_failed_seconds": 0}),
    "PrismBlockOfferStandbyUnconfirmed": dict(
        series=[("qbit_prism_block_offer_standby_wait_total", {"outcome": "absent"}, counter(1))]),
    "PrismDatabaseAdvisoryLockWaitHigh": dict(
        series=histogram("qbit_prism_database_advisory_lock_wait_seconds", 1, "0.5", "5",
                         lock="order", result="success"),
        labels={"lock": "order"}),
    "PrismDatabaseAdvisoryLockFailuresCritical": dict(
        series=[("qbit_prism_database_advisory_lock_wait_seconds_count", {"lock": "order", "result": "failure"},
                 counter(1)),
                ("qbit_prism_database_advisory_lock_wait_seconds_count", {"lock": "order", "result": "success"},
                 counter(1))],
        labels={"lock": "order"}),
    "PrismResidentMemoryHigh": dict(
        series=[("qbit_prism_process_resident_memory_bytes", {}, gauge(5_000_000_000)),
                ("qbit_prism_collector_available", {"collector": "process"}, gauge(1))],
        clear={"qbit_prism_process_resident_memory_bytes": 1_000_000_000}),
    "PrismDatabaseUnavailable": dict(
        series=[database(0)], labels={"collector": "database"},
        clear={"qbit_prism_collector_available": 1}),
    "PrismDatabasePoolWaitHigh": dict(
        series=histogram("qbit_prism_database_pool_acquire_seconds", 1, "0.1", "2.5", result="failure")),
    "PrismRuntimeLagHigh": dict(
        series=[("qbit_prism_runtime_lag_seconds", {}, gauge(3)),
                ("qbit_prism_runtime_poll_lag_seconds", {"task": "refresh"}, gauge(0)),
                ("qbit_prism_runtime_task_stalled", {"task": "refresh"}, gauge(0))]),
    "PrismAcceptedRevisionWorkPendingCritical": dict(
        series=[("qbit_prism_accepted_block_revision_work_pending_seconds", {}, gauge(400)),
                ("qbit_prism_authorized_clients", {}, gauge(1))],
        clear={"qbit_prism_accepted_block_revision_work_pending_seconds": 0}),
    "PrismAcceptedBlockUnlanded": dict(
        series=[("qbit_prism_accepted_block_unlanded_seconds", {}, gauge(2000))],
        clear={"qbit_prism_accepted_block_unlanded_seconds": 0}),
}


def series_name(metric, labels):
    return metric + "{" + ",".join(f'{key}="{value}"' for key, value in sorted(labels.items())) + "}"


def number(value):
    return str(int(value)) if float(value).is_integer() else repr(float(value))


def encode(samples):
    """promtool's notation for one sample a second: a number, "stale", or None for no sample."""
    tokens, index = [], 0
    while index < len(samples):
        if samples[index] is None:
            end = index
            while end < len(samples) and samples[end] is None:
                end += 1
            tokens.append("_" if end - index == 1 else f"_x{end - index}")
            index = end
        else:
            tokens.append(samples[index] if isinstance(samples[index], str) else number(samples[index]))
            index += 1
    return " ".join(tokens)


def frontend_rows(instance, rows, until, *, failed=(), stop=None, changes=None, change_at=None):
    """One frontend scraped every SCRAPE_SECONDS from 0 to until.

    failed: scrape times that fail; stop: the last successful scrape, after
    which every scrape fails; changes: readings that replace the firing ones
    from change_at on.
    """
    rows = [("up", {}, gauge(1)), ("qbit_prism_metrics_snapshot_available", {}, gauge(1)),
            ("qbit_prism_metrics_snapshot_stale", {}, gauge(0))] + list(rows)
    out = {}
    for metric, labels, value in rows:
        samples, succeeded = [], True
        for second in range(until + 1):
            if second % SCRAPE_SECONDS:
                samples.append(None)
                continue
            fails = second in failed or (stop is not None and second > stop)
            if metric == "up":
                samples.append(0 if fails else 1)
            elif fails:
                # Prometheus marks a series stale once, at the first failed scrape.
                samples.append("stale" if succeeded else None)
            elif changes and change_at is not None and second >= change_at and metric in changes:
                samples.append(changes[metric])
            else:
                samples.append(value(second))
            succeeded = not fails
        out[series_name(metric, dict(IDENTITY, instance=instance, **labels))] = encode(samples)
    return out


def duration(text):
    match = re.fullmatch(r"(?:(\d+)m)?(?:(\d+)s)?", text)
    return int(match.group(1) or 0) * 60 + int(match.group(2) or 0)


def slot(second):
    """The first scrape at or after second."""
    return -(-second // SCRAPE_SECONDS) * SCRAPE_SECONDS


def at(second):
    return f"{second}s"


def suppressors(expr, spec):
    """Readings a frontend publishes that close this rule's gates: a stale or unpublished snapshot, an unavailable collector."""
    found = {}
    if "qbit_prism_metrics_snapshot_stale{" in expr:
        found["a stale snapshot"] = {"qbit_prism_metrics_snapshot_stale": 1}
    if "qbit_prism_metrics_snapshot_available{" in expr:
        found["an unpublished snapshot"] = {"qbit_prism_metrics_snapshot_available": 0}
    for metric, labels, value in spec["series"]:
        if metric == "qbit_prism_collector_available" and value(0) == 1:
            found[f"an unavailable {labels['collector']} collector"] = {metric: 0}
    return found


def rule_tests(title, dwell_text, expr):
    """The regressions (which a rule that loses its series on a failed scrape fails) and the bounds, for one rule."""
    spec = SPECS[title]
    dwell = duration(dwell_text)
    alert = spec.get("aggregate")
    labels = alert if alert is not None else dict(IDENTITY, instance="one", **spec.get("labels", {}))
    present = f"count(({expr}) > 0)"

    def test(name, rows, until, alerts=(), exprs=()):
        return {"name": f"{title}: {name}", "interval": "1s",
                "input_series": [{"series": key, "values": value} for key, value in rows.items()],
                "alert_rule_test": [{"eval_time": at(second), "alertname": title,
                                     "exp_alerts": [{"exp_labels": labels}] if firing else []}
                                    for second, firing in alerts],
                "promql_expr_test": [{"expr": present, "eval_time": at(second),
                                      "exp_samples": [{"labels": "{}", "value": 1}] if shown else []}
                                     for second, shown in exprs]}

    def one(until, **kwargs):
        return frontend_rows("one", spec["series"], until, **kwargs)

    regressions, bounds = [], []
    fired = slot(FIRST + dwell + SCRAPE_SECONDS)
    end = fired + 2 * SCRAPE_SECONDS
    if dwell:
        # A dwell that the failure restarted would end one scrape and one
        # dwell after it, past the evaluation that expects the alert.
        middle = slot(FIRST + dwell // 2)
        regressions.append(test("a failed scrape inside the dwell does not restart it",
                                one(end, failed={middle}), end, alerts=[(FIRST + dwell + 5, True)]))
        regressions.append(test("two failed scrapes in a row inside the dwell do not restart it",
                                one(end, failed={middle, middle + SCRAPE_SECONDS}), end,
                                alerts=[(FIRST + dwell + 5, True)]))
    regressions.append(test("a failed scrape while it fires does not resolve it",
                            one(end, failed={fired}), end, alerts=[(fired, True), (fired + 5, True)]))
    if "peer" in spec:
        peer_rows, failing = spec["peer"]
        rows = {}
        for instance, frontend_series in [("one", spec["series"]), ("two", peer_rows)]:
            rows.update(frontend_rows(instance, frontend_series, end,
                                      failed={fired} if instance == failing else ()))
        regressions.append(test(f"a failed scrape of frontend {failing} of two while it fires does not resolve it",
                                rows, end, alerts=[(fired, True), (fired + 5, True)]))
    # Scrapes stop after `fired`: the last reading counts for one minute and no longer.
    stop_end = fired + 2 * 60
    bounds.append(test("a frontend whose scrapes stop counts for one minute after its last successful scrape",
                       one(stop_end, stop=fired), stop_end, exprs=[(fired + 59, True), (fired + 60, False)]))
    for name, readings in suppressors(expr, spec).items():
        bounds.append(test(f"{name} published just before a failed scrape keeps it suppressed",
                           one(end, failed={fired + SCRAPE_SECONDS}, changes=readings, change_at=fired), end,
                           exprs=[(fired, False), (fired + SCRAPE_SECONDS, False),
                                  (fired + SCRAPE_SECONDS + 5, False)]))
    if "clear" in spec:
        bounds.append(test("a reading that clears it just before a failed scrape keeps it clear",
                           one(end, failed={fired + SCRAPE_SECONDS}, changes=spec["clear"], change_at=fired), end,
                           exprs=[(fired - 5, True), (fired, False), (fired + SCRAPE_SECONDS, False),
                                  (fired + SCRAPE_SECONDS + 5, False)]))
    return regressions, bounds


def write_suite(directory, rule, expr, tests):
    """One rules file and one test file per rule, so each test evaluates only its own rule."""
    stem = re.sub(r"[^A-Za-z0-9]+", "-", rule["title"]).strip("-").lower()
    rules_path, tests_path = directory / f"{stem}-rules.yml", directory / f"{stem}-tests.yml"
    # JSON is valid YAML; no Python YAML dependency is needed by this check.
    rules_path.write_text(json.dumps({"groups": [{"name": "failed-scrape-" + stem, "rules": [
        {"alert": rule["title"], "expr": f"({expr}) > 0", "for": rule["for"]}]}]}))
    tests_path.write_text(json.dumps({"rule_files": [str(rules_path)], "evaluation_interval": "1s",
                                      "tests": tests}))
    return rules_path, tests_path


def failed_names(output):
    return set(re.findall(r"^\s*name: (.*),$", output, re.M))


def in_one_process(promtool):
    """`promtool test rules` over every file in one process, as (files, exit status, output) per process."""
    def test_rules(paths):
        result = subprocess.run([promtool, "test", "rules", *map(str, paths)], capture_output=True, text=True)
        return [(paths, result.returncode, result.stdout + result.stderr)]
    return test_rules


def check_failed_scrape_scenarios(promtool, directory, rules, test_rules=None):
    """Run every rule's regressions and bounds, then each negative control.

    test_rules runs `promtool test rules` over the test files it is given and
    returns (files, exit status, output) for each process it used; without
    one, a single process runs them all.
    Returns the number of scenarios run and of negative-control runs that failed as required.
    """
    test_rules = test_rules or in_one_process(promtool)

    def run(paths):
        results = test_rules(paths)
        # A file that no process was given has not passed.
        assert sorted(str(path) for files, _, _ in results for path in files) == sorted(map(str, paths)), (
            "the failed-scrape test files were not each run once")
        return results

    by_title = {rule["title"]: rule for rule in rules}
    assert set(SPECS) == set(SCRAPE_CARRIED_TITLES) <= set(by_title), sorted(set(SPECS) ^ set(SCRAPE_CARRIED_TITLES))
    directory.mkdir(parents=True, exist_ok=True)
    carried = {title: by_title[title]["expr"].replace("__NETWORK__", "mainnet") for title in SCRAPE_CARRIED_TITLES}
    suites, count = [], 0
    for title in SCRAPE_CARRIED_TITLES:
        regressions, bounds = rule_tests(title, by_title[title]["for"], carried[title])
        suites.append(write_suite(directory, by_title[title], carried[title], regressions + bounds))
        count += len(regressions) + len(bounds)
    subprocess.run([promtool, "check", "rules", *(str(rules) for rules, _ in suites)],
                   check=True, stdout=subprocess.DEVNULL)
    failures = [output for _, returncode, output in run([tests for _, tests in suites]) if returncode != 0]
    assert not failures, "failed-scrape scenarios failed:\n" + "\n".join(failures)
    controls = 0
    for index, (variant, transform) in enumerate(VARIANTS.items()):
        control = directory / f"control-{index}"
        control.mkdir()
        expected = {}
        for title in SCRAPE_CARRIED_TITLES:
            expr = transform(carried[title])
            regressions, _ = rule_tests(title, by_title[title]["for"], expr)
            path = write_suite(control, by_title[title], expr, regressions)[1]
            # A variant that leaves this rule's expression as it is must pass.
            expected[path] = {test["name"] for test in regressions} if expr != carried[title] else set()
        required = set().union(*expected.values())
        controls += len(required)
        exact, missing, unexpected, outputs = True, set(), set(), []
        for files, returncode, output in run(list(expected)):
            wanted = set().union(*(expected[path] for path in files))
            failed = failed_names(output)
            missing |= wanted - failed
            unexpected |= failed - wanted
            outputs.append(output)
            # Each process fails if and only if a rule it was given differs,
            # on those regressions alone and because the alert was absent.
            exact = exact and returncode == (1 if wanted else 0) and failed == wanted and (
                not wanted or re.search(r"got:\s*\[\]", output) is not None)
        assert required and exact, (
            f"the regressions {variant} did not fail exactly where the expressions differ: "
            f"expected failures missing {sorted(missing)}, unexpected {sorted(unexpected)}\n" + "\n".join(outputs))
        print(f"Rules {variant} fail {len(required)} of the failed-scrape regressions, as expected")
    return count, controls


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--promtool", default=shutil.which("promtool"))
    args = parser.parse_args()
    if not args.promtool:
        parser.error("install promtool or pass --promtool /path/to/promtool")
    rules = json.loads((ROOT / "docs/prism-native-alert-rules.json").read_text())["rules"]
    with tempfile.TemporaryDirectory(prefix="prism-failed-scrape-") as directory:
        count, controls = check_failed_scrape_scenarios(args.promtool, Path(directory), rules)
    print(f"{count} failed-scrape scenarios passed; {controls} negative-control runs failed where expected")


if __name__ == "__main__":
    main()
