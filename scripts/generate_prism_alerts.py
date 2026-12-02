#!/usr/bin/env python3
"""Render the generated native rules (revision-work, payout-revision listener, append-slot queue and held block submission), the scrape carry of every rule quiet on no data (#909), migration tables and a review-only qbit-tools patch from the frozen snapshot."""

import argparse
import collections
import difflib
import functools
import hashlib
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
START = "<!-- generated-migration:start -->"
END = "<!-- generated-migration:end -->"


def load(path):
    return json.loads((ROOT / path).read_text())


def specification_digest():
    # Include the source inputs and the generator/fixture contract itself.  A
    # stale generator or deployment manifest must invalidate the checked-in
    # patch just as surely as a changed rule specification.
    return hashlib.sha256(b"".join((ROOT / path).read_bytes() for path in [
        "docs/prism-native-alert-rules.json", "docs/prism-postgres-alert-rules.json",
        "docs/prism-postgres-exporter-queries.yaml", "docs/prism-alert-migration.json",
        "tests/fixtures/prism-deployed-alerts.json", "scripts/generate_prism_alerts.py",
    ])).hexdigest()


# #758: the revision-work rules' miner gates come from here, so the warnings
# and their critical twin cannot drift apart.
TARGET = 'job="qbit-prism",network="__NETWORK__"'
TARGETS = "on(job, instance, network)"
# Longer than the critical's 307-second floor plus its one-minute dwell, so a
# stall that drives every miner away before it pages still warns for minutes;
# a backup that has been idle longer stays quiet. The rule texts say it too.
MINER_WINDOW_MINUTES = 15
MINER_WINDOW = f"{MINER_WINDOW_MINUTES}m"
REVISION_WORK_PREFIX = ("Acceptance is observed locally; completion requires an actual successful "
                        "mining.notify write at the post-landing revision. ")


def prism(name):
    return name + "{" + TARGET + "}"


def miners_now():
    """At least one authorized miner on the reporting frontend now."""
    return f"({prism('qbit_prism_authorized_clients')} > 0)"


def miners_recently():
    """At least one authorized miner on the reporting frontend within MINER_WINDOW."""
    return f"(max_over_time({prism('qbit_prism_authorized_clients')}[{MINER_WINDOW}]) > 0)"


def miner_gated(term):
    # The term where the frontend served miners recently, else a present zero,
    # so the rule's missing-series fallbacks still key on the term's presence.
    return f"(({term} and {TARGETS} {miners_recently()}) or {TARGETS} (0 * {term}))"


# #843: a frontend whose payout-revision listener (#752, #816) stays down. The
# dwell and the scrape interval it is counted in are stated in the rule text.
LISTENER_TITLE = "PrismPayoutRevisionListenerDown"
LISTENER_DOWN_MINUTES = 10
SCRAPE_SECONDS = 15
# #869: the smoothing windows ride over a failed scrape, which would otherwise
# restart the dwell (#666), and carry a frontend's last reading after its
# scrapes stop until PrismMetricsEndpointDown has fired for it, so a warning
# that is firing or dwelling is never dropped before that alert owns the
# frontend. That alert's first pending evaluation comes up to a scrape
# interval, a scrape timeout and an evaluation interval after the last
# successful scrape, and it fires one dwell later, while a range selector
# drops a sample exactly one window old: a window equal to its dwell ends up
# to a scrape interval and a timeout too early. The window is its dwell plus
# one evaluation interval of the standard group both rules are evaluated in
# (qbit-tools' qbit_monitoring_stack_grafana_alert_standard_evaluation_interval,
# 1m by default). While that interval divides the dwell and both rules are
# evaluated on the same tick (no within-group jitter), the margin needed is a
# scrape interval plus its timeout whatever the interval: the minute covers
# the 15-second scrape interval and any timeout Prometheus allows (at most the
# interval), with 30 seconds to spare for ingestion and query lag.
ENDPOINT_TITLE = "PrismMetricsEndpointDown"
STANDARD_EVALUATION_MINUTES = 1
# #903: a rule that pages is provisioned in the paging group, evaluated every
# qbit_monitoring_stack_grafana_alert_paging_evaluation_interval, qbit-tools'
# default of 30 seconds, copied here as the standard interval is above (the
# pinned snapshot's templates name both variables, not their values). Its
# ticks are not the standard group's: Grafana 11.5, qbit-tools' image, offsets
# each group's schedule by a hash of the group's name and folder, in whole
# 10-second scheduler ticks, unless [unified_alerting] disable_jitter is set,
# which qbit-tools does not set. So the paging evaluation at which a page
# that hands a frontend over to PrismMetricsEndpointDown resolves need not
# line up with the standard one at which that alert fires, and with the
# listener rule's carry alone the margin left for a scrape interval, its
# timeout and any ingestion or query lag shrinks from the standard interval
# to one scheduler tick, less than the scrape interval itself. One more
# paging interval in the window keeps that margin at the paging interval plus
# one scheduler tick (40 seconds) whatever the two groups' offsets, while the
# standard interval divides the dwell: the 15-second scrape interval with
# Prometheus's default 10-second timeout takes 25. submission_held_rule
# refuses constants for which that no longer holds.
PAGING_EVALUATION_SECONDS = 30
GRAFANA_TICK_SECONDS = 10
DEFAULT_SCRAPE_TIMEOUT_SECONDS = 10


@functools.cache
def endpoint_dwell_minutes():
    """PrismMetricsEndpointDown's dwell, from its authored rule (the generator never rewrites it)."""
    found = [rule for rule in load("docs/prism-native-alert-rules.json")["rules"] if rule["title"] == ENDPOINT_TITLE]
    if len(found) != 1:
        raise SystemExit(f"docs/prism-native-alert-rules.json has {len(found)} rules titled {ENDPOINT_TITLE}, not one")
    [endpoint] = found
    match = re.fullmatch(r"(\d+)m", endpoint["for"])
    if not match:
        raise SystemExit(f"{ENDPOINT_TITLE}'s dwell {endpoint['for']!r} is not whole minutes")
    return int(match.group(1))


def endpoint_carry_minutes():
    """How long the listener rule carries a reading after scrapes stop (#869); a paging rule adds a paging interval."""
    return endpoint_dwell_minutes() + STANDARD_EVALUATION_MINUTES


def listener_down():
    """1 where the listener is down, or a scraped frontend does not report it, on a frontend with a recent miner."""
    listener = prism("qbit_prism_payout_revision_listener_up")
    up = prism("up")
    smoothing = endpoint_carry_minutes()
    down = f"(last_over_time({listener}[{smoothing}m]) == bool 0)"
    # Present from startup on every frontend since #834, so a scraped target
    # without it runs an older image: unknown, which is not healthy.
    unreported = f"(max_over_time({up}[{smoothing}m]) == bool 1)"
    return miner_gated(f"({down} or {TARGETS} {unreported})")


def listener_basis():
    dwell, window = LISTENER_DOWN_MINUTES, MINER_WINDOW_MINUTES
    smoothing, endpoint = endpoint_carry_minutes(), endpoint_dwell_minutes()
    return (
        f"This frontend's payout-revision listener (#752) has not held its LISTEN for {dwell} minutes while it "
        "served miners (#843). While qbit_prism_payout_revision_listener_up reads 0, the frontend republishes after "
        "most announced same-tip payout revision bumps, such as another frontend's block confirmation, only at its "
        "next poll (a PRISM_BLOCKPOLL_SECONDS tick or a blockwait return), so until then its miners' shares on work at "
        "the superseded revision are refused stale-job "
        "(qbit_prism_stale_job_rejections_total{cause=\"payout_revision\"}), and a block found on that work is kept "
        "only as far as block capture (#478) allows. That is every frontend's exposure before #752, so this warns "
        "and never pages. "
        f"Counts only on a frontend that has had an authorized miner within the last {window} minutes, the "
        "revision-work warnings' gate (#758): an idle standby's listener costs no miner anything, and when miners "
        f"fail over to a frontend whose listener is down, the {dwell}-minute dwell starts as they arrive; a miner "
        "count absent for the whole window closes the gate, and after a restart it still counts the previous "
        "process's miners for the window. A scraped frontend that does not export the gauge, an "
        "image from before #834, counts as down under the same gate and dwell: its listener's state is unknown, not "
        f"healthy. Why {dwell} minutes: the listener waits at most 5 seconds between attempts, so it is back within "
        "seconds of the database answering and an ordinary reconnect reads 0 for a scrape or two, while a "
        "database that keeps refusing the listener's connection, for example with max_connections not raised by the "
        f"one more connection each frontend needs, holds it at 0 for good. {dwell * 60 // SCRAPE_SECONDS} consecutive "
        f"{SCRAPE_SECONDS}-second scrapes leave no reconnect behind, and an outage of the database itself pages "
        "PrismDatabaseUnavailable after two minutes, so a short one does not warn here as well. The "
        f"{smoothing}-minute windows ride over a failed scrape, which would otherwise restart the dwell, and carry "
        f"the last reading for {smoothing} minutes from the last successful scrape, {ENDPOINT_TITLE}'s "
        f"{endpoint}-minute dwell and one {STANDARD_EVALUATION_MINUTES}-minute evaluation interval (#869), so a "
        "frontend whose scrapes fail while "
        f"this warns or dwells keeps warning or dwelling until {ENDPOINT_TITLE} fires for it, while a scrape "
        f"interval and its timeout stay within that {STANDARD_EVALUATION_MINUTES}-minute margin, the evaluation "
        "interval divides the dwell and both rules evaluate on one tick; a scrape that keeps "
        f"failing is {ENDPOINT_TITLE}'s. Each evaluation reads the latest scrape, and one that finds the "
        "LISTEN holding restarts the dwell, so a listener that keeps reconnecting and dropping can warn late or not "
        "at all; its WARN lines show it. "
        "Not this rule's: a LISTEN that holds but hears nothing, as through a transaction-pooling proxy, reads 1; "
        "compare qbit_prism_payout_revision_announcements_heard_total across the node's frontends. No-data and "
        "evaluation errors are OK because PrismMetricsNoData and PrismMetricsEndpointDown own a missing target. "
        "Provisional, measure in #291."
    )


def native_rules():
    """Generate the revision-work, listener, append-slot and held-submission rules; the rest is authored in the file."""
    spec = load("docs/prism-native-alert-rules.json")
    assert spec["network_placeholder"] == "__NETWORK__"
    pending = prism("qbit_prism_accepted_block_revision_work_pending_seconds")
    unknown = prism("qbit_prism_accepted_block_revision_work_tracking_unknown")
    up = prism("up")
    configured = f"or {TARGETS} (0 * {up} + 1)"
    expressions = {
        "PrismAcceptedRevisionWorkPending":
            f"clamp_max(({miner_gated(f'({pending} > bool 1)')} {configured}) + {TARGETS} ({up} == bool 0), 1)",
        "PrismAcceptedRevisionWorkTrackingUnknown":
            f"clamp_max({miner_gated(f'({pending} < bool 0)')} + {TARGETS} "
            f"({miner_gated(f'({unknown} > bool 0)')} {configured}), 1)",
        "PrismAcceptedRevisionWorkPendingCritical":
            f"(({pending} >= bool 307) and {TARGETS} ({pending} >= 0)) "
            f"and {TARGETS} {miners_now()} and {TARGETS} ({up} == 1)",
    }
    window = f"{MINER_WINDOW_MINUTES} minutes"
    bases = {
        "PrismAcceptedRevisionWorkPending":
            "Provisional warning at more than one second, with no additional dwell: the #275 budget is a target, "
            "not a measured production percentile; measure in #291. Missing series on a configured target and "
            f"failed scrapes also warn. Counts only on a frontend that has had an authorized miner within the last {window} "
            "(#758): a frontend with no miners has no mining.notify write that can close its wait, so a long-idle "
            "backup frontend would otherwise warn after every pool block, while a stall that drives every miner away "
            f"keeps warning here for {window} after the last one leaves, after the critical rule, gated on miners now, "
            "has resolved. The missing-series and failed-scrape warnings are not gated; a miner count absent for the "
            "whole window closes the gate, as an absent count does for the critical rule. Unknown tracking (a -1 age, "
            "the tracking-unknown gauge, or a missing unknown gauge) is owned by PrismAcceptedRevisionWorkTrackingUnknown, "
            "which dwells so a single failed refresh does not warn (#493); a known pending age beside unknown tracking "
            "still warns here and remains eligible for the critical rule. An offer the node accepted but has not reported "
            "active is an unlanded acceptance, excluded from this age and owned by PrismAcceptedBlockUnlanded (#493).",
        "PrismAcceptedRevisionWorkTrackingUnknown":
            "Unknown or incomplete local landing tracking (#493 point 7): the pending age is -1 (no known wait remains "
            "but tracking is unknown), the tracking-unknown gauge is one beside any known age, or the unknown gauge is "
            "missing on a configured target during a mixed-version rollout. The -1 age and the tracking-unknown gauge "
            f"count only on a frontend that has had an authorized miner within the last {window}, the pending warning's "
            "gate (#758). When this frontend cannot know the first revision that includes a block's landing, a committed "
            "revision proven to include it ends the unknown wait at the first eligible write at or above it, without a "
            "sample (#758): any local settlement that found the block already confirmed proves its own revision, and a "
            "first confirmation that committed without a bump (the fatal early return) proves only the revisions after "
            "it. A serving frontend so clears the wait at its next such write; a long-idle backup keeps it, quietly, "
            "until a miner receives work, or, when no authorized miner was connected at any instant since the block's "
            "acceptance, until the block matures, when the wait is closed without a sample "
            "(#820). The missing-gauge warning is not gated. Two-minute dwell: a failed template "
            "refresh marks tracking unknown only until the next successful refresh, one poll interval later (two seconds "
            "by default), so a single transient refresh error cannot span the eight consecutive 15-second scrapes this "
            "dwell requires, while a lost or cancelled settlement COMMIT reply persists until a later settlement of the "
            "block proves a covering revision and this frontend writes at it, and an unsettled orphan verdict, "
            "bounded-tracking saturation and lost ordering history persist until terminal evidence or restart; all still "
            "warn. No-data and evaluation errors alert so a missing measurement stays visible after the same dwell. "
            "Non-paging: the critical rule owns known stalls and gates out unknown ages itself; the pending warning owns "
            "the no-dwell budget signal. Measure the dwell in #291.",
        "PrismAcceptedRevisionWorkPendingCritical":
            "Provisional critical floor of 307 seconds comes from the #413 incident duration, not an early-warning result. "
            "Gates (#493): the age must be known (not -1), the target scraped, and at least one authorized miner on the "
            "reporting frontend, because a frontend with no connected miners has no mining.notify write that can close "
            "its wait and would otherwise page after every pool block. The pending gauge is a live overlay rendered on "
            "every scrape, so it is not gated on the metrics snapshot: a database-pool stall that also stalls the health "
            "publisher must still page. The miner count is a snapshot family and may be a few refresh intervals old while "
            "the snapshot is stale; a false page on a frontend whose miners left inside that window is accepted in exchange "
            "for never missing a real stall. If every miner leaves a frontend during a stall, this page resolves and "
            "nothing else pages for that frontend: the coverage rules cannot fire with zero authorized clients and the "
            "connected-clients rule is a cluster-wide non-paging warning; the pending warning keeps reporting the age "
            f"for {window} after the last miner leaves (#758), and both report it again once a miner reconnects. "
            "One-minute dwell: the gauge is monotonic during a stall, so the dwell only absorbs a brief gate gap and stays "
            "well under the five-minute hold that delayed #413. No-data and evaluation errors are OK: the warning rules "
            "own missing or unknown measurements. The floor and dwell are literals in this specification, not deployment "
            "variables. A lost race on the offering frontend never counts here (#493 point 1): an offer the node accepted "
            "without an active-chain observation is an unlanded acceptance, excluded from the known pending age until an "
            "active-chain observation lands it or its orphan is proven, and reported by accepted_block_unlanded_seconds "
            "and PrismAcceptedBlockUnlanded instead. Measure thresholds and scrape/evaluation delay in #291; no "
            "operational deployment is claimed.",
    }
    rules = [rule for rule in spec["rules"] if rule["title"] in expressions]
    assert len(rules) == len(expressions)
    for rule in rules:
        rule["expr"] = expressions[rule["title"]]
        rule["basis"] = bases[rule["title"]]
        rule["description"] = REVISION_WORK_PREFIX + bases[rule["title"]]
    # #843: the listener rule's dwell is stated in its text, so both come from
    # one constant; it carries no revision-work prefix.
    [listener] = [rule for rule in spec["rules"] if rule["title"] == LISTENER_TITLE]
    listener["expr"], listener["for"] = listener_down(), f"{LISTENER_DOWN_MINUTES}m"
    listener["basis"] = listener["description"] = listener_basis()
    admission_wait_rule(spec)
    submission_held_rule(spec)
    scrape_carry_rules(spec)
    return spec


# #844: the append-slot queue, from the admission stage of #829's stage
# histogram. The dwell is twice the window, so one landing's queue, which
# leaves the window five minutes after it formed, never warns on its own.
ADMISSION_TITLE = "PrismShareAppendAdmissionWaitHigh"
ADMISSION_P99_SECONDS = 1
ADMISSION_WINDOW = "5m"
ADMISSION_MINIMUM = 100
ADMISSION_FOR = "10m"


def admission_wait_rule(spec):
    """Generate the append-slot queue warning's expression, dwell and texts."""
    (rule,) = [rule for rule in spec["rules"] if rule["title"] == ADMISSION_TITLE]
    stage = "qbit_prism_share_append_stage_seconds"
    selector = "{" + TARGET + ',stage="admission"}'
    by = "(job, instance, network)"
    p99 = (f"histogram_quantile(0.99, sum by (job, instance, network, le) "
           f"(rate({stage}_bucket{selector}[{ADMISSION_WINDOW}])))")
    flowing = f"sum by {by} (increase({stage}_count{selector}[{ADMISSION_WINDOW}]))"
    # A failed scrape writes staleness markers, so instant gauges would drop
    # the series for an evaluation; in Grafana 11.5, when no other frontend
    # has a series, that evaluation is NoData, which alertingNoDataErrorExecution
    # applies to every state with noDataState OK, restarting the dwell. The
    # gate carries each gauge's last value for one evaluation interval: enough
    # to ride over one failed scrape, or two in a row at 15-second scrapes,
    # while a reading of unknown freshness never counts as fresh for longer.
    # Unlike the listener rule it does not bridge to PrismMetricsEndpointDown.
    carry = STANDARD_EVALUATION_MINUTES
    snapshot = (f"(last_over_time({prism('qbit_prism_metrics_snapshot_available')}[{carry}m]) == 1) and on{by} "
                f"(last_over_time({prism('qbit_prism_metrics_snapshot_stale')}[{carry}m]) == 0)")
    rule["expr"] = (f"(({p99} > bool {ADMISSION_P99_SECONDS}) and on{by} ({flowing} >= {ADMISSION_MINIMUM})) "
                    f"and on{by} ({snapshot})")
    rule["for"] = ADMISSION_FOR
    rule["basis"] = (
        f"Admission-wait p99 over {ADMISSION_P99_SECONDS} second, on the ORDER_LOCK hold ladder's one-second "
        f"boundary, from at least {ADMISSION_MINIMUM} admissions in five minutes, for ten minutes. At production's "
        "~50 shares/s (about 25/s on each frontend of the pair) an append holds its slot for a few milliseconds (its call, COMMIT and the connection's release round "
        "trip), so a "
        "wait needs fifteen appends in flight on one frontend, an ORDER_LOCK hold of at least 0.6 s. The load lanes' "
        "clean steady states acknowledge at a p99 of 3-8 ms, while #829's occurrences queued here for seconds "
        "(acknowledgement p99 5.5 s on 10-30 and 6.6 s in #835's run; a 0.96 s repeat stays under). One second is "
        "also PrismShareAckP99High's bound and the load gate's, so the two rules read together say where slow "
        "acknowledgements waited. Ten minutes is twice the window: one landing's queue leaves the window five "
        "minutes after it formed, so a landing never warns on its own (at 25/s it needs a settlement hold over "
        "about 4.6 s even to lift the five-minute p99 over a second, as 2.x.x's 4-5 s block minutes would), while "
        "a queue that persists does. Repeated landings warn when, in every five minutes for ten minutes, their "
        "holds' time beyond about 1.6 s adds up to more than about 3 s, for example a hold over 2.2 s every "
        "minute; #602's R2 budget for those holds is 250 ms, and with arrivals spread evenly a hold under 0.6 s "
        "never fills the fifteen slots. Provisional, measure in #291.")
    rule["description"] = (
        "Share appends on this frontend are queueing for an append slot. A frontend admits at most "
        "PRISM_DATABASE_MAX_CONNECTIONS - 1 share appends at once (15 by default), each from before its pool "
        "checkout until its connection is back in the pool, just after its COMMIT; the rest wait here, in front of "
        "PostgreSQL, where ORDER_LOCK's own wait cannot show them (#829). A queue that persists means appends "
        "finish more slowly than they arrive: read the accepted-share rate, the cluster-wide ORDER_LOCK holds by "
        "holder on every frontend, the append's locked_call and commit stages, the runtime's wake and poll lag, "
        "WAL syncs and checkpoints and pool saturation, as docs/prism-ledger-ops.md's \"Shares queued for an "
        "append slot\" describes. "
        "Every outcome counts, so an append dropped at the share-commit deadline while it queued is counted with "
        "the time it waited. Gated on the snapshot, since the family is served from the cached body: a stale or "
        "unpublished body suppresses it. The gate reads each snapshot gauge's last value in the last "
        f"{carry} minute{'s' if carry != 1 else ''}, one evaluation interval, so a failed scrape, which would "
        "otherwise end the dwell when no other frontend reports this series, does not, while a stale or "
        "unpublished body the frontend publishes ends this frontend's count at the next evaluation (Grafana "
        "resolves an instance missing beside others within two). It does not bridge to "
        f"{ENDPOINT_TITLE} as {LISTENER_TITLE} does: from {carry} minute{'s' if carry != 1 else ''} after a "
        f"frontend's last successful scrape until {ENDPOINT_TITLE} fires, neither covers it, and a scrape outage "
        "that long restarts the dwell, because a snapshot whose freshness cannot be read must not count as "
        "fresh for longer than one evaluation, and a queue on a frontend that cannot be scraped is that "
        "alert's. A frontend without the stage histogram (older than #829's stages) has "
        "no admission series and stays quiet; no-data and evaluation errors are OK because the snapshot and "
        "no-data rules own missing measurements. " + rule["basis"])


# #666: a frontend that holds block submission pages after its dwell.
SUBMISSION_HELD_TITLE = "PrismBlockSubmissionHeld"
SUBMISSION_HELD_FOR = "1m"


def submission_held_carry_seconds():
    """#903: the listener rule's carry and one paging interval, since this page is evaluated in the paging group."""
    return endpoint_carry_minutes() * 60 + PAGING_EVALUATION_SECONDS


def promql_duration(seconds):
    minutes, seconds = divmod(seconds, 60)
    return (f"{minutes}m" if minutes else "") + (f"{seconds}s" if seconds else "")


def spoken_duration(seconds):
    minutes, seconds = divmod(seconds, 60)
    return " ".join(f"{count} {unit}{'' if count == 1 else 's'}"
                    for count, unit in [(minutes, "minute"), (seconds, "second")] if count)


def submission_held():
    """Not 1 where a frontend holds block submission, on a frontend scraped within the carry (#666, #903)."""
    window = promql_duration(submission_held_carry_seconds())
    return (f"(last_over_time({prism('qbit_prism_block_submission_enabled')}[{window}]) != bool 1) "
            f"and {TARGETS} (max_over_time({prism('up')}[{window}]) == 1)")


def submission_held_rule(spec):
    """Generate the held-submission page's expression, dwell and the texts that state its windows."""
    (rule,) = [rule for rule in spec["rules"] if rule["title"] == SUBMISSION_HELD_TITLE]
    carry, endpoint = spoken_duration(submission_held_carry_seconds()), endpoint_dwell_minutes()
    bound, deployed = PAGING_EVALUATION_SECONDS + GRAFANA_TICK_SECONDS, SCRAPE_SECONDS + DEFAULT_SCRAPE_TIMEOUT_SECONDS
    # #903: the bound the texts state holds only while the endpoint alert
    # fires on a standard tick one dwell after it went pending, both groups
    # run on Grafana's scheduler ticks, and the deployed scrape fits in it.
    standard = STANDARD_EVALUATION_MINUTES * 60
    if (endpoint * 60) % standard or standard % GRAFANA_TICK_SECONDS or PAGING_EVALUATION_SECONDS % GRAFANA_TICK_SECONDS:
        raise SystemExit(f"{SUBMISSION_HELD_TITLE}'s hand-off needs the standard interval to divide {ENDPOINT_TITLE}'s "
                         "dwell and both intervals to be whole scheduler ticks (#903)")
    if deployed > bound:
        raise SystemExit(f"{SUBMISSION_HELD_TITLE}'s hand-off needs the scrape interval and timeout ({deployed}s) "
                         f"within the paging interval plus one scheduler tick ({bound}s) (#903)")
    rule["expr"], rule["for"] = submission_held(), SUBMISSION_HELD_FOR
    # #903: a held frontend whose scrapes stop pages until
    # PrismMetricsEndpointDown, in another group, takes it over.
    carried = (
        f"The windows carry the last reading for {carry} from the last successful scrape: {ENDPOINT_TITLE}'s "
        f"{endpoint}-minute dwell and one {STANDARD_EVALUATION_MINUTES}-minute standard evaluation interval, as "
        f"{LISTENER_TITLE}'s windows do (#869), and one {PAGING_EVALUATION_SECONDS}-second paging evaluation "
        "interval (#903). So a frontend whose scrapes fail while it is held keeps paging, its dwell completing on "
        f"the carried reading, until {ENDPOINT_TITLE} fires for it. The paging interval is there because this rule "
        f"is evaluated in the paging group and {ENDPOINT_TITLE} in the standard group, and Grafana offsets each "
        f"group's schedule in {GRAFANA_TICK_SECONDS}-second scheduler ticks, so the paging evaluation at which the "
        f"page resolves need not line up with the standard one at which {ENDPOINT_TITLE} fires: with "
        f"{LISTENER_TITLE}'s carry alone, the margin could shrink to one tick. Whatever the two offsets, no "
        "evaluation is left uncovered while a scrape interval, its timeout and any ingestion or query lag add up "
        f"to at most {bound} seconds, the paging interval plus one tick, and the standard interval divides the "
        f"dwell: {SCRAPE_SECONDS}-second scrapes with Prometheus's default {DEFAULT_SCRAPE_TIMEOUT_SECONDS}-second "
        f"timeout take {deployed}. The cost: a reading up to {carry} old still pages, and a target removed from "
        f"Prometheus's configuration while held pages for the carry, with no {ENDPOINT_TITLE} for its instance "
        "after it.")
    # The paging description keeps the derivation out of the way of the
    # silence and remedy guidance; basis, the migration table and the runbook
    # carry it.
    carried_briefly = (
        f"The windows carry the last reading for {carry} from the last successful scrape, so a frontend whose "
        f"scrapes fail while it is held keeps paging, its dwell completing on the carried reading, until "
        f"{ENDPOINT_TITLE} fires for it (#903): a reading up to {carry} old can page, and a held target removed "
        "from Prometheus's configuration pages for the carry. A page that resolves while "
        f"{ENDPOINT_TITLE} fires for the same instance does not mean the hold was cleared. The window, the "
        f"{bound}-second bound on scrape interval, timeout and lag it needs, and its cost are in "
        "docs/prism-ledger-ops.md, block submission kill switch for rehearsals.")
    rule["basis"] = (
        "qbit_prism_block_submission_enabled is 1 while a frontend offers found blocks, 0 while "
        "PRISM_BLOCK_SUBMIT_ENABLED or the cluster's hold holds them, and -1 while the switch is on but the "
        "frontend has not read the hold (#661, #664); a production frontend must never hold "
        "(docs/mainnet-deployment.md go-live checks). The switch is fixed at process start and the hold changes "
        "only by an operator command; -1 shows only until a frontend first reads the hold, which the one-minute "
        "dwell covers after a restart. A later failed read keeps the last value read, so a database outage does "
        "not page here, and the windows ride over a failed scrape, which would otherwise restart the dwell. "
        f"{carried} #666.")
    rule["description"] = (
        "This frontend holds block submission: its PRISM_BLOCK_SUBMIT_ENABLED is off (#661, the #291 rehearsal "
        "kill switch), or the cluster's block submission hold is set in the ledger (#664, qbit-prism-server "
        "submission-hold set), so it offers no block it finds to its node's submitblock and sends no CTV fanout. "
        "Its found blocks wait in the shared candidate outbox: a peer frontend that still submits offers them, and "
        "when every frontend is held, as under the cluster hold, none is offered. This rule pages a minute after a "
        "frontend is held, independently of whether it has found a block; the candidate rules page only once a "
        "found block has waited (PrismBlockCandidateOldestPendingCritical: an age of 60 seconds, then a "
        "three-minute dwell). A frontend that cannot yet show that it submits pages too (-1): its switch is on but "
        "it has not read the cluster's hold yet. A later failed read keeps the last one, so a database outage does "
        "not page here. The gauge is rendered at scrape time from the frontend's last health publication, so the "
        f"rule reads its last sample in the past {carry} and is gated on a successful scrape in that "
        "window rather than on a fresh snapshot: a held frontend keeps paging through a stale snapshot or an "
        f"occasional failed scrape. {carried_briefly} A missing endpoint, no data and evaluation errors are OK, because "
        f"{ENDPOINT_TITLE} and PrismMetricsNoData own them, and an image older than #661 exports no series. A "
        "rehearsal against the production network holds its frontends on purpose: scrape them under another job "
        "or network, or silence this rule with matchers on the rehearsal frontends' instance labels, never on the "
        "alert name alone, which would also hide a production frontend left held (docs/prism-ledger-ops.md, block "
        "submission kill switch for rehearsals). Remedy: when qbit-prism-server submission-hold show reports "
        "\"held\": true, clear the hold with submission-hold clear --reason once the cutover is verified "
        "(docs/prism-ledger-ops.md, holding the whole cluster); otherwise unset PRISM_BLOCK_SUBMIT_ENABLED or set "
        "it to 1, restart the frontend, and confirm check-config prints no block submission WARNING. #666, #664.")


# #909: a failed scrape writes up=0 and staleness markers for every other
# series of its target, so until the next successful scrape an instant
# selector has no sample for that frontend. In Grafana 11.5 (qbit-tools'
# image) an evaluation in that gap is NoData when the frontend is the rule's
# only series, as a single frontend, a miner-gated rule on a pair whose
# backup has no miners and a cluster-wide sum always are, and
# alertingNoDataErrorExecution applies NoData to every state of the rule:
# with noDataState OK a pending dwell restarts and a firing alert resolves.
# So no rule quiet on no data reads a qbit-prism target series at an
# instant. These rules read each over one standard evaluation interval, as
# #907's append-slot gate does: a gauge as its last sample, and up as a
# successful scrape, since a failed scrape writes up=0 rather than a
# staleness marker. A reading the frontend publishes, a cleared condition, a
# stale or unpublished snapshot or an unavailable collector, is the last
# sample and counts at the next evaluation. They do not bridge to
# PrismMetricsEndpointDown as PrismPayoutRevisionListenerDown (#869) and
# PrismBlockSubmissionHeld (#903) do: a reading whose freshness cannot be
# read counts for one evaluation interval at most.
SCRAPE_CARRIED_TITLES = (
    # The 22 snapshot-gated rules #909 names.
    "PRISM Connected Clients", "PrismShareAckP99High", "PrismLandingAckP99Slow", "PrismLandingAckP99High",
    "PrismPoolResubmissionRejectRatioHigh", "PrismTimeToUsableWorkHigh", "PrismCurrentWorkGapHigh",
    "PrismSemanticWorkCoverageLoss", "PrismSemanticWorkCoverageLossCritical", "PrismWorkRefreshStalledCritical",
    "PrismWorkMetricsUnavailable", "PrismBlockCandidateBacklog", "PrismBlockCandidateBacklogCritical",
    "PrismBlockCandidateOldestPending", "PrismBlockCandidateOldestPendingCritical", "PrismBlockCandidateStuck",
    "PrismBlockCandidateLandingFailed", "PrismBlockCandidateLandingFailedCritical",
    "PrismBlockOfferStandbyUnconfirmed", "PrismDatabaseAdvisoryLockWaitHigh",
    "PrismDatabaseAdvisoryLockFailuresCritical", "PrismResidentMemoryHigh",
    # The other rules quiet on no data that read a frontend's series at an instant.
    "PrismDatabaseUnavailable", "PrismDatabasePoolWaitHigh", "PrismRuntimeLagHigh",
    "PrismAcceptedRevisionWorkPendingCritical", "PrismAcceptedBlockUnlanded",
)
# Each carried rule's texts end with a note that starts with this, so a
# regeneration replaces it.
SCRAPE_CARRY_NOTE = "One failed scrape (#909):"
# PromQL's three string quotings.
STRING = r'"(?:[^"\\]|\\.)*"|' + r"'(?:[^'\\]|\\.)*'|`[^`]*`"
QUOTED = re.compile(STRING)
MATCHER = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*(=~|!~|!=|=)\s*(" + STRING + ")")
# A selector, its metric named before its braces or by __name__, that no
# range follows. Selectors are read with every quoted string blanked
# (blank_strings), so a brace in a label value is not taken for one.
INSTANT_SELECTOR = re.compile(r"(?<![A-Za-z0-9_:])([A-Za-z_:][A-Za-z0-9_:]*)?\s*\{([^{}]*)\}(?!\s*\[)")
# A metric named without braces, which the checks below cannot read the job of.
BARE_TARGET = re.compile(r"(?<![A-Za-z0-9_:])(qbit_prism_[A-Za-z0-9_:]*|up)(?![A-Za-z0-9_:])(?!\s*[{(])")
# What scrape_carried writes, read back so a regeneration replaces it.
CARRIED_SELECTOR = re.compile(r"(last_over_time|max_over_time)\(\s*(([A-Za-z_:][A-Za-z0-9_:]*)?\s*\{([^{}]*)\})"
                              r"\s*\[([^\]]*)\]\s*\)")
# A carry the rule's own text could already hold.
OVER_TIME_SELECTOR = re.compile(r"(last_over_time|max_over_time)\(\s*([A-Za-z_:][A-Za-z0-9_:]*)?\s*\{([^{}]*)\}")
# Calls that would read the carry's window rather than the sample.
WINDOW_READERS = re.compile(r"\b(absent|absent_over_time|timestamp)\s*\(", re.I)
TargetSelector = collections.namedtuple("TargetSelector", "start end text metric")


def scrape_carry_window():
    """#909: the carry, one standard evaluation interval."""
    return promql_duration(STANDARD_EVALUATION_MINUTES * 60)


def duration_seconds(text):
    """A PromQL duration such as 1m or 1m30s in seconds, or None."""
    units = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800, "y": 31536000}
    parts = re.findall(r"(\d+)(ms|s|m|h|d|w|y)", text.strip())
    if not parts or "".join(number + unit for number, unit in parts) != text.strip():
        return None
    return sum(int(number) * units[unit] for number, unit in parts)


def blank_strings(expr):
    """expr with each quoted string's contents blanked, keeping every offset."""
    return QUOTED.sub(lambda match: match.group(0)[0] + "_" * (len(match.group(0)) - 2) + match.group(0)[-1], expr)


def promql_matches(pattern, expr):
    """pattern's matches outside expr's quoted strings: their span and groups, read from expr."""
    for match in pattern.finditer(blank_strings(expr)):
        groups = tuple(None if match.start(index) < 0 else expr[match.start(index):match.end(index)]
                       for index in range(1, pattern.groups + 1))
        yield match.start(), match.end(), groups


def string_value(literal):
    """The value of a PromQL string literal."""
    body = literal[1:-1]
    return body if literal.startswith("`") else body.encode("latin-1", "backslashreplace").decode("unicode_escape")


def selects_prism_target(labels):
    """Whether a selector's matchers can select the coordinator's scrape job: a job matcher that admits
    qbit-prism, none at all, or a job regex Python cannot read (so it is checked rather than skipped)."""
    for label, operator, literal in MATCHER.findall(labels):
        if label == "job":
            value = string_value(literal)
            if operator in ("=", "!="):
                admitted = value == "qbit-prism"
            else:
                try:
                    admitted = re.fullmatch(value, "qbit-prism") is not None
                except re.error:
                    return True
            if admitted != (operator in ("=", "=~")):
                return False
    return True


def selector_metric(name, labels):
    """The metric a selector names, before its braces or as __name__."""
    names = [string_value(literal) for label, operator, literal in MATCHER.findall(labels)
             if label == "__name__" and operator == "="]
    return name or (names[0] if names else None)


def instant_target_selectors(expr):
    """The qbit-prism target selectors in expr that a failed scrape leaves without a sample, and every
    qbit_prism_ or up metric named without braces, whose job cannot be read."""
    found = [TargetSelector(start, end, expr[start:end], selector_metric(name, labels))
             for start, end, (name, labels) in promql_matches(INSTANT_SELECTOR, expr) if selects_prism_target(labels)]
    found += [TargetSelector(start, end, expr[start:end], name)
              for start, end, (name,) in promql_matches(BARE_TARGET, expr)]
    return sorted(found)


def scrape_uncarried(expr, keep=frozenset()):
    """expr without the carry scrape_carried writes, except on the metrics named in keep."""
    pieces, last = [], 0
    for start, end, (function, selector, name, labels, window) in promql_matches(CARRIED_SELECTOR, expr):
        metric = selector_metric(name, labels)
        if (metric in keep or duration_seconds(window) != STANDARD_EVALUATION_MINUTES * 60
                or not selects_prism_target(labels) or (function == "max_over_time") != (metric == "up")):
            continue
        pieces += [expr[last:start], selector]
        last = end
    return "".join(pieces) + expr[last:]


def scrape_carried(expr):
    """#909: expr reading every qbit-prism target series over the carry: a gauge's last sample, up as a successful scrape."""
    expr = scrape_uncarried(expr)
    for start, end, (function, name, labels) in promql_matches(OVER_TIME_SELECTOR, expr):
        if selects_prism_target(labels) and (function == "last_over_time" or selector_metric(name, labels) == "up"):
            raise SystemExit(f"{expr[start:end]!r} in {expr!r} carries a frontend series over a window other than "
                             f"the carry ({scrape_carry_window()}): write it at an instant and let scrape_carried "
                             "carry it, or re-window the carried rules where STANDARD_EVALUATION_MINUTES changed (#909)")
    # absent or timestamp would read the window rather than the sample.
    if WINDOW_READERS.search(blank_strings(expr)):
        raise SystemExit(f"{expr!r} calls absent or timestamp, which the carry would change (#909)")
    window, pieces, last = scrape_carry_window(), [], 0
    for selector in instant_target_selectors(expr):
        before, after = expr[:selector.start].rstrip(), expr[selector.end:]
        # Wrapped, an offset or @ modifier would not parse; a metric named
        # without braces or a selector without one cannot be read.
        if (selector.metric is None or "{" not in selector.text
                or re.match(r"\s*(offset\b|@)", after, re.I)):
            raise SystemExit(f"{selector.text!r} in {expr!r} cannot be carried as written (#909)")
        if selector.metric == "up":
            # Only a test for a successful scrape or a count of targets
            # reads max_over_time(up) as it reads up.
            if not (after.startswith(" == 1)") or before.endswith("count(")):
                raise SystemExit(f"up in {expr!r} is neither tested == 1 nor counted, so the carry cannot read it (#909)")
            carried = f"max_over_time({selector.text}[{window}])"
        else:
            carried = f"last_over_time({selector.text}[{window}])"
        pieces += [expr[last:selector.start], carried]
        last = selector.end
    return "".join(pieces) + expr[last:]


def scrape_carry_notes(reads_up, windowed):
    """The full note each carried rule's basis ends with and the short one its description ends with (#909)."""
    seconds = STANDARD_EVALUATION_MINUTES * 60
    span = spoken_duration(seconds)
    # A scrape interval of the window is left for the next successful
    # scrape's timeout and ingestion.
    in_a_row = (seconds - SCRAPE_SECONDS) // SCRAPE_SECONDS - 1
    if in_a_row < 1:
        raise SystemExit(f"a {span} carry does not ride over a failed {SCRAPE_SECONDS}-second scrape (#909)")
    up = ", and up as a successful scrape in it" if reads_up else ""
    drain = " Its own range windows still keep each sample for their full length, as before." if windowed else ""
    full = (f"{SCRAPE_CARRY_NOTE} every gauge this rule reads from a frontend counts as its last sample in the last "
            f"{span}{up}, so a failed scrape, or up to {in_a_row} in a row at {SCRAPE_SECONDS}-second scrapes, "
            "neither restarts the dwell nor resolves a firing alert where the frontend is the rule's only series, "
            "while a gauge the frontend publishes, a stale snapshot or a cleared reading included, counts at the "
            f"next evaluation.{drain} A restart whose warm-up scrapes fail carries the old process's last readings "
            f"for up to {span} too, so a rule pending before the restart can complete its dwell on them. From "
            f"{span} after a frontend's last successful scrape its readings no longer count here, and "
            f"{ENDPOINT_TITLE} reports it once its {endpoint_dwell_minutes()}-minute dwell ends, so an alert that "
            "resolves then has not seen its condition clear.")
    short = (f"{SCRAPE_CARRY_NOTE} this rule reads each frontend gauge as its last sample in the last {span}{up}, so "
             "a failed scrape neither restarts its dwell nor resolves it; an alert that resolves when the frontend's "
             f"scrapes stop, before {ENDPOINT_TITLE} fires, has not seen its condition clear "
             "(docs/prism-alert-migration.md, truthful signals).")
    return full, short


def scrape_carry_rules(spec):
    """#909: carry every series the SCRAPE_CARRIED_TITLES rules read from a frontend, and say so in their texts."""
    rules = [rule for rule in spec["rules"] if rule["title"] in SCRAPE_CARRIED_TITLES]
    if len(rules) != len(set(SCRAPE_CARRIED_TITLES)):
        raise SystemExit("SCRAPE_CARRIED_TITLES names a rule docs/prism-native-alert-rules.json does not have (#909)")
    for rule in rules:
        if rule["no_data_state"] != "OK":
            raise SystemExit(f"{rule['title']} answers no data with {rule['no_data_state']}: the carry is for rules "
                             "quiet on no data (#909)")
        rule["expr"] = scrape_carried(rule["expr"])
        # The rule's own ranges and up gates, read before the carry.
        own = scrape_uncarried(rule["expr"])
        windowed = "[" in blank_strings(own)
        reads_up = any(selector.metric == "up" for selector in instant_target_selectors(own))
        notes = dict(zip(("basis", "description"), scrape_carry_notes(reads_up, windowed)))
        for key, note in notes.items():
            rule[key] = rule[key].split(" " + SCRAPE_CARRY_NOTE, 1)[0] + " " + note


def check_scrape_carry(spec):
    """#909: no rule quiet on no data reads a qbit-prism target series at an instant."""
    for rule in spec["rules"]:
        found = instant_target_selectors(rule["expr"]) if rule["no_data_state"] == "OK" else []
        if found:
            raise SystemExit(f"{rule['title']} reads {found[0].text} at an instant and is quiet on no data: a "
                             "failed scrape leaves it without a sample, which restarts its dwell or resolves it where "
                             "the frontend is its only series; add it to SCRAPE_CARRIED_TITLES (#909)")


# How the operator docs state the window; checked against MINER_WINDOW_MINUTES.
WINDOW_PROSE = [r"authorized\s+miner\s+in\s+the\s+last\s+(\d+)\s+minutes",
                r"whole\s+(\d+)-minute\s+miner\s+window",
                r"for\s+(\d+)\s+minutes\s+after\s+(?:the|its)\s+last",
                r"qbit_prism_authorized_clients\[(\d+)m\]"]


# How the operator docs state the listener rule's dwell (#843).
LISTENER_PROSE = [r"has\s+read\s+0\s+for\s+(\d+)\s+minutes",
                  r"served\s+miners\s+for\s+(\d+)\s+minutes",
                  r"still\s+down\s+then\s+warns\s+(\d+)\s+minutes\s+later"]
# The docs that state them; in the ops guide only its listener runbook (#843).
LISTENER_RUNBOOK = "### A payout-revision listener that stays down (#843)\n"
PROSE_DOCS = {"docs/prism-alert-migration.md": None, "docs/prism-native-metrics.md": None,
              "docs/prism-ledger-ops.md": LISTENER_RUNBOOK}
RUNBOOK_DOCS = {path: heading for path, heading in PROSE_DOCS.items() if heading == LISTENER_RUNBOOK}
# How the append-slot runbook states the snapshot gate's carry and when
# PrismMetricsEndpointDown takes over (#844).
APPEND_RUNBOOK = {"docs/prism-ledger-ops.md": "### Shares queued for an append slot (#844)\n"}
APPEND_CARRY_PROSE = [r"last\s+snapshot\s+readings\s+for\s+(\d+)\s+minutes?",
                      r"not\s+scraped\s+for\s+(\d+)\s+minutes?"]
APPEND_ENDPOINT_PROSE = [r"reports\s+it\s+(\d+)\s+minutes\s+after"]
# How the runbook states how long the listener rule carries a reading, and
# what that window is made of (#869).
LISTENER_WINDOW_PROSE = [r"carry\s+the\s+last\s+reading\s+for\s+(\d+)\s+minutes",
                         r"(\d+)\s+minutes\s+after\s+its\s+last\s+successful\s+scrape",
                         r"reading\s+up\s+to\s+(\d+)\s+minutes\s+old",
                         r"up\s+to\s+(\d+)\s+minutes\s+after\s+the\s+dwell"]
ENDPOINT_DWELL_PROSE = [re.escape(ENDPOINT_TITLE) + r"`?'s\s+(\d+)-minute\s+dwell",
                        r"divides?\s+the\s+(\d+)-minute\s+dwell"]
EVALUATION_PROSE = [r"one\s+(\d+)-minute\s+evaluation\s+interval",
                    r"stay\s+within\s+(\d+)\s+minutes?,\s+the\s+margin"]
SCRAPE_PROSE = [r"(\d+)-second\s+scrape\s+interval"]
# How the kill-switch runbook states PrismBlockSubmissionHeld's carry and the
# intervals its hand-off to PrismMetricsEndpointDown depends on (#903).
HELD_RUNBOOK = {"docs/prism-ledger-ops.md": "## Block submission kill switch for rehearsals\n"}
HELD_CARRY_PROSE = [r"sample\s+in\s+the\s+past\s+(\d+)\s+minutes(?:\s+(\d+)\s+seconds)?",
                    r"carries\s+the\s+last\s+reading\s+for\s+(\d+)\s+minutes(?:\s+(\d+)\s+seconds)?",
                    r"reading\s+up\s+to\s+(\d+)\s+minutes(?:\s+(\d+)\s+seconds)?\s+old"]
PAGING_PROSE = [r"every\s+(\d+)\s+seconds\s+by\s+default"]
TICK_PROSE = [r"whole\s+(\d+)-second\s+scheduler\s+ticks", r"one\s+(\d+)-second\s+scheduler\s+tick\b"]
# The cost, as the carry's growth over the windows before #903: the two must
# add up to the carry.
HELD_LONGER_PROSE = [r"carried\s+(\d+)\s+minutes(?:\s+(\d+)\s+seconds)?\s+longer\s+than\s+the\s+(\d+)-minute\s+windows"]
BOUND_PROSE = [r"add\s+up\s+to\s+at\s+most\s+(\d+)\s+seconds"]
TIMEOUT_PROSE = [r"\((\d+)\s+seconds\s+by\s+Prometheus's\s+default\)"]
DEPLOYED_PROSE = [r"default\)\s+takes\s+(\d+)\s+seconds"]
# How the alert migration states the scrape carry (#909).
CARRY_SECTION = {"docs/prism-alert-migration.md": "## Truthful signals and threshold qualification\n"}
SCRAPE_CARRY_PROSE = [r"last\s+sample\s+in\s+the\s+last\s+(\d+)\s+minutes?",
                      r"not\s+scraped\s+for\s+(\d+)\s+minutes?\s+drops"]
# And every doc that quotes the carried up gate (#909).
SCRAPE_UP_PROSE = [r"max_over_time\(up\[(\d+)m\]\)"]
SCRAPE_UP_DOCS = {**CARRY_SECTION, "docs/prism-native-metrics.md": None, "docs/prism-rust-migration.md": None}


def check_prose(patterns, expected, what, constant, docs=PROSE_DOCS, value=lambda match: int(match.group(1))):
    for path, heading in docs.items():
        text = (ROOT / path).read_text()
        if heading is not None:
            if heading not in text:
                raise SystemExit(f"{path} no longer has the section {heading.strip()!r}")
            # The section ends at the next heading of its level or above,
            # never at a comment line inside a code block.
            section = re.sub(r"```.*?```", "", text.split(heading, 1)[1], flags=re.S)
            text = re.split(r"\n#{1,3} ", section, maxsplit=1)[0]
        found = [value(match) for pattern in patterns for match in re.finditer(pattern, text)]
        if not found:
            raise SystemExit(f"{path} no longer states {what}")
        if any(minutes != expected for minutes in found):
            raise SystemExit(f"{path} states {what} other than {constant}={expected}")


def check_window_prose():
    """#758: the operator docs state the recent-miner window the rules use."""
    check_prose(WINDOW_PROSE, MINER_WINDOW_MINUTES, "the recent-miner window", "MINER_WINDOW_MINUTES")


def check_listener_prose():
    """#843: the operator docs state the listener rule's dwell the generator writes."""
    check_prose(LISTENER_PROSE, LISTENER_DOWN_MINUTES, f"{LISTENER_TITLE}'s dwell", "LISTENER_DOWN_MINUTES")
    # #869: and the window that carries a reading after scrapes stop.
    check_prose(LISTENER_WINDOW_PROSE, endpoint_carry_minutes(), f"{LISTENER_TITLE}'s smoothing window",
                f"{ENDPOINT_TITLE}'s dwell + STANDARD_EVALUATION_MINUTES", docs=RUNBOOK_DOCS)
    check_prose(ENDPOINT_DWELL_PROSE, endpoint_dwell_minutes(), f"{ENDPOINT_TITLE}'s dwell",
                f"{ENDPOINT_TITLE}'s for", docs=RUNBOOK_DOCS)
    check_prose(EVALUATION_PROSE, STANDARD_EVALUATION_MINUTES, "the standard evaluation interval",
                "STANDARD_EVALUATION_MINUTES", docs=RUNBOOK_DOCS)
    check_prose(SCRAPE_PROSE, SCRAPE_SECONDS, "the scrape interval", "SCRAPE_SECONDS", docs=RUNBOOK_DOCS)
    check_prose(APPEND_CARRY_PROSE, STANDARD_EVALUATION_MINUTES, "the append-slot snapshot gate's carry",
                "STANDARD_EVALUATION_MINUTES", docs=APPEND_RUNBOOK)
    check_prose(APPEND_ENDPOINT_PROSE, endpoint_dwell_minutes(), f"{ENDPOINT_TITLE}'s dwell",
                f"{ENDPOINT_TITLE}'s for", docs=APPEND_RUNBOOK)


def check_held_prose():
    """#903: the kill-switch runbook states the held-submission page's carry and its hand-off's bounds."""
    check_prose(HELD_CARRY_PROSE, submission_held_carry_seconds(), f"{SUBMISSION_HELD_TITLE}'s carry",
                "submission_held_carry_seconds()", docs=HELD_RUNBOOK,
                value=lambda match: int(match.group(1)) * 60 + int(match.group(2) or 0))
    check_prose(ENDPOINT_DWELL_PROSE, endpoint_dwell_minutes(), f"{ENDPOINT_TITLE}'s dwell",
                f"{ENDPOINT_TITLE}'s for", docs=HELD_RUNBOOK)
    check_prose(EVALUATION_PROSE, STANDARD_EVALUATION_MINUTES, "the standard evaluation interval",
                "STANDARD_EVALUATION_MINUTES", docs=HELD_RUNBOOK)
    check_prose(PAGING_PROSE, PAGING_EVALUATION_SECONDS, "the paging evaluation interval",
                "PAGING_EVALUATION_SECONDS", docs=HELD_RUNBOOK)
    check_prose(TICK_PROSE, GRAFANA_TICK_SECONDS, "Grafana's scheduler tick", "GRAFANA_TICK_SECONDS",
                docs=HELD_RUNBOOK)
    check_prose(BOUND_PROSE, PAGING_EVALUATION_SECONDS + GRAFANA_TICK_SECONDS, "the hand-off's bound",
                "PAGING_EVALUATION_SECONDS + GRAFANA_TICK_SECONDS", docs=HELD_RUNBOOK)
    check_prose(SCRAPE_PROSE, SCRAPE_SECONDS, "the scrape interval", "SCRAPE_SECONDS", docs=HELD_RUNBOOK)
    check_prose(TIMEOUT_PROSE, DEFAULT_SCRAPE_TIMEOUT_SECONDS, "Prometheus's default scrape timeout",
                "DEFAULT_SCRAPE_TIMEOUT_SECONDS", docs=HELD_RUNBOOK)
    check_prose(DEPLOYED_PROSE, SCRAPE_SECONDS + DEFAULT_SCRAPE_TIMEOUT_SECONDS, "the deployed scrape and timeout",
                "SCRAPE_SECONDS + DEFAULT_SCRAPE_TIMEOUT_SECONDS", docs=HELD_RUNBOOK)
    check_prose(HELD_LONGER_PROSE, submission_held_carry_seconds(), f"{SUBMISSION_HELD_TITLE}'s added carry",
                "submission_held_carry_seconds()", docs=HELD_RUNBOOK,
                value=lambda match: int(match.group(1)) * 60 + int(match.group(2) or 0) + int(match.group(3)) * 60)


def check_scrape_carry_prose():
    """#909: the alert migration states the carry and when PrismMetricsEndpointDown takes a frontend over."""
    check_prose(SCRAPE_CARRY_PROSE, STANDARD_EVALUATION_MINUTES, "the scrape carry", "STANDARD_EVALUATION_MINUTES",
                docs=CARRY_SECTION)
    check_prose(SCRAPE_UP_PROSE, STANDARD_EVALUATION_MINUTES, "the scrape carry's up gate",
                "STANDARD_EVALUATION_MINUTES", docs=SCRAPE_UP_DOCS)
    check_prose(ENDPOINT_DWELL_PROSE, endpoint_dwell_minutes(), f"{ENDPOINT_TITLE}'s dwell",
                f"{ENDPOINT_TITLE}'s for", docs=CARRY_SECTION)


def postgres_rules():
    """D3: compare durable WAL prefixes, not the last reported replay latency."""
    target = 'job="qbit-postgres-primary",network="__NETWORK__"'
    standby = target + ',application_name="prism_standby_1"'
    identity = "job, instance, network, application_name"

    def metric(name):
        return "pg_stat_replication_" + name + "{" + standby + "}"

    def unknown(sample, age=0):
        # An absent/negative sample or missing recent history remains unknown.
        # With 1s scrapes allow at most one missed interval (2s sample age).
        elapsed = f"(time() - timestamp({sample}))"
        return f"(max(({sample} < bool 0) + ({elapsed} < bool {age}) + ({elapsed} > bool {age + 2})) or vector(1))"

    common = [f"(max({name}{{{target}}} != bool {healthy}) or vector(1))"
              for name, healthy in [("up", 1), ("pg_up", 1), ("pg_exporter_last_scrape_error", 0)]]
    common += [f"((count(up{{{target}}}) != bool 1) or vector(1))", unknown(metric("count"))]
    primary_hi, primary_lo = [metric("primary_flush_lsn_" + half) for half in ["hi", "lo"]]
    replay_hi, replay_lo = [metric("replay_lsn_" + half) for half in ["hi", "lo"]]
    old_hi, old_lo = primary_hi + " offset 5s", primary_lo + " offset 5s"
    # Lexicographic comparison retains all 64 LSN bits, including low-word wrap.
    behind = (f"({replay_hi} < bool on({identity}) {old_hi}) + "
              f"(({replay_hi} == bool on({identity}) {old_hi}) * on({identity}) "
              f"({replay_lo} < bool on({identity}) {old_lo}))")
    lag_terms = common + [unknown(value) for value in [primary_hi, primary_lo, replay_hi, replay_lo]]
    lag_terms += [unknown(value, 5) for value in [old_hi, old_lo]]
    lag_terms += [unknown(metric("async")), f"(max({metric('async')} != bool 1) or vector(1))"]
    lag_terms += [f"(max({behind}) or vector(1))"]
    disconnected_terms = common + [f"(max({metric('count')} != bool 1) or vector(1))"]
    original = load("docs/prism-postgres-alert-rules.json")["rules"]
    for rule, terms in zip(original, [lag_terms, disconnected_terms], strict=True):
        rule["expr"] = "clamp_max(" + " + ".join(terms) + ", 1)"
    original[0]["description"] = (
        "D3: standby replay has not reached the primary durable WAL prefix observed five seconds earlier, "
        "or position/history/exporter observations are unknown, stale or failed, or the required async topology is invalid. "
        "Deployment-provided: requires primary SQL query metrics and one-second scrapes; verify in #281/#291. "
        "Idle caught-up positions are healthy even when PostgreSQL reports NULL replay_lag. "
        "The five-second comparison is sampled, with up to one scrape interval of timing uncertainty.")
    original[1]["description"] = (
        "D3: the primary reports zero or ambiguous rows for prism_standby_1, or exporter/query observations "
        "are missing, stale or failed. Deployment-provided: requires the primary exporter and one-second "
        "scrapes; verify in #281/#291. This is the dedicated asynchronous HA standby, not the public read replica.")
    return {"rules": original}


def migration_tables():
    migration = load("docs/prism-alert-migration.json")
    lines = [START, "<!-- Run: python3 scripts/generate_prism_alerts.py -->", "",
             "## Every deployed alert", "",
             "78 definitions: **27 migrated, 34 unchanged external, 17 with no replacement**.",
             "This includes definitions behind deployment Jinja flags; the snapshot does not record their effective values.", "",
             "| Deployed UID | Deployed alert | Native rule / disposition | Reason |",
             "| --- | --- | --- | --- |"]
    for alert in migration["deployed_alerts"]:
        replacement = ", ".join(f"`{name}`" for name in alert["replacement"]) or "no replacement"
        lines.append(f"| `{alert['uid']}` | {alert['title']} | {replacement} ({alert['disposition']}) | {alert['reason']} |")
    lines += ["", "## Every historical name", "",
              "All **46** distinct tokens in the historical appendix are mapped below, including histogram suffixes and names retained by native producers.", "",
              "| Historical 2.x.x name | Native replacement / disposition | Reason |",
              "| --- | --- | --- |"]
    for metric in migration["retired_names"]:
        replacement = ", ".join(f"`{name}`" for name in metric["replacement"]) or "no replacement"
        lines.append(f"| `{metric['name']}` | {replacement} | {metric['reason']} |")
    lines += ["", "## Native rule evidence", "",
              "The executable PromQL and Grafana conditions are in [prism-native-alert-rules.json](prism-native-alert-rules.json).",
              "These are the only rewritten native rules; the historical appendix is not an active rule specification.", "",
              "| Rule | Threshold evidence | Producer contract |", "| --- | --- | --- |"]
    for rule in load("docs/prism-native-alert-rules.json")["rules"]:
        refs = ", ".join(f"[{ref.split('/')[-1]}](../{ref})" for ref in rule["producer_refs"])
        lines.append(f"| {rule['title']} | {rule['basis']} | {refs} |")
    return "\n".join(lines) + "\n\n" + END


def jinja_rules(rules):
    # Documentation-only fields never enter the Grafana provisioning contract.
    rows = [{key: value for key, value in rule.items()
             if key not in {"role", "basis", "producer_refs"}} for rule in rules]
    text = json.dumps(rows, indent=2).replace("__NETWORK__", '" ~ qbit_monitoring_stack_network ~ "')
    overrides = {
        "qbit-prism-connected-clients": ("qbit_monitoring_stack_prism_alert_connected_clients_threshold", "qbit_monitoring_stack_prism_alert_connected_clients_for", "10"),
        "qbit-prism-block-candidate-oldest": ("qbit_monitoring_stack_prism_alert_block_candidate_age_warning_seconds", "qbit_monitoring_stack_prism_alert_block_candidate_age_for", "15"),
        "qbit-prism-candidate-oldest-critical": ("qbit_monitoring_stack_prism_alert_block_candidate_age_critical_seconds", "qbit_monitoring_stack_prism_alert_block_candidate_age_for", "60"),
        "qbit-prism-semantic-work-coverage": ("qbit_monitoring_stack_prism_alert_semantic_coverage_warning_ratio", "qbit_monitoring_stack_prism_alert_semantic_coverage_warning_for", "0.95"),
        "qbit-prism-semantic-coverage-critical": ("qbit_monitoring_stack_prism_alert_semantic_coverage_critical_ratio", "qbit_monitoring_stack_prism_alert_semantic_coverage_critical_for", "0.5"),
    }
    canonical = {r["uid"] for r in rules}
    missing = set(overrides) - canonical
    if missing and (canonical & set(overrides)):
        raise AssertionError(f"override target UID missing from rendered rules: {sorted(missing)}")
    for uid, (threshold, dwell, literal) in overrides.items():
        marker = '"uid": "' + uid + '"'
        start = text.find(marker)
        if start < 0: continue
        end = text.find('"uid": "', start + len(marker))
        block_end = end if end >= 0 else len(text)
        block = text[start:block_end]
        expr = re.search(r'("expr": ")(.*?)(",\n)', block)
        if expr and literal in expr.group(2):
            before, after = expr.group(2).split(literal, 1)
            rebuilt = expr.group(1) + before + '" ~ (' + threshold + ' | default(' + literal + ')) ~ "' + after + expr.group(3)
            block = block[:expr.start()] + rebuilt + block[expr.end():]
        block = block.replace('"for": "3m"', '"for": (' + dwell + ' | default(\'3m\'))', 1)
        text = text[:start] + block + text[block_end:]
    return text


def deployment_template(snapshot):
    manifest = load("tests/fixtures/prism-deployed-alerts.json")
    assert hashlib.sha256(snapshot.encode()).hexdigest() == manifest["sha256"], "snapshot differs from the reviewed qbit-tools commit"
    rules = load("docs/prism-native-alert-rules.json")["rules"]
    ha = load("docs/prism-postgres-alert-rules.json")["rules"]
    external_uids = {row["uid"] for row in manifest["alerts"] if row["external"]}
    kept_uids = external_uids | {rule["uid"] for rule in rules}
    deleted = [row["uid"] for row in manifest["alerts"] if row["uid"] not in kept_uids]
    # Preserve deployment-owned sidecar, backup and Docker lifecycle definitions.
    blocks = re.findall(r"\n  \{\n.*?\n  \}", snapshot, re.S)
    sidecar = [block for block in blocks if '"prism_stratum_rule"' in block]
    variables = [line for line in snapshot.splitlines()
                 if line.startswith(("{% set prism_stratum_", "{% set prism_backup_"))]
    tail = snapshot[snapshot.index("{% if qbit_monitoring_stack_prism_backup_alerts_effective"):]
    tail = tail[:tail.index('{% set qbit_monitoring_stack_alert_rule_group_name =')]
    output = ["{# Native 3.x.x cutover draft, bootstrap #279. Apply only with the native image.",
              "   Specification SHA-256: " + specification_digest(),
              "   Generated from the reviewed a007a142 snapshot; backup, sidecar and lifecycle rules retain their producers.",
              "   Native numeric bounds marked provisional must be measured in #291 before production cutover.",
              "   The D3 group requires PRIMARY postgres_exporter query metrics; see bootstrap docs/prism-alert-migration.md.",
              "   Retired UIDs are explicitly deleted: omitting a provisioned rule would leave it active in Grafana.",
              "#}"] + variables
    output += ["{# D3 deployment-provided queries.yaml stanza; install on the PRIMARY exporter:",
               (ROOT / "docs/prism-postgres-exporter-queries.yaml").read_text(), "#}",
               "{% set prism_native_rules = " + jinja_rules([r for r in rules if r["role"] == "run"]) + " %}",
               "{% set prism_public_read_alert_rules = " + jinja_rules([r for r in rules if r["role"] == "public-api"]) + " %}",
               "{% set prism_database_alert_rules = " + jinja_rules(ha) + " %}",
               "{% set prism_external_stratum_rules = [" + ",".join(sidecar) + "\n] %}",
               "{% set alert_rules = prism_native_rules if (qbit_monitoring_stack_prism_alerts_enabled | bool) else [] %}",
               "{% if (qbit_monitoring_stack_prism_alerts_enabled | bool) and (qbit_monitoring_stack_prism_stratum_alerts_enabled | bool) %}",
               "{% set alert_rules = alert_rules + prism_external_stratum_rules %}", "{% endif %}",
               "{% if qbit_monitoring_stack_prism_public_read_alerts_enabled | bool %}",
               "{% set alert_rules = alert_rules + prism_public_read_alert_rules %}", "{% endif %}",
               "{% if not (qbit_monitoring_stack_prism_alert_connected_clients_enabled | bool) %}",
               "{% set alert_rules = alert_rules | rejectattr('connected_clients_rule', 'defined') | list %}", "{% endif %}",
               tail,
               '{% set qbit_monitoring_stack_alert_rule_group_name = "qbit-prism-alerts" %}',
               '{% from "grafana-alert-rule-group.yml.j2" import render_alert_rule_group with context %}',
               "{% set native_partitions = namespace(standard=[], paging=[]) %}",
               "{% for rule in alert_rules %}",
               "{% if rule.severity == 'critical' and (rule.labels | default({})).get('page') == 'true' %}",
               "{% set native_partitions.paging = native_partitions.paging + [rule] %}",
               "{% else %}", "{% set native_partitions.standard = native_partitions.standard + [rule] %}",
               "{% endif %}", "{% endfor %}", "apiVersion: 1", "deleteRules:"]
    for uid in deleted:
        output += ["  - orgId: 1", "    uid: " + uid]
    output += ["{# Disabled native rules must be deleted too, including reused legacy UIDs. #}",
               "{% set emitted_uids = alert_rules | map(attribute='uid') | list %}",
               "{% for rule in prism_native_rules + prism_public_read_alert_rules %}",
               "{% if rule.uid not in emitted_uids %}",
               "  - orgId: 1", "    uid: {{ rule.uid }}", "{% endif %}", "{% endfor %}",
               "groups:", "{% if native_partitions.standard %}",
               "{{ render_alert_rule_group('qbit-prism-alerts', qbit_monitoring_stack_grafana_alert_standard_evaluation_interval, native_partitions.standard) }}", "{% endif %}",
               "{% if native_partitions.paging %}",
               "{{ render_alert_rule_group('qbit-prism-alerts-paging', qbit_monitoring_stack_grafana_alert_paging_evaluation_interval, native_partitions.paging) }}", "{% endif %}",
               "{{ render_alert_rule_group('qbit-prism-postgres-ha-alerts', qbit_monitoring_stack_grafana_alert_standard_evaluation_interval, prism_database_alert_rules) }}"]
    return "\n".join(output) + "\n"


def update(path, value, check):
    if check:
        if path.read_text() != value:
            raise SystemExit(f"stale generated artifact: {path.relative_to(ROOT)}")
    else:
        path.write_text(value)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, help="read-only snapshot directory, required to regenerate the deployment patch")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    check_window_prose()
    check_listener_prose()
    check_held_prose()
    check_scrape_carry_prose()
    native = native_rules()
    check_scrape_carry(native)
    update(ROOT / "docs/prism-native-alert-rules.json", json.dumps(native, indent=2) + "\n", args.check)
    update(ROOT / "docs/prism-postgres-alert-rules.json", json.dumps(postgres_rules(), indent=2) + "\n", args.check)
    doc = ROOT / "docs/prism-alert-migration.md"
    before, rest = doc.read_text().split(START)
    _, after = rest.split(END)
    update(doc, before + migration_tables() + after, args.check)
    if args.check:
        assert specification_digest() in (ROOT / "docs/prism-alert-rules-qbit-tools.patch").read_text(), "deployment patch must be regenerated from the current specifications"
    if args.snapshot:
        snapshot = (args.snapshot / "grafana-alert-rules-prism.yml.j2").read_text()
        target = "ansible/roles/qbit_monitoring_stack/templates/grafana-alert-rules-prism.yml.j2"
        patch = "".join(difflib.unified_diff(snapshot.splitlines(True), deployment_template(snapshot).splitlines(True),
                                           fromfile="a/" + target, tofile="b/" + target))
        update(ROOT / "docs/prism-alert-rules-qbit-tools.patch", patch, args.check)


if __name__ == "__main__":
    main()
