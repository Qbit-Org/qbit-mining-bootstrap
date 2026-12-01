# Native alert migration (#279)

This is the cutover consumer contract for the 3.x.x native runtime. The single
[metric inventory](prism-native-metrics.md) is generated from #278's registry.
The [historical overload appendix](prism-overload-alerts.md) remains historical;
its undeployed rules are not re-specified here.

The input is `SwapLabsInc/qbit-tools`, `origin/main` at
`a007a14260548cb93e277882672d788fe9a3f95e`, file
`ansible/roles/qbit_monitoring_stack/templates/grafana-alert-rules-prism.yml.j2`.
The [frozen manifest](../tests/fixtures/prism-deployed-alerts.json) records its
SHA-256, all 78 definitions (including gated definitions), and all 53 referenced
`qbit_prism_*` tokens. Jinja values are deployment variables, not metric labels
or evidence that a gate is enabled. Backup, node-exporter lifecycle, and sidecar
producers remain external to the native inventory.

## Review and apply the draft

The [unified rules-file diff](prism-alert-rules-qbit-tools.patch) is the deployment
change for operator review. It is not applied by bootstrap and must not be used
with a 2.x.x image. No changes to qbit-tools are made by this work.

```sh
# In a disposable copy of qbit-tools at a007a142 (or review/rebase against its newer main):
git apply --check /path/to/prism-alert-rules-qbit-tools.patch
# After operator review and coordinated native cutover:
git apply /path/to/prism-alert-rules-qbit-tools.patch
```

The draft preserves the 34 external definitions and their existing gates.
`qbit_monitoring_stack_prism_alerts_enabled` enables the native coordinator rules;
the public, connected-client and sidecar gates keep their meaning. Python
`overload_alerts_enabled` and `writer_lease_alerts_enabled` gates no longer
control native observability. The separate PostgreSQL HA group is required by
D3 and deliberately reports missing instrumentation. Provisioning `deleteRules`
removes every legacy UID that is not reused, plus each native UID disabled by
its current gate (including reused legacy UIDs); omission alone does not remove
an existing Grafana rule. This also removes previously enabled native rules on
a later gate change. External provisioning behavior is preserved. Eight native
rules are `critical` and carry `page: "true"`, which provisions them in the
paging group: `PrismSemanticWorkCoverageLossCritical`,
`PrismWorkRefreshStalledCritical`, `PrismBlockCandidateOldestPendingCritical`,
`PrismBlockCandidateLandingFailedCritical`, `PrismBlockSubmissionHeld`,
`PrismDatabaseUnavailable`, `PrismDatabaseAdvisoryLockFailuresCritical` and
`PrismAcceptedRevisionWorkPendingCritical`. Every other native rule is a
warning or a ticket without a page label; the critical-named
`PrismBlockCandidateBacklogCritical` stays a warning until #291 qualifies its
threshold. Existing external paging is preserved. Sidecar miner-impact and host-loss pages remain the outage net.

Every rule UID in both rules files is unique and matches `^[A-Za-z0-9_-]{1,40}$`;
Grafana refuses to start on a provisioning file that breaks this, and
`scripts/check_prism_alert_uids.py` enforces it in CI. Five native UIDs were
shortened in #757; titles, labels and expressions are unchanged:

| Rule | Former UID (never provisionable) | UID |
| --- | --- | --- |
| PrismPoolResubmissionRejectRatioHigh | `qbit-prism-pool-resubmission-reject-ratio` | `qbit-prism-pool-resubmit-reject-ratio` |
| PrismBlockCandidateLandingFailedCritical | `qbit-prism-candidate-landing-failed-critical` | `qbit-prism-candidate-landing-failed-crit` |
| PrismBlockOfferStandbyUnconfirmed | `qbit-prism-block-offer-standby-unconfirmed` | `qbit-prism-offer-standby-unconfirmed` |
| PrismDatabaseAdvisoryLockFailuresCritical | `qbit-prism-database-advisory-lock-failures-critical` | `qbit-prism-advisory-lock-failures-crit` |
| PrismAcceptedRevisionWorkPendingCritical | `qbit-prism-revision-work-pending-critical` | `qbit-prism-revision-work-pending-crit` |

Grafana never stored a rule under a former UID, so there is nothing to delete.
A deployment that renamed them at render time to exactly these UIDs keeps its
rules and alert state and can drop the rename. One that used other names must
delete those UIDs when it adopts these: Grafana treats a new UID as a new rule,
so state history and any silence matching `__alert_rule_uid__` start over.
Routing and label-based silences are unaffected.

#758 gates the accepted-block revision-work warnings on miners.
`PrismAcceptedRevisionWorkPending` and `PrismAcceptedRevisionWorkTrackingUnknown`
count their measured terms only on a frontend that had an authorized miner in
the last 15 minutes (`max_over_time(qbit_prism_authorized_clients[15m]) > 0`),
so a long-idle backup stays quiet after a pool block, while a stall that drives
every miner away keeps warning for 15 minutes after the last one leaves.
`PrismAcceptedRevisionWorkPendingCritical` still pages only with a miner
authorized now. A missing pending series, a missing tracking-unknown gauge and
a failed scrape still warn on any frontend. The server no longer keeps a block
unknown until restart when another settlement confirmed it first (a peer's, or
its own attempt whose reply was lost): its own later settlement proves a
covering revision, and its next write at or above it ends the wait without a
sample.

A deployment that gates `PrismAcceptedRevisionWorkPending` itself must turn
that gate off when it adopts these rules. qbit-tools (at `6d7d92d3`) does so
in `ansible/roles/qbit_monitoring_stack`:
`qbit_monitoring_stack_prism_native_alert_idle_backup_gate_enabled` and
`qbit_monitoring_stack_prism_native_alert_idle_backup_gate` in
`defaults/main.yml`, with a render guard in
`templates/grafana-alert-rules-prism-native.yml.j2` that stops the render when
the vendored rule reads `qbit_prism_authorized_clients` or does not carry the
gated pending term exactly once. This rule does both, so the next re-vendor
fails closed until the deployment sets the switch to false and removes the
guard and its gate. That changes two things for it, and one more rule:

- The carry-owner backstop goes. Its gate kept the warning on the carry owner
  (`qbit_prism_dual_writer_carry_owner`) with no miners, for a stall that drove
  its miners away. Every frontend, the carry owner included, now keeps warning
  for 15 minutes after its last miner leaves and is quiet after that.
- An absent miner count goes quiet instead of warning. Its gate read one when
  the miner count or the carry-owner gauge was missing; this gate closes when
  the count is absent for the whole window, as the critical's does.
- `PrismAcceptedRevisionWorkTrackingUnknown`, which it left as published, is
  gated the same way.

#843 adds `PrismPayoutRevisionListenerDown` (`qbit-prism-revision-listener-down`),
a warning without a page label: a frontend's payout-revision listener
(`qbit_prism_payout_revision_listener_up`, #834) has read 0 for 10 minutes on a
frontend that had an authorized miner in the last 15 minutes, the gate above.
It reaches a deployment at its next re-vendor of these rules. A scraped
frontend that does not export the gauge counts as down, so a deployment that
re-vendors while a frontend still runs an image from before #834 sees this
warning on it once it has served miners for 10 minutes; upgrade the frontends
first: re-vendor it only once every frontend runs 3.1.2. The same holds the
other way: before a frontend goes back to an image from before #834, such as
3.1.1, remove this rule. Re-vendoring the earlier rules is not enough, since
omission alone does not remove an existing Grafana rule: delete its UID,
`qbit-prism-revision-listener-down`, through provisioning's `deleteRules`, as
for any retired UID above. Otherwise that frontend, once it has
had an authorized miner in the last 15 minutes, warns when the 10-minute dwell
ends, or up to 4 minutes later: once the gauge is gone, the rule still
carries that frontend's last reading of 1 for 4 minutes (#869). The
[ledger operations runbook](prism-ledger-ops.md#a-payout-revision-listener-that-stays-down-843)
says what to check.

#844 adds `PrismShareAppendAdmissionWaitHigh`
(`qbit-prism-share-append-admission-wait`), a warning without a page label: a
frontend's share appends have queued for an append slot, with an admission-wait
p99 above 1 s over five minutes from at least 100 admissions, for 10 minutes.
It reads `qbit_prism_share_append_stage_seconds{stage="admission"}` (#829). A
frontend without that histogram, an image from before 3.1.2, has no series and
stays quiet, so this rule can be deployed before the frontends are upgraded and
needs no change if they roll back. The
[ledger operations runbook](prism-ledger-ops.md#shares-queued-for-an-append-slot-844)
says what to read.

Before cutover, render with the deployment's actual Ansible variables and
confirm the scrape selectors: `qbit-prism`, `qbit-prism-public-read`, and the new
primary exporter job `qbit-postgres-primary`, all with `network`. Exporter-owned
labels (`result`, `reason_id`, `collector`, `task`) come from the registry;
`job`, `instance`, and `network` are Prometheus target labels. Evaluate native
ratios per instance, never sum replicated candidate/RSS gauges across hosts.
The connected-client floor preserves the deployed network-wide total and only
evaluates when every configured coordinator has a fresh observation.
For a permitted rollback to 2.x.x, restore its template/gates and explicitly
delete any newly introduced native/D3 UIDs that should no longer run. This rules
change does not authorize database rollback or mixed-version writer operation.

Regenerate after editing the JSON specifications or compatibility mappings:

```sh
python3 scripts/generate_prism_metrics.py
python3 scripts/generate_prism_alerts.py --snapshot /path/to/read-only-snapshot
cargo +1.89.0 test --locked -p qbit-prism-server --test observability
python3 scripts/test_prism_alert_promql.py --promtool /path/to/promtool
```

## Truthful signals and threshold qualification

Native body-based rules require `metrics_snapshot_available == 1` and
`metrics_snapshot_stale == 0`, using #277's effective freshness budget rather
than hard-coding a refresh interval. Snapshot unavailable/stale alerts and the
endpoint/no-series nets remain alertable on missing data. A fresh failed public
probe is distinct from a stale probe; `public_ledger_ready` already rejects both
failure and staleness, and the public role exposes `public_ledger_probe_age_seconds`
instead of the coordinator's snapshot gauge families.

Candidate and RSS rules additionally require the relevant
`collector_available == 1`. Unknown, failed or expired collections render -1 and
fire the collector-unavailable rule; a successful zero remains healthy. Unknown
work gauges have their own rule. The pending-candidate rules
(`PrismBlockCandidateBacklog`, `PrismBlockCandidateOldestPending` and their
critical variants) count the four unfinished outbox states; since #415
(migration 015) a block that lost a tip race leaves that set on its own once a
different block has `PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS` (default 6)
confirmations at its height, so an orphan raises the oldest-pending age for a
few block intervals and then clears without operator action, and
`qbit_prism_block_candidates_orphaned_total` records completions observed by
the process after commit (cancellation or restart can lose an increment).
Since #493 the paging `PrismBlockCandidateOldestPendingCritical` reads
`qbit_prism_block_candidate_oldest_unacknowledged_seconds`, the oldest
unfinished row the node has not accepted (pre-offer rows, unknown offer
outcomes and definitive rejections other than a side-chain reply), so a
node-accepted lost race in reconciliation raises only the 15-second warning
until its orphan proof, a failing audit landing is reported by
`PrismBlockCandidateLandingFailed` (60 s) and paged by
`PrismBlockCandidateLandingFailedCritical` (307 s, one-minute dwell), and
`PrismBlockCandidateStuck` warns at 30 minutes on any unfinished row
automation is not finishing. Rollout order: upgrade the frontends before
applying the rules; the paging expression falls back to the all-unfinished
age on a target that does not export the new series yet, so the base
behaviour persists there rather than going silent. The reconciliation
backoff is ten seconds times the row's attempt count (pre-offer attempts
included), capped at an hour, so the sixth competitor confirmation at
60-second spacing is usually observed around the eighth retry, about nine
minutes in. Size those `for` clauses against that window when qualifying the
provisional 15/60 s bounds in #291: a backlog that persists past it is a row
automation cannot land, a rejected block or an unknown offer outcome, which
is operator work.
A rising orphan rate is a node or network signal (the qbitd first-seen question
in #413), not a coordinator stall; no rule is attached to the counter here. Runtime wake/poll/progress signals are evaluated
at scrape time and intentionally remain usable while the body publisher is
stale. The latest wake lag can reset within 100 ms of recovery, so the wake-delay
replacement also reads retained completed polls and the native progress budget.
The five-minute lookback retains an episode for evaluation; it is not the old
lease scheduler-slack policy or a reconstruction of wake frequency.

The ACK p99 uses the native completed-response-write histogram. At least 100
observations are required in five minutes so an idle miner does not create a
quantile alarm. Reject ratios preserve canonical `reason_id` and use accepted
plus canonical rejection decisions as their denominator; ACK timing is not a
durable-credit counter. The collector pool histogram records each started
`PgPool::acquire` attempt once: success when acquired, or failure on acquisition
error or cancellation, including the three-second collection deadline. Since #328
instrumented coordinator ledger transactions record acquisition the same way.
Covered direct ledger queries, rollup transactions and share-partition maintenance
share that boundary. The [acquisition guide](prism-pool-acquire-metrics.md) lists
the source census and explicit exclusions: public-role read pools, private audit
HTTP endpoints and shared API read-model helpers, startup/migration gates,
operator tools and telemetry-free compatibility wrappers. The histogram aggregates
observed checkout attempts at covered callers. Durations measure elapsed pool
wait and exclude subsequent transaction work. The pool histogram is overlaid from
one live registry read per scrape, so new observations remain alertable when the
shared pool blocks collection and the health publisher. This rule requires a
successful scrape and the same per-instance sample minimum; cached-body freshness
and collector availability do not gate these live events. Cached gauges retain
their freshness guards and stale/missing snapshots retain their unknown-data
alerts. Deploy #351's live-histogram producer to every coordinator target before
activating the revised expression; older cached-histogram producers do not satisfy
its freshness contract. **Proof-to-first-offer waits are declared,
rule deferred to A/#266; advisory-lock waits are recorded since #328 with no rule written yet**;
neither has a firing rule.

Numeric bounds without native measurement are explicitly **provisional, measure
in #291** in each rule's `basis` and provisioned description. This includes RSS
4 GiB (must be reconciled with container headroom), ACK 1 s, reject 5%, pool wait
0.5 s, backlog counts 2/5, oldest candidate ages 15/60 s, first-work/gap 15 s,
critical coverage 50%, and timing/sample windows. Native implementation evidence
supports the strict 95% coverage boundary, two-second blocked-poll budget,
30-second collector expiry, and #277 freshness calculation; it does not establish
production latency or memory SLOs. Preserve the 400k regression and 500k headroom
qualification targets in #291; this rule migration does not establish capacity.
#291 must exercise each signal, recovery,
startup, scrape loss, stale publisher and collector failure before cutover.

`qbit_prism_public_requests_total` counts `/healthz`, `/metrics` and other routed
requests. **It must never feed a request-rate rule.** The public 5xx rule is a
response-error signal (including failed probes); there is no public request-rate
rule in this draft. This preserves the caveat in the D1 Sources evidence and
[#260's measured D1 addendum](https://github.com/Qbit-Org/qbit-mining-bootstrap/issues/260).

## D3: deployment-provided primary/standby rules

The [two PostgreSQL rules](prism-postgres-alert-rules.json) are emitted as the
separate `qbit-prism-postgres-ha-alerts` group in the diff. Required by D3:
**replay lag above 5 seconds for 1 minute**, and **zero replication rows for
`application_name='prism_standby_1'` for 1 minute**. Missing, failed and unknown
measurements also fire. The topology is one asynchronous standby: ACKs require
local durability and do not wait for replay; the loss window remains replication
lag or standby downtime. These alerts do not imply lossless failover.

**Deployment-provided: requires postgres_exporter on the PRIMARY; verify presence
in #281/#291.** The dedicated failover standby is not the public read replica.
Never use `qbit_prism_public_replica_*` for this group. Its inventory is external
and deliberately excluded from the native-family test.

The [query extension](prism-postgres-exporter-queries.yaml) observes the primary's
flushed (locally durable) WAL position and the dedicated standby's replay position.
It emits each position as exact high/low 32-bit components: Prometheus float64
cannot represent every 64-bit LSN as one number. The rule compares the current
replay position lexicographically with the primary flushed position observed five
seconds earlier, with a one-minute dwell. A backlog of bytes alone has no time
unit; comparing an observed durable prefix over time supplies the five-second
budget without treating the last reported write latency as current backlog age.

Require **one-second primary exporter scrapes** and one-second standby
`wal_receiver_status_interval` updates. Current samples must be at most two
seconds old, and the five-second historical samples at most seven seconds old;
missing history remains unknown. This sampled comparison has up to one scrape
interval of boundary uncertainty. Exporter query execution must refresh on each
scrape, without a long-lived statistics transaction/cache. #281/#291 must verify
that cadence, permissions (`pg_read_all_stats` or an appropriately scoped monitoring
role), scrape cost, and the actual exporter failure behavior before cutover.

The diagnostic `pg_stat_replication_replay_lag` remains available but does not
feed the firing rule. PostgreSQL can report NULL when an idle standby has caught
up, and can retain a recent nonzero latency after it catches up. The query emits
zero only when exactly one streaming connection has a known replay position at
or beyond the primary's durable position; unknown positions, duplicate identity,
and NULL latency with outstanding WAL remain -1. This follows the documented
[PostgreSQL replay-lag semantics](https://www.postgresql.org/docs/16/monitoring-stats.html#MONITORING-PG-STAT-REPLICATION-VIEW).

Expose `pg_stat_replication_{primary_flush_lsn_hi,primary_flush_lsn_lo,replay_lsn_hi,replay_lsn_lo,count,replay_lag,async}`
with `application_name="prism_standby_1"`. The count query always emits a row,
including zero when disconnected. The `async` gauge is 1 only for the required
asynchronous topology with no primary `synchronous_standby_names` requirement,
0 for a synchronous/quorum requirement (even on another standby), and -1 when unknown
or ambiguous; its absent, stale, negative or zero state triggers the D3 lag rule
without discarding valid measured WAL positions. `up`, `pg_up` and
`pg_exporter_last_scrape_error` must describe the same primary target, using
`job="qbit-postgres-primary"`, `instance`, and `network`; exactly one primary
exporter target per network is required. Query failure, exporter failure,
missing status, stale/negative positions and ambiguous identities remain
alertable. These are an explicit deployment query contract, not a claim that
stock postgres_exporter versions enable these names by default; the query stanza
is also included in the review-only diff.

The disposable SQL test executes that exact query against one primary and one
asynchronous standby, feeds the observed positions into promtool, and checks
idle NULL, paused replay, one-minute dwell, recovery, synchronous misconfiguration,
asynchronous recovery, disconnection, and a query
run against the wrong database role. Separate PromQL fixtures cover failed or
missing exporter/query observations and precise LSN boundaries. No deployment
exporter is started by these tests; its integration remains a #281/#291 check.

```sh
PRISM_TEST_PG_BIN_DIR=/path/to/postgresql/bin python3 scripts/test_prism_postgres_alerts.py --promtool /path/to/promtool
```

<!-- generated-migration:start -->
<!-- Run: python3 scripts/generate_prism_alerts.py -->

## Every deployed alert

78 definitions: **27 migrated, 34 unchanged external, 17 with no replacement**.
This includes definitions behind deployment Jinja flags; the snapshot does not record their effective values.

| Deployed UID | Deployed alert | Native rule / disposition | Reason |
| --- | --- | --- | --- |
| `qbit-prism-metrics-nodata` | PrismMetricsNoData | `PrismMetricsNoData` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-metrics-endpoint-down` | PrismMetricsEndpointDown | `PrismMetricsEndpointDown` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-connected-clients` | PRISM Connected Clients | `PRISM Connected Clients` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-stratum-nodata` | PrismStratumHealthNoData | `PrismStratumHealthNoData` (unchanged-external) | No native replacement needed: deployment-owned Stratum sidecar rule and producer are retained byte-for-byte. |
| `qbit-prism-stratum-down-warning` | PrismStratumUnavailableWarning | `PrismStratumUnavailableWarning` (unchanged-external) | No native replacement needed: deployment-owned Stratum sidecar rule and producer are retained byte-for-byte. |
| `qbit-prism-stratum-down` | PrismStratumUnavailable | `PrismStratumUnavailable` (unchanged-external) | No native replacement needed: deployment-owned Stratum sidecar rule and producer are retained byte-for-byte. |
| `qbit-prism-stratum-failure-rate` | PrismStratumCheckFailureRateHigh | `PrismStratumCheckFailureRateHigh` (unchanged-external) | No native replacement needed: deployment-owned Stratum sidecar rule and producer are retained byte-for-byte. |
| `qbit-prism-share-writer-backlog` | PrismShareWriterBacklog | `PrismShareAckP99High`, `PrismDatabasePoolWaitHigh` (migrated) | Native shares are durably written before ACK; Python append-queue depth has no native counterpart. Replace latency/pressure intent, not queue semantics. |
| `qbit-prism-share-writer-backlog-critical` | PrismShareWriterBacklogCritical | `PrismShareAckP99High`, `PrismRejectRatioByReasonHigh` (migrated) | No native 100k volatile ACKed-share queue or overflow-loss threshold; use ACK/rejection impact, with no unqualified critical page. |
| `qbit-prism-block-candidate-backlog` | PrismBlockCandidateBacklog | `PrismBlockCandidateBacklog` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-shares-recovered-to-disk` | PrismSharesRecoveredToDisk | no replacement (no-replacement) | No replacement: native has no local Python append spool/recovery-file producer; D3 spool follow-up is an open A decision. |
| `qbit-prism-share-append-failures` | PrismShareAppendFailures | `PrismShareAppendFailures` (migrated) | Native ledger-confirmation-failed reason IDs preserve the deployed any-failure signal, including a 60/60 low-volume write outage, without requiring the reject-ratio volume floor. |
| `qbit-prism-shares-replayed` | PrismSharesReplayed | no replacement (no-replacement) | No replacement: no native Python recovery-file replay counter or local spool. |
| `qbit-prism-job-build-orphan-evicted` | PrismJobBuildOrphanEvictions | no replacement (no-replacement) | No replacement: native job delivery has no Python executor orphan-eviction state. |
| `qbit-prism-stats-reconcile-stale` | PrismAcceptedStatsReconcileStale | no replacement (no-replacement) | No replacement: native process counters are not Python accepted-statistics reconciliation; rollup metrics deferred from #278. |
| `qbit-prism-lease-proven-age` | PrismWriterLeaseServerProvenAgeNearCap | no replacement (no-replacement) | No replacement: PostgreSQL coordination replaces the Python writer lease; server-proven-cap policy does not exist. |
| `qbit-prism-lease-monitor-wake` | PrismWriterLeaseMonitorWakeDelayHigh | `PrismRuntimeLagHigh` (migrated) | Same runtime-stall intent; native runtime wake, retained poll and progress-budget observations replace Python lease-monitor timing. |
| `qbit-prism-lease-monitor-guarantee` | PrismWriterLeaseMonitorExitGuaranteeBreached | no replacement (no-replacement) | No replacement: no native Python monitor exit-before-adoption guarantee or breach counter; runtime delay has its own alert. |
| `qbit-prism-lease-surplus-invalid` | PrismWriterLeaseStabilitySurplusExhausted | no replacement (no-replacement) | No replacement: no Python lease stability-surplus policy in the native runtime. |
| `qbit-prism-preview-publish-latency` | PrismAcceptedPreviewPublicationLatencyHigh | `PrismAcceptedRevisionWorkPending` (migrated) | Native pending age and build deadlines cover delayed/degraded delivery; histogram result labels preserve completed-path attribution. This is a frontend-local acceptance-to-mining.notify boundary, not the retired preview publication boundary. |
| `qbit-prism-preview-publish-latency-crit` | PrismAcceptedPreviewPublicationLatencyCritical | `PrismAcceptedRevisionWorkPendingCritical` (migrated) | Native pending age covers the acceptance-to-delivered-revision-work stall before a latency sample exists; the provisional 307-second critical floor is incident duration, not early-warning evidence. |
| `qbit-prism-preview-publish-degraded` | PrismAcceptedPreviewPublicationDegraded | `PrismAcceptedRevisionWorkPending`, `PrismRevisionWorkBuildTimeouts` (migrated) | Native pending age and build deadlines cover delayed/degraded delivery; histogram result labels preserve completed-path attribution. This is a frontend-local acceptance-to-mining.notify boundary, not the retired preview publication boundary. |
| `qbit-prism-parent-preview-timeouts` | PrismAcceptedParentPreviewWaitTimeouts | `PrismRevisionWorkBuildTimeouts` (migrated) | Native build-deadline events replace preview-wait timeouts; the two historical severities consolidate into one warning rule, with pending age providing sustained-stall critical severity. |
| `qbit-prism-parent-preview-timeouts-crit` | PrismAcceptedParentPreviewWaitTimeoutsCritical | `PrismRevisionWorkBuildTimeouts` (migrated) | Native build-deadline events replace preview-wait timeouts; the two historical severities consolidate into one warning rule, with pending age providing sustained-stall critical severity. |
| `qbit-prism-unresolved-parent-depth` | PrismUnresolvedParentDepthNonzero | no replacement (no-replacement) | No replacement: Python unresolved-parent transition cache and its depth/cap/age contract are absent; durable pending-candidate alerts do not claim equivalent semantics. |
| `qbit-prism-unresolved-parent-near-cap` | PrismUnresolvedParentDepthNearCap | no replacement (no-replacement) | No replacement: Python unresolved-parent transition cache and its depth/cap/age contract are absent; durable pending-candidate alerts do not claim equivalent semantics. |
| `qbit-prism-unresolved-parent-at-cap` | PrismUnresolvedParentDepthAtCap | no replacement (no-replacement) | No replacement: Python unresolved-parent transition cache and its depth/cap/age contract are absent; durable pending-candidate alerts do not claim equivalent semantics. |
| `qbit-prism-unresolved-parent-age` | PrismUnresolvedParentAgeOverBudget | no replacement (no-replacement) | No replacement: Python unresolved-parent transition cache and its depth/cap/age contract are absent; durable pending-candidate alerts do not claim equivalent semantics. |
| `qbit-prism-unresolved-parent-age-crit` | PrismUnresolvedParentAgeCritical | no replacement (no-replacement) | No replacement: Python unresolved-parent transition cache and its depth/cap/age contract are absent; durable pending-candidate alerts do not claim equivalent semantics. |
| `qbit-prism-candidate-backlog-critical` | PrismBlockCandidateBacklogCritical | `PrismBlockCandidateBacklogCritical` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-block-candidate-oldest` | PrismBlockCandidateOldestPending | `PrismBlockCandidateOldestPending` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-candidate-oldest-critical` | PrismBlockCandidateOldestPendingCritical | `PrismBlockCandidateOldestPendingCritical` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-candidate-metrics-unavailable` | PrismBlockCandidateMetricsUnavailable | `PrismBlockCandidateMetricsUnavailable` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-cleanup-backlog-depth` | PrismCollapseCleanupBacklog | no replacement (no-replacement) | No replacement: Python collapse-cleanup retry queue/backpressure producer is absent; do not reinterpret native pending candidate rows as cleanup state. |
| `qbit-prism-cleanup-backlog-oldest` | PrismCollapseCleanupBacklogOldest | no replacement (no-replacement) | No replacement: Python collapse-cleanup retry queue/backpressure producer is absent; do not reinterpret native pending candidate rows as cleanup state. |
| `qbit-prism-cleanup-backlog-near-bound` | PrismCollapseCleanupBacklogNearBound | no replacement (no-replacement) | No replacement: Python collapse-cleanup retry queue/backpressure producer is absent; do not reinterpret native pending candidate rows as cleanup state. |
| `qbit-prism-cleanup-backpressure-active` | PrismCollapseCleanupBackpressure | no replacement (no-replacement) | No replacement: Python collapse-cleanup retry queue/backpressure producer is absent; do not reinterpret native pending candidate rows as cleanup state. |
| `qbit-prism-cleanup-backpressure-engaged` | PrismCollapseCleanupBackpressureEngaged | no replacement (no-replacement) | No replacement: Python collapse-cleanup retry queue/backpressure producer is absent; do not reinterpret native pending candidate rows as cleanup state. |
| `qbit-prism-semantic-work-coverage` | PrismSemanticWorkCoverageLoss | `PrismSemanticWorkCoverageLoss` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-semantic-coverage-critical` | PrismSemanticWorkCoverageLossCritical | `PrismSemanticWorkCoverageLossCritical` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-refresh-pending` | PrismRefreshPendingPastDeadline | `PrismTimeToUsableWorkHigh`, `PrismCurrentWorkGapHigh` (migrated) | Observe the effect on usable work; native refresh has no Python pending-deadline state. |
| `qbit-prism-refresh-pending-critical` | PrismRefreshPendingPastDeadlineCritical | `PrismTimeToUsableWorkHigh`, `PrismSemanticWorkCoverageLossCritical` (migrated) | Coverage and first-work delay replace miner-impact intent; native thresholds require #291 measurement. |
| `qbit-prism-metrics-snapshot-stale` | PrismMetricsSnapshotStale | `PrismMetricsSnapshotStale` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-metrics-snapshot-unavailable` | PrismMetricsSnapshotUnavailable | `PrismMetricsSnapshotUnavailable` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-metrics-snapshot-age` | PrismMetricsSnapshotAgeHigh | `PrismMetricsSnapshotAgeHigh` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-public-staleness-refusal` | PrismPublicStalenessRefusalsIncreasing | `PrismPublicStalenessRefusalsIncreasing` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-public-ledger-unready` | PrismPublicLedgerUnready | `PrismPublicLedgerUnready` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-public-5xx-sustained` | PrismPublic5xxSustained | `PrismPublic5xxSustained` (migrated) | Native producer is populated; preserve the deployed signal with the explicit native bounds and guards in the specification. |
| `qbit-prism-backup-metrics-nodata` | PrismBackupMetricsNoData | `PrismBackupMetricsNoData` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-collector-stale` | PrismBackupCollectorStale | `PrismBackupCollectorStale` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-full-stale-warning` | PrismBackupFullStaleWarning | `PrismBackupFullStaleWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-full-stale-critical` | PrismBackupFullStaleCritical | `PrismBackupFullStaleCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-diff-stale-warning` | PrismBackupDifferentialStaleWarning | `PrismBackupDifferentialStaleWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-diff-stale-critical` | PrismBackupDifferentialStaleCritical | `PrismBackupDifferentialStaleCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-check-warning` | PrismBackupCheckWarning | `PrismBackupCheckWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-check-critical` | PrismBackupCheckCritical | `PrismBackupCheckCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-wal-stale-warning` | PrismBackupWalArchiveStaleWarning | `PrismBackupWalArchiveStaleWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-wal-stale-critical` | PrismBackupWalArchiveStaleCritical | `PrismBackupWalArchiveStaleCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-wal-fail-warning` | PrismBackupWalArchiveFailureWarning | `PrismBackupWalArchiveFailureWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-wal-fail-critical` | PrismBackupWalArchiveFailureCritical | `PrismBackupWalArchiveFailureCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-wal-space-warning` | PrismBackupWalFilesystemSpaceWarning | `PrismBackupWalFilesystemSpaceWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-wal-space-critical` | PrismBackupWalFilesystemSpaceCritical | `PrismBackupWalFilesystemSpaceCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-audit-stale-warning` | PrismBackupAuditSnapshotStaleWarning | `PrismBackupAuditSnapshotStaleWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-audit-stale-critical` | PrismBackupAuditSnapshotStaleCritical | `PrismBackupAuditSnapshotStaleCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-audit-slow-warning` | PrismBackupAuditDurationWarning | `PrismBackupAuditDurationWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-audit-slow-critical` | PrismBackupAuditDurationCritical | `PrismBackupAuditDurationCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-job-fail-warning` | PrismBackupScheduledJobFailureWarning | `PrismBackupScheduledJobFailureWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-job-fail-critical` | PrismBackupScheduledJobFailureCritical | `PrismBackupScheduledJobFailureCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-coverage-critical` | PrismBackupCombinedCoverageCritical | `PrismBackupCombinedCoverageCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-db-growth-warning` | PrismBackupDatabaseGrowthWarning | `PrismBackupDatabaseGrowthWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-db-growth-critical` | PrismBackupDatabaseGrowthCritical | `PrismBackupDatabaseGrowthCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-audit-growth-warning` | PrismBackupAuditGrowthWarning | `PrismBackupAuditGrowthWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-audit-growth-critical` | PrismBackupAuditGrowthCritical | `PrismBackupAuditGrowthCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-wal-growth-warning` | PrismBackupWalGenerationGrowthWarning | `PrismBackupWalGenerationGrowthWarning` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-backup-wal-growth-critical` | PrismBackupWalGenerationGrowthCritical | `PrismBackupWalGenerationGrowthCritical` (unchanged-external) | No native replacement needed: deployment-owned backup/node-exporter rule and producer are retained byte-for-byte. |
| `qbit-prism-coordinator-collector-stale` | PrismCoordinatorCollectorStale | `PrismCoordinatorCollectorStale` (unchanged-external) | No native replacement needed: deployment-owned Docker lifecycle textfile rule and producer are retained byte-for-byte. |
| `qbit-prism-coordinator-restart` | PrismCoordinatorUnexpectedRestart | `PrismCoordinatorUnexpectedRestart` (unchanged-external) | No native replacement needed: deployment-owned Docker lifecycle textfile rule and producer are retained byte-for-byte. |
| `qbit-prism-coordinator-restart-loop` | PrismCoordinatorRestartLoop | `PrismCoordinatorRestartLoop` (unchanged-external) | No native replacement needed: deployment-owned Docker lifecycle textfile rule and producer are retained byte-for-byte. |

## Every historical name

All **46** distinct tokens in the historical appendix are mapped below, including histogram suffixes and names retained by native producers.

| Historical 2.x.x name | Native replacement / disposition | Reason |
| --- | --- | --- |
| `qbit_prism_accepted_block_landing_phase_seconds` | no replacement | No replacement: accepted landing/preview publication is not proof-to-first-node-offer; landing phases are outside trimmed #278. First-offer timing is declared, rule deferred to A/#266. |
| `qbit_prism_accepted_block_landing_phase_seconds_count` | no replacement | No replacement: accepted landing/preview publication is not proof-to-first-node-offer; landing phases are outside trimmed #278. First-offer timing is declared, rule deferred to A/#266. |
| `qbit_prism_accepted_block_landing_phase_seconds_max` | no replacement | No replacement: accepted landing/preview publication is not proof-to-first-node-offer; landing phases are outside trimmed #278. First-offer timing is declared, rule deferred to A/#266. |
| `qbit_prism_accepted_block_landing_phase_seconds_sum` | no replacement | No replacement: accepted landing/preview publication is not proof-to-first-node-offer; landing phases are outside trimmed #278. First-offer timing is declared, rule deferred to A/#266. |
| `qbit_prism_accepted_block_preview_publication_seconds` | `qbit_prism_accepted_block_to_revision_work_seconds` | New frontend-local acceptance-to-successful-mining.notify boundary; closed result labels, different bucket ladder and restart/observation horizon are documented in prism-native-metrics.md. |
| `qbit_prism_accepted_block_preview_publication_seconds_bucket` | `qbit_prism_accepted_block_to_revision_work_seconds` | New frontend-local acceptance-to-successful-mining.notify boundary; closed result labels, different bucket ladder and restart/observation horizon are documented in prism-native-metrics.md. |
| `qbit_prism_accepted_block_preview_publication_seconds_count` | `qbit_prism_accepted_block_to_revision_work_seconds` | New frontend-local acceptance-to-successful-mining.notify boundary; closed result labels, different bucket ladder and restart/observation horizon are documented in prism-native-metrics.md. |
| `qbit_prism_accepted_parent_preview_wait_timeouts_total` | `qbit_prism_revision_work_build_timeouts_total` | Existing native build-deadline hits while accepted revision work awaits delivery; no new preview-wait mechanism or deadline is introduced. |
| `qbit_prism_accepted_parent_unresolved_depth_max` | no replacement | No replacement: Python unresolved-parent/preview-wait state machine is absent; pending candidate rows are a different contract. |
| `qbit_prism_accepted_parent_unresolved_oldest_seconds` | no replacement | No replacement: Python unresolved-parent/preview-wait state machine is absent; pending candidate rows are a different contract. |
| `qbit_prism_accepted_parent_unresolved_transitions` | no replacement | No replacement: Python unresolved-parent/preview-wait state machine is absent; pending candidate rows are a different contract. |
| `qbit_prism_block_candidate_cleanup_backpressure_active` | no replacement | No replacement: Python collapse/cleanup retry holders, pins and backpressure state have no native producer. |
| `qbit_prism_block_candidate_cleanup_backpressure_total` | no replacement | No replacement: Python collapse/cleanup retry holders, pins and backpressure state have no native producer. |
| `qbit_prism_block_candidate_cleanup_retry_backlog` | no replacement | No replacement: Python collapse/cleanup retry holders, pins and backpressure state have no native producer. |
| `qbit_prism_block_candidate_cleanup_retry_backlog_max` | no replacement | No replacement: Python collapse/cleanup retry holders, pins and backpressure state have no native producer. |
| `qbit_prism_block_candidate_cleanup_retry_oldest_seconds` | no replacement | No replacement: Python collapse/cleanup retry holders, pins and backpressure state have no native producer. |
| `qbit_prism_block_candidate_cleanup_retry_pending_share_holders` | no replacement | No replacement: Python collapse/cleanup retry holders, pins and backpressure state have no native producer. |
| `qbit_prism_block_candidate_cleanup_retry_terminal_outcome_pins` | no replacement | No replacement: Python collapse/cleanup retry holders, pins and backpressure state have no native producer. |
| `qbit_prism_block_candidate_collapse_total` | no replacement | No replacement: Python collapse/cleanup retry holders, pins and backpressure state have no native producer. |
| `qbit_prism_block_candidate_oldest_pending_seconds` | `qbit_prism_block_candidate_oldest_pending_seconds` | Same name retained by #278/#277; use native documented meaning and unknown/staleness guards. |
| `qbit_prism_block_candidates_pending` | `qbit_prism_block_candidates_pending` | Same name retained by #278/#277; use native documented meaning and unknown/staleness guards. |
| `qbit_prism_block_ledger_call_timeouts_total` | no replacement | No replacement: Python ledger timeout/submitter backoff series are absent; candidate age retains backlog intent without claiming cause. |
| `qbit_prism_block_submitter_retry_backoff_active` | no replacement | No replacement: Python ledger timeout/submitter backoff series are absent; candidate age retains backlog intent without claiming cause. |
| `qbit_prism_ledger_read_calls_total` | no replacement | No replacement: Python read-admission gate and execution timers are absent. Native database_pool_acquire_seconds aggregates observed checkout attempts at covered callers: metrics collection, instrumented ledger transactions and direct ledger queries, rollup transactions and share-partition maintenance. Public-role read pools, private audit HTTP endpoints and shared API read-model helpers, startup/migration gates, operator tools and telemetry-free compatibility wrappers remain excluded; see the acquisition guide for the source census and exclusion policy. Pool acquisition timing cannot replace query execution, advisory-lock waits or read-admission gate timing. |
| `qbit_prism_ledger_read_execute_seconds_total` | no replacement | No replacement: Python read-admission gate and execution timers are absent. Native database_pool_acquire_seconds aggregates observed checkout attempts at covered callers: metrics collection, instrumented ledger transactions and direct ledger queries, rollup transactions and share-partition maintenance. Public-role read pools, private audit HTTP endpoints and shared API read-model helpers, startup/migration gates, operator tools and telemetry-free compatibility wrappers remain excluded; see the acquisition guide for the source census and exclusion policy. Pool acquisition timing cannot replace query execution, advisory-lock waits or read-admission gate timing. |
| `qbit_prism_ledger_read_execute_timeouts_total` | no replacement | No replacement: Python read-admission gate and execution timers are absent. Native database_pool_acquire_seconds aggregates observed checkout attempts at covered callers: metrics collection, instrumented ledger transactions and direct ledger queries, rollup transactions and share-partition maintenance. Public-role read pools, private audit HTTP endpoints and shared API read-model helpers, startup/migration gates, operator tools and telemetry-free compatibility wrappers remain excluded; see the acquisition guide for the source census and exclusion policy. Pool acquisition timing cannot replace query execution, advisory-lock waits or read-admission gate timing. |
| `qbit_prism_ledger_read_gate_timeouts_total` | no replacement | No replacement: Python read-admission gate and execution timers are absent. Native database_pool_acquire_seconds aggregates observed checkout attempts at covered callers: metrics collection, instrumented ledger transactions and direct ledger queries, rollup transactions and share-partition maintenance. Public-role read pools, private audit HTTP endpoints and shared API read-model helpers, startup/migration gates, operator tools and telemetry-free compatibility wrappers remain excluded; see the acquisition guide for the source census and exclusion policy. Pool acquisition timing cannot replace query execution, advisory-lock waits or read-admission gate timing. |
| `qbit_prism_ledger_read_gate_wait_seconds_total` | no replacement | No replacement: Python read-admission gate and execution timers are absent. Native database_pool_acquire_seconds aggregates observed checkout attempts at covered callers: metrics collection, instrumented ledger transactions and direct ledger queries, rollup transactions and share-partition maintenance. Public-role read pools, private audit HTTP endpoints and shared API read-model helpers, startup/migration gates, operator tools and telemetry-free compatibility wrappers remain excluded; see the acquisition guide for the source census and exclusion policy. Pool acquisition timing cannot replace query execution, advisory-lock waits or read-admission gate timing. |
| `qbit_prism_metrics_snapshot_age_seconds` | `qbit_prism_metrics_snapshot_age_seconds` | Same name retained by #278/#277; use native documented meaning and unknown/staleness guards. |
| `qbit_prism_metrics_snapshot_available` | `qbit_prism_metrics_snapshot_available` | Same name retained by #278/#277; use native documented meaning and unknown/staleness guards. |
| `qbit_prism_metrics_snapshot_stale` | `qbit_prism_metrics_snapshot_stale` | Same name retained by #278/#277; use native documented meaning and unknown/staleness guards. |
| `qbit_prism_payout_artifact_events_total` | no replacement | No replacement: payout artifact/rescan/balance-read instrumentation is outside trimmed #278; no deployed rule to rewrite. |
| `qbit_prism_payout_window_full_rescan_seconds` | no replacement | No replacement: payout artifact/rescan/balance-read instrumentation is outside trimmed #278; no deployed rule to rewrite. |
| `qbit_prism_payout_window_full_rescan_seconds_count` | no replacement | No replacement: payout artifact/rescan/balance-read instrumentation is outside trimmed #278; no deployed rule to rewrite. |
| `qbit_prism_prior_balances_reads_total` | no replacement | No replacement: payout artifact/rescan/balance-read instrumentation is outside trimmed #278; no deployed rule to rewrite. |
| `qbit_prism_refresh_pending` | `qbit_prism_stratum_oldest_pending_initial_job_seconds`, `qbit_prism_stratum_current_tip_coverage_gap_seconds` | Replacement for alert intent only: time to usable work, not Python refresh-task state. |
| `qbit_prism_refresh_pending_age_seconds` | `qbit_prism_stratum_oldest_pending_initial_job_seconds`, `qbit_prism_stratum_current_tip_coverage_gap_seconds` | Replacement for alert intent only: time to usable work, not Python refresh-task state. |
| `qbit_prism_reorg_reconcile_errors_total` | no replacement | No replacement: Python reconciler pass/step/error series are outside trimmed native instrumentation; do not add undeployed historical rules. |
| `qbit_prism_reorg_reconcile_lookups_total` | no replacement | No replacement: Python reconciler pass/step/error series are outside trimmed native instrumentation; do not add undeployed historical rules. |
| `qbit_prism_reorg_reconcile_pass_seconds` | no replacement | No replacement: Python reconciler pass/step/error series are outside trimmed native instrumentation; do not add undeployed historical rules. |
| `qbit_prism_reorg_reconcile_pass_seconds_count` | no replacement | No replacement: Python reconciler pass/step/error series are outside trimmed native instrumentation; do not add undeployed historical rules. |
| `qbit_prism_reorg_reconcile_pass_seconds_sum` | no replacement | No replacement: Python reconciler pass/step/error series are outside trimmed native instrumentation; do not add undeployed historical rules. |
| `qbit_prism_reorg_reconcile_step_seconds` | no replacement | No replacement: Python reconciler pass/step/error series are outside trimmed native instrumentation; do not add undeployed historical rules. |
| `qbit_prism_reorg_reconcile_step_seconds_sum` | no replacement | No replacement: Python reconciler pass/step/error series are outside trimmed native instrumentation; do not add undeployed historical rules. |
| `qbit_prism_stratum_authorized_connections` | `qbit_prism_authorized_clients` | Native local authorized clients; update semantic-coverage joins. |
| `qbit_prism_stratum_semantic_current_work_ratio` | `qbit_prism_stratum_semantic_current_work_ratio` | Same name retained by #278/#277; use native documented meaning and unknown/staleness guards. |

## Native rule evidence

The executable PromQL and Grafana conditions are in [prism-native-alert-rules.json](prism-native-alert-rules.json).
These are the only rewritten native rules; the historical appendix is not an active rule specification.

| Rule | Threshold evidence | Producer contract |
| --- | --- | --- |
| PrismMetricsNoData | Preserves the deployed three-minute scrape coverage grace. | [registry.rs#L43](../crates/qbit-prism-server/src/metrics/registry.rs#L43), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismMetricsEndpointDown | Preserves the deployed three-minute scrape outage grace. | [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PRISM Connected Clients | Preserves the deployed network-wide floor: sum all local native connection counts, below ten for three minutes; evaluate only with fresh measurements for every configured target. | [registry.rs#L45](../crates/qbit-prism-server/src/metrics/registry.rs#L45), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismMetricsSnapshotStale | #277 computes staleness at scrape time from max(3 * health refresh, 15s); no copied age constant. | [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismMetricsSnapshotUnavailable | #277 computes staleness at scrape time from max(3 * health refresh, 15s); no copied age constant. | [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismMetricsSnapshotAgeHigh | #277 computes staleness at scrape time from max(3 * health refresh, 15s); no copied age constant. | [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [registry.rs#L80](../crates/qbit-prism-server/src/metrics/registry.rs#L80), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismShareAckP99High | One-second histogram boundary; at least 100 completed ACKs in five minutes. Provisional, measure in #291. | [registry.rs#L55](../crates/qbit-prism-server/src/metrics/registry.rs#L55), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L15](../crates/qbit-prism-server/src/metrics/labels.rs#L15), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismLandingAckP99Slow | #602 R1 asks for a landing-window p99 at or under 500 ms and no acknowledgement over 2 s; 2.x.x shows a block-minute p99 of about 4-5 s against about 0.2 s otherwise. Three consecutive windows keep one slow landing (a cold cache, a one-off settlement) from ticketing. Provisional, measure in #291 and #602 step 3. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [landing_acks.rs](../crates/qbit-prism-server/src/metrics/landing_acks.rs), [landing.rs](../crates/qbit-prism-server/src/metrics/landing.rs), [share_observation.rs](../crates/qbit-prism-server/src/stratum/share_observation.rs) |
| PrismLandingAckP99High | 10 s is two thirds of the default share-commit timeout (PRISM_SHARE_COMMIT_TIMEOUT_SECONDS, 15 s), past which an append is answered ledger-outcome-unknown; rental proxies and some firmware resubmit or reconnect well before it. One window is enough. Provisional, measure in #291 and #602 step 3. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [landing_acks.rs](../crates/qbit-prism-server/src/metrics/landing_acks.rs), [landing.rs](../crates/qbit-prism-server/src/metrics/landing.rs), [share_observation.rs](../crates/qbit-prism-server/src/stratum/share_observation.rs) |
| PrismRejectRatioByReasonHigh | Five percent per canonical reason over five minutes, with at least 100 acceptance/rejection decisions, both counters live at scrape time (#581). Provisional, measure in #291. | [registry.rs#L54](../crates/qbit-prism-server/src/metrics/registry.rs#L54), [registry.rs#L60](../crates/qbit-prism-server/src/metrics/registry.rs#L60), [registry.rs#L155](../crates/qbit-prism-server/src/metrics/registry.rs#L155), [labels.rs#L78](../crates/qbit-prism-server/src/metrics/labels.rs#L78), [metrics.rs#L252](../crates/qbit-prism-server/src/metrics.rs#L252) |
| PrismPoolResubmissionRejectRatioHigh | Five percent of the pool's acceptance/rejection decisions over five minutes, from at least 500 decisions, for five minutes; the per-frontend, per-reason rule uses the same five percent. Provisional, measure in #291 and against 2.x.x's post-block reject spikes. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [labels.rs](../crates/qbit-prism-server/src/metrics/labels.rs), [share_observation.rs](../crates/qbit-prism-server/src/stratum/share_observation.rs) |
| PrismShareAppendFailures | Any ledger rejection whose confirmation failed or outcome unknown (ledger-confirmation-failed or ledger-outcome-unknown) preserves the deployed low-volume total-write-failure coverage; its input is live at scrape time since #581; measure alert volume in #291. | [registry.rs#L60](../crates/qbit-prism-server/src/metrics/registry.rs#L60), [registry.rs#L155](../crates/qbit-prism-server/src/metrics/registry.rs#L155), [labels.rs#L78](../crates/qbit-prism-server/src/metrics/labels.rs#L78) |
| PrismTimeToUsableWorkHigh | Authorization to successfully written first job; 15 seconds is a provisional bound, measure in #291. | [registry.rs#L61](../crates/qbit-prism-server/src/metrics/registry.rs#L61), [registry.rs#L62](../crates/qbit-prism-server/src/metrics/registry.rs#L62), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismCurrentWorkGapHigh | Native timer advances only while semantic coverage is strictly below 0.95; 15-second duration is provisional, measure in #291. | [registry.rs#L46](../crates/qbit-prism-server/src/metrics/registry.rs#L46), [registry.rs#L63](../crates/qbit-prism-server/src/metrics/registry.rs#L63), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismSemanticWorkCoverageLoss | Native semantic generation coverage; warning matches the strict 95-percent timer boundary. Critical 50 percent and three-minute dwell: Provisional, measure in #291. | [registry.rs#L46](../crates/qbit-prism-server/src/metrics/registry.rs#L46), [registry.rs#L64](../crates/qbit-prism-server/src/metrics/registry.rs#L64), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismSemanticWorkCoverageLossCritical | Native semantic generation coverage; warning matches the strict 95-percent timer boundary. Critical 50 percent and three-minute dwell: Provisional, measure in #291. | [registry.rs#L46](../crates/qbit-prism-server/src/metrics/registry.rs#L46), [registry.rs#L64](../crates/qbit-prism-server/src/metrics/registry.rs#L64), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismWorkRefreshStalledCritical | This frontend's template refresh has not succeeded for 120 seconds, so it has neither published nor revalidated work: job, share and block admission refuse once readiness is older than the health timeout, and while refreshes fail only a node poll that finds the published tip with its template within PRISM_TEMPLATE_MAX_AGE_SECONDS (120 s by default) renews it (#622), so by then plus the health timeout every miner on it is stalled whatever the cause; qbit_prism_tip_poll_age_seconds shows which side of that a paged frontend is on. That covers #525 on either settlement path, where a pool without a fee cannot settle sub-floor dust and every build fails with PayoutExceedsCandidateBalance, whether the dust meets a new tip or a same-parent rebuild; it also covers a refresh that fails before its tip observation or hangs. Semantic coverage cannot see this: it compares sessions with the latest published generation, which stays put while every refresh fails. A healthy refresh succeeds every poll interval (2 s by default, and within the health timeout for the frontend to be ready at all); 120 seconds is the default replacement-build lease (PRISM_TEMPLATE_REFRESH_FAILURE_EXIT_SECONDS). One-minute dwell: the gauge is monotonic during a stall. Not gated on connected miners: a frontend without working refreshes is stalled for every miner that connects. A node still syncing or short of peers also pages here, since it builds no work. -1 (not yet published) never fires; no-data and evaluation errors are OK because the snapshot rules own missing measurements, and a draining process stops its snapshot. Provisional, measure in #291. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [coordinator.rs](../crates/qbit-prism-server/src/coordinator.rs), [server.rs](../crates/qbit-prism-server/src/server.rs) |
| PrismWorkMetricsUnavailable | Unknown sentinels must never masquerade as healthy work coverage. | [registry.rs#L62](../crates/qbit-prism-server/src/metrics/registry.rs#L62), [registry.rs#L64](../crates/qbit-prism-server/src/metrics/registry.rs#L64), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismBlockCandidateBacklog | Native pending outbox rows include claimed/retry-delayed candidates; count bounds 2/5 and age bounds 15/60 seconds. Provisional, measure in #291. | [registry.rs#L66](../crates/qbit-prism-server/src/metrics/registry.rs#L66), [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismBlockCandidateBacklogCritical | Native pending outbox rows include claimed/retry-delayed candidates; count bounds 2/5 and age bounds 15/60 seconds. Provisional, measure in #291. | [registry.rs#L66](../crates/qbit-prism-server/src/metrics/registry.rs#L66), [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismBlockCandidateOldestPending | Native pending outbox rows include claimed/retry-delayed candidates; count bounds 2/5 and age bounds 15/60 seconds. Provisional, measure in #291. | [registry.rs#L67](../crates/qbit-prism-server/src/metrics/registry.rs#L67), [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismBlockCandidateOldestPendingCritical | Pages only on a found block the node has not accepted (#493): pending and offer-reserved rows, offered rows whose one submitblock outcome is unknown (a transport failure or timeout, or a reservation whose call was lost with its frontend; not a row adopted on the node's own evidence that its block is active), and rows the node definitively rejected unless the reply names a side-chain block (inconclusive, duplicate, duplicate-inconclusive), read from the same database snapshot as the all-unfinished gauges. A rejection such as bad-txnmrklroot, high-hash, bad-cb-* or duplicate-invalid means the pool offered an invalid block, which is the emergency this rule exists for, and it keeps paging exactly as before. A node-accepted lost race sits in reconciliation until a different block has PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS confirmations at its height; that is expected and never pages here. An unknown outcome keeps paging because receipt is unproven: the block may never have reached the node and is never offered again, so it is indistinguishable from an unoffered block until the chain proves an orphan or a later observation lands it. A landing that keeps failing after acceptance is owned by the landing-failed rules; every other unfinished row by the stuck warning. Mixed-version rollout: on a target that does not export the unacknowledged series yet, the expression falls back to the all-unfinished age, so the base paging behaviour (including its lost-race page) persists there until that frontend is upgraded; deploy frontends first. Native pending outbox rows include claimed/retry-delayed candidates; count bounds 2/5 and age bounds 15/60 seconds. Provisional, measure in #291. | [registry.rs#L67](../crates/qbit-prism-server/src/metrics/registry.rs#L67), [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismBlockCandidateStuck | An unfinished candidate row older than 30 minutes (#493), read from the all-unfinished gauge: an offered row in reconciliation whose chain verdict is not arriving, a node-rejected block, or a landing that keeps failing after acceptance. A lost tip race is proven orphan within a few block intervals (six competitor confirmations at the 60-second target spacing plus the reconciliation retry backoff) and leaves this gauge well inside the threshold, aligned with PrismAcceptedBlockUnlanded. The reconciliation backoff is ten seconds times the row's attempt count, capped at an hour, and the count includes the pre-offer attempts, so the cumulative wait to the k-th retry is about 5k(k+1) seconds: the sixth competitor confirmation at 60-second spacing is reached around the eighth retry, about nine minutes, well inside 30 minutes, while a row that needed many pre-offer attempts starts its backoff higher and reaches 30 minutes in a few retries. Pre-offer, unknown-outcome and rejected rows already page at 60 seconds through PrismBlockCandidateOldestPendingCritical and a failing landing through the landing-failed rules; this warning is the non-paging catch-all for the rest, which is operator work (the row's last_error names the reason). Three-minute dwell like the other candidate warnings. Provisional, measure in #291. | [registry.rs#L67](../crates/qbit-prism-server/src/metrics/registry.rs#L67), [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismBlockCandidateLandingFailed | An offered or reconciliation row whose audit landing has not succeeded after the offer (#493): the landing transaction is the only writer of the block's pool-block row, so its absence is the durable fact the collector reads, and a last_error naming a landing refusal (a prefix the coordinator and the collector share) covers a landed row that no longer authenticates; a retry that fails for a transient node or database reason, or a refused operator recovery, overwrites last_error but cannot make this age read zero while nothing has landed. The node accepted or rejected the block, the audit rebuild, its verification or the ledger landing refused, and the row is retried at the reconciliation backoff with read-only chain observations only. The age is measured from the offer reservation, the start of the post-offer lifecycle and the same instant the frontend's acceptance clock starts, so pre-offer retry backoff never counts toward it. An offered row counts before its first landing outcome (#510): a won block whose landing hangs in offered, waiting for build capacity with no deadline while its heartbeat keeps the claim, ages here instead of paging nowhere; a healthy offered row lands within the 60-second rebuild deadline, so it never reaches the three-minute warning dwell. Never a lost race: a lost race and a rejection land their audit before the chain verdict, so their pool-block row keeps this age at zero once landed. What is at risk is the block's audit, its pool-block row, the deferred solver credit and the next payout revision, which the successful landing writes; the block reward is on the chain regardless. Warning at 60 seconds for three minutes: a transient refusal (a rebuild deadline under a brief database stall) lands on the first retry ten seconds later and never reaches the dwell; the same shape as the pre-#493 candidate critical, without the page. Provisional, measure in #291. | [registry.rs#L67](../crates/qbit-prism-server/src/metrics/registry.rs#L67), [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismBlockCandidateLandingFailedCritical | An offered or reconciliation row whose audit landing has not succeeded after the offer (#493): the landing transaction is the only writer of the block's pool-block row, so its absence is the durable fact the collector reads, and a last_error naming a landing refusal (a prefix the coordinator and the collector share) covers a landed row that no longer authenticates; a retry that fails for a transient node or database reason, or a refused operator recovery, overwrites last_error but cannot make this age read zero while nothing has landed. The node accepted or rejected the block, the audit rebuild, its verification or the ledger landing refused, and the row is retried at the reconciliation backoff with read-only chain observations only. The age is measured from the offer reservation, the start of the post-offer lifecycle and the same instant the frontend's acceptance clock starts, so pre-offer retry backoff never counts toward it. An offered row counts before its first landing outcome (#510): a won block whose landing hangs in offered, waiting for build capacity with no deadline while its heartbeat keeps the claim, ages here instead of paging nowhere; a healthy offered row lands within the 60-second rebuild deadline, so it never reaches the three-minute warning dwell. Never a lost race: a lost race and a rejection land their audit before the chain verdict, so their pool-block row keeps this age at zero once landed. What is at risk is the block's audit, its pool-block row, the deferred solver credit and the next payout revision, which the successful landing writes; the block reward is on the chain regardless. Pages at 307 seconds for one minute, the same floor and dwell as PrismAcceptedRevisionWorkPendingCritical: a landing that fails after the frontend's own active-chain observation already pages that rule at 307 s (the landed identity is a known wait with no revision to deliver), and a landing that fails before it now pages here at the same instant, so a won block whose ledger landing keeps failing is never silent whichever step refused. By 307 seconds the row has been retried about eight times at the reconciliation backoff (ten seconds times the attempt count), so the failure is persistent, never a single deadline. Gated like the other candidate rules on a fresh snapshot and an available collector; no-data and evaluation errors are OK because the unavailable warning owns the missing measurement. Provisional, measure in #291. | [registry.rs#L67](../crates/qbit-prism-server/src/metrics/registry.rs#L67), [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismBlockCandidateMetricsUnavailable | Collector failure, cancellation or expiry after 30 seconds invalidates all four gauges, the unacknowledged and landing-failed ages included (#493). | [registry.rs#L66](../crates/qbit-prism-server/src/metrics/registry.rs#L66), [registry.rs#L67](../crates/qbit-prism-server/src/metrics/registry.rs#L67), [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismBlockSubmissionHeld | qbit_prism_block_submission_enabled is 1 while a frontend offers found blocks, 0 while PRISM_BLOCK_SUBMIT_ENABLED or the cluster's hold holds them, and -1 while the switch is on but the frontend has not read the hold (#661, #664); a production frontend must never hold (docs/mainnet-deployment.md go-live checks). The switch is fixed at process start and the hold changes only by an operator command; -1 shows only until a frontend first reads the hold, which the one-minute dwell covers after a restart. A later failed read keeps the last value read, so a database outage does not page here, and the windows ride over a failed scrape, which would otherwise restart the dwell. The windows carry the last reading for 4 minutes 30 seconds from the last successful scrape: PrismMetricsEndpointDown's 3-minute dwell and one 1-minute standard evaluation interval, as PrismPayoutRevisionListenerDown's windows do (#869), and one 30-second paging evaluation interval (#903). So a frontend whose scrapes fail while it is held keeps paging, its dwell completing on the carried reading, until PrismMetricsEndpointDown fires for it. The paging interval is there because this rule is evaluated in the paging group and PrismMetricsEndpointDown in the standard group, and Grafana offsets each group's schedule in 10-second scheduler ticks, so the paging evaluation at which the page resolves need not line up with the standard one at which PrismMetricsEndpointDown fires: with PrismPayoutRevisionListenerDown's carry alone, the margin could shrink to one tick. Whatever the two offsets, no evaluation is left uncovered while a scrape interval, its timeout and any ingestion or query lag add up to at most 40 seconds, the paging interval plus one tick, and the standard interval divides the dwell: 15-second scrapes with Prometheus's default 10-second timeout take 25. The cost: a reading up to 4 minutes 30 seconds old still pages, and a target removed from Prometheus's configuration while held pages for the carry, with no PrismMetricsEndpointDown for its instance after it. #666. | [registry.rs#L80](../crates/qbit-prism-server/src/metrics/registry.rs#L80), [metrics.rs#L146](../crates/qbit-prism-server/src/metrics.rs#L146), [snapshots.rs#L126](../crates/qbit-prism-server/src/metrics/snapshots.rs#L126), [server.rs#L55](../crates/qbit-prism-server/src/server.rs#L55), [server.rs#L392](../crates/qbit-prism-server/src/server.rs#L392), [submission_hold.rs#L127](../crates/qbit-prism-server/src/ledger/submission_hold.rs#L127), [config.rs#L635](../crates/qbit-prism-server/src/config.rs#L635) |
| PrismDatabaseUnavailable | Database collector unavailable (failure, cancellation, or no success for COLLECTOR_STALE_AFTER = 30 s, collected every 10 s) for two minutes, from #581's disk-exhaustion run, where the collector held unavailable through a 200 s outage while every snapshot-gated rule flapped; provisional, measure in #291. | [registry.rs#L82](../crates/qbit-prism-server/src/metrics/registry.rs#L82), [labels.rs#L71](../crates/qbit-prism-server/src/metrics/labels.rs#L71), [metrics.rs#L23](../crates/qbit-prism-server/src/metrics.rs#L23), [collectors.rs#L123](../crates/qbit-prism-server/src/metrics/collectors.rs#L123) |
| PrismBlockOfferStandbyUnconfirmed | A found block was offered in the last 30 minutes without a confirmed copy on the dedicated failover standby (#529). With PRISM_OFFER_STANDBY_APPLICATION_NAME set, each found block's offer first waits, up to PRISM_OFFER_STANDBY_FLUSH_WAIT_MS (default 250 ms), for that standby's flush_lsn to reach the primary's WAL flush position, which covers the block's candidate row and offer reservation. This counts the offers where it did not: absent (no standby connected under that name), lagging (still behind at the bound) or failed (the position could not be read, for example a writer role without pg_monitor). The block was offered anyway, since the wait never holds a block. Until the standby catches up, losing the primary also loses that block's ledger rows, so a block that reached the chain would have no candidate, audit or pool-blocks record on the promoted primary. The frontend log names each such block hash at WARN (block offer standby wait unconfirmed). Check the D3 standby rules (disconnected or lagging) and the writer role's pg_monitor grant; after any failover, reconcile the logged hashes as the ledger operations guide describes. A healthy standby confirms within a few milliseconds, so one unconfirmed offer is already a signal: no dwell, and the 30-minute window keeps it visible. Warning only: no block was held and no share acknowledgement waits on it. The counter only moves when the wait is configured and a block is found; no-data and evaluation errors are OK because the snapshot rules own missing measurements. Provisional, measure in #291. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [coordinator.rs](../crates/qbit-prism-server/src/coordinator.rs), [standby_durability.rs](../crates/qbit-prism-server/src/ledger/standby_durability.rs) |
| PrismDatabasePoolWaitHigh | Collector, instrumented ledger transaction and selected direct-query pool-acquire p99 >0.5 seconds, combining success and failure, from at least ten observed acquisition attempts in five minutes; provisional, measure in #291. | [registry.rs#L68](../crates/qbit-prism-server/src/metrics/registry.rs#L68), [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L16](../crates/qbit-prism-server/src/metrics/labels.rs#L16), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismDatabaseAdvisoryLockWaitHigh | Order and settlement advisory-lock p99 >1 second, combining success and failure, from at least ten observed waits for that lock in five minutes; #271 measured 15, 31 and 63 steady ORDER_LOCK waiters at one, two and four frontends without any native wait percentile, and PRISM_DATABASE_LOCK_TIMEOUT_MS bounds a single wait at five seconds by default; provisional, measure in #291/#447. | [registry.rs#L74](../crates/qbit-prism-server/src/metrics/registry.rs#L74), [labels.rs#L66](../crates/qbit-prism-server/src/metrics/labels.rs#L66), [labels.rs#L67](../crates/qbit-prism-server/src/metrics/labels.rs#L67), [connect.rs#L506](../crates/qbit-prism-server/src/ledger/connect.rs#L506), [connect.rs#L549](../crates/qbit-prism-server/src/ledger/connect.rs#L549) |
| PrismDatabaseAdvisoryLockFailuresCritical | Order and settlement advisory-lock failures >5% of that lock's waits over five minutes, from at least ten observed waits for that lock; #271 measured 15, 31 and 63 steady ORDER_LOCK waiters at one, two and four frontends and no native failure rate, and the default five-second PRISM_DATABASE_LOCK_TIMEOUT_MS turns a sustained wait into a failure; provisional, measure in #291/#447. | [registry.rs#L74](../crates/qbit-prism-server/src/metrics/registry.rs#L74), [labels.rs#L66](../crates/qbit-prism-server/src/metrics/labels.rs#L66), [labels.rs#L67](../crates/qbit-prism-server/src/metrics/labels.rs#L67), [connect.rs#L506](../crates/qbit-prism-server/src/ledger/connect.rs#L506), [connect.rs#L549](../crates/qbit-prism-server/src/ledger/connect.rs#L549) |
| PrismShareAppendAdmissionWaitHigh | Admission-wait p99 over 1 second, on the ORDER_LOCK hold ladder's one-second boundary, from at least 100 admissions in five minutes, for ten minutes. At production's ~50 shares/s (about 25/s on each frontend of the pair) an append holds its slot for a few milliseconds (its call, COMMIT and the connection's release round trip), so a wait needs fifteen appends in flight on one frontend, an ORDER_LOCK hold of at least 0.6 s. The load lanes' clean steady states acknowledge at a p99 of 3-8 ms, while #829's occurrences queued here for seconds (acknowledgement p99 5.5 s on 10-30 and 6.6 s in #835's run; a 0.96 s repeat stays under). One second is also PrismShareAckP99High's bound and the load gate's, so the two rules read together say where slow acknowledgements waited. Ten minutes is twice the window: one landing's queue leaves the window five minutes after it formed, so a landing never warns on its own (at 25/s it needs a settlement hold over about 4.6 s even to lift the five-minute p99 over a second, as 2.x.x's 4-5 s block minutes would), while a queue that persists does. Repeated landings warn when, in every five minutes for ten minutes, their holds' time beyond about 1.6 s adds up to more than about 3 s, for example a hold over 2.2 s every minute; #602's R2 budget for those holds is 250 ms, and with arrivals spread evenly a hold under 0.6 s never fills the fifteen slots. Provisional, measure in #291. | [registry.rs#ShareAppendStage](../crates/qbit-prism-server/src/metrics/registry.rs#ShareAppendStage), [labels.rs#AppendStage](../crates/qbit-prism-server/src/metrics/labels.rs#AppendStage), [labels.rs#AppendStageOutcome](../crates/qbit-prism-server/src/metrics/labels.rs#AppendStageOutcome), [append_admission.rs#AdmissionWait](../crates/qbit-prism-server/src/ledger/append_admission.rs#AdmissionWait), [append_admission.rs#acquire](../crates/qbit-prism-server/src/ledger/append_admission.rs#acquire), [registry.rs#SnapshotAvailable](../crates/qbit-prism-server/src/metrics/registry.rs#SnapshotAvailable), [registry.rs#SnapshotStale](../crates/qbit-prism-server/src/metrics/registry.rs#SnapshotStale) |
| PrismRuntimeLagHigh | Two-second native blocked-poll budget; five-minute evidence window and three-minute dwell replace the legacy lease-wake episode, provisional, measure in #291. | [registry.rs#L74](../crates/qbit-prism-server/src/metrics/registry.rs#L74), [registry.rs#L75](../crates/qbit-prism-server/src/metrics/registry.rs#L75), [registry.rs#L77](../crates/qbit-prism-server/src/metrics/registry.rs#L77), [labels.rs#L19](../crates/qbit-prism-server/src/metrics/labels.rs#L19), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismResidentMemoryHigh | Four GiB is an unqualified initial RSS bound; set against actual container headroom. Provisional, measure in #291. | [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L73](../crates/qbit-prism-server/src/metrics/registry.rs#L73), [registry.rs#L78](../crates/qbit-prism-server/src/metrics/registry.rs#L78), [registry.rs#L79](../crates/qbit-prism-server/src/metrics/registry.rs#L79), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismProcessMetricsUnavailable | Process collector expires after 30 seconds or on failure; unsupported platforms are unknown. | [registry.rs#L70](../crates/qbit-prism-server/src/metrics/registry.rs#L70), [registry.rs#L73](../crates/qbit-prism-server/src/metrics/registry.rs#L73), [labels.rs#L18](../crates/qbit-prism-server/src/metrics/labels.rs#L18), [metrics.rs#L39](../crates/qbit-prism-server/src/metrics.rs#L39) |
| PrismPublicStalenessRefusalsIncreasing | Any refusal is an actual endpoint staleness-budget breach; five-minute window is provisional, measure in #291. | [public_service.rs#L309](../crates/qbit-prism-server/src/api/public_service.rs#L309), [public_service.rs#L320](../crates/qbit-prism-server/src/api/public_service.rs#L320) |
| PrismPublicLedgerUnready | Readiness already rejects missing/failed probes and ages >= max(3 * probe interval, 15s). | [public_service.rs#L309](../crates/qbit-prism-server/src/api/public_service.rs#L309), [public_service.rs#L320](../crates/qbit-prism-server/src/api/public_service.rs#L320) |
| PrismPublic5xxSustained | Any sustained 5xx response, preserving deployed failure intent; five-minute window is provisional, measure in #291. | [public_service.rs#L309](../crates/qbit-prism-server/src/api/public_service.rs#L309), [public_service.rs#L320](../crates/qbit-prism-server/src/api/public_service.rs#L320) |
| PrismAcceptedRevisionWorkPending | Provisional warning at more than one second, with no additional dwell: the #275 budget is a target, not a measured production percentile; measure in #291. Missing series on a configured target and failed scrapes also warn. Counts only on a frontend that has had an authorized miner within the last 15 minutes (#758): a frontend with no miners has no mining.notify write that can close its wait, so a long-idle backup frontend would otherwise warn after every pool block, while a stall that drives every miner away keeps warning here for 15 minutes after the last one leaves, after the critical rule, gated on miners now, has resolved. The missing-series and failed-scrape warnings are not gated; a miner count absent for the whole window closes the gate, as an absent count does for the critical rule. Unknown tracking (a -1 age, the tracking-unknown gauge, or a missing unknown gauge) is owned by PrismAcceptedRevisionWorkTrackingUnknown, which dwells so a single failed refresh does not warn (#493); a known pending age beside unknown tracking still warns here and remains eligible for the critical rule. An offer the node accepted but has not reported active is an unlanded acceptance, excluded from this age and owned by PrismAcceptedBlockUnlanded (#493). | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [landing.rs](../crates/qbit-prism-server/src/metrics/landing.rs), [stratum.rs](../crates/qbit-prism-server/src/stratum.rs) |
| PrismAcceptedRevisionWorkTrackingUnknown | Unknown or incomplete local landing tracking (#493 point 7): the pending age is -1 (no known wait remains but tracking is unknown), the tracking-unknown gauge is one beside any known age, or the unknown gauge is missing on a configured target during a mixed-version rollout. The -1 age and the tracking-unknown gauge count only on a frontend that has had an authorized miner within the last 15 minutes, the pending warning's gate (#758). When this frontend cannot know the first revision that includes a block's landing, a committed revision proven to include it ends the unknown wait at the first eligible write at or above it, without a sample (#758): any local settlement that found the block already confirmed proves its own revision, and a first confirmation that committed without a bump (the fatal early return) proves only the revisions after it. A serving frontend so clears the wait at its next such write; a long-idle backup keeps it, quietly, until a miner receives work, or, when no authorized miner was connected at any instant since the block's acceptance, until the block matures, when the wait is closed without a sample (#820). The missing-gauge warning is not gated. Two-minute dwell: a failed template refresh marks tracking unknown only until the next successful refresh, one poll interval later (two seconds by default), so a single transient refresh error cannot span the eight consecutive 15-second scrapes this dwell requires, while a lost or cancelled settlement COMMIT reply persists until a later settlement of the block proves a covering revision and this frontend writes at it, and an unsettled orphan verdict, bounded-tracking saturation and lost ordering history persist until terminal evidence or restart; all still warn. No-data and evaluation errors alert so a missing measurement stays visible after the same dwell. Non-paging: the critical rule owns known stalls and gates out unknown ages itself; the pending warning owns the no-dwell budget signal. Measure the dwell in #291. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [landing.rs](../crates/qbit-prism-server/src/metrics/landing.rs), [stratum.rs](../crates/qbit-prism-server/src/stratum.rs) |
| PrismAcceptedRevisionWorkPendingCritical | Provisional critical floor of 307 seconds comes from the #413 incident duration, not an early-warning result. Gates (#493): the age must be known (not -1), the target scraped, and at least one authorized miner on the reporting frontend, because a frontend with no connected miners has no mining.notify write that can close its wait and would otherwise page after every pool block. The pending gauge is a live overlay rendered on every scrape, so it is not gated on the metrics snapshot: a database-pool stall that also stalls the health publisher must still page. The miner count is a snapshot family and may be a few refresh intervals old while the snapshot is stale; a false page on a frontend whose miners left inside that window is accepted in exchange for never missing a real stall. If every miner leaves a frontend during a stall, this page resolves and nothing else pages for that frontend: the coverage rules cannot fire with zero authorized clients and the connected-clients rule is a cluster-wide non-paging warning; the pending warning keeps reporting the age for 15 minutes after the last miner leaves (#758), and both report it again once a miner reconnects. One-minute dwell: the gauge is monotonic during a stall, so the dwell only absorbs a brief gate gap and stays well under the five-minute hold that delayed #413. No-data and evaluation errors are OK: the warning rules own missing or unknown measurements. The floor and dwell are literals in this specification, not deployment variables. A lost race on the offering frontend never counts here (#493 point 1): an offer the node accepted without an active-chain observation is an unlanded acceptance, excluded from the known pending age until an active-chain observation lands it or its orphan is proven, and reported by accepted_block_unlanded_seconds and PrismAcceptedBlockUnlanded instead. Measure thresholds and scrape/evaluation delay in #291; no operational deployment is claimed. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [landing.rs](../crates/qbit-prism-server/src/metrics/landing.rs), [stratum.rs](../crates/qbit-prism-server/src/stratum.rs) |
| PrismRevisionWorkBuildTimeouts | Any existing build deadline hit while locally observed accepted work awaits delivery; five-minute increase window is provisional, measure in #291. Successful builds and cancellation do not increment the counter. Only a known open wait counts (#493): while this frontend's tracking is unknown and no known wait remains, a deadline hit is an ordinary job-delivery failure, not a revision-work failure, and the tracking-unknown warning reports the unknown state instead. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [landing.rs](../crates/qbit-prism-server/src/metrics/landing.rs), [stratum.rs](../crates/qbit-prism-server/src/stratum.rs) |
| PrismAcceptedBlockUnlanded | An offer the node accepted (a null submitblock reply) that this frontend has not observed on the node's active chain for 30 minutes (#493 point 1). A lost tip race is settled as a proven orphan once a different block has PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS (default 6) confirmations at its height: about six minutes at the 60-second target spacing plus the reconciliation retry backoff, so a routine lost race leaves this gauge well inside the threshold. The reconciliation backoff is ten seconds times the row's attempt count, capped at an hour, and the count includes the pre-offer attempts, so the cumulative wait to the k-th retry is about 5k(k+1) seconds: the sixth competitor confirmation at 60-second spacing is reached around the eighth retry, about nine minutes, well inside 30 minutes, while a row that needed many pre-offer attempts starts its backoff higher and reaches 30 minutes in a few retries. Such an acceptance is never part of the known pending age, so the revision-work critical cannot page on it; a winning offer leaves this gauge at its first active-chain observation and joins the known age on its original acceptance clock. Past 30 minutes the row is not being reconciled, the node is not advancing, or the orphan verdict keeps failing: operator work, warned, never paged; the cluster-wide candidate oldest-pending rules see the same reconciliation row. -1 (none tracked while identity tracking is saturated) is owned by the tracking-unknown warning and does not fire here. Three-minute dwell like the other warnings; no-data is OK because the pending warning already reports a missing landing family. Provisional; measure in #291. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [landing.rs](../crates/qbit-prism-server/src/metrics/landing.rs), [stratum.rs](../crates/qbit-prism-server/src/stratum.rs) |
| PrismPayoutRevisionListenerDown | This frontend's payout-revision listener (#752) has not held its LISTEN for 10 minutes while it served miners (#843). While qbit_prism_payout_revision_listener_up reads 0, the frontend republishes after most announced same-tip payout revision bumps, such as another frontend's block confirmation, only at its next poll (a PRISM_BLOCKPOLL_SECONDS tick or a blockwait return), so until then its miners' shares on work at the superseded revision are refused stale-job (qbit_prism_stale_job_rejections_total{cause="payout_revision"}), and a block found on that work is kept only as far as block capture (#478) allows. That is every frontend's exposure before #752, so this warns and never pages. Counts only on a frontend that has had an authorized miner within the last 15 minutes, the revision-work warnings' gate (#758): an idle standby's listener costs no miner anything, and when miners fail over to a frontend whose listener is down, the 10-minute dwell starts as they arrive; a miner count absent for the whole window closes the gate, and after a restart it still counts the previous process's miners for the window. A scraped frontend that does not export the gauge, an image from before #834, counts as down under the same gate and dwell: its listener's state is unknown, not healthy. Why 10 minutes: the listener waits at most 5 seconds between attempts, so it is back within seconds of the database answering and an ordinary reconnect reads 0 for a scrape or two, while a database that keeps refusing the listener's connection, for example with max_connections not raised by the one more connection each frontend needs, holds it at 0 for good. 40 consecutive 15-second scrapes leave no reconnect behind, and an outage of the database itself pages PrismDatabaseUnavailable after two minutes, so a short one does not warn here as well. The 4-minute windows ride over a failed scrape, which would otherwise restart the dwell, and carry the last reading for 4 minutes from the last successful scrape, PrismMetricsEndpointDown's 3-minute dwell and one 1-minute evaluation interval (#869), so a frontend whose scrapes fail while this warns or dwells keeps warning or dwelling until PrismMetricsEndpointDown fires for it, while a scrape interval and its timeout stay within that 1-minute margin, the evaluation interval divides the dwell and both rules evaluate on one tick; a scrape that keeps failing is PrismMetricsEndpointDown's. Each evaluation reads the latest scrape, and one that finds the LISTEN holding restarts the dwell, so a listener that keeps reconnecting and dropping can warn late or not at all; its WARN lines show it. Not this rule's: a LISTEN that holds but hears nothing, as through a transaction-pooling proxy, reads 1; compare qbit_prism_payout_revision_announcements_heard_total across the node's frontends. No-data and evaluation errors are OK because PrismMetricsNoData and PrismMetricsEndpointDown own a missing target. Provisional, measure in #291. | [registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs), [events.rs](../crates/qbit-prism-server/src/metrics/events.rs), [revision_wake.rs](../crates/qbit-prism-server/src/coordinator/revision_wake.rs) |

<!-- generated-migration:end -->
