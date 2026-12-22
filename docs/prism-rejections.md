# PRISM Rejection Reasons

PRISM rejection reason IDs are stable machine-readable strings. Operator logs,
Prometheus metrics, Stratum error data, ledger rejected-row fixtures, and future
dashboard/API surfaces should use these IDs instead of parsing human messages.
This reference includes legacy IDs retained for historical records. The
[native metric inventory](prism-native-metrics.md) lists the current closed
share-rejection label set.

| Reason ID | Meaning |
| --- | --- |
| `stale-job` | The submitted share or block candidate no longer has valid job authority, including an obsolete tip/template outside stale grace, a payout revision that moved before the share's commit, or an expired/replaced publication lease refused before COMMIT. |
| `duplicate-share` | The same miner submitted a share with an already-seen header. |
| `low-difficulty` | The submitted share did not satisfy the miner's assigned share target. |
| `malformed-submit` | The `mining.submit` payload could not be parsed or assembled. |
| `unauthorized-worker` | The submit username did not match the authorized Stratum username/session. |
| `unknown-job` | The job ID was unknown or no longer active for that client. |
| `invalid-extranonce` | The extranonce field had an invalid shape for this coordinator. |
| `invalid-ntime-or-nonce` | `ntime` or `nonce` was not a 4-byte hex string. |
| `candidate-audit-mismatch` | Legacy taxonomy; no native share producer. The final PRISM audit bundle did not match the submitted coinbase. |
| `submitblock-rejected` | Legacy taxonomy; no native share producer. qbit `submitblock` rejected the candidate or did not advance to the submitted block. |
| `backend-rpc-unavailable` | A backend RPC dependency was unavailable while classifying a submission, including stale-grace parent lookup. Also chain authority the frontend could not prove (`current chain state is unavailable`) when no database failure explains it, including a published-work lease whose commit gate could not prove that authority immediately before COMMIT (#716; see "Commit-gate refusals"). Contention for the authority's locks there is waited out and the append retried; only contention that outlasts the acknowledgement deadline is refused this way. |
| `backend-database-unavailable` | A ledger database statement failed, or did not answer in time, while authorizing a session, a job or a submission (#581, #655): a database session allocation (`database unavailable`), issued-job persistence or resume (persistence that outlived the issued job's own deadline while it waited on the database included, whichever of that deadline and the statement it cut short failed first), the payout revision and payout state a submission is checked against (`current payout state is unavailable`), and readiness that aged out because the latest template refresh failed on the database (`current chain state is unavailable`). A Stratum session's own deadline that passes while the coordinator is still waiting on the database lands here too, with the session's message (`session allocation timed out`, `job persistence timed out`, `job resume timed out`, `initial job delivery timed out`; #655): the coordinator names each step it waits on the database for, and the session reads that at its deadline. For issued-job persistence those steps are its clock and revision reads and its batch or repair write; a compact repair's lock, build admission and encoding are not (a persistence that outlives the issued job's own deadline stays the database's whatever it was doing, as #581 decided). So does readiness that aged out while the refresh in flight has outlived its deadline, the health timeout, and is still waiting on the database, although it has not failed yet (`current chain state is unavailable`). So does a published-work lease's commit gate that cannot prove its authority while either holds (#716). A lock held past its bound, a full connection pool and PostgreSQL down land here; so does a cluster halted by its fatal state or a read-only database, whose payout read returns no row. A refusal on a path that also reads the node is attributed to whichever dependency failed, or, for a timeout, to the one the work was still waiting on. Not here: corrupt or changed stored data and a failed blocking task (`backend-rpc-unavailable`, as before), and a session timeout that passes while the work waits on anything the coordinator does not name as the database, such as the node, CPU work or admission behind other work (`backend-rpc-unavailable`, as before #655). |
| `internal-error` | An internal coordinator failure prevented normal classification. |
| `pool-closed` | The coordinator was no longer accepting shares. |
| `block-stale` | Legacy taxonomy; no native share producer. The block candidate height was stale against the active qbit tip. |
| `ledger-confirmation-failed` | The ledger did not record the share. For share-pass submissions, the commit was not sent or was rolled back. A share whose payout revision moved between its submit check and its commit is not answered here: the append's fence refuses it before any write as `stale-job`, cause `payout_revision` (#675), and while capture is on (`PRISM_CAPTURE_OVERPAY_CEILING_BPS` > 0) a share-pass submission that carries a found block is not refused at all: its block is captured and its answer follows the block's, as for a block-only proof (#657). Nor is a share whose published-work lease's commit gate could not prove its authority: since #716 that is answered as admission answers readiness it cannot prove, as is contention for that authority's locks that outlasts the acknowledgement deadline; shorter contention is waited out and retried (see "Commit-gate refusals"). For block-only proofs, and for share-pass proofs whose block was captured (#657), the node refused the block after the offer with a reply other than a side-chain one (an invalid block), or refused it with a side-chain reply and the block's landing or post-offer processing then failed (after an accepted or unknown offer such a block is still pending at the acknowledgement bound and is answered `ledger-outcome-unknown`); the WARN `share persistence failed` names the node's reply, and a later reorg or late landing can still credit it. Not here: a candidate abandoned before its offer, which is `stale-job` (#478; see "Stale-job causes"), and a block that lost a tip race after its offer, which is `stale-job`, cause `parent_grace` (#885): one the node held only off its best chain (`inconclusive`, `duplicate` or `duplicate-inconclusive`) and the chain then found not active, or a proven orphan (#415) the node did not refuse as invalid. |
| `ledger-outcome-unknown` | The ledger outcome was not known by the acknowledgement deadline; the share may still be credited (logged with `share_id`). |

The native coordinator exposes its produced reason IDs in:

- Stratum JSON-RPC error data as `{"reason_id": "<id>"}` when a rejection is
  classified.
- Prometheus as `qbit_prism_rejections_total{reason_id="<id>"}`.

For share telemetry, present unknown or empty IDs normalize to the bounded
`unrecognised` label. This is a metrics-only fallback, not a new protocol
response: the numeric error, message and reason metadata stay unchanged.
Explicit `internal-error` and missing (`None`) IDs retain the `internal-error`
label. The existing reason-less username-limit refusal is an authorization
event and never enters share-rejection telemetry. See the
[native inventory](prism-native-metrics.md) for the per-reason alert implications;
an `unrecognised` count indicates a real rejection with a reason outside the
known taxonomy, not a healthy or absent event.

For ready-pool refreshes, share validation follows the last qbit tip for which
the refresh path has a coherent, final-validated replacement bundle ready to
fan out.
`waitfornewblock` is a refresh trigger, not a publication event, and submit
handling does not race ahead by reading a merely detected tip while replacement
work is still being built. This is especially important when stale grace is
zero: miners keep receiving normal credit for the work the coordinator is still
advertising until the prepared tip, snapshot, and cancellation token are
published atomically. Direct issuance paths (initial delivery retries, Vardiff
retargets, reauthorization) stay pinned to the published snapshot during that
window for the same reason: work issued for a merely detected tip would have
every share rejected until publication. Block candidates independently recheck
qbit's live tip before `submitblock`, so an old-tip share accepted during
preparation is never sent as a stale block.

Stale-grace credited shares are accepted shares, not rejections. When
`PRISM_STRATUM_STALE_GRACE_SECONDS` is non-zero, a same-connection share whose
job parent is the parent of the current tip may be credited during that short
window, measured per connection from when it receives new-tip work (a share
stays creditable while the refresh pass has not reached its connection yet).
The window only opens on an observed tip flip, never at coordinator startup. PRISM never submits the old-tip header as a block; the share still has
to satisfy the assigned share target and is recorded with
`credit_policy=stale-grace`.

Clean refreshes on the current tip are separate from stale grace. The
coordinator retains their original immutable validation contexts for
`PRISM_STRATUM_SAME_TIP_JOB_RETENTION_SECONDS` (30 seconds by default), bounded
per client by `PRISM_STRATUM_SAME_TIP_JOB_RETENTION_PER_CONNECTION`. No
cross-client count cap can discard another client's unexpired work. Production
also requires a positive `PRISM_STRATUM_MAX_CONNECTIONS`, making the pool-wide
same-tip bound the product of the connection and per-connection limits. A share
submitted against one of these contexts uses the job's original worker,
extranonce, template fingerprint, and share target; a later Vardiff change
cannot alter its target.
It is accepted normally with no credit policy while its parent remains the
current tip. When the tip changes, the same context immediately falls back to
the ordinary stale-grace rules and is never extended by the same-tip window.
Disconnecting a client removes all retained contexts for that connection.

The existing broad counters remain for compatibility:

- `qbit_prism_stale_shares_total`
- `qbit_prism_duplicate_shares_total`
- `qbit_prism_low_difficulty_shares_total`

## Stale Classification Tip Source

The per-share `stale-job` check in `mining.submit` compares the job's parent
hash against the tip for which the refresh path published coherent work, not
against a per-share `getbestblockhash` RPC. This removes the
submit-races-ahead-of-the-refresh failure mode: a submit-path RPC could observe
a new tip seconds before jobs refreshed, and with
`PRISM_STRATUM_STALE_GRACE_SECONDS=0` (then pinned on mainnet) that rejected every
in-flight share on the old tip. The observed tip is also the anchor the
stale-grace window and evicted-job classification already use, so all three
now agree.

Fail-safe bound: normally the published tip is trusted only while it is younger
than `PRISM_SUBMIT_TIP_MAX_AGE_SECONDS` (default 10). A detected but unpublished
replacement extends that authority through healthy bundle construction, bounded
by `PRISM_TEMPLATE_REFRESH_FAILURE_EXIT_SECONDS` and measured from the first
divergence (later detected tips do not renew it). If refresh or reconciliation
stalls beyond that budget, submits fall back to the live RPC read instead of
accepting shares against a frozen snapshot.

## Commit-gate refusals

A share admitted under the published-work replacement lease must still hold
that original authority immediately before COMMIT. If its publication has
been replaced or its fixed lease/resume deadline expired, a completed typed
gate refusal produces the existing `stale-job` response:
numeric code **21**, message **`stale job`**. This is the same authority check
used before persistence, performed again after database waits. It changes
classification, not payout eligibility, stale grace, candidate authority or
the share acknowledgement deadline. No new credit is recorded for this refusal.

The gate reads its authority without waiting, because it runs under
`ORDER_LOCK`. When the tip poll, a fee or readiness write, or the publication
itself holds or is queued for one of the authority's locks, that read fails.
Contention proves nothing about the lease, so it is not a refusal (#716):
the attempt rolls back, writing nothing, and the append waits for the
authority outside `ORDER_LOCK` and any transaction. It then checks the lease
against that authority as the gate does. A lease that still holds runs the
append again under the same gate and the same acknowledgement deadline, so
the share keeps its credit; one revoked meanwhile gets the answer the gate
would have given. If the deadline passes while the append is still waiting
for the authority, the share is refused as authority the gate cannot prove
(below), never as a ledger failure: the authority held it back, not the
ledger. Once the append is running again, a deadline that passes is the
ledger's, as for any append: a timeout names the dependency the work was
still waiting on (#655).

Gate closure alone does **not** prove stale work. Authority the gate cannot
prove is answered as admission answers readiness it cannot prove (#716):
code **20**, message **`current chain state is unavailable`**. The reason is
`backend-rpc-unavailable`, or `backend-database-unavailable` when the latest
template refresh failed on the ledger database or the refresh in flight is
still blocked on it (#581, #655). That covers, at the gate or once the append
has waited out contention:
- unhealthy or unknown readiness, including a readiness epoch that changed;
- an unavailable tip observation;
- contention for the authority's locks that outlasts the acknowledgement
  deadline.

Before #718 these were `ledger-confirmation-failed`, and so was all
contention; from #718 until the retry, any contention was answered `current
chain state is unavailable`. Nothing is written, and neither a stale race nor
a ledger failure is proven. A share acknowledgement deadline that closes the
gate before COMMIT while the append is not waiting out contention, or a
refusal that records no closure, remains `ledger-confirmation-failed` (code
**20**). The first closure wins: if a lease fence closed the gate and its
ROLLBACK is still in flight at the deadline, the fence's answer stands.

For example, a non-refresh probe may observe a return to the published
parent while its cached observation has aged out. That does not prove the
unchanged publication or the original lease expired, so the refused append
is answered `current chain state is unavailable`, not `stale-job`. The winning
closure cause is fixed atomically: a subsequent tip change cannot turn a
timeout or backend refusal into an expected stale race. Once COMMIT has
started, later lease changes cannot change its result: confirmed credit stays
accepted, a definite rollback stays failed, and an unresolved outcome stays
`ledger-outcome-unknown`. An identical share already durably credited retains
its duplicate outcome even if a later gate refuses.

If the append has not returned by the acknowledgement deadline, the existing
timeout/unknown handling still applies; gate state alone does not replace a
completed ledger result, including its immutable-row duplicate check.

**Telling the cases apart in logs.** An append that waited out contention
for its authority logs INFO `share commit gate waited out contention for its
authority; appending again`, with its `share_id` and `waited_ms`, before each
further attempt. Within seconds of a tip change that is ordinary contention
with that tip's poll, fee and readiness writes, or publication; nothing was
refused. A `waited_ms` near the acknowledgement deadline means a writer held
an authority lock that long, which stalls admission too.

A gate refusal that isn't a proven stale lease logs INFO `share commit gate
refused before COMMIT`, with a `closure` field:
- `authority-unavailable`: the gate could not prove its authority. That is a
  readiness or tip-observation loss, not contention; investigate it as you
  would the same answer at admission.
- `authority-contended`: the acknowledgement deadline passed while the
  append was still waiting for a writer to release an authority lock. A
  writer held it that long, which stalls admission too.
- `deadline-or-cancelled` or `unspecified`: a strict refusal.

A WARN `share persistence failed` is a real ledger failure. That includes
`share commit deadline passed before COMMIT was sent`: a share that waited
out its acknowledgement deadline behind the ledger.
`PrismShareAppendFailures` counts only `ledger-confirmation-failed` and
`ledger-outcome-unknown`, so contention at a tip change does not fire it.
Refusals for authority the gate cannot prove count under
`backend-rpc-unavailable`, or `backend-database-unavailable` as above, in
`qbit_prism_rejections_total`.

The load harness follows the stable reason ID, including for mixed producer
versions and saved reports:

| Wire reason | Harness class before and after this change |
| --- | --- |
| `stale-job` | Expected race; excluded from `rejected_valid_shares`, never counted as accepted credit. |
| `ledger-confirmation-failed` | Backend refusal; remains in `rejected_valid_shares`, including the historical message `share was not committed because its commit gate closed`. |
| `backend-rpc-unavailable`, `backend-database-unavailable` | Backend refusal; remains in `rejected_valid_shares`. Since #716 they also cover a lease whose commit gate could not prove its authority (`current chain state is unavailable`). Contention for the authority's locks is waited out and retried, and is refused that way only when it outlasts the acknowledgement deadline. |
| `ledger-outcome-unknown` | Backend/uncertain outcome; remains in `rejected_valid_shares` and reconciliation. |
| Missing or unrecognised gate reason | Unknown; no stale exemption from the message alone. |

Older producers used the generic gate-closed message for both stale authority
and backend causes. Neither that message nor proximity to a tip change can
retroactively distinguish them. The raw #447 matrix reports are unavailable
for this change, so no historical verdict recomputation is claimed; the
recorded verdicts and D1 rule remain unchanged. Any future comparison must
name its source reports and show the old/new policy explicitly, preserving
ambiguous failures unless independent causal evidence resolves them.

Rejections are counted, never logged per share or written to the ledger.
Diagnose reject spikes from `qbit_prism_rejections_total{reason_id}` and
`qbit_prism_share_ack_seconds{result="rejected"}`, then use the stale-job
causes below. The native runtime has no
per-share or per-job stdout logging; it does not read the retired Python
`PRISM_HOT_PATH_LOG` <!-- retired-setting: PRISM_HOT_PATH_LOG --> debugging switch. Prepared fanout passes validate tip and chain-view trust once per
pass (minting a validation token; per-client deliveries consult only
in-memory token state) plus a post-fanout re-validation, so per-client RPC
round trips never return to the delivery path.

## Stale-job causes

Every `stale-job` rejection keeps its wire reason, numeric code 21 and message.
`qbit_prism_stale_job_rejections_total{cause}` records which of the six
decisions below refused the share, once, at that decision. The share observation
counts the same rejection once as `reason_id="stale-job"`. While a published
lease is in force, `published_lease` is the lease's one refusal with a cause:
the job is not the lease's publication. The other causes keep their own
decisions around it. `resume_expired` and `fee_floor` are decided before the
lease is taken and count as they do without one, and a share the lease
admitted is still subject to the append's payout-revision fence, which counts
it under `payout_revision` when a settlement moves the revision before the
append reads it (#675). Three refusals on the lease path keep the coarse
reason without a label in this six-cause series: a lease that cannot be
proved, lease revalidation, and commit-gate refusals. A lease cannot be proved
when its prior balances changed, when the publication was replaced or the
lease's bound passed while its payout state was read, when the observed tip
returned to the published tip during that read and the payout revision has
moved since the publication, or when the published tip's own observation aged
past the submit tip age (`PRISM_SUBMIT_TIP_MAX_AGE_SECONDS`) outside the build
budget. The budget extends that age only while the observed tip differs from
the published one, so a poll outside a refresh that finds the tip back on the
published tip ends the extension without renewing the observation. The series'
sum is therefore not a total of all stale responses.
`unknown-job` has no cause series. Stale-grace credit is an accepted
share, counted by `qbit_prism_grace_credited_shares_total`, not a cause.

The decisions run in this order, and a share that would fail several is
counted only under the first one it reaches. No later check runs just to choose
a cause, and backend-unavailable answers are never stale-job causes.

| Cause | Decision | What to check |
| --- | --- | --- |
| `resume_expired` | Stratum found the job's absolute resume lease expired after restoring it for a reconnected miner, before submitting to the coordinator. Message `stale job`. | Reconnect churn and how long miners take to resubmit old work: `qbit_prism_connections`, `qbit_prism_stratum_connection_refusals_total` and the retention settings `PRISM_STRATUM_SAME_TIP_JOB_RETENTION_SECONDS` and `PRISM_STRATUM_STALE_GRACE_SECONDS`, whichever is longer. |
| `fee_floor` | The coordinator found the job's CTV fanout fee below the live relay floor, or the floor unavailable. Message `job CTV fee is below the current relay floor`. | Node relay policy and mempool minimum fee, then whether replacement work reached miners: `qbit_prism_authorized_missing_current_work` and `qbit_prism_stratum_current_tip_coverage_gap_seconds`. |
| `published_lease` | The published tip and the observed tip differ, because a new tip's work is being built, so the share is admitted on the published lease; its job is not from the publication the lease was taken for. The lease proves that one publication and no other, deliberately (#979): a job from an earlier publication of the same tip is refused here even when that publication had the same parent, payout revision, prior balances and fee, although the two decisions below compare parent and payout revision alone and credit the same job just before this window, and stale grace credits it just after. This decision runs before those two, so in this window a job on an older parent or an older payout revision, block-only work included, is counted here and not under `parent_grace` or `payout_revision`. Message `stale job`. | How long a new tip's work takes to publish, and how often work is republished on one tip while sessions keep the earlier jobs: `qbit_prism_refresh_seconds{trigger="tip"}` against its `reanchor`, `shares` and `template` triggers, `qbit_prism_stratum_current_tip_coverage_gap_seconds`, and the retention setting `PRISM_STRATUM_SAME_TIP_JOB_RETENTION_SECONDS`. A rate that follows each tip change for the length of that build is this rule at work, not a fault. |
| `parent_grace` | The job's parent is not the published tip, and stale grace was unavailable, expired, or the job's parent is not the new tip's immediate parent. Block-only work (#478) is counted here after a tip change without any grace check, and so is a capture abandoned before its offer because its parent is no longer the tip. So is a deferred-share proof whose block lost a tip race after its offer (#885): the node answered a side-chain reply and the chain observation after its landing (or its landing run again after a lost payout-revision race) found it not active, or the block was settled as a proven orphan the node did not refuse as invalid; an INFO line names the block, the reply and the reason. A reorg that later activates such a block still credits its share. Message `stale job`. | Tip freshness and delivery: `qbit_prism_stratum_semantic_current_work_ratio`, `qbit_prism_authorized_missing_current_work`, `qbit_prism_stratum_current_tip_coverage_gap_seconds`, `qbit_prism_job_delivery_failures_total` and `qbit_prism_grace_credited_shares_total`. |
| `payout_revision` | The parent is current, but either the job's payout snapshot or the current published payout snapshot disagrees with the durable payout revision, and no share-lease exception applies. Since #478 a block-bearing proof from ordinary work on the active tip is captured instead and is not counted here. Counted here: block-only work, which a same-parent payout replacement retired (its plain shares, and the share of a block captured from it), and a capture abandoned before its offer by the overpay ceiling or with capture off. Also counted here, after every check above passed (a stale-grace share included): a share-pass submission whose revision a settlement moved before the append's fence read it under `ORDER_LOCK`, refused there before any write (#675). That is a plain share, or a block-bearing one with capture off, whose lost block a WARN names; with capture on its block is captured instead (#657). It is counted when the miner is answered `stale-job`; a block-bearing append still waiting at its acknowledgement deadline was answered `ledger-outcome-unknown` instead and is not. Around each pool block: the block moves the revision twice on its new tip, when a frontend first records the tip and when the landing confirms the block, so work published on the new tip in between is superseded at the confirmation. Since #752 the confirmation (like every same-tip bump) notifies every frontend through PostgreSQL, and each republishes at once instead of at its next `PRISM_BLOCKPOLL_SECONDS` tick; what is still counted here is a share on that work sent before the replacement reached its session. A frontend whose notification listener is down keeps its tick and logs a WARN, at most once a minute, until it reconnects. Message `stale job`. | Payout revision changes and replacement delivery: `qbit_prism_pending_job_builds`, `qbit_prism_job_delivery_successes_total`, `qbit_prism_job_delivery_failures_total` and the coverage series above. |
| `window_not_held` | A block-bearing proof passed every check above, but the candidate enqueue, in the transaction that would write the candidate, found that the current primary does not hold the window its coinbase pays: the window's last row is absent or is another share credited after the window's anchor (#619). After an asynchronous promotion that lost the end of the replication gap, a session can still hold a job on work read from the lost history. The block is never enqueued or offered, and the share it carried is not credited. Message `stale job`; a WARN names the block and #619. The ledger counts the refusal itself, so one that finishes after the miner's acknowledgement deadline (the miner then saw `ledger-outcome-unknown`) is counted too. | A database promotion: the refresh logs and `qbit_prism_refresh_seconds{trigger="writer_timeline"}`, then the HA reference's promotion steps. See [the #619 design note](prism-async-promotion-gap-blocks.md). |

The native registry has no per-worker, evicted-job, job-build or tip-refresh
histograms; `docs/prism-native-metrics.md` is the complete inventory.

The native runtime does not read the retired Python worker-label cap
`PRISM_WORKER_METRICS_LIMIT` <!-- retired-setting: PRISM_WORKER_METRICS_LIMIT -->.
