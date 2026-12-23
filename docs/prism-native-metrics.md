# Native metric inventory

The coordinator (`run`) owns one process-local registry shared by Stratum,
background collectors, and the runtime monitor. `/metrics` renders cached
observations, with the pool-acquisition histogram, collector measurements,
#277 freshness, collector age/availability, the landing and node ages, the
accepted-share counter and `qbit_prism_rejections_total` (#581), and runtime state
read at scrape time. `qbit_prism_rejected_shares_total` and the stale, duplicate and
low-difficulty totals still come from the cached body.
Scraping performs no database, node, or filesystem I/O. Public-api metrics retain
their existing contract.

The generated table below is the sole inventory for both roles: **48 coordinator
families and 15 public families**. Names, types and meanings for `run` come from
[registry.rs](../crates/qbit-prism-server/src/metrics/registry.rs#L42), with bounded
label values from [labels.rs](../crates/qbit-prism-server/src/metrics/labels.rs#L15).
[Compatibility annotations](prism-metric-metadata.json) add replacement names
and the pre-existing public producer contract. Regenerate with
`python3 scripts/generate_prism_metrics.py`; the ungated observability tests
scrape real HTTP listeners for both roles and both public replica modes, compare
families in both directions, and check the generator for drift.

Every coordinator family has HELP and TYPE
metadata, including families declared without samples. The public role retains
its existing untyped exposition, except
`qbit_prism_public_audit_artifact_refusals_total`, which carries both; the
inventory records the counter/gauge intent from its producer. Public response/cache label sets are lazy and appear after a
request; replica gauges appear only with `PRISM_PUBLIC_REPLICA_MODE=require`.
Default histogram boundaries in seconds are 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
1, 2.5, 5, 10, 30, and +Inf. `qbit_prism_share_ack_seconds` adds 15 and 20.
`qbit_prism_ctv_fanout_broadcaster_chunk_rows` counts rows, not seconds, and
exports the single finite bound 1; every other histogram uses the default
ladder. Histograms also export `_sum` and `_count`. See the
[histogram consumer guide](prism-metrics-histogram-consumers.md) for the five
added series per process, elapsed-time attribution, quantile changes,
mixed-version queries and the chunk-row histogram.
Bucket samples add `le`; the table lists producer labels. `job`, `instance` and
`network` are deployment scrape labels, not native metric dimensions. See the
[deployed-alert migration and draft diff](prism-alert-migration.md) for the
consumer contract and threshold evidence.

Before the first complete health/metrics publication, scrapes expose the full
initialized registry while snapshot availability remains 0, snapshot age remains
-1, and `x-prism-metrics-state` remains `unavailable` without an `Age` header.
This includes declared histogram metadata without samples for unwired producers;
rendering the startup registry does not create a publication timestamp.

## Cutover inventory

<!-- generated-inventory:start -->
<!-- Run: python3 scripts/generate_prism_metrics.py -->

| Family | Type | Labels | Role | Meaning / status | 2.x.x name replaced |
| --- | --- | --- | --- | --- | --- |
| `qbit_prism_accepted_block_revision_work_pending_seconds` | gauge | none | run | Monotonic age of the oldest known locally observed acceptance awaiting revision work delivery; -1 when only unknown tracking remains, zero when none; each frontend tracks every block it observes, and a frontend with no connected miners keeps waiting. Computed at scrape time and overlaid on cached metric bodies. A second acceptance never resets the oldest known unresolved delivery wait; a failed build does not clear it. Unknown intervals are exposed independently by accepted_block_revision_work_tracking_unknown, so they cannot mask a separate measured stall. Lost ordering history makes pending age unknown. An offer the node accepted without an active-chain observation is an unlanded acceptance (#493): excluded here and reported by accepted_block_unlanded_seconds until an active-chain observation lands it on its original acceptance clock or a proven orphan closes it. | none |
| `qbit_prism_accepted_block_revision_work_tracking_unknown` | gauge | none | run | Whether any local landing observation is unknown or incomplete; independent of known pending delivery age. Process-local boolean, zero at a fresh start and one for incomplete observation, lost target knowledge or bounded tracking saturation. May be one alongside a positive known pending age; never treat a known age as proof that all tracking is complete. No labels. | none |
| `qbit_prism_accepted_block_to_revision_work_seconds` | histogram | `result=published,degraded,superseded` | run | Frontend-local definitive acceptance observation to first successful mining.notify write carrying compatible post-landing payout work, in seconds; each frontend samples every block from its own observation, so a sum across instances counts one block once per frontend. Frontend-local monotonic timing; no inference of a peer node acceptance timestamp. Every result ends at successful mining.notify write, not prepared publication or proof-to-first-offer. Superseded means a later payout revision arrived before delivery and measures through replacement-work delivery. The pending gauge retains unresolved delivery age. Finite buckets: 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 307 and 600 seconds. | `qbit_prism_accepted_block_preview_publication_seconds` |
| `qbit_prism_accepted_block_unlanded_seconds` | gauge | none | run | Monotonic age of the oldest definitive submitblock acceptance this frontend has not yet observed on the node's active chain, such as a lost tip race until its orphan proof; never part of the known pending delivery age; zero when none, -1 when none is tracked and identity tracking is saturated; while the terminal probe that carries peer orphan evidence fails, the pending gauge reads -1 and the tracking-unknown gauge one even if only unlanded acceptances are open. Computed at scrape time and overlaid on cached metric bodies (#493). Set by the offering frontend at a definitive null submitblock reply; an active-chain observation (the post-offer landing observation, a reconcile proof or a settlement) lands the block, which then joins accepted_block_revision_work_pending_seconds on its original acceptance clock; a committed proven orphan closes it without a histogram sample. An unlanded acceptance never contributes to the known pending age, never attributes a build deadline and is not unknown tracking: a lost tip race is a known state. -1 only when none is tracked and identity tracking is saturated, so an unlanded acceptance may be untracked; a tracked unlanded age stays visible beside saturation, and the tracking-unknown gauge is one either way. While the terminal probe (the ten-second collector read that carries peer orphan evidence) fails or is cancelled, an unlanded-only frontend reads tracking unknown and a -1 pending age, because the lost race's orphan evidence is unreadable; this gauge keeps its age, and the next successful read restores the known state. Warned by PrismAcceptedBlockUnlanded at 30 minutes, never paged. | none |
| `qbit_prism_accepted_shares_total` | counter | none | run | Shares accepted by this instance since process start. Process-local counter; legacy canonical ledger count was persistent. Read from the Stratum listeners at scrape time and overlaid on cached metric bodies (#581), so the share-refusal rules see acceptances stop while the health publisher, and with it the cached body, waits on an unavailable database. | `qbit_prism_accepted_shares_total` |
| `qbit_prism_admission_admitting` | gauge | none | run | Whether this frontend admits miners (3.1): 1 while its readiness endpoint answers ready and, in dual-writer mode, its Stratum listeners accept connections, unless a listener cannot bind its address for want of descriptors or kernel memory (qbit_prism_stratum_listener_accepting reads 0 then); 0 before its first admission, after a withdrawal and in a stale snapshot; no sample unless dual-writer mode or the readiness endpoint is on. Set by the health publisher at each publication (3.1) once `PRISM_DUAL_WRITER` is on or `PRISM_READINESS_PORT` is set; it is 1 exactly while `qbit_prism_admission_state` reads `admitting` or `grace`, and a stale snapshot serves it as 0, as the endpoint and the listeners treat a decision that old. The readiness endpoint answers 200 only while it is 1 and the decision is younger than the health freshness budget. No firing rule of its own; the pair's monitoring pages on a preferred node that stays at 0. | none |
| `qbit_prism_admission_state` | gauge | `state=starting,admitting,grace,withdrawn` | run | This frontend's admission state (3.1), 1 on the current state's series and 0 on the others: starting (never admitted), admitting, grace (still admitting through a readiness dip shorter than PRISM_READINESS_GRACE_SECONDS) or withdrawn; the last decision, also in a stale snapshot, where qbit_prism_admission_admitting reads 0; no samples unless dual-writer mode or the readiness endpoint is on. Every state's series appears at zero, `starting` at one, when admission is first exposed. `starting`: never admitted since the process started (a restored node pulling its own log back stays here). `grace`: readiness is false, less than `PRISM_READINESS_GRACE_SECONDS` (10 s by default) after the last publication that found the frontend ready, as through an ordinary tip or payout-revision rebuild. A stale snapshot keeps the last decision's state, while `qbit_prism_admission_admitting` and the gated listeners' `qbit_prism_stratum_listener_accepting` read 0 in it: a decision that old admits nothing. `withdrawn`: admitted once, then a hard fault (`own-log-behind`, `writer-not-local`) or a readiness dip longer than the grace. | none |
| `qbit_prism_admission_withdrawals_total` | counter | `reason=own-log-behind,writer-not-local,not-ready` | run | Times this frontend stopped admitting miners since process start (3.1), by what withdrew it: own-log-behind or writer-not-local without waiting for the grace, not-ready once readiness stayed false for the whole grace; no samples unless dual-writer mode or the readiness endpoint is on. Counted once per transition from admitting (or grace) to withdrawn, by the reason at that moment; every reason starts at zero when admission is exposed. `own-log-behind` and `writer-not-local` withdraw without waiting for the grace (`writer-not-local` for a database that stopped answering once its last answer is four seconds old), `not-ready` after the grace. A withdrawn dual-writer frontend closes its Stratum listeners, and on a withdrawal for a definite fault (the own log behind, or a database that answered that it is not this node's writable one) its accepted sessions too, each after the request in hand, which can still land, so the Hashbalancer's layer-4 observation and readiness check move its miners to the other node. | none |
| `qbit_prism_authorized_clients` | gauge | none | run | Current local authorized Stratum connections. | `qbit_prism_stratum_authorized_connections` |
| `qbit_prism_authorized_missing_current_work` | gauge | none | run | Authorized connections missing the current semantic work generation. | none |
| `qbit_prism_authorized_with_current_work` | gauge | none | run | Authorized connections holding the current semantic work generation. | `qbit_prism_stratum_clients_with_current_tip_jobs` |
| `qbit_prism_block_candidate_oldest_landing_failed_seconds` | gauge | none | run | Oldest cluster-wide time since the offer reservation of an offered or reconciliation row whose audit landing has not committed (no pool-block row) or whose last error names a landing refusal; zero when none, or -1 when unknown. Read in the same database snapshot as the other candidate gauges (#493 review M1): the oldest offered or reconciliation row whose landing has not committed (the landing transaction is the only writer of the block's qbit_pool_blocks row, so its absence is the durable fact) or whose last_error carries the landing-failed prefix the coordinator and the collector share (a landed row that no longer authenticates): a row the node accepted or rejected whose audit rebuild, verification or ledger landing keeps refusing and is retried at the reconciliation backoff. Since #510 an offered row counts before its first landing outcome too: a won block whose landing hangs in offered (waiting for build capacity, which has no deadline, while its heartbeat keeps the claim) ages here instead of reading zero, and a healthy offered row lands within the 60-second rebuild deadline, well inside the warning dwell. A retry that fails for a transient node or database reason, or a refused operator recovery, overwrites last_error but not the missing pool-block row, so the age never reads zero while nothing has landed. Measured from offer_reserved_at, the start of the post-offer lifecycle, so pre-offer retry backoff never counts toward it. Zero for a lost race and for a rejection once its audit has landed, because the landing runs before the chain verdict and writes the pool-block row. PrismBlockCandidateLandingFailed warns at 60 s for 3 m and PrismBlockCandidateLandingFailedCritical pages at 307 s for 1 m, the same floor and dwell the revision-work critical applies when the landing fails after the frontend's own active-chain observation, so a won block whose landing keeps failing is never silent. -1 with the other candidate gauges when the collector fails. | none |
| `qbit_prism_block_candidate_oldest_pending_seconds` | gauge | none | run | Oldest cluster-wide pending candidate age, or -1 when unknown. Counts every unfinished outbox state: pending, offer_reserved, offered and reconciliation (A/#266). Excludes rows settled as proven orphans (#415, migration 015): those are terminal, so a lost tip race leaves these gauges once a different block has PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS confirmations at its height. Since #493 the paging rule reads block_candidate_oldest_unacknowledged_seconds instead, so an acknowledged lost race in reconciliation warns but never pages; this gauge keeps its all-unfinished meaning and feeds the 15-second warning and the 30-minute stuck warning. | `qbit_prism_block_candidate_oldest_pending_seconds` |
| `qbit_prism_block_candidate_oldest_unacknowledged_seconds` | gauge | none | run | Oldest cluster-wide candidate age the node has not accepted: pending and offer-reserved rows, offered rows whose one submitblock outcome is unknown (not a row adopted on the node's active-chain evidence), and rows the node rejected unless the reply names a side-chain block; zero when every unfinished row was accepted, or -1 when unknown. Read in the same database snapshot as the two all-unfinished gauges (#493): the unfinished rows the node has not accepted are pending and offer_reserved rows, offered or reconciliation rows whose one submitblock outcome is unknown (a transport failure or timeout, or a reservation whose call was lost with its frontend; a row adopted on the node's own evidence that its block is active carries the adoption reply and is excluded), and rows the node definitively rejected unless the reply names a side-chain block (inconclusive, duplicate, duplicate-inconclusive: a lost tip race). A node-accepted lost race awaiting its orphan proof and a landing that keeps failing after acceptance are unfinished but accepted, so they age only block_candidate_oldest_pending_seconds (and the landing-failed gauge). PrismBlockCandidateOldestPendingCritical pages on this gauge, falling back to the all-unfinished age on a target that does not export it yet; PrismBlockCandidateStuck warns on the all-unfinished age at 30 minutes. -1 with the other candidate gauges when the collector fails. | none |
| `qbit_prism_block_candidates_orphaned_total` | counter | none | run | Offered block candidates this instance settled as proven orphans since process start. Counts offered-candidate orphan settlements whose successful completion this instance observed after commit (#415): its landed audit is durable, and one coherent tip observation showed a different block active at its height with at least PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS confirmations. May undercount if cancellation or restart occurs after the database commit and before the process records completion. Never counts a failed observation; a reorg that later reactivates the block is credited by the reorg reconciler without touching this counter. Process-local; starts at zero. No firing rule. | none |
| `qbit_prism_block_candidates_pending` | gauge | none | run | Cluster-wide nonterminal candidate count, or -1 when unknown. Counts every unfinished outbox state: pending, offer_reserved, offered and reconciliation (A/#266). Excludes rows settled as proven orphans (#415, migration 015): those are terminal, so a lost tip race leaves these gauges once a different block has PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS confirmations at its height. Since #493 the paging rule reads block_candidate_oldest_unacknowledged_seconds instead, so an acknowledged lost race in reconciliation warns but never pages; this gauge keeps its all-unfinished meaning and feeds the 15-second warning and the 30-minute stuck warning. | `qbit_prism_block_candidates_pending` |
| `qbit_prism_block_offer_standby_wait_total` | counter | `outcome=confirmed,absent,lagging,failed` | run | Found-block offers that waited for the failover standby's WAL flush first (#529, PRISM_OFFER_STANDBY_APPLICATION_NAME), by how the wait ended; every one was offered. Counted once per found-block offer when PRISM_OFFER_STANDBY_APPLICATION_NAME is set and PRISM_OFFER_STANDBY_FLUSH_WAIT_MS is positive, after the offer reservation commits and immediately before submitblock (#529). `confirmed`: the flush_lsn in pg_stat_replication of every standby connected under that name reached the primary's WAL flush position read after the reservation, so the candidate row and reservation survive the standby's promotion. `absent`: no standby connected under that name (streaming or catching up), so the offer did not wait. `lagging`: the standby was still behind at the bound; the WARN log carries lag_bytes. `failed`: the positions could not be read (a database error, no answer before the bound, or a writer role without pg_read_all_stats, which pg_monitor includes). Every outcome is offered; every outcome but `confirmed` logs the block hash at WARN for post-failover reconciliation. The wait itself is logged per block as waited_us. Process-local; every series starts at zero. Warns through PrismBlockOfferStandbyUnconfirmed. | none |
| `qbit_prism_block_proof_ack_capped_total` | counter | `path=share,block_only` | run | Block-bearing submissions answered ledger-outcome-unknown because their acknowledgement bound (#574: share_commit_timeout, plus the share grace for an append whose COMMIT was in flight) passed before the append, enqueue or landing finished, by the wait that was cut short; the block and any deferred share are still landed and credited. Counted once per block-bearing submission answered before its outcome was known (#574). `block_only`: a captured (#478) or below-target block proof whose deferred share waits for its own frontend's landing, or for its duplicate probe and candidate enqueue, past `share_commit_timeout` itself (`PRISM_SHARE_COMMIT_TIMEOUT_SECONDS`, 15 s by default; it was at least 60 s before #574). `share`: a share-pass append carrying a found block that had not committed by the share deadline, or by its grace when COMMIT was already in flight, the same bounds as a plain share; it is never refused, so it runs on; and a share-pass append that captured its block because the payout revision moved before its commit (#657), whose deferred share then waits for its block's landing as a `block_only` proof's does, up to the same share deadline. Either is answered `ledger-outcome-unknown` (Stratum error 20, "share outcome is not yet known"), the same reply as any share still pending at its deadline, so it also counts in `qbit_prism_rejections_total{reason_id="ledger-outcome-unknown"}` and feeds PrismShareAppendFailures; the WARN log names the block hash, share id, phase and elapsed_ms. Only the wait ends at the bound: the probe, enqueue, append and landing run on, so the block is still offered and landed and its share is credited once when that commits. Process-local; both series start at zero. No firing rule of its own. | none |
| `qbit_prism_block_submission_enabled` | gauge | none | run | Whether this frontend offers found blocks to its node and lets its CTV fanout broadcaster send: 1 normally, 0 while PRISM_BLOCK_SUBMIT_ENABLED is off (#291) or the cluster holds block submission (#664), so block candidates stay pending and no fanout is sent, -1 while the switch is on but the frontend has not yet read the cluster's hold; a later failed read keeps the last one. | none |
| `qbit_prism_block_submit_seconds` | histogram | none | run | Locally validated block proof to first node offer; requires the offer owner's timestamp boundary. Observed once per block by the offering frontend after its one submitblock call returned, from the enqueuing frontend's proof-observation wall clock to the offering frontend's wall clock immediately before the send (A/#266). No sample for a row without a proof time, for a negative interval (host clock skew) or on a recovery; a crash between the call and its outcome commit may lose the sample. No firing rule. | `qbit_prism_block_submit_seconds` |
| `qbit_prism_blocks_total` | counter | none | run | Blocks confirmed by this instance since process start. Native confirmed-block process counter; not the legacy node-acceptance accounting boundary. | `qbit_prism_blocks_accepted_total` |
| `qbit_prism_capture_offer_decisions_total` | counter | `decision=offered,abandoned_ceiling,abandoned_disabled` | run | Offer decisions this instance made for pending blocks on the current tip whose payout revision was superseded (#478 block capture), by decision. #478 block capture. `offered`: the block's positive as-issued float (the most debt its confirmation can create, in any order) was within `PRISM_CAPTURE_OVERPAY_CEILING_BPS` of the coinbase value, and the block was reserved for its one offer, decided in the reservation's transaction. `abandoned_ceiling`: the float exceeded the ceiling and the pending block was abandoned; the WARN log names the bound and the ceiling, and `qbit_prism_payout_divergences` keeps both. `abandoned_disabled`: the ceiling is 0, so the block was abandoned as before #478 (recorded as decision `disabled`). The miner of an abandoned capture is answered `stale-job`, never `ledger-confirmation-failed`. A bound that cannot be computed abandons nothing: the offer fails and is retried. Process-local; every series starts at zero. No firing rule. | none |
| `qbit_prism_carry_forward_debt_sats` | gauge | none | run | Sum of negative carry-forward balances, in sats, read from the canonical balances at this instance's latest balance change or full refresh, or -1 before one. Read from the canonical balances after every confirmation or deactivation this frontend commits and at every full refresh snapshot that reads them; a dual-writer carry-free snapshot reads no balances and leaves it unchanged. Zero when no account is negative. Process-local. No firing rule. | none |
| `qbit_prism_carry_owner_alert` | gauge | none | run | Dual writer: 1 while the carry owner guard needs an operator, a carry-free state other than not_owner or peer_unconfirmed, else 0; no sample in single-writer mode. Dual writer only. Fire on 1 held for a few minutes: the guard is in `config_mismatch`, `setting_pending` for 30 minutes or more, `node_unidentified`, `own_journal_behind_peer`, `own_journal_rolled_back`, `claim_not_vetted`, `peer_claims_ownership`, `peer_journal_behind` or `layout_mismatch` (the pair issues work with different coinbase tags or extranonce2 widths), or in `no_journal_row` or `peer_not_seeded` after its start-up (2 minutes after the own-log latch is first set, or 10 minutes if it never is; see `qbit_prism_carry_owner_state`). Carry payments wait while it is 1; nothing is paid twice. Process-local; no sample until the guard's first decision. | none |
| `qbit_prism_carry_owner_peer_checks_total` | counter | `result=answered,failed` | run | Dual writer: live reads of the peer's node-role journal by this frontend's carry owner guard, by result; no samples in single-writer mode. Dual writer only, and only on a node whose setting and journal claim ownership: the others need no peer read. `failed` counts reads that could not reach or read the peer's journal; an owner confirmed since its start keeps paying through them, because the peer can acquire ownership only after reading this node's `release` row. Process-local; no samples until the first check. | none |
| `qbit_prism_carry_owner_state` | gauge | `state=paying,not_owner,node_unidentified,no_journal_row,config_mismatch,setting_pending,own_journal_behind_peer,own_journal_rolled_back,claim_not_vetted,peer_claims_ownership,peer_journal_behind,peer_not_seeded,peer_unconfirmed,layout_mismatch` | run | Dual writer: one sample per carry owner guard state, 1 for the state this frontend builds work in and 0 for the others: paying, or why its work is carry-free; no samples in single-writer mode. Set by the carry owner guard (`carry_owner.rs`) at every check, about every 2 s, in dual-writer mode only. `paying`: the setting `PRISM_CARRY_OWNER`, this node's latest `qbit_prism_node_roles` row and a live read of the peer since this process started agree that this node is the only carry owner, and, if the peer's latest row is a `release`, this node's claim is the `acquire` that `carry-owner transfer` wrote after it. Every other state builds carry-free work (empty prior balances): `not_owner` is the configured non-owner, `peer_unconfirmed` an owner waiting for its first live read of the peer, `setting_pending` a `carry-owner release` or `transfer` waiting for its `PRISM_CARRY_OWNER` change (it sets the alert after 30 minutes), and the rest set `qbit_prism_carry_owner_alert` (docs/prism-ledger-ops.md, "Carry owner"). Process-local; no samples until the guard's first decision. | none |
| `qbit_prism_collector_age_seconds` | gauge | `collector=database,process` | run | Monotonic age of the last successful collector observation, or -1 before success. | none |
| `qbit_prism_collector_available` | gauge | `collector=database,process` | run | Whether a collector has a complete successful observation. | none |
| `qbit_prism_collector_success` | gauge | `collector=database,process` | run | Whether the latest collector attempt succeeded, or -1 before an attempt. | none |
| `qbit_prism_connections` | gauge | none | run | Current local Stratum connections. | `qbit_prism_connected_clients`, `qbit_prism_stratum_active_connections` |
| `qbit_prism_ctv_fanout_broadcaster_chunk_rows` | histogram | none | run | Fanouts attempted per native broadcaster chunk; each chunk contains one row. Values are rows, not seconds: instead of the default time ladder this histogram exports the single finite bound `le="1"` plus `+Inf`, so `_count` is the number of claimed fanout attempts and `_sum` equals `_count`. The 2.x.x ladder (1, 2, 5, 10, 25, 50, 100) is not exported; a query for a higher `le` matches no series. | `qbit_prism_ctv_fanout_broadcaster_chunk_rows` |
| `qbit_prism_ctv_fanout_broadcaster_chunk_seconds` | histogram | none | run | Claimed fanout attempt duration including status persistence, in seconds. Default histogram ladder in seconds; one observation per claimed attempt, recorded even when persisting the attempt's completion fails. | `qbit_prism_ctv_fanout_broadcaster_chunk_seconds` |
| `qbit_prism_ctv_fanout_broadcaster_tip_refresh_yields_total` | counter | none | run | CTV passes deferred at a fanout boundary for a newer or unpublished tip. | `qbit_prism_ctv_fanout_broadcaster_tip_refresh_yields_total` |
| `qbit_prism_database_advisory_lock_wait_seconds` | histogram | `lock=migration,order,settlement`; `result=success,failure` | run | Database advisory transaction lock wait by lock and outcome. Client-observed duration of the `pg_advisory_xact_lock` statement, including one database round trip, recorded by the coordinator's ledger for the migration, order and settlement locks; the migration lock is taken only when the coordinator initializes the schema. `failure` includes lock timeout (`PRISM_DATABASE_LOCK_TIMEOUT_MS`, default 5 seconds), statement timeout, deadlock and connection errors, and waits abandoned by cancellation. A share append without a block takes `ORDER_LOCK` inside `qbit_prism_append_share` (migration 032, #711), which reports its wait as the server measured it, without the round trip; a call that fails or is abandoned before reporting is a `failure` of the time it ran, and one that fails past its lock statement without reporting is not recorded. The CPFP funding lock is not observed (#328). Series appear on their first observation, so a restart's first failure is not visible to `increase()`. | none |
| `qbit_prism_database_order_lock_hold_seconds` | histogram | `holder=append,candidate_insert,first_confirmation,settlement,reconcile,orphan,prepared,cleanup,fatal_state,operator,peer_sync` | run | ORDER_LOCK hold from the grant of the lock to the end of the transaction holding it, by holder, in seconds (#602). Measured by the coordinator's ledger from the instant `pg_advisory_xact_lock` returned for `ORDER_LOCK` to the instant the holding transaction's COMMIT or ROLLBACK returned (#602); a transaction abandoned by an error ends its hold as it unwinds, a moment before its queued ROLLBACK releases the lock. `append` is the share append, which every miner's acknowledgement waits behind; for one without a block the grant is inside `qbit_prism_append_share` (migration 032, #711), which reports the hold from the grant to its reply as the server measured it, and the ledger adds the time from that reply to COMMIT or ROLLBACK, so the reply's one-way trip is left out as the lock reply's was; such a call that fails past its lock statement without reporting records no hold; `first_confirmation` is the offering frontend's settlement that confirmed its block for the first time and `settlement` every other one, including an abandon; `reconcile` is the reorg reconciler, which runs on every template build and can also confirm a block; `first_confirmation` and `settlement` are per attempt, so a settlement that rolls back and is retried records twice; `prepared` is the refresh's window snapshot that prepared work is built from; `candidate_insert` a block-only candidate's insert; `cleanup` a blob garbage collection sweep, which takes the lock only for a page that holds an unreferenced blob, so a pass over a page with none records nothing; `fatal_state` fatal-state recovery; `operator` the policy and signing transitions and archive verify and restore, when run with a registry. `peer_sync` is the 3.1 dual writer's identity upkeep: `node-identity set`, and the peer sync raising this node's share sequence above the peer rows it is about to insert. The schema cutover's hold and archive's statement-scoped append drain are not observed. #602's R2 budget is 250 ms for every holder but `append`. Own ladder from 1 ms to 10 s. Series appear on their first observation. No firing rule of its own. | none |
| `qbit_prism_database_pool_acquire_seconds` | histogram | `result=success,failure` | run | Actual database pool acquisition wait by outcome. Client-observed `PgPool::acquire` time: waiting for a pool permit, the idle-connection liveness ping and, when the pool grows, connection setup; excludes transaction BEGIN and the queries that follow. Recorded by the metrics collector, instrumented coordinator ledger transactions and covered direct ledger queries, rollup transactions and share-partition maintenance. A dual-writer frontend's own health pool (3.1) is not recorded here. The histogram aggregates observed checkout attempts at covered callers. Public-role read pools, private audit HTTP endpoints and shared API read-model helpers, startup/migration gates, operator tools and telemetry-free compatibility wrappers remain excluded; see the acquisition guide for the source census and exclusion policy. `failure` includes acquire errors, the 15-second acquire timeout and acquisitions abandoned by cancellation, recorded with the elapsed wait. Buckets, count and sum are read together from the live registry on each scrape, independently of cached-body publication; scraping does not create observations or renew snapshot freshness. | none |
| `qbit_prism_divergent_landing_overpay_sats_total` | counter | none | run | Carry-forward debt, in sats, created by the divergent confirmations this instance committed. The sum over committed divergent confirmations of the carry-forward debt each created: per account, the increase in max(0, -balance) when the block's rows start to count. Unrecovered while the indebted miner earns no further gross; see the ledger operations guide for the accepted-cost bound. Process-local; starts at zero. No firing rule. | none |
| `qbit_prism_divergent_landings_total` | counter | none | run | Confirmations this instance committed whose landed rows started to count on canonical balances other than their as-issued prior balances. Counted at the confirmation, when a landed block's rows start to count: it is divergent when those rows meet canonical balances other than the as-issued ones its coinbase commits to (#478 captures, and the pre-existing case of a block whose work predates an earlier confirmation). Each is recorded in `qbit_prism_payout_divergences`, in the confirming transaction, with its per-account overpay; a frontend without #478 records and counts nothing. Process-local; starts at zero. No firing rule. | none |
| `qbit_prism_dual_writer_carry_owner` | gauge | none | run | Dual-writer mode (3.1): this node's PRISM_CARRY_OWNER as configured, 1 on the node configured to pay down carried balances. PRISM_CARRY_OWNER as configured, published with the other dual-writer gauges at each health publication; it says nothing about what the node is doing with carried balances at the moment. | none |
| `qbit_prism_dual_writer_node_index` | gauge | none | run | Dual-writer mode (3.1): this node's configured PRISM_NODE_INDEX, 0 for A and 1 for B. Published with the other dual-writer gauges at each health publication (3.1). | none |
| `qbit_prism_dual_writer_origin_index_missing` | gauge | none | run | 3.1 dual writer: 1 while this frontend refuses to take window snapshots because qbit_share_ledger has no valid (origin_node, share_seq) index (migration 031), so it publishes no new work; 0 once a snapshot found one. No sample on a single writer. | none |
| `qbit_prism_dual_writer_writer_path` | gauge | `path=local,remote,unidentified,read_only,unanswered` | run | Dual-writer mode (3.1): where this frontend's writes go as its database last answered, 1 on the current path's series and 0 on the others: local (this node's writable primary), remote (a database that identifies as the peer), unidentified (no node identity recorded), read_only (a standby, or read-only sessions) or unanswered (the probe failed or timed out); all 0 before the first probe. The frontend admits no miner unless it is local. Probed at each health publication with one statement on the frontend's own pool (at most once a second, two-second timeout). `unanswered` withdraws the frontend once the database's last answer is four seconds old, so a dead or hung database withdraws it about four seconds after it last answered, plus at most one probe; `remote`, `unidentified` and `read_only` withdraw it at once. The probe never reads the peer. | none |
| `qbit_prism_duplicate_shares_total` | counter | none | run | Duplicate share rejections. | `qbit_prism_duplicate_shares_total` |
| `qbit_prism_found_blocks_not_recorded_total` | counter | `stopped=not-transient,shutdown,own-log,parent-changed,attempts,window,rebuild-failed,refused,aborted,submit-check` | run | Found blocks this instance admitted that ended with nothing recorded, so that nothing will offer them to the node, by why they stopped (#932). Counted once per found block this frontend admitted that ended with nothing recorded (#932): no outbox row exists, so nothing will offer the block to the node and its reward is lost. `stopped` is the field of the ERROR `found block not recorded` logged with the block hash and share id. The found-block retry's endings (#904): `not-transient` (an error the same append would meet again, an operator's cancel, 57014 before the attempt ran most of `statement_timeout`, included, or a COMMIT the server refused with a severity-ERROR reply, which rolled back), `shutdown` (the shutdown was signalled or the ledger pool closed), `own-log` (the own log is lost or behind, D-8, D-9), `parent-changed` (the job's parent is no longer the observed tip), `attempts` (16 attempts ran), `window` (the next attempt would start more than 60 s after the share's admission) and `rebuild-failed` (the candidate could not be built, or built again). `refused`: a deliberate refusal: a window this primary does not hold (#619), a job whose CTV fee fails the current relay floor, or, with capture off, a moved payout revision or block-only work, whether the submit check or the append's fence refused it; and any other refusal of a block on the tip by its submit checks (a share lease that no longer proves the job, say). `aborted`: the submission was dropped before its append's task was spawned, in its submit checks or its candidate's build, as the end of a shutdown's or a withdrawal's session drain cancels it (#892). `submit-check`: a block-bearing proof on the observed tip refused `backend-database-unavailable` or `backend-rpc-unavailable` by its submit checks, which could not reach the ledger or the node (the payout revision unreadable, readiness aged out or revoked, the tip authority unprovable). A proof whose parent the observed tip moved past, or admitted on a share lease, is not counted, unless a poll or a publication held the tip's lock at that instant. A block whose outcome is unknown (its COMMIT may have been sent) is followed, not counted; neither a duplicate (its share or header already recorded, or an enqueue identity conflict, which means the outbox row exists) nor a block that was recorded and then orphaned or refused by the node is counted. A block lost while the frontend stops may never be scraped before the process exits; the ERROR line stays the record of those. Process-local; every series starts at zero. No firing rule: alert on the ERROR line (docs/prism-ledger-ops.md, "Found block's append"). | none |
| `qbit_prism_grace_credited_shares_total` | counter | none | run | Durably accepted shares credited by stale grace. | `qbit_prism_grace_credited_shares_total` |
| `qbit_prism_hashrate_rollup_watermark_lag_seconds` | gauge | none | run | Monotonic time since this frontend last completed a caught-up hashrate rollup pass, or -1 before its first; no sample when the rollup is disabled. The stored watermark is a share sequence, not a time; a caught-up pass is one that advanced the watermark within its batch bound, leaving no unfolded share. A pass that lost the race to another frontend leaves the stamp unchanged, so a frontend that keeps losing reads high: alert on the minimum across instances. -1 runs from loop start until its first such pass, and PRISM_HASHRATE_ROLLUP_ENABLED=0 leaves the family declared with no sample at all. | none |
| `qbit_prism_health_state` | gauge | none | run | Whether this instance is ready to serve mining work. | none |
| `qbit_prism_job_delivery_cancellations_total` | counter | none | run | Local job deliveries abandoned before their announcement because their session ended: the miner disconnected or broke the protocol, or the listener shut down (#621); counted neither as successes nor as failures. Process-local counter, 0 at startup. A delivery is counted once, at its end, in exactly one of `job_delivery_successes_total`, `job_delivery_failures_total` and this family (#621). Counted here: a delivery still being admitted, built or persisted, or built but not yet announced, when its session ends, which since #621 a session notices while a delivery is in flight. A delivery whose announcement write fails still counts as a failure. No rule of its own. | none |
| `qbit_prism_job_delivery_failures_total` | counter | none | run | Failed local job deliveries. A build, admission or persistence error or deadline, or a failed announcement write. A delivery its session abandons before the announcement counts in `job_delivery_cancellations_total` instead (#621). | none |
| `qbit_prism_job_delivery_successes_total` | counter | none | run | Successful local job deliveries. | none |
| `qbit_prism_job_preparation_deferrals_total` | counter | `reason=tip_polling_stale,tip_polling_unavailable,new_tip_pending,work_retired,fee_floor,other` | run | Job preparations this frontend deferred (each logged as job preparation deferred), by the first check that refused them. Counted once per `job preparation deferred` WARN, with the first check that refused the preparation (#622): `tip_polling_stale` (readiness older than PRISM_HEALTH_TIP_POLL_MAX_AGE_SECONDS and no replacement lease), `tip_polling_unavailable` (readiness revoked), `new_tip_pending` (a newer tip is observed and its work is not published yet), `work_retired` (the authority the work was read with is retired, logged as `payout snapshot stale` for a payout revision or prior-balance change, including a same-tip build a later publication overtook without keeping them, a newer tip's published work replacing its parent, or a lease or publication the work no longer matches, and as `window_not_held` when this primary does not hold the work's window after a writer timeline change (#619)), `fee_floor` (the job's CTV fee is below the live relay floor, or the floor is unknown) and `other` (readiness changed during admission, a database or node error, or a build failure). Tip authority is checked before the payout revision, so `tip_polling_stale` can mask retired work behind it. The session retries on its next timer tick or publication, so one session can count many. Process-local; every series starts at zero. | none |
| `qbit_prism_landing_malloc_trim_released_bytes_total` | counter | none | run | Resident bytes this frontend's post-landing malloc_trim calls returned to the kernel (#600): the process resident set just before each trim minus just after it, never negative; allocation on other threads during a trim can hide part of its release. | none |
| `qbit_prism_landing_malloc_trim_resident_bytes` | gauge | none | run | Process resident bytes right after this frontend's latest post-landing trim, its resident floor after the landing, or -1 before the first trim or when procfs could not be read. | none |
| `qbit_prism_landing_malloc_trim_seconds` | histogram | none | run | Duration of each malloc_trim(0) this frontend ran after a block landing released its rebuilt window (#600), in seconds; glibc builds only, none while PRISM_LANDING_MALLOC_TRIM_ENABLED=0. | none |
| `qbit_prism_late_confirmed_shares_total` | counter | none | run | Shares accepted after the share commit deadline once their in-flight ledger commit was confirmed. | none |
| `qbit_prism_low_difficulty_shares_total` | counter | none | run | Low difficulty share rejections. | `qbit_prism_low_difficulty_shares_total` |
| `qbit_prism_metrics_snapshot_age_seconds` | gauge | none | run | Monotonic age of the metrics snapshot, or -1 before the first publication. | `qbit_prism_metrics_snapshot_age_seconds` |
| `qbit_prism_metrics_snapshot_available` | gauge | none | run | Whether a complete metrics snapshot has been published. | `qbit_prism_metrics_snapshot_available` |
| `qbit_prism_metrics_snapshot_stale` | gauge | none | run | Whether the metrics snapshot is missing or exceeds the health freshness budget. | `qbit_prism_metrics_snapshot_stale` |
| `qbit_prism_node_initial_block_download` | gauge | none | run | Whether the node reported initial block download in the latest answered getblockchaininfo, or -1 when unknown. Recorded whenever the latest getblockchaininfo answered with the boolean, including the 1 that then makes readiness fail. -1 means startup, a failed call, or a field that was not a boolean. | none |
| `qbit_prism_node_observation_age_seconds` | gauge | none | run | Monotonic age of the last answered getblockchaininfo, or -1 before one; it grows while the node is unreachable. Stamped when the call answered, not when the whole readiness check passed, so a reachable but unready node is distinguishable from an unreachable one. Computed from a monotonic clock at scrape time. Peers and the sync flag come from the latest attempt to start, so a slower older attempt landing late cannot roll them back, while the age keeps the latest answer any attempt received. | none |
| `qbit_prism_node_peers` | gauge | none | run | Node peer connections from the latest node observation, or -1 when unknown. Recorded only when the readiness attempt reached getnetworkinfo and it answered, which is never on regtest, during initial block download, or while blocks and headers disagree; observation adds no RPC call. -1 means the latest attempt did not learn the count, including RPC failure; the gauge never keeps an earlier reading. An answered zero is a real zero, and it is below every configured PRISM_MIN_PEERS floor. | none |
| `qbit_prism_payout_revision_announcements_heard_total` | counter | none | run | Notifications this frontend's payout-revision listener received on the qbit_prism_payout_revision channel since process start (#816): one per announced payout revision bump (a block's confirmation or settlement, a carry gate change, a fatal-state clear) that any frontend, this one included, committed while it listened; one committed while it was down is never counted. | none |
| `qbit_prism_payout_revision_listener_up` | gauge | none | run | Whether this frontend's payout-revision listener (#752, #816) holds its LISTEN on the qbit_prism_payout_revision channel: 1 from a successful LISTEN until its connection is lost or its probe, run after 30 s without an announcement, fails; 0 before the first LISTEN, while it reconnects and once the refresh loop stops. While 0 this frontend republishes after another frontend's block only on its blockpoll tick. A LISTEN through a transaction-pooling proxy reads 1 and hears nothing: read qbit_prism_payout_revision_announcements_heard_total beside it. | none |
| `qbit_prism_peer_sync_conflicts_total` | counter | `table=qbit_share_ledger,qbit_prism_share_hashes,qbit_pool_blocks,qbit_prism_audit_snapshots,qbit_pool_audit_bundles,qbit_pool_payout_entries,qbit_payout_carry_forward,qbit_ctv_fanout_sets,qbit_ctv_fanout_artifacts,qbit_prism_templates,qbit_prism_balance_snapshots,qbit_prism_jobs,qbit_prism_node_roles` | run | 3.1 dual writer: rows the peer sync found under an identity this node holds with other content, or could not insert, by copied table; each is kept out, recorded in qbit_prism_peer_sync_conflicts and alerted. | none |
| `qbit_prism_peer_sync_failures_total` | counter | `path=primary,fallback` | run | 3.1 dual writer: peer sync passes that failed, by the path they used; the next pass tries the other path. | none |
| `qbit_prism_peer_sync_lag_rows` | gauge | `stream=shares,blocks,prepared,roles` | run | 3.1 dual writer: peer rows of each stream the latest pass saw on the peer and this node does not hold yet, in the stream's root rows (shares, landed blocks, prepared jobs, journal rows), counted up to a million. No sample on a single writer. | none |
| `qbit_prism_peer_sync_lag_seconds` | gauge | `stream=shares,blocks,prepared,roles` | run | 3.1 dual writer: seconds since each stream was last fully caught up with the peer, or since start before it first was. No sample on a single writer. | none |
| `qbit_prism_peer_sync_offer_waits_total` | counter | `outcome=confirmed,timed_out,unreachable` | run | 3.1 dual writer (D-19): found-block offers that first waited, up to PRISM_PEER_INGEST_WAIT_MS, for the peer to hold this node's shares through the block's window and its prepared record, by how the wait ended (unreachable: neither path to the peer answered, or this node could not read the record); every one was offered. | none |
| `qbit_prism_peer_sync_own_log_caught_up` | gauge | none | run | 3.1 dual writer: the own-log latch, the peer sync's one readiness input: 1 once every row this node originated that the peer holds is in its own database, 0 before and after a detected local rollback. Losing the peer later never clears it. No sample on a single writer. | none |
| `qbit_prism_peer_sync_path` | gauge | `path=primary,fallback` | run | 3.1 dual writer: 1 for the path to the peer's database the peer sync uses now (PRISM_PEER_DATABASE_URL, or its _FALLBACK), 0 for the other. No sample on a single writer. | none |
| `qbit_prism_peer_sync_peer_reachable` | gauge | none | run | 3.1 dual writer: whether the peer sync's latest pass reached the peer's database on one of its paths (1) or on neither (0); reported, never a readiness input. No sample on a single writer. | none |
| `qbit_prism_peer_sync_refused` | gauge | `reason=local_identity,peer_identity,fingerprint,schema` | run | 3.1 dual writer: 1 for the reason the peer sync's latest pass refused to sync, 0 for the others: this database is not personalised as this node or drifted, the peer's is not the other node, the peer runs another cluster fingerprint, or its copied tables carry other columns (`schema`, also when either database lacks a valid (origin_node, share_seq) index of migration 031). No sample on a single writer. | none |
| `qbit_prism_peer_sync_rollback_evidence` | gauge | none | run | 3.1 dual writer: 1 while the own log is not caught up and this database's system identifier or WAL timeline differs from its last own-log verification, or it has none, so the node waits for the peer; 0 otherwise. No sample on a single writer. | none |
| `qbit_prism_peer_sync_rows_total` | counter | `table=qbit_share_ledger,qbit_prism_share_hashes,qbit_pool_blocks,qbit_prism_audit_snapshots,qbit_pool_audit_bundles,qbit_pool_payout_entries,qbit_payout_carry_forward,qbit_ctv_fanout_sets,qbit_ctv_fanout_artifacts,qbit_prism_templates,qbit_prism_balance_snapshots,qbit_prism_jobs,qbit_prism_node_roles` | run | 3.1 dual writer: rows the peer sync inserted, by copied table, the peer's rows and this node's own rows pulled back after a restore alike. | none |
| `qbit_prism_pending_job_builds` | gauge | none | run | Current local pending job deliveries. Delivery count replaces the operational intent of queue depth, not its implementation. | `qbit_prism_job_delivery_queue_depth` |
| `qbit_prism_post_offer_revision_races_total` | counter | `phase=landing,settlement`; `outcome=retried,spent` | run | Post-offer writes this instance had refused by a payout revision that moved after their observation (#630), by write phase and by whether the write was retried in place or its retry budget was spent. #630. Counts each post-offer write this instance had refused because the payout revision moved between the write's own candidate observation and its transaction: a sibling frontend recorded a tip or confirmed a block in between, and the fence refused the write before it wrote anything. `phase=landing` is the audit landing; `phase=settlement` is the finish as submitted or the settlement as orphaned, including `candidates recover`'s finish. `outcome=retried`: the write was observed again and retried in place after a jittered backoff, with no ALERT and no reconciliation. `outcome=spent`: the phase's own budget (3 retries, none started 60 s or more after its first lost race) was used, and the row went to reconciliation with today's ALERT. Before #630 every such refusal was an ALERT and a reconciliation, so `retried` is the race rate the ALERT lines used to show. Process-local; every series starts at zero. No firing rule. | none |
| `qbit_prism_process_max_fds` | gauge | none | run | Process soft limit on open file descriptors (RLIMIT_NOFILE) read from procfs, or -1 when unknown. The soft `RLIMIT_NOFILE` this process runs under, the `Max open files` row of `/proc/self/limits`, read by the process collector every 10 s with `qbit_prism_process_open_fds`, so the two compare in one collection: once open descriptors reach it a Stratum listener's accepts fail with `EMFILE`, counted in `qbit_prism_stratum_accept_failures_total{kind="descriptors"}` (#933). Compose sets it for the coordinator from `PRISM_COORDINATOR_NOFILE_SOFT` (65536 by default). -1 before the first collection, after a failed one, and when procfs gives the row no number. A 3.1.2 frontend has no sample. Process-local. No firing rule. | none |
| `qbit_prism_process_open_fds` | gauge | none | run | Process open file descriptors counted in procfs, the collector's own read included, or -1 when unknown. | none |
| `qbit_prism_process_resident_memory_bytes` | gauge | none | run | Process resident memory bytes from procfs, or -1 when unknown. | `qbit_prism_process_resident_memory_bytes` |
| `qbit_prism_public_audit_artifact_refusals_total` | counter | none | public-api | Audit artifact requests refused with 503 audit_artifact_busy because PRISM_PUBLIC_AUDIT_ARTIFACT_MAX_IN_FLIGHT audit artifacts were already in flight. Public-api role only: the mining process serves the same route on its operator listener and applies the same cap there, but has no public-service metrics owner, so those refusals are uncounted. | `qbit_prism_public_audit_artifact_refusals_total` |
| `qbit_prism_public_cache_total` | counter | `state=HIT,MISS,STALE,BYPASS` | public-api | Public route cache outcomes; appears after a public route request. | `qbit_prism_public_cache_total` |
| `qbit_prism_public_database_outage_refusals_total` | counter | none | public-api | Uncached database reads refused during database unavailability. | `qbit_prism_public_database_outage_refusals_total` |
| `qbit_prism_public_degraded_responses_total` | counter | none | public-api | Cached HIT responses served during database unavailability. | `qbit_prism_public_degraded_responses_total` |
| `qbit_prism_public_ledger_probe_age_seconds` | gauge | none | public-api | Monotonic age of the last completed readiness probe (including failure); -1 before the first attempt. | `qbit_prism_public_ledger_probe_age_seconds` |
| `qbit_prism_public_ledger_ready` | gauge | none | public-api | Schema/read probe succeeded and remains within its freshness budget; zero before a probe, after failure, or when stale. Does not include the separate replica heartbeat refusal. | `qbit_prism_public_ledger_ready` |
| `qbit_prism_public_replica_apply_backlog_bytes` | gauge | none | public-api (replica=require) | Last observed receive-LSN minus replay-LSN bytes; -1 if unknown; may remain cached after probe failure. | `qbit_prism_public_replica_apply_backlog_bytes` |
| `qbit_prism_public_replica_heartbeat_age_seconds` | gauge | none | public-api (replica=require) | Last observed public WAL-receiver heartbeat age plus monotonic time since observation; -1 if unknown/disconnected. | `qbit_prism_public_replica_heartbeat_age_seconds` |
| `qbit_prism_public_replica_in_recovery` | gauge | none | public-api (replica=require) | Last observed public read database recovery state; zero if never observed. Not the dedicated HA standby. | `qbit_prism_public_replica_in_recovery` |
| `qbit_prism_public_replica_max_lag_seconds` | gauge | none | public-api (replica=require) | Configured public read replica maximum lag/heartbeat-age budget in seconds. | `qbit_prism_public_replica_max_lag_seconds` |
| `qbit_prism_public_replica_refusals_total` | counter | none | public-api | Database-reading routes refused by the public replica contract. | `qbit_prism_public_replica_refusals_total` |
| `qbit_prism_public_replica_replay_lag_seconds` | gauge | none | public-api (replica=require) | Time since the last replayed transaction plus observation age; can increase on an idle primary and is not a byte-backlog or HA failover-loss measurement; -1 if unknown. | `qbit_prism_public_replica_replay_lag_seconds` |
| `qbit_prism_public_requests_total` | counter | none | public-api | Every routed request, including /healthz and /metrics; never use in a request-rate rule. | `qbit_prism_public_requests_total` |
| `qbit_prism_public_responses_total` | counter | `status` (HTTP status code) | public-api | HTTP responses by status, including health probes; appears after the first response. | `qbit_prism_public_responses_total` |
| `qbit_prism_public_staleness_refusals_total` | counter | none | public-api | Responses refused for exceeding an endpoint cache-age budget. | `qbit_prism_public_staleness_refusals_total` |
| `qbit_prism_readiness_requests_total` | counter | `result=ready,not_ready,unauthorized,not_found` | run | Requests to the readiness endpoint (PRISM_READINESS_PORT, 3.1) by answer: ready (200), not_ready (503), unauthorized (401, a missing, repeated or wrong token) or not_found (404, another path or method); no samples while the endpoint is off. Every answer starts at zero once the endpoint is enabled (3.1). The token is checked first, so `unauthorized` also counts requests for unknown paths without the token; a steady `unauthorized` rate on a public address is scanning, not a fault. A connection closed unanswered past the 256-connection or 8-per-source cap, or cut at its two-second deadline, counts nothing. | none |
| `qbit_prism_refresh_seconds` | histogram | `trigger=initial,tip,revision,balances,reanchor,shares,template,fee,writer_timeline`; `acquisition=delta,full,cached` | run | Template refresh from entry to published work, in seconds, by what triggered the rebuild and how its window was acquired. Observed once per refresh that published rebuilt work, from the refresh's entry (after the poll or block-wait wake) to its publication, on the coordinator's monotonic clock. A refresh that reused the published work unchanged, or that failed, records nothing. `trigger` names what invalidated the published work, by the label's own precedence when several inputs changed on one poll: `initial` (nothing published yet), then `writer_timeline` (the database writer's timeline moved, a promotion: #619), `tip` (the template parent changed), `revision` (the payout revision changed), `balances` (the carry-forward balances changed), `reanchor` (the cached window aged past `PRISM_PAYOUT_ARTIFACT_REANCHOR_SECONDS`, or no cached window was held while work was published), `shares` (new shares with no cached bundle), `fee` (the relay fee floor changed) and `template` (any other template or publication change, including a cached window that no longer matches the published reference). The reuse test itself checks these inputs in a different order; the label is a classification of the same inputs, never a decision. On a same-template poll the revision, balances and share inputs are the ledger probe's; on a new template the ledger is not probed at entry, and the label compares the published work with the window the rebuild used, so a revision or balance change that had landed by the rebuild's admission is named ahead of `template`. `acquisition` says where the window came from: `delta` or `full` for a fresh ledger snapshot by that path, `cached` when the previous refresh's window was reused and only the body was rebuilt. Series appear on their first observation. Default buckets. | none |
| `qbit_prism_refresh_window_acquisitions_total` | counter | `outcome=advanced,no_prior,empty_prior,tail_mismatch,anchor_regressed,cutoff_regressed,delta_too_large,no_evidence,leaf_changed,margin_too_large,partial,witness_changed,count_mismatch,invariant` | run | Refresh payout-window snapshots by acquisition outcome: advanced by the delta path, or the reason the full scan ran. Counted once per refresh snapshot by the coordinator's ledger, at the decision between the delta path and the full newest-first scan. `advanced` is the delta path: the retired window's rows were reused for the fresh anchor, cutoff and network difficulty, including a retarget in either direction and a multi-page delta. Every other outcome names why the full scan ran: `no_prior` (no retired window was exclusively owned, as at the first refresh or after a cancelled build kept a reference), `empty_prior` (the retired window had no rows), `tail_mismatch` (the retired window's last row was not its accepted cutoff, which only legacy or raw rows with a future timestamp at the top of the ledger can cause), `anchor_regressed`, `cutoff_regressed`, `delta_too_large` (more than 262,144 new sequence slots), `no_evidence` (the retired window had no single-leaf witness, as across a partition boundary), `leaf_changed` (the retained range's partition was detached, reattached or restored, or the writer timeline changed, before the delta was read), `margin_too_large` (a heavier target needed more than 16 older pages), `partial` (history ran out before the target, so the full scan decides), `witness_changed` (the merged range's leaf, incarnation or timeline differed when re-read after the pages, including a margin that crossed into another leaf), `count_mismatch` (the anchored row count of the merged range differed, as after a retroactive insert or newly eligible timestamp) and `invariant` (the merged window failed its own ordering or crossing check, logged at error). Every outcome is initialized to zero. A high full-scan share is a cost signal, never an error; `invariant` is a defect signal. | none |
| `qbit_prism_rejected_shares_total` | counter | none | run | Shares rejected by this instance since process start. | none |
| `qbit_prism_rejections_total` | counter | `reason_id=stale-job,duplicate-share,low-difficulty,malformed-submit,unauthorized-worker,unknown-job,invalid-extranonce,invalid-ntime-or-nonce,backend-rpc-unavailable,backend-database-unavailable,internal-error,pool-closed,ledger-confirmation-failed,ledger-outcome-unknown,unrecognised` | run | Share rejections by canonical bounded reason ID. Present unknown or empty IDs map to unrecognised; missing IDs and explicit internal-error retain internal-error. Normalization does not change the protocol response. backend-rpc-unavailable names the node, backend-database-unavailable the ledger database (#581): a refusal on a path that reads both names whichever failed, and a timeout or aged-out readiness names the ledger database while the work it waited for was still waiting on it (#655). A published-work lease whose commit gate cannot prove its chain authority before COMMIT is answered the same way as readiness it cannot prove (#716); contention for that authority's locks is waited out and the append retried, and counts here only when it outlasts the acknowledgement deadline. Incremented per refusal and overlaid on cached metric bodies at scrape time (#581), so refusals during a database outage are counted while the cached body is stale. | `qbit_prism_rejections_total` |
| `qbit_prism_revision_work_build_timeouts_total` | counter | none | run | Existing build deadlines actually hit while a known accepted-block revision work wait is open on this frontend; deadlines hit while only unknown tracking remains are not counted. Counts actual existing deadline hits, once per operation; success, cancellation and ordinary errors are not timeout events. No deadline or fallback policy is introduced. Only a known open wait attributes a deadline hit here (#493): while tracking is unknown and no known wait remains (a lost or cancelled settlement COMMIT reply, an unsettled orphan verdict, bounded-tracking saturation or lost ordering history), a deadline hit is an ordinary job_delivery_failures_total event, accepted_block_revision_work_tracking_unknown reports the unknown state and the pending gauge stays -1; it is not counted here and does not stamp a wait recovered after the deadline degraded; a wait recovered before the deadline counts and is degraded as usual. | `qbit_prism_accepted_parent_preview_wait_timeouts_total` |
| `qbit_prism_runtime_lag_seconds` | gauge | none | run | Latest observed runtime sampler wake lateness, or -1 before the first observation. Runtime-stall intent replaces lease wake delay; no native writer lease. | `qbit_prism_lease_heartbeat_monitor_wake_delay_window_max_seconds` |
| `qbit_prism_runtime_poll_lag_seconds` | gauge | `task=refresh,submit,block_wait,broadcast,rollup,health_publisher,stratum_listener,stratum_session,collector,share_partitions` | run | Maximum active poll duration or completed poll duration retained for 60 to 61 seconds, by task. | none |
| `qbit_prism_runtime_progress_age_seconds` | gauge | `task=refresh,submit,block_wait,broadcast,rollup,health_publisher,stratum_listener,stratum_session,collector,share_partitions` | run | Oldest active operation time since progress; zero when idle. | none |
| `qbit_prism_runtime_task_stalled` | gauge | `task=refresh,submit,block_wait,broadcast,rollup,health_publisher,stratum_listener,stratum_session,collector,share_partitions` | run | Whether an active poll or operation exceeds its progress budget. | none |
| `qbit_prism_runtime_workers` | gauge | none | run | Configured Tokio runtime worker threads. | none |
| `qbit_prism_share_ack_landing_window_seconds` | histogram | `result=accepted,rejected` | run | The share_ack_seconds observations whose submission arrived within 30 seconds after a pool block acceptance this frontend observed, by outcome (#602); steady state is share_ack_seconds minus this family. Each observation is also in `share_ack_seconds`, on the same ladder: steady state is `share_ack_seconds` minus this family, bucket by bucket. A landing window opens when this frontend first observes a pool block's acceptance, its own `submitblock` acceptance, or a peer frontend's block on the active chain, first seen either before it is confirmed or already confirmed at the tip (a buried block first seen confirmed, as after a restart, opens none; a restart whose tip is a pool block opens one), and admits every submission that arrives within 30 seconds of it; an acceptance while a window admits extends it. A submission in flight at the acceptance is in the window. Both series start at zero. Fed by PrismLandingAckP99Slow and PrismLandingAckP99High through `share_ack_slow_landing_windows`. | none |
| `qbit_prism_share_ack_seconds` | histogram | `result=accepted,rejected` | run | Complete mining.submit frame arrival to completed response write, by outcome. Uses the default histogram ladder plus 15 and 20 seconds; these are elapsed ACK bounds, not measured ledger deadlines. | `qbit_prism_share_ack_seconds` |
| `qbit_prism_share_ack_slow_landing_windows` | gauge | `p99_above_seconds=2,10` | run | Consecutive most recent closed landing windows on this frontend whose share acknowledgement p99 exceeded the bound in seconds (#602); -1 before a landing window holding an acknowledgement has closed. A landing window (see `share_ack_landing_window_seconds`) is judged 30 seconds after it stops admitting submissions, so late acknowledgements can complete, or at the next acceptance if that comes first. Its nearest-rank p99 is over a bound exactly when more than one percent of its acknowledgements took longer than the bound, which the process counts exactly rather than reading from buckets. A window with no acknowledgement has no verdict and leaves the count unchanged; a window at or under the bound resets it to zero. -1 until the first verdict since process start. Per frontend: each frontend judges the landings it observed. PrismLandingAckP99Slow tickets at three for the 2-second bound, PrismLandingAckP99High warns at one for the 10-second bound. | none |
| `qbit_prism_share_append_stage_seconds` | histogram | `stage=submit_checks,admission,locked_call,commit`; `outcome=passed,admitted,cancelled,closed,replied,committed,failed` | run | Stages of a share's path to its ledger append, each timed from its start to its end, by stage and how it ended, in seconds (#829). Measured by the frontend along a share's path to its ledger append (#829); each stage is recorded once it has ended, never while the append holds `ORDER_LOCK`. `submit_checks` runs from the coordinator's entry into a `mining.submit`'s checks, after the Stratum layer has parsed and validated it, to the point its acknowledgement bounds start: readiness, the job's fee, the tip, the payout-revision read with its pool checkout, and the grace and revision fences; only `passed` is recorded, so a submission refused or abandoned during them records nothing, while one that passed records it even when its work is block-only and takes no append slot. `admission` is the wait for one of the frontend's `max_connections - 1` append-admission permits, which an append takes before its pool checkout and holds until its connection is back in the pool, just after its COMMIT: `admitted`, `closed` when the pool closed first, or `cancelled` with the time actually waited when the append was dropped while it queued (an abort at the share-commit deadline, a miner disconnect); an append retried for a missing partition waits again. `locked_call` is, for a share without a block, the hold that `qbit_prism_append_share` (migration 032, #711) reports from its grant of `ORDER_LOCK` to its reply, on the database server's clock, recorded as `replied` once the transaction has ended; a refused call, or a reply the ledger then rejects, records none. `commit` is the share append's COMMIT round trip on either append path, its WAL flush and the runtime's wake to its reply included, labelled by the COMMIT's own result, `committed` or `failed`; the share's outcome can still be unknown either way (a lost reply, a COMMIT that ran out the statement timeout), and an append whose commit gate closed sent no COMMIT and records none. Every stage but `locked_call` is on the frontend's monotonic clock. `qbit_prism_database_order_lock_hold_seconds{holder="append"}` minus `locked_call` minus `commit` is only microseconds for a committed one-call append, since nothing awaits between its reply and COMMIT; anything more is appends without both stages: block-bearing ones, and refused, rolled back or failed ones. The hold starts at the grant the call reports, counted back from when the frontend processes the reply, so the reply's trip back and the runtime's wake to it, while PostgreSQL still holds the lock, fall outside every stage. The `ORDER_LOCK` hold ladder, 1 ms to 10 s. Series appear on their first observation. `PrismShareAppendAdmissionWaitHigh` (#844) warns on the `admission` stage's p99, every outcome combined; the other stages have no firing rule of their own. | none |
| `qbit_prism_share_ledger_partition_lead_rows` | gauge | none | run | Rows of attached share ledger partition headroom above the next share_seq, or -1 when unknown. max(upper_seq) over the attached rows of qbit_prism_share_partitions minus the next share_seq, read by the database collector with the pending-candidate counts (#144). -1 means the collector's last attempt failed or the ledger is not partitioned yet; it is never a report of exhausted headroom. Falling steadily means the maintenance task is not attaching the lead: the next append past the last bound is refused and retried once after attaching it. | none |
| `qbit_prism_stale_job_rejections_total` | counter | `cause=resume_expired,fee_floor,parent_grace,payout_revision,window_not_held,published_lease` | run | Stale-job share rejections by the internal decision that refused them. Each series counts one existing stale-job decision: resumed-job absolute expiry, CTV relay-fee floor, stale parent or failed stale-grace parent check, and payout-revision mismatch, attributed in that execution order. `window_not_held` (#619) counts a block-bearing proof the candidate enqueue refused before COMMIT because the current primary does not hold the window its coinbase pays: the window's last row is absent or is another share, as after an asynchronous promotion lost the end of the history the work was read from. Nothing was enqueued or offered and the proof's share was not credited; each refusal also logs a WARN naming the block. The ledger counts it at the refusal itself, so a refusal that finishes after the miner's acknowledgement deadline, whose miner was answered `ledger-outcome-unknown`, is counted too. `published_lease` (#979) counts a share admitted on the published lease, while a new tip's work is being built, whose job is not from the publication the lease was taken for: the lease proves that one publication, deliberately, so a job from an earlier publication of the same tip is refused even at the same parent, payout revision, prior balances and fee. It is decided after the fee floor and before the parent and payout-revision checks, so in that window a job on an older parent or payout revision is counted here instead. A lease that cannot be proved, lease revalidation and commit-gate refusals are not counted under any cause. The wire reason and message are unchanged and still counted by `qbit_prism_rejections_total{reason_id="stale-job"}`. Stale-grace credit is not a rejection. Since #478 a block-bearing proof from ordinary work on the active tip is captured whatever its payout revision, so it is no longer counted under `payout_revision`. Still counted: block-only work a same-parent payout replacement retired (its plain shares, and the share of a block captured from it) under `payout_revision`, or `parent_grace` after a tip change; and a capture abandoned before its offer, under `payout_revision` for a ceiling refusal or capture off and `parent_grace` for a lost race. Since #675 `payout_revision` also counts a share-pass submission that passed every submit check, a stale-grace share included, and that the append's payout-revision fence then refused before any write, because a settlement moved the revision first: a plain share, or a block-bearing one with capture off, whose lost block a WARN names. It is counted when the miner is answered `stale-job`, so a block-bearing append still waiting at its acknowledgement deadline (answered `ledger-outcome-unknown`) is not. The series does not separate fence refusals from submit-check ones. Process-local; every series starts at zero. | none |
| `qbit_prism_stale_shares_total` | counter | none | run | Shares rejected as stale or unknown jobs. | `qbit_prism_stale_shares_total` |
| `qbit_prism_stratum_accept_failures_total` | counter | `kind=descriptors,kernel_memory,aborted,other` | run | Failed accept() calls the Stratum listeners rode out (#933), by what was short; an error that stops a listener is not counted. Counted once per `accept()` failure a Stratum listener, primary or high-difficulty, rides out (#901), whether or not a log line reports it: the WARN `Stratum listener accept failed` is written at most once per 10 s per listener, and each line's `failed_accepts` field counts the failures since the previous line, so the counter is the whole count. `descriptors`: `EMFILE` (the process's soft descriptor limit, `qbit_prism_process_max_fds`, reached) or `ENFILE` (the host's table full); `kernel_memory`: `ENOBUFS` or `ENOMEM`; both pause the next accept 100 ms. `aborted`: `ECONNABORTED` (a connection the kernel had already taken off the queue) or `EINTR`, retried at once. `other`: any other errno, or an error with none, paused 100 ms. An error that stops the listener (the listening socket itself cannot accept: `EBADF`, `ENOTSOCK`, `EINVAL`, `EFAULT`, `EPERM`, `EACCES`) is not counted; its ERROR line and the frontend's stop record it. The readiness endpoint's and the operator API's accepts are not counted. Incremented per failure and overlaid on cached metric bodies at scrape time, so it moves while the health publisher, and with it the cached body, is stalled. While the process has no descriptor free it cannot be scraped at all, since a scrape needs a new connection: the scrape fails and `PrismMetricsEndpointDown` fires, and the count is there at the first scrape that succeeds. No listener label: descriptors and kernel memory are the process's, and the WARN names the listener. A 3.1.2 frontend has no series. Process-local; every series starts at zero. No firing rule (#933). | none |
| `qbit_prism_stratum_authorize_failures_total` | counter | `reason=node_unavailable,node_answer_invalid,session_deadline` | run | mining.authorize requests answered backend-rpc-unavailable because their payout address validation did not complete (#933), by reason. Counted once per `mining.authorize` whose payout address validation did not complete (#933), answered as before `[20,<message>,{"reason_id":"backend-rpc-unavailable"}]`. The connection keeps any earlier authorization and may retry, but a session that holds no job yet is still closed once `PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS` has passed since it connected, so a `session_deadline` answer to a first authorization is followed by the close. An address still in the frontend's identity cache (an hour, at most 4096 addresses) costs no node call and is never counted. `node_unavailable`: the node's `validateaddress` call failed (no reply within `PRISM_RPC_TIMEOUT_SECONDS`, a connection or HTTP error, or an RPC error reply), answered `payout address validation unavailable`; a frontend with no descriptor left to open a connection to the node counts here too, so read it beside `qbit_prism_stratum_accept_failures_total{kind="descriptors"}`. `node_answer_invalid`: the node replied with something the frontend cannot use (no `isvalid`, no payout script, a script that is not hex, or one that is neither P2MR nor a complete standard script), answered with that as the message. With `PRISM_USERNAME_FALLBACK_ADDRESS` set, a refused address's fallback validation counts the same way, once per authorization. `session_deadline`: the session's deadline for the request (`PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS`, 30 s by default) passed first, while the authorization waited for a validation slot, behind another session's validation of its address, or on the node; answered `payout address validation timed out`. A WARN beginning `mining.authorize failed: payout address validation did not complete` reports these at most once per 10 s: its `failed` field counts the failures since the previous such line and its `node_unavailable`, `node_answer_invalid` and `session_deadline` fields split it, so the lines add up to the counter; a failure that finds no line due is reported once the 10 s have passed, with no later failure needed. Overlaid on cached metric bodies at scrape time, as the accept failures are. Neither the series nor the WARN carries a username or an address. Not counted here: a busy refusal (`qbit_prism_stratum_connection_refusals_total{reason="payout_validation_busy"}`), an address the node refused (`unauthorized-worker`, a definitive answer), an invalid username, and the per-session authorize budget. It counts attempts, not miners: a miner retrying adds one per attempt. A 3.1.2 frontend has no series. Process-local; every series starts at zero. No firing rule. | none |
| `qbit_prism_stratum_connection_limit` | gauge | none | run | Configured global Stratum connection limit, not currently available permits; -1 before a listener starts. Set from `PRISM_STRATUM_MAX_CONNECTIONS` when a Stratum listener starts. The primary and high-difficulty listeners share this limit and `qbit_prism_connections`. | none |
| `qbit_prism_stratum_connection_refusals_total` | counter | `reason=global_limit,username_limit,ip_limit,malformed_frame_budget,unknown_job_budget,authorize_budget,payout_validation_busy` | run | Stratum connections or authorizations refused by an admission limit or bound, or sessions disconnected by a per-session budget, by closed reason. `global_limit` counts a newly accepted socket closed because `PRISM_STRATUM_MAX_CONNECTIONS` permits were exhausted; `username_limit` counts a `mining.authorize` refused by `PRISM_STRATUM_MAX_CONNECTIONS_PER_USERNAME`; `ip_limit` counts a newly accepted socket closed at `PRISM_STRATUM_MAX_CONNECTIONS_PER_IP`, before any permit, task or query. `malformed_frame_budget`, `unknown_job_budget` and `authorize_budget` count a session disconnected for exceeding `PRISM_STRATUM_MAX_MALFORMED_FRAMES_PER_INTERVAL`, `PRISM_STRATUM_MAX_UNKNOWN_JOBS_PER_INTERVAL` or `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL`, once per session. `payout_validation_busy` (#933) counts a `mining.authorize` answered `[20,"payout address validation is busy; retry",{"reason_id":"backend-rpc-unavailable"}]` because its payout address validation could not start within five seconds, behind another session's validation of the same address or for one of the frontend's four validation slots (#823); the connection stays open, keeps any earlier authorization and may retry, and each refusal is also counted in a WARN beginning `mining.authorize refused as busy`, at most one line per 10 s, whose `refused` field counts the refusals since the previous such line. It counts refused attempts, not connections: a miner retrying adds one per attempt. An authorization whose session deadline (`PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS`) passes first is answered `payout address validation timed out` instead and counted in `qbit_prism_stratum_authorize_failures_total{reason="session_deadline"}` (#933), not here. A 3.1.1 frontend has no validation bound and no `payout_validation_busy` series. Every `mining.authorize`, the same username again included, is charged against `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL` and counts under `authorize_budget` when it breaches it. `username_limit` never counts a reauthorization under the session's current username or a switch back to a username whose permit the session still holds, since neither takes a new permit; a disabled limit never counts. Refusals are not share rejections, and no series carries a peer address, username or payout address. Process-local; every series starts at zero. | none |
| `qbit_prism_stratum_current_tip_coverage_gap_seconds` | gauge | none | run | Continuous age of native current-generation coverage below 95 percent, or -1 before observation. | `qbit_prism_stratum_current_tip_coverage_gap_seconds` |
| `qbit_prism_stratum_difficulty_hints_total` | counter | `outcome=written,failed,timed_out,aged_out,dropped,superseded,abandoned,writer_panicked` | run | Vardiff resume hints Stratum sessions offered to their listener's difficulty-hint writer (#856), each counted once by what became of it: written (the write and its read-back returned without error), failed (the write or its read-back returned an error), timed_out (its bound passed; the write may still have committed), aged_out (a decrease that had waited in the queue longer than 500 ms, so it was never written), dropped (the queue was full, so it was never written), superseded (combined into another hint for the same worker while queued, so never written itself), abandoned (still queued when its listener or connection stopped, the rest of the entry whose write was in flight then, or offered after that; a stopping listener lets that write finish within its bound, timed_out if it passes it, and only a listener aborted mid-write or a cancelled connection served on its own cancels it, in which case it may have committed) or writer_panicked (held by the writer task when it panicked, or offered after that, so never written, except that the write in flight may have committed). A session offers a hint after an accepted share proves its current difficulty (at most once per 30 s while that difficulty is unchanged) and after announcing a retarget that share evidence backs or that lowers its difficulty, and never waits for its write. Each listener (the primary and the high-difficulty one) has its own queue, one entry per worker, and its own writer task, which writes one hint at a time, oldest worker first, each write and its read-back under one bound (500 ms), as when sessions awaited them, and in one database transaction whose every statement before its COMMIT PostgreSQL ends by that bound (#872): each runs under a `statement_timeout` of what is left of the bound less a tenth of it, so a write that runs out of time before its COMMIT leaves no statement running and no connection busy after it; the COMMIT waits for the local WAL flush only (`synchronous_commit = local`), never a standby, and the frontend's bound is its only limit. A decrease (a retarget without share evidence) whose write would start more than 500 ms after its offer is not written and counts as `aged_out`: the ledger lowers a higher row whatever evidence it holds, so a late decrease could pull down newer evidence another frontend recorded meanwhile. Evidence never ages out, since the ledger keeps the newer evidence. A healthy queue waits milliseconds and a decrease offered during a single write waits at most the rest of that write's bound, but behind a backlog (a reconnect storm, writes piling up on a slow database) decreases that wait longer age out; the row then keeps its older, higher difficulty until a share at the lowered one records evidence, and a miner that reconnects meanwhile resumes from it. Hints for a worker already queued are combined the way their separate writes would have left the row: decreases fold into the lowest on their side of the share evidence (the others count as `superseded`), which keeps its own offer time, and a held decrease already past 500 ms is replaced by the newer one (counted as `aged_out`); and of two pieces of evidence the one this frontend accepted later is kept (the other counts as `superseded`); every hint left in the entry is written, and counted, on its own. A hint the ledger refuses is never combined with the others, so it cannot replace evidence the ledger would take: that is a difficulty that is not positive and finite, or evidence whose share is another worker's, which a session offers at a retarget after it re-authorized under another username and then had a share accepted on a job of its earlier one. One per queued worker is written on its own, after the entry's other writes, and changes no row (the ledger refuses it, `failed`, or records nothing for evidence whose share it cannot find); it is the first one offered, or the first refused difficulty offered after another worker's share held at a difficulty the ledger takes, and the others while one is queued count as `superseded`. The combination can differ from separate writes only when the kept evidence's write fails (the replaced evidence is then not written either), when two sessions of one username are acknowledged in the opposite order to the ledger's, or when a held decrease passes 500 ms before its write after a higher one was folded into it (neither is then written). A hint for another worker while the queue holds 4096 entries is `dropped`. How long hints wait in the queue is not measured. `written` means the ledger calls returned without error, not that the row changed: the ledger keeps a row with newer evidence, records nothing for evidence it cannot find, and lowers only a higher row. `failed` is an error from the ledger, including evidence that belongs to another worker or a database that is not writable; `timed_out` is a write that ran out of its bound: PostgreSQL cancelled one of its statements at the time the bound left it, or too little was left to send the next one, and the write rolled back; or the bound passed on the frontend first, with an answer still on its way (a stalled connection) or during the COMMIT, when its effect is unknown. It is told from a failure by SQLSTATE 57014 and how long the statement ran, never by PostgreSQL's message, so an operator's `pg_cancel_backend` of a hint statement counts as `failed` (unless it lands in the last tenth of that statement's timeout). `abandoned` counts what was still queued when the listener or connection stopped, the rest of the entry whose write was in flight then, and offers made after that: a stopping listener lets the write in flight finish within its 500 ms bound (`timed_out` if it passes it) rather than cancel it mid-statement, and only a listener aborted mid-write (a frontend stop or shutdown timeout) or a cancelled connection served on its own cancels it, also counted as `abandoned` (it may have committed). `writer_panicked` counts, should the writer task panic (logged as an error; it is not restarted), everything it then held (the hint it was writing may have committed) and every offer after that until the frontend restarts, so any increase means that listener no longer writes resume hints. A dropped or failed hint costs only the resume: a miner that reconnects starts from the last hint that was written, or from the listener's startup difficulty. Process-local; every series starts at zero. | none |
| `qbit_prism_stratum_listener_accepting` | gauge | `listener=default,highdiff` | run | Dual-writer mode (3.1): whether a Stratum listener accepts connections (1) or refuses every connection (0), because the frontend does not admit miners or, since 3.1.3, because it admits them but the listener cannot bind its address for want of descriptors or kernel memory, by listener; no samples in single-writer mode, whose listeners always accept. Dual-writer mode only (3.1): the listeners bind at startup without listening and listen only while the frontend admits, so a starting, restored or withdrawn node refuses connections (RST) instead of accepting TCP it cannot serve. `default` is the `PRISM_STRATUM_PORT` listener and `highdiff` the `PRISM_STRATUM_HIGHDIFF_PORT` one. A stale snapshot serves every listener as 0: a decision that old closes them. | none |
| `qbit_prism_stratum_oldest_pending_initial_job_seconds` | gauge | none | run | Oldest first usable work wait, or -1 before observation. | `qbit_prism_stratum_oldest_pending_initial_job_seconds` |
| `qbit_prism_stratum_pending_initial_jobs` | gauge | none | run | Authorized clients awaiting first usable work, or -1 before observation. | `qbit_prism_stratum_pending_initial_jobs` |
| `qbit_prism_stratum_rebuild_lane_waiters` | gauge | none | run | Local job rebuilds waiting for a rebuild-lane permit; sessions whose work is still on the published parent and payout revision queue here, first jobs never do. | none |
| `qbit_prism_stratum_request_delivery_wait_seconds` | histogram | none | run | Complete Stratum request frame to the end of its session's own job delivery, for a request that waited for that delivery (#621): every JSON object frame but mining.submit and mining.get_health, that is mining.subscribe, mining.authorize, mining.configure, mining.suggest_difficulty, mining.extranonce.subscribe, any other method, or a missing or non-string method; the session reads nothing after it meanwhile, so a submit sent behind it waits as long. Submits and health probes are answered during a delivery and never wait. Default histogram ladder. One observation per waiting request, when its session handles it, whether the delivery it waited for was announced or failed; none when the session ends first. A delivery is the admission, build and persistence of the session's next job and its announcement. A frame that is not a JSON object is answered at once and never waits. A submit queued behind a waiting request is read only after it, and `share_ack_seconds` starts at that read, so this family, not the ACK histogram, carries that wait. Registered at startup: every bucket, `_sum` and `_count` reads 0 until the first wait. No rule of its own. | none |
| `qbit_prism_stratum_semantic_current_work_ratio` | gauge | none | run | Fraction of authorized connections with current semantic work; one when no clients are authorized. -1 before observation; one when no clients are authorized. | `qbit_prism_stratum_semantic_current_work_ratio` |
| `qbit_prism_tip_poll_age_seconds` | gauge | none | run | Monotonic age of this frontend's readiness proof, the node's tip as its last refresh or refresh-grade poll on the published tip found it, which job, share and block admission require within the health timeout; -1 while readiness is unavailable or before the coordinator publishes it. Computed when the health publisher runs, from the monotonic stamp readiness keeps (#622). A refresh renews it when it publishes or revalidates work. A node poll renews it, to when the poll was sent, only when no newer observation has found another tip, it found the published tip, no readiness revocation raced it, the published template is within PRISM_TEMPLATE_MAX_AGE_SECONDS, readiness was not already revoked, no refresh has since found the cluster on a heavier chain, and, under CTV settlement, a relay floor read no older than the poll is recorded and the published work's fee meets it: the refresh's own poll at its start, once that refresh's chain observation and reconciliation agree and it has read the relay floor, and the block wait's, which polls on an unchanged notification only once readiness is at least one interval old and at most once per interval, with PRISM_BLOCKWAIT_ENABLED: a third of PRISM_HEALTH_TIP_POLL_MAX_AGE_SECONDS and at most 5 s (5 s at the default 15 s; a short timeout polls that often), which is also how long the idle block wait waits for a new block. That poll is one readiness check: getblockchaininfo, getnetworkinfo on a public chain (the peer floor) and, under CTV settlement, getmempoolinfo (the relay floor); a failed floor read renews nothing. A healthy frontend reads at most about one poll interval. At PRISM_HEALTH_TIP_POLL_MAX_AGE_SECONDS job preparation defers with `tip polling stale`, share and block admission answer backend-rpc-unavailable and /healthz reports unready. -1 means readiness is unavailable: never established, or revoked by a failed node observation, a stale template, an unavailable fee floor or, under CTV settlement, a relay floor read above the published work's fee (a refresh's or the block wait's), until a refresh restores it; it is never a reading of zero. Read it with `qbit_prism_work_refresh_stalled_seconds`: young here and old there is a stalled rebuild on a responsive node. | none |
| `qbit_prism_work_refresh_stalled_seconds` | gauge | none | run | Monotonic time since this frontend's last successful template refresh, which publishes or revalidates its work, or since start before the first; -1 before the coordinator publishes it. Stamped when Coordinator::refresh_once succeeds (#525), whether it published new work or revalidated the current work; readiness, which job, share and block admission require within the health timeout, is renewed by that success and, since #622, also by a refresh-grade node poll that finds the published tip; `qbit_prism_tip_poll_age_seconds` is its age, so a frontend whose rebuilds stall while its polls answer reads young there and grows here. A healthy frontend reads at most about one poll interval. A refresh that keeps failing, on a new tip or the same parent (for example PayoutExceedsCandidateBalance when sub-floor dust exists without a pool fee, on either settlement path), or that hangs, grows it without bound, while semantic coverage keeps reading one because sessions still hold the latest published generation. Counted from coordinator start until the first success, so a restart into a stall still grows; -1 only before the health publisher first runs. Pages through PrismWorkRefreshStalledCritical. | none |

<!-- generated-inventory:end -->

Reject and task labels come from the closed enums rendered in the table above.
Present but unrecognised rejection reason IDs, including an empty string, map
to `unrecognised`; arbitrary input cannot create more than the 14 closed reason
series. Explicit `internal-error` and missing (`None`) reason IDs retain the
`internal-error` label. Every reason counter is initialized to zero, so the first
event is observable by `increase()`. The fallback counts an actual rejection;
it is a label-drift signal, never an accepted share or proof of health.

Normalization happens only in the submit observation path. The current
reason-less username-limit refusal belongs to `mining.authorize`, so it is
counted by connection-refusal telemetry and never by share-rejection or ACK
metrics. Missing reasons supplied by a submit backend retain their prior
classification. Protocol error codes, messages and reason metadata are unchanged.

Reason-filtered consumers of `internal-error` now exclude present unknown IDs;
use `unrecognised` to identify reasons the enum does not recognize. Summing all
reasons still counts the same rejections, and the checked-in per-reason rejection
ratio includes the new label automatically. Its grouping can now split a former
`internal-error` total, so the per-reason alert decision can change. The explicit
ledger-confirmation reason filter retains its two existing reasons. No alert
rules are added by this follow-up.

Session futures and server-owned background futures are monitored. Only the
health publisher currently registers an explicit operation-progress budget,
covering health and metrics publication only. It uses the same effective
`max(3 * PRISM_HEALTH_REFRESH_SECONDS, 15)` seconds as #277 freshness and ends
immediately after publication; later heartbeat/prune waits are outside that
deadline. Those futures still receive ordinary blocked-poll monitoring.
Idle socket reads and asynchronous waits are not blocked polls. A blocked poll
can degrade live `/healthz` and `health_state` when a surviving worker serves the
probe; a completed long poll retains timing evidence but does not keep readiness
failed. An entirely blocked runtime cannot serve HTTP.

## Failure and compatibility contract

A failed response write is not an ACK. A durable share can be credited while its
ACK write fails; cancellation before a rejection or durable acceptance produces
neither event. Existing accepted/rejected totals keep their original Stratum
accounting boundary. The grace hook does not reinterpret the caller's grace
hint; it uses the coordinator's stale decision after the database confirms credit.

Share acknowledgements follow the ledger outcome (#324). A share-pass append
whose COMMIT was already in flight at `PRISM_SHARE_COMMIT_TIMEOUT_SECONDS` can
still be accepted within `share_commit_grace` (5 s); each such acceptance
increments `qbit_prism_late_confirmed_shares_total`. A share-pass submission
carrying a found-block candidate gets the same deadline and grace (#574: never
less than a plain share) but is never refused, so it runs on past an unknown
answer; its late acceptances are counted the same way. The counter is keyed on when the append itself finished, not on when the
acknowledgement was processed. Three outcomes are answered
`ledger-outcome-unknown`, never `ledger-confirmation-failed`: a COMMIT still in
flight after the grace period, a COMMIT failure other than a severity-ERROR
reply, and, under the sync-rep guard, a COMMIT that took at least the ledger
sessions' `statement_timeout`, because that may be a synchronous-replication
wait cancelled after local commit. Such a share may still be credited, and the
warning log names its `share_id`. Unknown answers are rejections under the
protocol, so they count in `qbit_prism_rejected_shares_total`,
`qbit_prism_rejections_total{reason_id="ledger-outcome-unknown"}` and
`qbit_prism_share_ack_seconds{result="rejected"}`. Block-only proofs (a
captured #478 proof or a below-target block, whose share is deferred to its
block's landing) wait for their candidate's disposition up to
`PRISM_SHARE_COMMIT_TIMEOUT_SECONDS` itself (#574; it was at least 60 s
before, and a captured proof's miner could submit nothing else while its
landing ran). A share-pass block whose payout revision moved between its
submit check and its commit is captured by its append instead of refused, and
waits for its block the same way (#657); with capture off
(`PRISM_CAPTURE_OVERPAY_CEILING_BPS=0`) it is refused as before, answered
`stale-job` like a plain share whose revision moved (#675). A
block-bearing submission still
pending at its bound (a block-only proof at the share deadline, a
block-carrying append at the share deadline, or after its grace when COMMIT
was in flight) is
answered with the reply above: Stratum error 20, "share outcome is not yet
known", `reason_id` `ledger-outcome-unknown`. It also increments
`qbit_prism_block_proof_ack_capped_total{path}` and the warning log adds
`elapsed_ms` to the block hash. Only the wait ends there. The duplicate probe,
the candidate enqueue, the append and the landing run on, so the block is
still offered and the share is credited once when it commits.
`share_commit_grace` is not an environment variable.

Collectors run every ten seconds. Database collection uses a read-only,
repeatable-read transaction with a three-second overall deadline, a two-second
statement timeout, and a 500 ms lock timeout. Failure or cancellation makes the
measurements unknown (-1), sets success/availability to zero, and leaves the
last-success timestamp intact. Observations expire after 30 seconds even if no
new attempt finishes. A newer collection attempt supersedes an older result;
late completion or cancellation cannot replace the newer publication. A real
zero count, age, or RSS remains valid after successful collection.

Pool timing pre-registers both result labels at count zero. Each started
collector acquisition records one observation: success when acquired, or failure
on acquisition error or cancellation, including the three-second overall
deadline. Since #328 instrumented coordinator ledger transactions record
acquisition the same way, including one abandoned by cancellation. Selected direct
ledger queries now use the same boundary, including payout-revision reads and
heartbeats. Rollup transactions and share-partition maintenance also record
acquisitions. [The acquisition guide](prism-pool-acquire-metrics.md) lists the
source census and explicit exclusions: public-role read pools, private audit
HTTP endpoints and shared API read-model helpers, startup/migration gates,
operator tools and telemetry-free compatibility wrappers. The histogram aggregates
observed checkout attempts at covered callers. Duration is the monotonic elapsed pool wait until
acquisition completes or is cancelled; subsequent transaction work is excluded.
Collector status also records collection failure or cancellation separately.
Candidate count and age describe database time; this is not a monotonic latency
measurement. A/#266 must update the pending predicate if outbox states change.

`qbit_prism_share_ledger_partition_lead_rows` is read in the same transaction
as those two, so a collection failure leaves all three unknown together. It is
the number of `share_seq` values the attached share ledger partitions still
cover above the next one the sequence will hand out (#144): about 67 million
with the default width and lead, several hours of appends at any rate this pool
has run at. It falls as shares are appended and steps back up each time the
maintenance task attaches a partition, so a value that only falls means the
task is not running or its calls are failing, which
`PRISM_SHARE_PARTITION_ENSURE_INTERVAL_SECONDS` in
[prism-configuration.md](prism-configuration.md) describes. Reaching zero does
not lose a share: the append that finds no partition attaches the lead itself
and retries once. A never-partitioned ledger and a failed read both read -1;
neither is a report of exhausted headroom.

The pending predicate is the four unfinished outbox states (`pending`,
`offer_reserved`, `offered`, `reconciliation`). Since #415 (migration 015) a
reconciliation row whose block lost a tip race does not stay in that set
forever: once its audit has landed and one coherent tip observation shows a
*different* block active at its height with at least
`PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS` confirmations (default 6, counted from
the observed tip as `tip_height - height + 1`), the post-offer settlement marks
the row terminal as `orphaned`, in the same transaction as its reason and its
block's `inactive` chain state. Both pending gauges then stop counting the row.
The process increments `qbit_prism_block_candidates_orphaned_total` after it
observes a successful commit; cancellation or restart between commit and
recording can lose that increment. The row releases its document, block bytes
and window reference while preserving offer metadata and the reason for the
operator surface (#268); it is never claimed or offered again. A failed observation settles nothing, so
unknown stays distinct from zero: the row waits in reconciliation and the
gauges report -1 only when the collector itself fails. A later reorg that
reactivates the block is credited by the ordinary reorg reconciler from the
landed audit, deferred share included, without reopening the row or touching
the counter. Rows a frontend cannot land (a rebuild refused for good, a missing
balance snapshot) are not orphans and stay in the pending set with their reason
in `last_error`; that backlog is operator work.

The paging rule does not read that all-unfinished age (#493). The same
snapshot also reports `qbit_prism_block_candidate_oldest_unacknowledged_seconds`,
the oldest age among unfinished rows the node has not accepted: `pending` and
`offer_reserved` rows, offered rows whose one `submitblock` outcome is
`unknown` (a row adopted on the node's own active-chain evidence carries the
adoption reply and is excluded), and rows the node definitively rejected
unless the reply names a side-chain block (`inconclusive`, `duplicate`,
`duplicate-inconclusive`, a lost tip race). `PrismBlockCandidateOldestPendingCritical`
pages on it at 60 seconds, so a found block that is not reaching the node and
a block the node refused (`bad-*`, `high-hash`, `duplicate-invalid`: the pool
built an invalid block) still page exactly as before, and an unknown outcome
keeps paging because receipt is unproven and the block is never offered
again. A node-accepted lost race is unfinished but accepted: it ages only the
all-unfinished gauge, which the 15-second warning still reports and
`PrismBlockCandidateStuck` warns on at 30 minutes without paging. A landing
that keeps failing after the offer is reported by its own gauge,
`qbit_prism_block_candidate_oldest_landing_failed_seconds`, the time since
the offer reservation of the oldest offered or reconciliation row whose landing has not committed (the landing transaction
is the only writer of the block's `qbit_pool_blocks` row, so its absence is
the durable fact, and a transient retry failure or a refused operator
recovery that overwrites `last_error` cannot zero it) or whose `last_error`
carries the landing-failed prefix the coordinator and the collector share (a
landed row that no longer authenticates): `PrismBlockCandidateLandingFailed` warns
at 60 seconds for three minutes and `PrismBlockCandidateLandingFailedCritical`
pages at 307 seconds for one minute, the floor and dwell the revision-work
critical applies when the landing fails after the frontend's own active-chain
observation, so a won block whose ledger landing keeps failing is never
silent whichever step refused. An offered row counts before its first landing
outcome (#510), so a won block whose landing hangs waiting for build capacity
ages that gauge instead of reading zero; a healthy offered row lands within
the 60-second rebuild deadline. A lost race and a rejection land their audit
before the chain verdict and leave that gauge at zero. All four gauges read -1 together when the collector fails. Rollout
order: frontends first, then rules; until a target exports the unacknowledged
series the paging expression falls back to its all-unfinished age, so the
base behaviour (its lost-race page included) persists on that target.

The existing coordinator families retain their names and types; their complete
contracts appear in the generated table above. The #277 `metrics_snapshot_available`,
`metrics_snapshot_stale`, and `metrics_snapshot_age_seconds` names, labels,
HELP/TYPE lines, headers, and atomic body/timestamp publication remain unchanged.
Deployment alert compatibility was checked against the frozen `SwapLabsInc/qbit-tools`
templates at `a007a14260548cb93e277882672d788fe9a3f95e`. The seven overlapping
families keep their names/types/labels. The [alert migration](prism-alert-migration.md)
replaces legacy rules and joins on retired `stratum_authorized_connections`. The existing
public-role `qbit_prism_public_requests_total` includes `/healthz`, `/metrics`,
and other routed requests, so its rate is not a dashboard-only request rate.

The coordinator adds the three health compatibility aliases whose native sources
are known; the fixture deliberately identifies unmapped legacy fields: `ready_miner_count` (accepted-share participants) and `max_blocks` (the 2.x accepted-block pool-close cap) have no native health equivalents.

No new configuration setting is introduced. Worker slots, per-worker series,
payout-build duration remains outside the trimmed metrics scope; the node gauges
and the rollup-lag series in the inventory above were added by the #278 hardening
remainder and still add no setting. #458 adds the landing observation contract below. The subsequent
[#278 cardinality/privacy qualification](prism-metrics-cardinality-privacy.md)
pins the complete run-role wire census and tests identifier-bearing inputs
through Stratum and the candidate collector without expanding the family set.

## Accepted block to delivered revision work (#458)

`qbit_prism_accepted_block_to_revision_work_seconds` begins when this frontend
classifies its actual `submitblock` reply as definitive acceptance, or first
obtains a coherent active-chain proof for the block. A recovered unknown offer
starts at that proof, never at an invented earlier acceptance time. A peer
frontend starts at its own proof during reconciliation; these frontend-local
intervals must not be presented as a shared node-acceptance clock. Mature
historical blocks do not start new observations.

`published` ends after `write_all` successfully writes the complete first
`mining.notify` frame whose job carries the associated post-landing revision.
This is socket-write completion, not an acknowledgement from mining hardware.
Prepared publication, job construction, issuance persistence, first node offer
and a failed socket write are not completion. The local settlement observer
uses the revision from the same committed transaction, including a no-op
confirmation or reactivation. A peer proof associates the first revision this
frontend can prove includes that block; it does not reconstruct an unseen
original confirmation revision. An in-flight local settlement cannot be
replaced by this peer-proof association. If its reply is delayed, actual write
and revision-observation clocks are retained so later association preserves
which event happened first.

A definitive `submitblock` acceptance is not an active-chain observation: the
block may have lost a tip race (#493). Such an acceptance is tracked as
**unlanded**, reported by `qbit_prism_accepted_block_unlanded_seconds` (the
age of the oldest one; zero when none; -1 only when none is tracked and
identity tracking is saturated) and never part of the known pending age or of build-deadline
attribution, because it has no revision work to deliver. The post-offer
landing observation, a reconcile proof or a settlement observation lands it:
the same identity then joins the known pending age on its original
acceptance clock, so the histogram still measures from the definitive
acceptance. A committed proven orphan closes it without a sample. Only the
offering frontend ever holds an unlanded acceptance; a peer starts at its own
active-chain proof. An unlanded acceptance is a known state, not unknown
tracking, with one deliberate exception: while the terminal probe that
carries peer orphan evidence fails or is cancelled, an unlanded-only
frontend reads tracking unknown and a -1 pending age, because the lost
race's orphan evidence is unreadable; the unlanded gauge keeps the age and
the next successful read restores the known state. A build deadline
attributed through another known wait never marks an unlanded block
degraded: it has no revision work yet.

`superseded` means a later revision was observed before delivery of the target
revision. Its histogram interval still ends at actual replacement-work delivery,
never at the revision observation. The pending gauge retains the original
acceptance age through supersession and a second accepted block, until a
successful write of compatible current replacement work. A late write of an
already superseded revision cannot clear that wait. Thus stalls are visible
before the first completed histogram sample. The gauge is computed from a
monotonic clock at render time and overlaid on cached metric bodies.
With no connected miners there is no qualifying notify delivery: pending age
continues to rise even when prepared work is ready, and the warning rule
reports it. The metric does not reinterpret an empty listener as successful
miner delivery. Every frontend observes every active immature block from its
own reconcile proof, so each frontend carries its own wait for the same block
and a sum across instances counts one block once per frontend; the paging rule
therefore requires an authorized miner on the reporting frontend (#493).

`qbit_prism_revision_work_build_timeouts_total` increments only in the existing
Stratum job-build timeout branch, once for that operation when a known
accepted-block wait accepted before the build was open at its start or when
the deadline fired. Its budget includes the existing admission wait. Only
known waits attribute a deadline (#493): while this frontend's tracking is
unknown and no known wait remains (a lost or cancelled settlement COMMIT
reply, an unsettled orphan verdict, bounded-tracking saturation or lost
ordering history), a build deadline is an ordinary
`qbit_prism_job_delivery_failures_total` event; the tracking-unknown gauge
reports the unknown state, the pending gauge stays -1, and the deadline is
neither counted here nor stamps a wait recovered after it `degraded`. A wait
recovered by a proven first confirmation before the deadline is counted and
`degraded` as usual.
Success, ordinary errors, cancellation, node-offer timeouts and issuance or
socket-write deadlines are not counted as job-build timeouts. A subsequent
qualifying delivery is `degraded` if an applicable build deadline was hit before
that write. A timeout of an older operation cannot degrade a later acceptance.
Native refresh currently has no overall deadline and this instrumentation adds
none; no refresh deadline or fallback-delivery policy is inferred from elapsed
time. The histogram differs from both proof-to-first-offer and the #275/#444
harness approximation, which do not observe this actual socket boundary.

Tracking is process-local and bounded to 4,096 accepted block identities,
4,096 revisions and 4,096 delivery timestamps while delivery remains unresolved.
Repeated writes at the same revision share a timestamp until another acceptance
arrives, preserving the first eligible write for each acceptance. Completed identities
are retained as deduplication tombstones until a coherent mature accounting
checkpoint retires their height. A monotonic height watermark then rejects
delayed proofs even after the identity is released; unresolved intervals are
never retired by that checkpoint, except an open wait that only a write could
close (a landed wait, known or with an unknown first revision) when no
authorized Stratum session, the sessions `qbit_prism_authorized_clients`
counts, existed at any instant since its acceptance (#758). No delivery was
due, so that checkpoint closes it without a sample and releases its identity.
An idle backup's waits therefore stay open only until their blocks mature: they
cannot exhaust identity tracking, latch the tracking-unknown gauge and leave a
later stall's pending age at -1 once the frontend serves miners after a
failover. A wait accepted while a miner was connected, or before the Stratum
listener started, is kept as before, so a real stall still saturates; an
unlanded acceptance and an unsettled orphan verdict keep their own terminal
evidence, and a wait whose settlement reply is still out retires only at a
checkpoint after that reply. Revision events are released when all known
deliveries resolve. While waits are open, revisions below the lowest one an
open wait may still need are released (#758): a bound or covered wait has
been matched against every recorded write, and a later write below the newest
observed revision is obsolete; a binding still to come comes from a
settlement that runs under the settlement lock at no older revision than any
observed; only a settlement observer still out keeps the history from the
newest revision it saw. Waits that stay open on a frontend that writes
nothing, bound or not and landed or not, therefore cannot exhaust revision
history. A first revision that would need released writes is covered rather
than measured.
Nothing is evicted to make a duplicate look new.
Exceeding a bound sets `accepted_block_revision_work_tracking_unknown` to
**1 until restart**. Missing identities have no fabricated observations; known
pending ages remain visible after identity-only saturation. Lost revision or
delivery history additionally sets pending age to -1 and suppresses terminal
samples because supersession or the first delivery can no longer be proven.
Within this horizon,
a tracked block has at most one terminal sample, and exactly one once its
revision and qualifying delivery are both known. Process restart loses
unresolved intervals and deduplication history, and begins new local proof
clocks rather than replaying peer timestamps. If a local settlement commits but
its exact-revision reply is lost or cancelled, tracking is unknown and the interval
stays unresolved: a current-revision proof cannot safely reconstruct that
original revision. A later proven first confirmation can recover an attempt
that did not commit; an already-confirmed replay cannot invent the lost fact.
The same unknown boundary applies when a peer confirms a locally accepted
block during audit landing, before the local settlement observer starts.
Neither keeps the wait open until restart (#758): any later settlement of the
block by this frontend that finds it already confirmed commits at a revision
covering the landing, and the first eligible write at or above that revision
closes the wait without a sample, since its true end stays unknown. A first
confirmation that commits without a bump (the fatal early return) covers it
only from the next revision, because work at its own revision may predate the
landing. A delayed local first confirmation still in flight takes precedence
and measures the exact revision. A frontend with no miners writes nothing, so
it keeps such a wait unknown until a miner receives work, or, if none was
connected since its acceptance, until the mature checkpoint retires it. Only
a newly observed already-confirmed peer block may begin at its current local
proof revision; a later proof cannot upgrade an earlier unresolved acceptance.
Universal exactly-once reporting beyond these knowledge/capacity boundaries
requires durable observation metadata and is not claimed here.

Unknown tracking is independent of known pending age: an unknown interval A
cannot hide a measured interval B crossing the critical threshold. Pending age
is -1 when no known interval remains but tracking is unknown, and zero only
when the observed empty state is known. The separate unknown gauge stays one
even while a known interval's positive age is reported. A rejected transaction
before COMMIT does not invent a lost outcome. Operator recovery uses the same
committed revision evidence as ordinary settlement, and a proven first
confirmation remains authoritative regardless of observer arrival order.

A successfully committed proven orphan closes its delivery wait without a
histogram sample: it has no eligible delivery target. Its identity remains a
deduplication tombstone through the same mature watermark, including if later
chain reconciliation reactivates it; this does not change payout credit or
block-confirmation counting. The shared ledger observer arms uncertainty only
at the existing orphan COMMIT boundary, so a rejected precommit verdict leaves
the measured wait intact. An in-flight, lost or cancelled orphan COMMIT cannot
be relabeled as successful delivery or upgraded by a later revision proof.

Each frontend discovers peer-settled orphans through the existing ten-second
metrics collector cadence. One extra read-only lookup checks at most 4,096
locally unresolved hashes against the terminal outbox state; it is skipped
when that set is empty and shares the existing three-second total collection
deadline and read-only snapshot. No background loop, accounting lock, schema,
write, or work-publication dependency is added. Positive durable orphan
evidence closes only a still-tracked identity, even if its original COMMIT
reply was lost; negative evidence never guesses the original outcome.
A failed or cancelled terminal read preserves pending state and exposes
tracking uncertainty, and an older completion cannot erase a newer failure.
Before the next successful collection, the accepting frontend still reports
its locally known wait; this is a local knowledge boundary, not the peer's
orphan commit time.

A failed or cancelled refresh preserves known pending age. If no unresolved
acceptance is known, that failed observation yields -1 rather than a fabricated
healthy zero; a later successful refresh restores the known empty zero. An
older cancelled refresh cannot overwrite a newer completed observation. No
block, job, worker, frontend or height label is emitted.

There are **five concrete alert rules**: `PrismAcceptedRevisionWorkPending`
warns above one second on a frontend that had an authorized miner in the last
15 minutes, and on any frontend for a missing pending series or a failed scrape,
`PrismAcceptedRevisionWorkTrackingUnknown` warns for unknown tracking (a -1
age or the tracking-unknown gauge on a frontend that had an authorized miner in
the last 15 minutes, or a missing unknown gauge on any frontend) after a
two-minute dwell,
`PrismAcceptedRevisionWorkPendingCritical` uses the provisional
307-second incident-duration floor, `PrismRevisionWorkBuildTimeouts` warns on
a five-minute increase, and `PrismAcceptedBlockUnlanded` warns when an
unlanded acceptance is 30 minutes old for three minutes. The budget and
timeout warnings have zero additional dwell and alert on no data, so a
missing measurement is always visible. The unknown warning dwells (#493
point 7): a failed template refresh marks tracking unknown only until the
next successful refresh, one poll interval later, so a single transient
refresh error never spans the eight consecutive 15-second scrapes the dwell
requires, while an unsettled orphan verdict, saturation or lost ordering
persist and still warn, as does a lost settlement reply until a later
settlement proves a covering revision and this frontend writes at it. Both
warnings count only on a frontend that had an authorized miner in the last 15
minutes (#758): a frontend with no miner has no mining.notify write that can
close its wait, so a long-idle backup would otherwise warn after every pool
block, while a stall that drives every miner away keeps warning for 15
minutes after the last one leaves. The paging
critical is gated (#493): the age must be known, the target scraped and at
least one miner authorized on that frontend, with a one-minute dwell and
no-data and evaluation errors treated as OK. It is deliberately not gated on
the metrics snapshot: the pending gauge is a live overlay rendered on every
scrape, and a database-pool stall that also stalls the health publisher must
still page. The miner count is a snapshot family, so while the snapshot is
stale the gate uses a count a few refresh intervals old; a false page on a
frontend whose miners left inside that window is accepted over a missed
stall. The dwell only absorbs a brief gate gap on a gauge that is monotonic
during a stall and stays well under the five-minute hold that delayed #413.
If every miner leaves a frontend during a stall, this page resolves and
nothing else pages for that frontend: the coverage rules cannot fire with
zero authorized clients and the connected-clients rule is a cluster-wide
non-paging warning; the pending warning keeps reporting the age for 15
minutes after the last miner leaves, and both report it again once a miner
reconnects. A lost race
on the offering frontend never pages (#493 point 1): its acceptance is
unlanded, outside the known
age, until an active-chain observation lands it or its orphan is proven. A
routine lost race is proven within a few block intervals (six competitor
confirmations at the 60-second target spacing plus the reconciliation retry
backoff), well inside the 30-minute unlanded warning; past that the row is
not being reconciled, the node is not advancing or the orphan verdict keeps
failing, which is warned operator work, never a page. The one-second warning
is a budget target; 307 seconds is not evidence of early detection. Scrape and
evaluation intervals still add delay. Thresholds must be measured in #291;
this repository change neither applies the generated external patch nor
claims operational deployment. Five historical definitions consolidate into
these native rules, with the two timeout severities sharing one warning.

The required PostgreSQL/fake-node/socket tests are in
`crates/qbit-prism-server/tests/landing_metrics.rs`; state ordering, saturation,
unknown measurements and live cached-body overlays are in
`crates/qbit-prism-server/src/metrics/landing/tests.rs`. The independent census
is 51 run-role families, 214 startup series and 312 populated series on this
base, with exactly these four new families relative to #450; #493 adds the
unlabeled unlanded gauge and the unlabeled unacknowledged and landing-failed
candidate ages.

## Diagnosing Stratum admission saturation

These signals observe the existing limits; they do not add limits or change
readiness.

- `qbit_prism_stratum_connection_limit` is the configured
  `PRISM_STRATUM_MAX_CONNECTIONS`, shared by the primary and high-difficulty
  listeners, or -1 until a listener starts. It is capacity, not free permits:
  compare it with `qbit_prism_connections` to see the remaining room.
- `qbit_prism_stratum_connection_refusals_total{reason="global_limit"}`
  increases when a new TCP connection is closed at the limit. The miner sees an
  accepted connection closed without any JSON-RPC response. A rising count with
  `qbit_prism_connections` at the limit is admission saturation.
- `reason="username_limit"` increases when `mining.authorize` returns
  `[20,"too many connections for username",null]` under
  `PRISM_STRATUM_MAX_CONNECTIONS_PER_USERNAME`. The connection stays open and
  keeps any earlier authorization. Work still retained for that username keeps
  its slot until it expires, so a quick reconnect can be refused briefly.
  Reauthorizing under the session's current username takes no new permit and
  is never counted here; it is still charged against the authorization budget
  below.
- `reason="payout_validation_busy"` increases when `mining.authorize` returns
  `[20,"payout address validation is busy; retry",{"reason_id":"backend-rpc-unavailable"}]`:
  the frontend validates an address it has not seen through the node's
  `validateaddress`, at most four at once and one per address, and this
  session's validation could not start within five seconds. The connection
  stays open and keeps any earlier authorization, but cgminer-derived firmware
  treats a failed authorize as a dead pool and fails over. It counts refused
  attempts, not connections: a miner that retries every few seconds adds one
  per attempt, so a sum over every reason is no longer a count of refused
  connections. A WARN line beginning
  `mining.authorize refused as busy: payout address validation could not start within the wait`
  reports these refusals at most once per 10 s: at a refusal once 10 s have
  passed since the previous line, otherwise when they have, with no further
  authorization needed. Its `refused` field counts the refusals since the
  previous line, that line's own included, so the lines add up to the
  counter. An authorization whose session deadline
  (`PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS`, 30 s by default) passes
  before the five seconds is answered `payout address validation timed out`
  instead and counted in
  `qbit_prism_stratum_authorize_failures_total{reason="session_deadline"}`
  (#933), not here. A rise after the other frontend of a pair
  stopped means its miners are reconnecting here with addresses this
  frontend has not cached while the node answers slowly; read it beside
  `qbit_prism_connections` and the node's RPC latency. A 3.1.1 frontend has
  no such bound and no such series.
- `reason="ip_limit"` increases when a newly accepted socket is closed at
  `PRISM_STRATUM_MAX_CONNECTIONS_PER_IP`. Like `global_limit` the miner sees an
  accepted connection closed with no JSON-RPC response, and the decision is
  taken at accept, before any permit, session task or database query. The label
  never names the address; the matching structured tracing event carries
  `peer`, so search the log when this rises. Both listeners share one budget
  per address. See
  [prism-b4-stratum-admission.md](prism-b4-stratum-admission.md) before
  raising the cap.
- `reason="malformed_frame_budget"`, `"unknown_job_budget"` and
  `"authorize_budget"` increase once per session, when a per-session rate
  budget disconnects it. Every `mining.authorize`, the same username again
  included, is charged against the authorization budget. The session receives its error response first, then
  the close. A rise with no operator change means either a misbehaving client
  or a budget set below an honest rate: an unknown-job burst is normal
  immediately after a tip or payout-revision change, so compare it with
  `qbit_prism_rejections_total{reason_id="unknown-job"}` before lowering
  anything.
- Reconnects with no refusal increase, and connections below the limit, point
  to the transport path or the miner rather than server admission.
- Readiness (`qbit_prism_health_state`, `mining.get_health`) says whether this
  instance can serve work to miners already connected. It does not reserve
  spare connection capacity: a ready instance at its limit still refuses new
  sockets.

Both counters are process-local, start at zero for every reason so `increase()`
sees the first refusal, and appear in the cached body with the other Stratum
series at its next publication. Neither count is a share rejection.

## Follow-up ownership

First-offer timing is populated by A/#266's offer owner. It remains declared
without samples until an actual first-offer observation occurs; this startup
state is included in the cardinality qualification.
Since #328, instrumented coordinator ledger transactions record into
`database_pool_acquire_seconds`, and the coordinator's migration, order and
settlement advisory-lock acquisitions record into
`database_advisory_lock_wait_seconds`; the CPFP funding lock is not timed.
Covered non-transaction ledger queries are timed through `Ledger::acquire`;
rollup and share-partition maintenance use the same acquisition timer. The
[acquisition guide](prism-pool-acquire-metrics.md) records the source census,
explicit exclusions and CI guard added for #352. The histogram counts observed
checkout attempts at covered callers, not all process acquisitions. The native alert
specification attaches no firing rule to first-offer timing: `block_submit_seconds`
is observed at most once per found block (#391), too sparse for a rate or
percentile alarm. Order and settlement advisory-lock waits are covered by
`PrismDatabaseAdvisoryLockWaitHigh` and `PrismDatabaseAdvisoryLockFailuresCritical`;
`lock="migration"` has no rule because that lock is taken only at schema
initialization, where waiting out an online migration is expected.
`PrismDatabasePoolWaitHigh` describes both collector and instrumented ledger
acquisitions, including cancellation observations from #328 and #345. The collector
acquires from the same pool as the ledger, so pool exhaustion can fail collection
while the histogram records valid waits. The health publisher also awaits this
pool, so #351 overlays the live pool histogram on every scrape, including before
the first publication and while the cached body is stale. All buckets, count and
sum come from one registry read; rendering does not create observations or renew
the cached-body timestamp. This rule requires a successful scrape within one
standard evaluation interval (`max_over_time(up[1m]) == 1`, #909)
and the existing per-instance minimum of ten observations in five minutes,
independently of collector or cached-body availability. Scrapes that fail for a
minute, or a missing `up`, suppress it, and frozen counts age out of the sample window. Cached gauges retain
their freshness gates and stale/missing snapshots retain their unknown-data alerts.
Deploy the live-histogram producer to every coordinator target before activating
this expression: older producers still cache pool observations, so their successful
scrapes alone cannot establish this contract. The landing order for #336 is #334,
then #343, then #351; the first two have landed.
#328 references #278 rather than closing it.

The #280 rebase must preserve the narrow hooks in `stratum::request` (complete
frame time, rejection decision, and successful write) and the durable
`MiningBackend::submit` branch in `coordinator.rs`; its extracted
`coordinator/miner_submit.rs` inherits the latter. No metric family is waiting
for #280 to become populated.

The coverage-gap threshold preserves the strict `< 0.95` boundary of the
[2.x producer](https://github.com/Qbit-Org/qbit-mining-bootstrap/blob/504846cc0b72e8f86ed17f896d4ccbbe196a31dc/lab/prism/observability.py#L317).
Its native observed boundary is authorized clients holding current-generation
work (semantic coverage); it is a metrics-only timer and does not change health
readiness decisions. This preserves the legacy alert threshold/reset semantics.

An authorized client, for every gauge and check that counts them, is a
session that has authorized and has attempted to subscribe (#888). That covers
`qbit_prism_authorized_clients`, the current-work pair
`qbit_prism_authorized_with_current_work` and
`qbit_prism_authorized_missing_current_work`, the semantic coverage ratio and
its gap timer, `qbit_prism_stratum_pending_initial_jobs` with
`qbit_prism_stratum_oldest_pending_initial_job_seconds`, the health check's
`job-delivery-stalled` status, the `authorized` and
`authorized_missing_current_work` fields of `/healthz`'s `stratum` object,
and the accepted-block landing tracker's sessions. The attempt is the server's first try to allocate the session's ID.
It counts whether the allocation succeeds or fails, so a miner whose
allocation failed still shows as a miner without work. A subscribe rejected
as malformed before any allocation is not an attempt. A session is counted
from whichever of the two requests completes the pair, so a miner that
authorizes first waits for its first job from its subscribe. A later
reauthorization, as before, waits for a first job again; a repeat subscribe
does not. A connection that authorizes and never attempts to subscribe counts
only in `qbit_prism_connections`, until the initial-job timeout closes it.
Before 3.1.3 it counted as an authorized client waiting for its first job, so
one or two of them could hold `PrismTimeToUsableWorkHigh` and, on a frontend
with few miners, the coverage rules. Failed allocations have no counter of
their own.

Collector gauges, the pool histogram and, since #581, `qbit_prism_accepted_shares_total`
and `qbit_prism_rejections_total` are refreshed from one registry read at scrape
time, including when the health publisher stalls. This does not renew #277's
cached-body publication timestamp or the collector's last-success time. Because
the two share counters stay current while the cached body is stale,
`PrismShareAppendFailures` and `PrismRejectRatioByReasonHigh` are no longer gated
on a fresh snapshot, and a PostgreSQL outage, which stalls the publisher, holds
them instead of flapping with the snapshot's freshness. The outage itself pages
on `PrismDatabaseUnavailable` (`qbit_prism_collector_available{collector="database"}`,
two minutes, gated on a successful scrape only).

Registry injection is required by `ApiState::new`, `Coordinator::new`, and
`run_listener`. Primary and high-difficulty listeners explicitly receive the same
registry; listener configuration no longer creates its own telemetry state.
Four legacy block-processing rejection labels (`candidate-audit-mismatch`,
`submitblock-rejected`, `block-stale`, `ledger-confirmation-superseded`) have no
producer in this slice and are excluded until their owning follow-up wires them.

The ACK clock starts when this session reads a complete frame from its buffered
socket, not when bytes first reach the kernel. A pipelined second submit queued
behind earlier request work is therefore not a measure of the miner's full wait.
`runtime_lag_seconds` reports only the latest sampler tick, which can return to
near zero within 100 ms after recovery; completed tracked polls retain their
maximum separately in `runtime_poll_lag_seconds`. The health `ledger_backend`
alias uses `postgres-native`, matching the other native API responses, while the
existing `backend` field retains its storage-engine value `postgres`.

## Reading the node gauges and the rollup lag

`qbit_prism_node_peers`, `qbit_prism_node_initial_block_download` and
`qbit_prism_node_observation_age_seconds` come from one observation site, the
readiness chain check, and record only what that attempt already fetched. They
add no RPC call, so a check that short-circuits before `getnetworkinfo` -
regtest, a node in initial block download, or a node whose blocks and headers
disagree - leaves the peer count unknown at -1. Unknown never means the last
reading: a refused `getnetworkinfo` reports -1 rather than the peer count of an
earlier attempt, so the gauge cannot advertise a peer floor nobody confirmed. An
answered zero is a real zero, and it is below every configured `PRISM_MIN_PEERS`.

The sync flag is recorded whenever `getblockchaininfo` answers with the boolean,
including the 1 that then makes readiness fail, and reads -1 only when that call
failed or answered with something that is not a boolean. The observation age is
stamped on that answered call rather than on a fully successful check, so a node
that answers but is not ready keeps a small age while an unreachable node's age
grows without bound. It is monotonic and computed at scrape time. Concurrent
refresh, block-wait, candidate and broadcaster observations are ordered by the
instant each attempt began, so a slower older attempt landing late cannot roll
back a newer observation. That ordering governs the peer count and the sync
flag, which belong to one attempt; the age instead keeps the latest answer any
attempt received, so a superseded attempt whose call answered last still proves
the node was reachable then.

`qbit_prism_hashrate_rollup_watermark_lag_seconds` is not derived from the
stored watermark: `qbit_hashrate_rollup_progress.last_share_seq` is a share
sequence, not a time, and its `updated_at` uses the database clock. The series
is instead the monotonic time since this frontend last completed a rollup pass
that advanced the watermark without filling its batch bound, which is the pass
that left no unfolded share behind. An idle pool scans nothing and still
advances, so it stays caught up; a backlog, a failing pass or a stopped loop
grows the lag without bound. Competing frontends race, and the loser advances
nothing, so a frontend that keeps losing reads high while the cluster is healthy:
alert on the minimum across instances, never on a single one. The series reads
-1 from loop start until its first caught-up pass, and while
`PRISM_HASHRATE_ROLLUP_ENABLED=0` the family is declared without any sample,
because a frontend that never runs the rollup has no lag to report.

## Reading the payout-revision listener (#816)

Each running frontend's refresh loop keeps one `LISTEN` session on the
`qbit_prism_payout_revision` channel (#752, `coordinator/revision_wake.rs`), so
that another frontend's same-tip payout revision bump, such as a block's
confirmation, wakes its refresh at once. `qbit_prism_payout_revision_listener_up`
reads 1 from a successful `LISTEN` until that connection is lost, and 0 before
the first `LISTEN`, while the listener reconnects with backoff (up to 5 s
between attempts) and once the refresh loop stops. A connection that dies
without closing reads 1 until the listener's probe finds it: the probe runs
after 30 s without an announcement and gives up after 5 s. Both families are
overlaid on the cached body at every scrape, so a database outage that also
stalls the health publisher still shows the listener down.

While the gauge reads 0 the frontend works as before #752: after most announced
same-tip payout revision bumps, such as another frontend's block confirmation,
it republishes only at its next poll (a `PRISM_BLOCKPOLL_SECONDS` tick, 2 s by
default, or a blockwait return), and until then shares on work at the
superseded revision are refused `stale-job`, counted as
`qbit_prism_stale_job_rejections_total{cause="payout_revision"}`. A
frontend that cannot open the extra connection at all, for example because
`max_connections` was not raised by one per frontend, reads 0 for good. It
also logs `payout-revision listener unavailable` at WARN, at most once a minute
while its attempts keep failing and at once when a connection that held for
30 s or more is lost.

`qbit_prism_payout_revision_announcements_heard_total` counts every notification
the listener received, its own frontend's included, and never one made while
it was down. Each announced bump sends one: a block's confirmation or other
settlement, a carry gate change, or a fatal-state clear, so the counter is not
a block count. Every frontend listening on one database hears the same
announcements, so their counters move together. A `LISTEN` that succeeds but
never hears anything, as through a transaction-pooling proxy in front of
`PRISM_DATABASE_URL`, reads 1 with a counter that stays flat while the other
frontends' counters grow. In dual-writer mode each node's frontends listen on
their own database, so compare the counters within a node.

`PrismPayoutRevisionListenerDown` (#843) warns, and never pages, when the gauge
has read 0 for 10 minutes on a frontend that has had an authorized miner in the
last 15 minutes, the revision-work warnings' gate (#758). A scraped frontend
that does not export the gauge, an image from before #834, counts as down: its
listener's state is unknown, not healthy. The rule cannot see a `LISTEN` that
holds and hears nothing; compare the counters as above. What a down listener
costs, how the rule's dwell and windows behave and what to check are in the
[ledger operations runbook](prism-ledger-ops.md#a-payout-revision-listener-that-stays-down-843).
