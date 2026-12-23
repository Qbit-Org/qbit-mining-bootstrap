# PRISM Ledger Operations

This is the operating contract for the native Rust Prism server. The database
retains the original accounting tables and functions while additive migrations
provide active-active application instances. For the upgrade procedure, see
[Rust migration](prism-rust-migration.md).

## Share commit and ordering

All instances insert accepted shares into `qbit_share_ledger` in one PostgreSQL
database. A short transaction-scoped advisory lock orders insertion and snapshot
creation. PostgreSQL assigns the canonical `share_seq`; sequence gaps are
permitted, and sequence order is authoritative. Local arrival timestamps,
frontend counters, and per-worker summaries do not determine reward order.

The submission path validates identity, job, header, and target before durable
admission. A normal successful Stratum response follows the database commit,
with `synchronous_commit=on`. A share meeting the network target also persists
its complete candidate intent atomically with the share. Connection loss after
commit can lose the reply without losing the share.

An exact replay returns the existing share without another reward credit.
Conflicting reuse of a share identifier fails. The native global proof-hash
registry prevents the same newly submitted proof receiving separate credits
under different usernames or on different servers. Historical rows are retained
unchanged during migration, including any duplicates accepted by older code.

There is no Python batch queue or process-wide ledger writer lease. All healthy
instances may append; transaction locks protect a shared ordering boundary.
Database connection and statement/lock limits bound resource use. Session
extranonce allocation also uses the shared database sequence and never cycles.

### Shares queued for an append slot (#844)

Each frontend admits at most `PRISM_DATABASE_MAX_CONNECTIONS - 1` share
appends at once (15 by default). An append takes its slot before its pool
checkout and keeps it until its connection is back in the pool. That happens in
a cleanup task after its COMMIT, which first sends any queued ROLLBACK and
checks the connection with one more round trip. So at most that many appends
per frontend can wait on `ORDER_LOCK`. Every other append waits for a slot
inside the frontend, in front of PostgreSQL. Neither `pg_locks`, the
`ORDER_LOCK` wait histogram nor the log can see that queue. In #829's load-lane
stalls, 98.5% of the stalled acknowledgement time was spent there, while
`ORDER_LOCK` waits stayed under 0.13 s.

`PrismShareAppendAdmissionWaitHigh` warns when the `admission` stage of
`qbit_prism_share_append_stage_seconds` has a p99 above one second over five
minutes on a frontend with at least 100 admissions in that window, and that
lasts ten minutes. Every outcome counts, so an append dropped at the
share-commit deadline while it queued counts with the time it waited. A queue
that lasts means this frontend's appends are finishing more slowly than they
arrive. Its snapshot gate keeps the last snapshot readings for 1 minute, so a
failed scrape does not restart the ten-minute wait. A frontend not scraped for
1 minute stops counting here, and a scrape outage that long restarts the wait;
`PrismMetricsEndpointDown` reports it 3 minutes after first seeing the failed
scrapes.

- **Landings.** A landing's settlement holds `ORDER_LOCK` while appends queue
  behind it, but its queue leaves the five-minute window within five minutes,
  so one landing never warns.
  - At about 25 shares/s per frontend, with arrivals spread evenly, a hold
    under 0.6 s never fills the fifteen slots, and #602 budgets settlement
    holds at 250 ms.
  - Repeated landings warn when, in every five minutes for ten minutes, their
    holds' time beyond about 1.6 s adds up to more than about 3 s, for example
    a hold over 2.2 s every minute.
- **More connections don't help.** Raising `PRISM_DATABASE_MAX_CONNECTIONS`
  lengthens the `ORDER_LOCK` queue instead of this one. It adds no throughput,
  because `ORDER_LOCK` serialises the appends.

Read where the time went:

1. **Arrivals.** A rise in `rate(qbit_prism_accepted_shares_total[5m])`, for
   example after a difficulty change, lengthens every queue at an unchanged
   hold.
2. **Who holds `ORDER_LOCK`.** The lock is shared by the whole cluster, so read
   `qbit_prism_database_order_lock_hold_seconds` by `holder` on every frontend,
   not only this one:
   - `append` is normally about a millisecond;
   - `settlement` and `first_confirmation` are the landing work;
   - `reconcile` runs on every template build;
   - `prepared`, `candidate_insert`, `cleanup`, `peer_sync` and the rest are
     the frontend's other work under the lock.

   `qbit_prism_database_advisory_lock_wait_seconds{lock="order"}` is every
   wait for the lock on that frontend, whoever takes it.
3. **The append's stages.** The same stage histogram splits a one-call
   append's hold:
   - `locked_call` is the call's own hold, on PostgreSQL's clock. When it
     rises, the work is inside the call: full-page images after a checkpoint
     starts, autovacuum or analyze on the ledger partition, or a cold cache.
   - `commit` is the COMMIT round trip on the frontend's clock. It includes
     the WAL flush (step 5), the network round trip to the primary, and the
     runtime waking late to the reply.

   For a committed one-call append the hold minus both is only microseconds.
   Anything more is appends without both stages: block-bearing ones, and
   refused, rolled back or failed ones. Compare the counts as well as the
   means:
   ```promql
   sum by (instance, stage) (rate(qbit_prism_share_append_stage_seconds_sum{job="qbit-prism"}[5m]))
     / sum by (instance, stage) (rate(qbit_prism_share_append_stage_seconds_count{job="qbit-prism"}[5m]))
   ```
4. **Time no stage covers.** If the queue grows while arrivals, holds and
   stages stay flat, the slots are going to time that no stage measures:
   - Inside the lock: the call's reply on its way back and the runtime's wake
     to it, and for an append abandoned by an error, the ROLLBACK that its
     cleanup sends later. PostgreSQL holds `ORDER_LOCK` then, but the hold the
     frontend records ends before it.
   - Outside the lock but inside the slot: the connection's return to the
     pool, with its release round trip.

   Both point to the frontend's runtime or the network to the primary. For
   the runtime, read `qbit_prism_runtime_lag_seconds` (the sampler's wake
   lateness) and `qbit_prism_runtime_poll_lag_seconds` (the longest poll, by
   task). `PrismRuntimeLagHigh` fires only above 2 s, and 0.6 s of lag
   already fills the slots at 25 shares/s.
5. **WAL syncs and checkpoints on the primary.** Each append's COMMIT
   flushes WAL inside `ORDER_LOCK`, so commits don't group.
   - Read `pg_stat_wal`: `wal_sync`, `wal_sync_time` (with
     `track_wal_io_timing` on) and `wal_fpi`.
   - Read the checkpointer's counters.
   - Look in the primary's log for a checkpoint starting or ending in the
     window.

   A `commit` mean well above `wal_sync_time / wal_sync` is the round trip,
   the runtime, or a COMMIT-path wait other than the flush.
6. **Pool saturation.** `qbit_prism_database_pool_acquire_seconds` and
   `PrismDatabasePoolWaitHigh` show checkouts made after admission, which hold
   a slot while they wait. They also show other callers starving the share
   appends' pool.

The load harness reports the same split offline, per phase, in
`load-harness-report.json`:

- `share_ack_accounting` splits the accepted acknowledgements' seconds into
  four parts:
  - `before_lock_and_response`, made up of `submit_checks`, `admission` and
    `before_lock_unattributed`. Despite its name it includes the call's reply
    on its way back and the runtime's wake to it.
  - `order_lock_wait`;
  - `in_call_after_grant`;
  - `after_call`.
- It also splits the append's whole hold (`order_lock_hold_append`, which is
  `in_call_after_grant` plus `after_call`) into `locked_call`, `commit` and
  `hold_unattributed`.
- `database_counters` holds the WAL syncs, their mean time and full-page images,
  and the timed and requested checkpoints.
- `database.checkpoint_log` holds the primary's checkpoint log lines.
- A failed gated phase prints the same figures in an informational gate row.

This warning is not a page. The miner-visible signal is `PrismShareAckP99High`,
which has the same one-second bound; when both fire, the slow acknowledgements
waited in this queue.

## Snapshot and payout boundary

`qbit_prism_window(anchor_job_issued_at, window_weight)` selects eligible shares
newest first by `share_seq`, counting a partial oldest share when the requested
weight is reached. Both `job_issued_at` and `accepted_at` must be no later than
the anchor. The audit wrapper fixes the reward weight to eight times network
difficulty.

Native snapshots record a database-coordinated monotonic anchor, share range,
and payout revision. Share acceptance and snapshot creation use the same
ordering lock, so equal wall-clock timestamps or host clock differences cannot
let a later share enter an earlier snapshot. Published jobs bind their snapshot;
later accepted work cannot change their committed coinbase. With two writers,
a snapshot also records a per-node cut, so a peer's late rows cannot enter it
either ([dual-writer window cuts](#dual-writer-window-cuts-028)).

Payout-changing operations serialize under the settlement transaction lock.
They advance the shared payout revision, and job publication checks that its
revision remains current. A cluster fingerprint binds genesis, ledger and
manifest public keys, reward multiplier, payout policy, and CTV policy. A
mismatched instance fails startup. Coordinators can use different local resource
limits and synchronized qbit nodes on the same chain.

Compact issued-job hot writes use a per-Coordinator collector: 64 children
per transaction and at most two batches in flight, each holding its ledger
connection and its flight through its cancellation cleanup (#860). A second
flight is used only when the pool leaves at least four connections beside
window reads (`PRISM_DATABASE_MAX_CONNECTIONS` minus `clamp(max - 2, 1,
build workers)`), so a share append and the candidate-lease heartbeat keep
two; smaller pools keep one flight, as before. Admission holds at most 64
children per flight plus 64 being collected (192 with two flights).

Batches start in waves. A second batch joins the first only within 2 ms of
its start and while it is in flight; a later batch, or any batch once one of
the wave has finished, waits until the whole wave has. PostgreSQL grants a
new `FOR KEY SHARE` past a queued `FOR UPDATE`, so without that gap one
frontend's overlapping batches could hold the cluster row through a whole
fan-out while an authority writer or blob GC waits there holding
`ORDER_LOCK`. With waves such a writer waits, per frontend, for the wave's
first batch and a second that started within 2 ms of it; a second batch
that first waited for a pool connection can still take its `KEY SHARE` past
the writer, so on a saturated pool the wait can approach two batch
durations. Batches of other frontends on the same ledger, and
single-child repairs, overlapped one frontend's batches before #860 too.
Collection dwells for up to 1 ms from the oldest admission, flushing earlier
when full or a deadline requires it. Time behind other batches and admission
backpressure remain inside the original persistence deadline. A batch's
result goes only to its own children, and each caller revalidates its
publication after its own batch, so batches may complete in any order.
Overlapping batches take the locks below in the same order. A batch extends
the prepared row's retention only for work issued more than about 135 s
after its publication (165 s prepared retention against 30 s per child by
default); two that both do serialize on that row's update lock until the
first commits. These bounds are engineering choices, not evidence of a
latency target.

Groups share the complete original compact dependency identity and the expected
current revision and parent; each Coordinator is bound to its own ledger/frontend.
Only small owned child metadata is queued. Prepared reservations, inline/direct
single-job APIs, and missing-dependency cold repair keep their existing paths.
Compact hot batches and single-child repair take cluster `FOR KEY SHARE`,
prepared `FOR KEY SHARE`, and template/balance `FOR KEY SHARE` locks in that
order when those rows exist. Direct compact prepared storage also takes cluster
`FOR KEY SHARE` before its authority checks and blob writes. These persistence transactions do
not acquire `SETTLEMENT_LOCK` or `ORDER_LOCK`.
Shared revision, configuration, writable-state and dependency checks happen
after the row waits. Children and any retention extension through the largest
child expiry plus existing headroom commit atomically; original reservation
identity and each child's absolute expiry never change.

The cluster row's lock matrix (#479):

| Who | Lock on the cluster row |
|---|---|
| Authority writers (`payout_revision`, `config_fingerprint`, `fatal_error`) | `FOR UPDATE`, then the `UPDATE` |
| Job persistence cohorts, repair and prepared storage | `FOR KEY SHARE` |
| Peer-sync prepared apply, each chunk of at most 1,000 jobs and 2 MiB, or one larger job (#785) | `FOR KEY SHARE` |
| Blob GC | `FOR UPDATE` |
| Snapshot anchor (`ledger_clock_ms`; share appends only read it, #738) | `FOR NO KEY UPDATE` (the `UPDATE`'s own lock) |
| Peer-sync own-log floor (raises `ledger_clock_ms`, never lowers it) | `FOR NO KEY UPDATE` (the `UPDATE`'s own lock) |
| Candidate, offer and append revision readers | `FOR SHARE` |

`FOR KEY SHARE` conflicts with `FOR UPDATE`, so a cohort still serialises
against every authority change and against blob GC, but it does not conflict
with the clock `UPDATE`: the snapshot anchor, which holds `ORDER_LOCK`, and
cohorts no longer queue behind each other on the clock, which no persistence
path reads. A **bare `UPDATE` of an
authority column is forbidden**: it takes only `FOR NO KEY UPDATE` and passes a
held cohort fence. Every authority writer takes the row `FOR UPDATE` in the
same transaction before it writes (`lock_cluster_authority`, or its own
`SELECT … FOR UPDATE`). The `*_waits_for_a_job_cohort_fence` tests drive each
production writer through its API against a held fence: configure, tip
observation, the settlement, reconcile and orphan revision bumps, both halts,
fatal-state clear and the policy transition (`ledger_postgres`), and the
signing transition (`signing_transition`) and orphan settlement
(`offer_lifecycle`). `authority_writers_lock_the_cluster_row_first` scans the
source for a bare one. Mutable authority is checked after acquiring the
shared fence and stays fenced until commit.

**Upgrading from a 3.x.x build before #517.** Such a build's authority writers
are bare `UPDATE`s, which pass the new cohorts' `FOR KEY SHARE`. Do not mix the
two: drain and stop every older frontend, collector and one-shot tool
(coordinated, as for any fence change) before starting a build with this
fence. The schema is unchanged.

**MultiXact use.** A clock `UPDATE` that overlaps a cohort's fence now
proceeds instead of waiting. It leaves a locker-plus-updater MultiXact on the
singleton row, and the lock is carried to the new row version. On PostgreSQL
16, 1,000 clock `UPDATE`s used no MultiXact IDs with no locker and 2,000 with
one `FOR KEY SHARE` holder open. While a frontend before 3.1.1 serves the
database, each share it appends is such a clock `UPDATE`: at 500 shares/s with
a fraction *f* of appends overlapping a cohort, that is about 86 M·*f* a day,
which brings the anti-wraparound MultiXact vacuum forward to about every
4.6/*f* days at the default `autovacuum_multixact_freeze_max_age`. From 3.1.1
no append writes the row (#801): the clock `UPDATE`s are the snapshot
anchor's, one per window snapshot, and the peer sync's own-log floor's. A
fenced append still locks the row `FOR SHARE` (032's
`qbit_prism_append_share` with an expected revision), though, and a second
locker on a row a cohort holds `FOR KEY SHARE` needs a MultiXact as well, so
MultiXact use still grows with the share rate times *f*; it has not been
measured since #801. Either way it is far cheaper than the wait it replaces,
and it is not a correctness issue. To do: in the next D1
run, record `pg_stat_slru` (`MultiXactOffset`, `MultiXactMember`) and
`mxid_age(datminmxid)` before and after, and note the measured rate here. Coordinator
readiness, publication generation, epoch and lease checks still run before and
after storage; a durable undelivered row grants no delivery authority.

The blob collector takes `SETTLEMENT_LOCK` → `ORDER_LOCK` → cluster `FOR UPDATE`,
then starts fresh blob-key and reference scans. The exclusive fence excludes
compact reservation and repair through commit, including repair that reuses
surviving orphan blobs whose bytes were already checked. Blob row locks alone
cannot refresh an earlier cross-table reference snapshot. Every surviving job
and candidate balance reference retains its blob, even after job/claim expiry.
Job expiry remains a separate statement with its outer renewal recheck.

| Path | Lock order relevant to compact persistence |
| --- | --- |
| Compact prepared / issued / batch | Cluster SHARE → dependency/blob writes or locks → commit; no later advisory acquisition |
| Peer-sync prepared apply (each chunk its own transaction, #785) | Cluster KEY SHARE → blob inserts → job inserts → the peer cursor, when the jobs are the peer's → commit; no advisory acquisition |
| Peer-sync own-log floor | SETTLEMENT → ORDER → sequence floors → cluster NO KEY UPDATE (`ledger_clock_ms`) |
| Blob collector | Unlocked read of its page first, and no lock for a page with no orphan; otherwise SETTLEMENT → ORDER → cluster UPDATE → fresh scans/deletes |
| Candidate enqueue | ORDER → cluster SHARE → balance blob → candidate |
| Share append without a block | ORDER → cluster SHARE (fenced), both inside `qbit_prism_append_share` (#711) |
| Share append with candidate | ORDER → cluster SHARE (fenced) → balance blob → candidate |
| Chain observation | SETTLEMENT → cluster read without a row lock; cluster UPDATE only when the work, tip or height is not the accepted one |
| Accounting/recovery | SETTLEMENT → ORDER → authority UPDATE (some also take instance/lease table fences) |
| Configuration | Cluster UPDATE → configuration checks/write |

The collector must acquire ORDER **before** its exclusive row fence: a candidate
can already hold ORDER while waiting for the cluster row. Compact writers never
reacquire either advisory lock. Native authority writers do not lock compact job
or blob rows and then wait for their cluster fence; the snapshot anchor's
ledger-clock update can still cause legitimate row contention. This removes unrelated advisory
serialization, not contention with actual authority changes.

**Coordinated upgrade required:** stop all frontends and collectors, replace all
binaries with this protocol, then restart them together. An old collector is
unsafe with a new unlocked repair writer. The schema and compact format 1 are
unchanged, but arbitrary mixed-version rolling operation is unsupported. Follow
the existing migration/candidate-drain requirements when crossing older formats.

The three-second stub acceptance builds work first and proves runtime return and
exact durable children/dependencies while a transaction still owns only the
settlement advisory lock. Hot singleton/cohort, cold repair with surviving or
missing blobs, and one/two frontends are checked; the direct 64-child API also
proves a single atomic commit. Separate races synchronize on observed database
waits, not assumed sleep durations. Direct prepared persistence has the same
stub acceptance, but fresh publication still observes the chain under settlement
locking. This is neither full-refresh independence nor evidence for the
one-second/2,000-session budget. Historical measurements remain attributed to
their original revisions in `tests/perf/b275_persistence_measure.md`. Row waits
are not settlement advisory time; storage time still includes pool and locks,
and unmeasured commit time remains unknown.

A conflicting child fails its whole transaction, including renewal. Other
groups can succeed independently; no SQL failure is silently replayed. Canceled
queued children are discarded. Once a batch is active, it continues while any
member still waits: an individually canceled child's immutable metadata may
commit undelivered alongside live peers, with its original expiry unchanged.
Cancellation of all active members interrupts the shared attempt; before COMMIT
this rolls back every child, including the singleton case. The minimum original
deadline and earliest child expiry still govern the whole atomic batch, even
when the earliest member has canceled. These limits can fail otherwise live
peers; avoiding that would require a different transaction partition or a retry.
A batch-local statement limit preserves stricter session
settings and otherwise caps statements at 15 seconds or the remaining original
deadline. An interrupted attempt drains rollback before starting the next batch;
cleanup is bounded at 16 seconds and discards an unresponsive connection.
Dropping the Coordinator closes admissions and resolves pending waiters.
COMMIT already started means an uncertain outcome after cancellation or lost
acknowledgement, never proof of rollback. Reconciliation must use the exact
original IDs, payloads and expiries. Committed, undelivered children retain their
dependency through their original expiries with the existing renewal headroom,
including when every caller cancels during COMMIT. Cancellation does not delete
committed metadata, undo its retention, or restart its expiry; normal pruning
still applies. An unexpired committed child also keeps its payload's
`extranonce1` referenced, preventing session allocation from reusing that value
until the child's original expiry even when its caller has canceled.
A durable row may remain undelivered after
authority revocation: the original caller still revalidates after persistence,
and Stratum never sends work before successful durable commit and revalidation.

The batch debug event records actual shared storage-attempt elapsed time and
cardinality, including pool and lock waits; cleanup is separate. Concurrent pool
and advisory wait totals overlap and cannot be subtracted to infer exclusive
service time. The one-second delivery, two-frontend non-regression, and lock-free
criteria of #275 remain unqualified by this batching change.

A pool with no historical shares issues solver-paid bootstrap work. There is no
three-miner gate. A network-valid candidate below its assigned share target is
stored without ordinary share credit. Active-chain confirmation inserts its
deferred share at network difficulty; a losing candidate receives no credit.

### A payout-revision listener that stays down (#843)

Each frontend's refresh loop holds one `LISTEN` on the
`qbit_prism_payout_revision` channel (#752), on a connection of its own outside
the ledger pool, so that another frontend's same-tip payout revision bump, such
as a block's confirmation, republishes this frontend's work at once.
`qbit_prism_payout_revision_listener_up` reads 1 while that `LISTEN` holds and
0 before the first one, while the listener reconnects and once the refresh loop
stops (#816; [reading the gauge and its counter](prism-native-metrics.md#reading-the-payout-revision-listener-816)).
`PrismPayoutRevisionListenerDown` warns when the gauge has read 0 for 10
minutes on a frontend that has had an authorized miner in the last 15
minutes, the revision-work warnings' gate (#758). It never pages. Each
evaluation reads the latest scrape, and one that finds the `LISTEN` holding
restarts the dwell, so a listener that keeps reconnecting and dropping can warn
late or not at all; its log lines show it.

- **What miners see.** While the listener is down, the frontend republishes
  after most announced same-tip payout revision bumps, such as another
  frontend's block confirmation, only at its next poll, a
  `PRISM_BLOCKPOLL_SECONDS` tick (2 s by default) or a blockwait return, as
  every frontend did before #752. Two do not wait: a confirmation this
  frontend lands itself wakes its refresh, and a bump its own refresh makes
  while reconciling the chain is republished by that refresh.
  Until it republishes, shares on work at the superseded revision are refused
  `stale-job`, counted as
  `qbit_prism_stale_job_rejections_total{cause="payout_revision"}`: up to one
  poll interval of refusals after each such bump, on this frontend only. A
  block found on that work is kept only as far as
  [block capture](#block-capture-and-payout-divergence-478) allows.
- **No gauge at all.** Check first that the frontend exports
  `qbit_prism_payout_revision_listener_up`. One running an image from before
  #834 does not, and the rule counts that as down under the same gate and
  dwell, since its listener's state is unknown: none of the checks below
  apply, upgrade the frontend.
- **The database is down.** `PrismDatabaseUnavailable` pages after two
  minutes; handle that. The listener waits at most 5 s between attempts and
  holds again within seconds of the database answering, so this warning
  resolves on its own; it fires only for an outage longer than its dwell.
- **No connection to spare.** Each frontend needs one connection beyond its
  `PRISM_DATABASE_MAX_CONNECTIONS` for the listener (see the budget under
  [HA database and shutdown](#ha-database-and-shutdown)). An ordinary role
  can use `max_connections` less `superuser_reserved_connections` and, from
  PostgreSQL 16, `reserved_connections`. Once those slots are taken, the
  listener's connect is refused, with `too many clients already` or
  `remaining connection slots are reserved for …`, and the gauge stays 0 until
  a slot frees up, while the frontend keeps working on the connections its
  pool already holds. A `CONNECTION LIMIT` on the frontends' role or database
  refuses it the same way, with `too many connections for role …` or
  `… for database …`, while the server still has slots: compare
  `pg_roles.rolconnlimit` with the `pg_stat_activity` rows for that `usename`,
  and `pg_database.datconnlimit` with those for that `datname` (-1 is no
  limit). Count the server's sessions as a superuser connected to the PRISM
  database: a superuser can still connect through the reserved slots, and a
  role without `pg_read_all_stats` (part of `pg_monitor`) reads other roles'
  sessions without their `backend_type`, so it undercounts. The listener is
  refused once `client_sessions` reaches `ordinary_slots`:

  ```sql
  SELECT count(*) AS client_sessions,
         count(*) FILTER (WHERE application_name = 'qbit-prism-revision-wake'
                            AND datname = current_database()) AS listeners,
         current_setting('max_connections')::int
           - current_setting('superuser_reserved_connections')::int
           - coalesce(current_setting('reserved_connections', true), '0')::int AS ordinary_slots
  FROM pg_stat_activity
  WHERE backend_type = 'client backend';
  ```

  Every running frontend on this database should hold one
  `qbit-prism-revision-wake` session. Raise `max_connections` (a PostgreSQL
  restart) or lower a pool size until the frontends' budgets together, with
  the reserve the budget names, fit in `ordinary_slots`; raise a role or
  database limit with `ALTER ROLE … CONNECTION LIMIT` or
  `ALTER DATABASE … CONNECTION LIMIT`, which needs no restart.
- **A pooler in front of `PRISM_DATABASE_URL`.** `LISTEN` needs a session of
  its own; a transaction-mode pooler does not keep one. A pooler that refuses
  the listener's `LISTEN` keeps the gauge at 0 and fires this warning. One
  that accepts it and then hears nothing, or drops the session later, reads 1
  for all or most of the time, which this warning cannot see: there,
  `qbit_prism_payout_revision_announcements_heard_total` stays flat while the
  other frontends' counters on the same database grow. Point the URL at
  PostgreSQL itself or at a session-mode pool.
- **The listener's log lines.** When the listener cannot connect or loses its
  connection, the frontend logs at WARN, at most once a minute while attempts
  keep failing; a connection that held for 30 s or more resets that minute, so
  the next failure warns at once and a session dropped every 40 s warns at
  every drop:

  ```
  payout-revision listener unavailable: this frontend republishes after another frontend's block on its blockpoll tick until it reconnects (#752)
  ```

  Its `error` field is the reason, such as one of PostgreSQL's refusals
  above, a timeout or a closed connection, and `retry_in` the wait before the
  next attempt; the failures between two such lines log
  `payout-revision listener unavailable` at DEBUG with the same fields. After
  such a WARN, an INFO line,
  `payout-revision listener reconnected; refresh woken once (#752)`, says when
  it holds again. The WARN text names only another frontend's block and the
  tick; the other bumps above wait the same way, for the tick or a blockwait
  return.
- **The refresh loop is not running.** The listener lives and ends with the
  refresh loop, so a frontend whose loop has stopped, or a dual-writer
  frontend still waiting for its own log at start, reads 0 with no WARN line.
  After a restart the gate still counts the previous process's miners for
  the window, so such a frontend can warn then. Look at its readiness and the
  work-refresh alerts instead.

The warning resolves at the first evaluation that finds the `LISTEN` holding
at the latest scrape, once the frontend has had no authorized miner for the
whole 15-minute miner window, or 4 minutes after its last successful scrape.
Its windows ride over a failed scrape and carry the last reading for 4
minutes from the last successful scrape: `PrismMetricsEndpointDown`'s
3-minute dwell and one 1-minute evaluation interval, the standard rule group's
default (#869). So a frontend whose scrapes fail while this warns or dwells
keeps warning or dwelling until `PrismMetricsEndpointDown` fires for it, and a
dwell can end on a reading up to 4 minutes old; a scrape that keeps failing is
`PrismMetricsEndpointDown`'s. That needs the 15-second scrape interval plus its
timeout (10 seconds by Prometheus's default, never more than the interval) to
stay within 1 minute, the margin beyond the dwell, the standard evaluation
interval to divide the 3-minute dwell, and both rules to be evaluated on the
same tick, as one Grafana rule group's are unless within-group jitter is on;
a scrape interval and timeout that, with any ingestion or query lag, exceed
the margin, an evaluation interval that does not divide the dwell, or jitter
can leave an evaluation between the two uncovered again. A target removed from
Prometheus's configuration has no failing scrape, so
`PrismMetricsEndpointDown` does not fire for its instance (only, as no data,
for a network left with no target); this warning's series ends with
the carry, and Grafana resolves it as a missing series, which takes its
missing-series evaluations longer. The carry covers scrapes stopping, not resuming: after an outage
longer than it, the dwell starts again at the first successful scrape, so a
listener still down then warns 10 minutes later. It also delays the
missing-gauge case: a frontend rolled back to an image from before #834 keeps
its last reading of 1 for the carry, so it warns up to 4 minutes after the
dwell.

## Durable block candidates

`qbit_block_candidate_outbox` stores complete candidate evidence before a node
submission can be lost to a process crash. Workers claim unfinished rows with
expiring, token-fenced database claims. Multiple instances may process different
candidates; a stale claimant cannot overwrite a successor's accounting result.
Terminal candidates retain the evidence needed for replay identity while large
payloads are released. Deferred below-share-target credit is tied to the same
durable candidate lifecycle.

Since migration 011 a claim runs in two phases, the node offer first and the
accounting after it, and the row records where the block is between them:

| State | Meaning |
| --- | --- |
| `pending` | Durable and never offered. The only state a claim may offer from, and the only one that may still be abandoned: a block proven superseded before it was ever offered. |
| `offer_reserved` | The claim took the durable reservation immediately before its one `submitblock` call. The row is the unique reservation per block hash: once it commits, no claim on any frontend offers the block again, this frontend included after a crash. The one exception is a call that provably never ran on the node: the connection the request would have been written to was never established (connection refused, a name or route failure, the connect timeout, #522, or a connect still running at half the `submitblock` deadline, #762), the HTTP client handed the request back unwritten because its connection closed first (#816), the node answered it with `RPC_IN_WARMUP` (`-28`), which qbitd returns before it dispatches any call while it is still starting (#526), or the node refused it with HTTP 503 and exactly one of the two bodies its HTTP server writes before it dispatches a request: `Work queue depth exceeded` (its `-rpcworkqueue` was full) or libevent's own 503 page (its HTTP server was shutting down). Any other 503 body, such as a reverse proxy's own page, stays unknown. A 3.1 dual-writer frontend also returns a reservation whose call it never made, because the carry gate moved after the reservation (see the carry gate below); that row is due again at once. Since 3.1.2, an attempt that fails after its reservation committed but before the `submitblock` request could leave also returns it: the renewal right before the send failed, the heartbeat dropped the attempt during the standby or peer-ingest wait, a shutdown stopped waiting for it, or the write returning a refused call's reservation failed. Its failed-attempt release, retried like any other (see the deferred release below), returns the reservation to `pending` instead of keeping it. These rules assume the RPC URL reaches one node: an endpoint that retries a failed POST on another backend is not supported, because it can submit a block twice by itself. The attempt returns its own reservation to `pending` in one claim-fenced transaction. The offer columns are cleared, `last_error` starts with `offer not sent`, and the row is offered again after the ordinary pending backoff, or at once when the carry gate withdrew it or its owner's release ran while the frontend was shutting down. |
| `offered` | The node's answer is recorded in `offer_outcome` (`accepted`, `rejected` with the node's reply in `offer_reply`, or `unknown`) with the call time; the audit is still to be landed. |
| `reconciliation` | Offered, and automation could not finish it: an unknown outcome (a transport failure or timeout after the connection was established, other than a request handed back unwritten (#816), a reservation whose call was lost with its frontend, or a pre-011 attempt 011 quarantined), a node rejection, a landing that failed after acceptance, a node or database error after the offer, or a block not on the active chain yet. `last_error` holds the reason. Retried `min(3600, 10 × attempt_count)` s apart with read-only chain observations only, never another `submitblock`, and never abandoned; settled terminal as `orphaned` once the chain proves a competitor at its height. |
| `orphaned` | Terminal (migration 015, #415). Reachable from the three offer states only. One coherent read-only observation proved a *different* block active at the candidate's height with at least `PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS` confirmations (default 6, counted as `tip_height − height + 1`), after the row's audit landed: the lost tip race of the 2026-09-16 mainnet orphan stall (#413). `last_error` names the competitor, the height, the confirmations and the tip. Like the other terminal states, the row releases its document, block bytes and window reference, so terminal history does not pin candidate payloads or balance snapshots. It preserves its offer metadata and reason; the landed audit and pool-block row retain the accounting evidence. Never claimed again, never offered again, and no longer counted by `qbit_prism_block_candidates_pending` / `qbit_prism_block_candidate_oldest_pending_seconds`; `qbit_prism_block_candidates_orphaned_total` counts completions observed by this process after commit and may undercount if cancellation or restart intervenes. The block's `qbit_pool_blocks` row is marked `inactive` and keeps its landed audit, so a later reorg that reactivates the block is confirmed and credited (deferred share included) by the ordinary reorg reconciler, from that preserved evidence, without this row ever reopening. `orphaned` describes the completed outbox processing decision, not the block's permanent chain status. |
| `submitted` | The block was proven on the active chain and its audit landed. The document, the block bytes and the window reference are released; the offer record stays. A recovered reservation, whose call's answer was never recorded, lands with `offer_outcome = unknown` (#529). |
| `abandoned` | Reachable from `pending` only. |

### A lost revision race after the offer (#630)

Each post-offer write is fenced on the payout revision its own candidate
observation returned: the landing, the finish as `submitted`, and the
settlement as `orphaned`. The revision moves whenever a frontend records a new
chain tip, or confirms, deactivates or matures a block, and on a policy
transition or a fatal-state clear. An accepted own block becomes the node's
tip, so a template refresh on either frontend records that tip and, once the
audit has landed, confirms the block, credits its deferred share and bumps the
revision again. If such a bump commits between an observation and its write,
the write is refused before it changes anything.

- **Retried in place.** A refused write is a lost race, not a failure. The
  frontend waits a short jittered backoff (about 50 ms, doubling with each
  retry), observes the chain again and writes again at the new revision, in
  the same attempt, and logs one INFO line per retry:

  ```
  post-offer write lost a payout revision race; observing again and writing at the new revision
  ```

  Its fields name the `block`, the `phase` (`landing`, or `settlement` for the
  finish or the orphan settlement), the `observed_revision` the write was
  fenced on, the `current_revision` that refused it, the `retry` number and
  the `backoff_ms` it waits. The row then finishes as usual: no `ALERT`, no
  `reconciliation`, no extra attempt. The landing verifies the block's audit
  once and retries only its transaction. A landing that committed is never
  repeated; only the refused write is. The block's confirmation and
  deferred-share credit commit once, whichever frontend commits them first, so
  a finish that lost the race to a sibling's confirmation records only the
  row's completion. Nothing to do. `qbit_prism_post_offer_revision_races_total`
  counts every retry (`outcome="retried"`) and every spent budget
  (`outcome="spent"`) by `phase`: the race rate the ALERT lines used to show.
- **A block that left the active chain.** A landing retry lands only a block
  its fresh observation still shows active. If the block was disconnected
  between the lost race and the retry, nothing lands, and the row is settled
  in `reconciliation` with a WARN `offered candidate awaits chain
  reconciliation`, reason `block left the active chain (tip …) while its
  landing retried a lost payout revision race …`, like any block that is not
  active after its offer. Its next claim lands the audit and settles the row
  from what the chain then shows. Until then the row has no landed audit, so
  the landing-failed age counts it.
- **When the race outlasts the retries.** The landing and the settlement each
  have their own budget: at most 3 retries, none started 60 s or more after
  that phase's first lost race (a write already running is never cut off). A
  race lost beyond that falls back to the behaviour before #630, with one of
  these ERROR lines:

  ```
  ALERT: offered candidate could not land; kept for reconciliation, never offered again
  ALERT: offered candidate could not be processed; kept for reconciliation, never offered again
  ```

  The reason starts `landing failed after the offer (…)` on the first line and
  `post-offer processing failed (…)` on the second; the parentheses hold the
  offer's outcome, usually `node accepted the offer`, or `offer outcome
  unknown: …` for a recovered reservation or an adopted block. It then says
  `the post-offer <phase> lost a payout revision race and is not retried
  again:` and why (`all 3 of its retries are used`, or `its 60 s retry
  deadline from the first lost race has passed, after N of at most 3
  retries`), and ends `payout revision changed while observing chain state`.
  The refused writes changed nothing, the row keeps its offer record and is
  never offered again, and its next claim (at the `next_attempt` that
  `candidates list` shows, the `reconciliation` backoff above) observes again,
  lands the audit if it had not landed, and settles the row `submitted`, or
  `orphaned` once the chain proves a competitor. That claim retries a race the
  same way.
- **What to do.** For the INFO line, nothing. For the ALERT, run
  `qbit-prism-server candidates list` once its `next_attempt` has passed; the
  block should be gone. Act if it is still listed after a few retries, or its
  `last_error` names another reason; then handle it as any other
  `reconciliation` row. Never try to abandon it: `candidates abandon` refuses
  an offered row (exit 3). The revision moving before every write of a phase
  is not the sibling race this retry absorbs. If the ALERT recurs, or
  `outcome="spent"` grows, look for what is moving the revision that often.
- **Alerts.** A race retried in place never leaves the row's ordinary
  lifecycle: the row counts toward the candidate gauges only while its attempt
  runs, as every attempt's row does. A row that falls back to
  `reconciliation` counts as before: a lost landing as landing-failed, a lost
  finish as pending only, and a recovered reservation as unacknowledged, for
  its unknown outcome. The candidate alerts measure a row's age from when it
  was created or reserved, not from the race, and none fires before a row has
  been unfinished for at least 3 minutes. A row that was already old, or that
  has many attempts behind it (its retry waits `10 × attempt_count` s), can
  fire one anyway. If one fires, look at the row.

`candidates recover` lands and finishes the same way: both its landing and its
finish retry a lost race within their own budgets, and it counts the block
toward `qbit_prism_blocks_total` only when its finish was the block's first
confirmation.

### Work paid to the pool-fee address during a 3.1.1 to 3.1.2 upgrade (#822)

From 3.1.2, a window that holds work whose payout address is the pool fee's
own program builds: that work's gross is paid in the fee output
([pool-fee changes](#offline-pool-fee-and-ctv-fee-rate-changes)). Every audit
bundle publishes the fee program, so any miner can authorize with it. 3.1.1
refuses such a window at every build and every rebuild with `pool fee account
duplicates a miner payout account`: its work refresh, its candidate landing,
its dual-writer adoption, its `qbit-prism-audit-verify` and its
`backfill-ctv`. `AUDIT_BUILDER_VERSION` was not raised and is 1 in both
releases, so every other candidate and prepared record stays usable by either
release; the cost is that a 3.1.1 frontend does not set a 3.1.2 candidate
aside as another builder's, but tries to rebuild it, fails, and keeps it in
`reconciliation` as described below.

All of this needs a share paid to the fee program in the window while 3.1.1
and 3.1.2 run side by side, or after a rollback. The block's coinbase is right
in every case and nothing wrong is written: what waits is that block's ledger
accounting, its landed audit and its payout and carry rows. Upgrade one
frontend at a time (in a dual-writer pair, one node at a time), and replace
the second soon after the first.

**While 3.1.1 and 3.1.2 serve together:**

- **Work.** A 3.1.1 frontend whose window holds such a share fails every work
  build, as 3.1.1 does, until the share leaves the window: it logs the WARN
  `template refresh deferred` with that refusal at the end of its error,
  publishes no new work, and `PrismWorkRefreshStalledCritical` pages for it.
  The 3.1.2 frontends build the window. Peer sync copies shares, so in a
  dual-writer pair this holds on the 3.1.1 node whichever node accepted the
  share.
- **Frontends that share one database.** Any frontend's submit loop claims
  whichever candidate row is due, whoever found it. A 3.1.1 frontend that
  claims a candidate a 3.1.2 frontend built on such a window offers the block
  if nobody has yet (an offer needs no rebuild), then its rebuild fails and it
  logs at ERROR

  ```
  ALERT: offered candidate could not be processed; kept for reconciliation, never offered again
  ```

  with a reason that starts `post-offer processing failed (…)` and ends
  `pool fee account duplicates a miner payout account`. `candidates list`
  shows the row in `reconciliation` with that `last_error`; it is retried
  `min(3600, 10 × attempt_count)` s apart and never offered again. If it
  waits long enough, `PrismBlockCandidateLandingFailed` warns (from 60 s, for
  3 minutes) and `PrismBlockCandidateLandingFailedCritical` pages (from
  307 s). The next claim by a 3.1.2 frontend lands it; each 3.1.1 claim fails again and lengthens the wait. If
  pool blocks confirm in the meantime, the block's confirmation can record a
  divergence and debt
  ([the overpay a captured block can cause](#the-overpay-a-captured-block-can-cause)).
- **A dual-writer pair.** Each node's outbox is local and never copied, so
  only the node's own frontend claims its rows, and a 3.1.1 node never builds
  such a candidate. What the mixed pair adds is adoption: a 3.1.1 node cannot
  adopt a block its 3.1.2 peer found on such work and did not land
  ([blocks found by a dying node](#blocks-found-by-a-dying-node-s8)). It logs
  `ALERT: a pool block on the active chain has no landing rows here and no
  adoptable prepared record; its payout data exists only on the node that
  found it`, with a reason naming the record and `rebuild failed: …` ending in
  the same refusal, and tries again every 10 minutes. It clears when the peer
  returns and lands the block, which peer sync then copies, or when this node
  runs 3.1.2 and adopts it, while the block is still within adoption's
  1,440-block lookback (about a day). After that the node logs `ALERT: giving
  up adopting a pool block that left the adoption lookback with no landing
  rows here; its payout data exists only where it was found`, and upgrading it
  no longer adopts the block: if the 3.1.2 peer stays down, upgrade the
  surviving node within that time.
- **Verifiers.** 3.1.1's `qbit-prism-audit-verify` and `backfill-ctv` refuse
  such a block's bundle. Verify those bundles with the `qbit-prism-audit-verify`
  of 3.1.2 or later, and tell third-party verifiers to use it.

Each of these clears once that frontend or node runs 3.1.2, the adoption only
within its lookback. So keep the mixed window short: finish the second
frontend.

**Before rolling a node back to 3.1.1.** A rollback brings all of the above
back while such a share is in the window, and adds a case that does not clear
by itself: a node rolled back while its own outbox holds an unfinished
candidate whose window holds such work. Its 3.1.1 frontend keeps that row in
`reconciliation` with the ALERT above at every retry (`candidates list`
shows its next retry time, not `parked`), and only a 3.1.2
frontend on the same database could land it. In a dual-writer pair no such
frontend exists, since the outbox is never copied: the row heals only while
the peer still runs 3.1.2, which adopts the block once it is 60 blocks deep
and lands it, and peer sync copies that landing back, so the row's next
claim finds it and finishes. If both nodes run 3.1.1, the row waits until
its own node runs 3.1.2 again, or until the peer does while the block is
still within adoption's 1,440-block lookback (about a day).

So roll back one node at a time, the second only once the first serves on
3.1.1, so that the peer still on 3.1.2 can adopt. This repository has no
command that tells whether a candidate's window holds fee-program work, so
treat every unfinished candidate as one, and check each node before it goes
back:

1. Stop the node's 3.1.2 frontend. Nothing adds a row to a dual-writer node's
   outbox while its own frontend is stopped.
2. Against that node's own database (its `PRISM_DATABASE_URL`, the only
   setting the command reads), run

   ```sh
   qbit-prism-server candidates list
   ```

3. If it prints `no unfinished candidates`, start 3.1.1 in its place. If it
   lists a row, land it on 3.1.2 first: start the 3.1.2 frontend again, wait
   until `candidates list` no longer shows the row, and go back to step 1.
   A row that stays in `reconciliation` for another
   reason (its `last_error` says which) is handled as that reason requires;
   keep the node on 3.1.2 while it is listed, since nothing tells whether
   its window holds fee-program work.

Frontends that share one database need the check only before the last 3.1.2
frontend goes back, since while one runs it lands what the others cannot. Rows
that 3.1.1 frontends found are listed too and are harmless, but the list does
not tell them apart, so wait for an empty list there as well. Never abandon
a row to empty the list: a `pending` one is a block not yet offered, and
`candidates abandon` refuses the others. Land it on 3.1.2.

### Candidate commands

Three operator commands read and finish the rows in the state table above.
Neither `list` nor `abandon` builds a node client, reads a signing key, loads
the server configuration or starts a listener, so neither can offer a block.
`list` needs only `PRISM_DATABASE_URL`, as `fatal-state show` does. `abandon` writes
an ordinary ledger row, so it uses the one-shot tool connection and the
stored-data settings behind it — `PRISM_DATABASE_URL`, `PRISM_INSTANCE_ID`
(generated when unset) and `PRISM_DATABASE_MAX_CONNECTIONS`. `recover` is the
one of the three that reads the node, and is described after the other two.

```sh
qbit-prism-server candidates list [--json] [--limit <1..10000, default 100>]
qbit-prism-server candidates abandon --block-hash <64 lowercase hex> --reason "<nonblank explanation>" [--unsafe-database-clock-expiry]
qbit-prism-server candidates recover --block-hash <64 lowercase hex> [--block-hash <hash> ...] [--apply] [--timeout-seconds <1..3600, default 600>] [--unsafe-database-clock-expiry]
```

`list` prints unfinished rows up to the selected limit — `pending`, `offer_reserved`, `offered`
and `reconciliation` — oldest due first. That is the oldest-due claim lane's
own ordering, so the row a server works next is the first line and parked
rows sort last. It is not ordered by height, which is read out of the
candidate document and may be unknown.

```
block_hash                                                        state           height  attempts  next_attempt                      claim                                                    sv  last_error
7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a  pending         184021  0         2026-09-16T15:03:10.792447+00:00  -                                                        1   -
5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f  offered         184020  2         2026-09-16T15:03:28.793326+00:00  expired                                                  1   -
3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c  offer_reserved  184022  1         2026-09-16T15:03:43.793265+00:00  prism-frontend-b until 2026-09-16T15:03:50.793265+00:00  1   -
9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e9e  reconciliation  184018  7         2026-09-16T15:04:08.793284+00:00  -                                                        1   submitblock reply was lost with the offering frontend; awaiting an autho…(truncated)
d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4  pending         184019  3         parked                            -                                                        1   block digest did not authenticate against candidate_sha256
b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1  pending         -       1         parked                            -                                                        3   candidate storage_version 3 is not supported by this server; only versio…(truncated)
```

| Column | Meaning |
| --- | --- |
| `block_hash` | The whole 64-character hash, so it can be pasted straight into `candidates abandon --block-hash`. |
| `state` | The lifecycle state from the table above. Terminal rows are finished work and never appear. |
| `height` | `candidate->'found_block'->>'block_height'`, extracted server-side. `-` (text) or `null` (`--json`) when the document holds no readable height — an unknown-`storage_version` row, for example. Never `0`. |
| `attempts` | `attempt_count`: how many claims the row has taken, not how many offers were made. |
| `next_attempt` | `next_attempt_at`, or `parked` when it is `infinity`. |
| `claim` | `<claim_instance_id> until <claim_expires_at>` for a claim the database clock still calls live, `expired` for one past that expiry, `-` for none. The expiry is the database clock's estimate only: a frontend takes a claimed row over once it has watched the claim go unrenewed for its whole lease (see [Candidate claim leases and database clock steps](#candidate-claim-leases-and-database-clock-steps-021-581)). `--json` keeps the stale holder and expiry. |
| `sv` | `storage_version`. Anything other than `1` is a row this server cannot decode. |
| `last_error` | Why the last attempt stopped. Truncated in text mode only, and marked `…(truncated)` when it is; `--json` prints it whole. |

**Parked is not abandoned.** A parked row has `next_attempt_at = 'infinity'`
and a `last_error`, which is exactly what the `parked` cell means. It is still
unfinished: the claim lane moved it out of the retry schedule because this
server could not decode or validate it, and it keeps its state, its document,
its block bytes and its window reference. It is operator work, not a retry
loop, and it is not terminal until something finishes it.

`list` never loads a payload. `candidate` and `block_bytes` are not in its
projection, so the command stays usable on a production-sized row. It opens a
`default_transaction_read_only=on` pool with one connection, a 15 s statement
timeout and a 5 s lock timeout, which is why it takes no claim and why it
keeps working while the cluster is halted — precisely when it is needed. An
empty list is a **success**: the command prints `no unfinished candidates` (or
an empty `candidates` array) and exits zero, so a `set -e` runbook can wait for
exactly that. `--json` prints one
`{"schema":"qbit.prism.candidates.list.v1","candidates":[...],"limit":100,"truncated":false}` document with
every field untruncated and every unknown value as `null`. The inventory is limited
to `--limit` rows (default 100, maximum 10000). Both modes fetch one extra row to
detect omitted candidates: JSON sets `truncated: true`, while text mode writes a
warning to stderr. Parked rows sort last and may be among the omitted rows. Raise
`--limit` to inspect more; inventories larger than 10000 require a read-only
database query. A full page is complete only when `truncated` is false. These
fields describe the query's snapshot, not rows arriving after it.

`abandon` finishes one `pending` row with `storage_version = 1` **whose
document this release could replay**. Other storage versions are refused
atomically and their evidence is preserved, and so is a version-1 row holding a
pre-migration `2.x.x` document: the native claim lane parks one of those at
version 1 rather than rewriting it, so the version alone does not say who wrote
the row. The statement's shape test is the migrator's own — a native document
carries `payout_revision` and `block_hash` beside either an inline `bundle`
(pre-007) or a `window` reference (007 and later) — and anything else is
refused with exit 8 and every column left as it is. That block is still owed to
[the legacy drain](prism-rust-migration.md#two-drains-one-for-each-era), which
is the only thing that can finish it. `pending` is
the only state it touches, because it is the only unfinished state from which
no `submitblock` can yet
have been made: a row in `offer_reserved`, `offered` or `reconciliation` is the
record that a call may already have happened, and discarding it would discard
that record. The rule is the statement's `WHERE` clause, not a check the
command makes first, so a row that moves between reading and writing is still
refused. Before evaluating these predicates, `abandon` takes the settlement
lock shared with candidate landing. If a landing is still in flight when its
claim expires, the command waits, then sees the committed accounting and
refuses with exit 6. A successful abandon releases the document, the block
bytes and the six window columns, clears the claim, sets `completed_at`, and writes the
operator's `--reason` into `last_error` — exactly the columns the offline
epoch supersession writes. `next_attempt_at` is deliberately left as it is: no
lane selects a terminal row, so its value is inert, and an `infinity` left
there stays as evidence that the row had been parked.

| Exit | Outcome | Message |
| --- | --- | --- |
| 0 | Abandoned. | `abandoned <hash>: <reason>` |
| 1 | Configuration or database failure, including the two fences below. | The underlying error, as for every other command. |
| 2 | No such row. | `no candidate row for <hash>` |
| 3 | Offered to the node; never abandonable. | `candidate <hash> is in state <state>; it was offered to the node and is never abandoned. Its block may already have been submitted. Leave it to reconciliation` |
| 4 | Already terminal. | `candidate <hash> is already <submitted\|abandoned\|orphaned>; nothing to do` |
| 5 | Held by a live claim: one that changed while the command watched it, or, with `--unsafe-database-clock-expiry`, one the database clock calls live. | `candidate <hash> is held by <instance>, whose claim changed while this command watched it (the holder renewed it, or a frontend took the row over), so it is live (database clock estimate: until <expiry>); retry once the holder has released it`, or with the flag `candidate <hash> is held by <instance> until <expiry>; retry after the claim expires` |
| 6 | Pending, but its block has landed. | `candidate <hash> is pending but its block is already in qbit_pool_blocks; reconcile it before abandoning — abandoning would discard landed accounting` |
| 7 | Unsupported storage version; evidence preserved. | Names the version and directs legacy rows to the pinned `2.x.x` drain, newer formats to a compatible release. |
| 8 | A pre-migration `2.x.x` document parked at `storage_version = 1`; evidence preserved. | `candidate <hash> holds a pre-migration 2.x.x document at storage_version 1; evidence preserved. This release cannot replay it, and abandoning it would discard the block the legacy drain still owes: drain it with the pinned 2.x.x image, never an operator abandon` |

Codes 3, 6, 7 and 8 protect offer, accounting, storage-format and legacy-era
evidence. Code 4
is kept distinct from code 2 so that re-running a successful abandon reads as
"nothing to do" rather than as a lost row.

A claim is over for `abandon` as it is for a frontend (#581): only once the
command has itself watched it go unrenewed for its whole lease, on its own
monotonic clock. A holder's writes are fenced on its token alone, so a
`claim_expires_at` the database clock has passed does not mean the holder
stopped, and after a forward step it would otherwise abandon a block its live
holder is about to offer. On a claimed row the command prints `candidate
<hash> is claimed by <instance>; waiting <N> s for the claim to go unrenewed
for its whole lease`, waits once (up to one lease: 120 s, or 600 s for a claim
taken before 021, and 0 s for a revoked one), and abandons the row by compare
and set on the version it watched. A claim that changed meanwhile, renewed or
taken over, is live, and its refusal (exit 5) is the answer.
`--unsafe-database-clock-expiry` restores the pre-021 rule instead: an
**expired** claim, `claim_expires_at` before the database clock, is not a live
claim, so a supported row whose owner died is abandonable without waiting.
That is wrong by the size of any database clock step, so use it only when the
holder is known to be gone and the clock has not stepped. Under that rule code
5 reflects whether the claim was live at one database timestamp captured after
acquiring the settlement lock. The UPDATE and refusal diagnosis share that
timestamp, so expiry between them still reports a claim refusal rather than an
internal consistency error; a fresh invocation can abandon the now-expired row. Unsupported versions report
code 7, and an unreplayable version-1 document code 8, both ahead of claim
status: a claim expires on its own, and neither a storage format nor a document
shape becomes replayable by waiting. A pending row whose block has landed always
reports code 6, because the accounting must be reconciled.

`abandon` connects as a one-shot tool and writes through the ordinary ledger
write transaction, so it is fenced twice, both reported as exit 1:

- **A halted cluster.** While `qbit_prism_cluster.fatal_error` is set,
  `abandon` is refused at connect with `cluster halted: ...`, exactly as a
  frontend would be, and the write guard would refuse it again. Use
  [fatal-state recovery](#fatal-state-recovery) first. `list` is unaffected and
  stays available throughout.
- **A live legacy Python writer lease.** While a `qbit_ledger_writer_lease` row
  has not expired, the write fails with `live legacy Python writer lease`. This
  is what stops an operator abandon racing the `2.x.x` writer during a cutover.

Like the other one-shot commands, `abandon` writes no heartbeat: it leaves no
`qbit_prism_instances` row for `fatal-state clear` to refuse, and a live
frontend that shares its configured `PRISM_INSTANCE_ID` keeps its status and
session-owner token untouched.

`recover` lands a native-era block the node has already accepted and the
claim lane cannot finish — a window whose rebuild exceeds the lane's 60 s
rebuild deadline, for example, so the row sits in `reconciliation` retrying
forever. `abandon` is correctly refused for every state the node may already
have been offered, so before #418 such a row had no operator path. `recover`
lands it at the proven chain revision, under an explicit allowlist, through
the same in-process machinery the coordinator uses
(`land_candidate_at_revision`, driven the way `process_candidate_inner`
drives it for an offered row), and it never calls `submitblock`. It starts no
listener. The invariant is #268's: no operator command may discard or
duplicate the effect of a `submitblock` that may already have been made.
`recover` lands an already-accepted block; it never offers one. `abandon`
stays `pending`-only; `recover` does not widen it and adds no `--force`, and
it adds no candidate state and no column.

`recover` is the only one of the three that reads the node, and what it
loads depends on the mode. The plan needs `PRISM_DATABASE_URL` plus the node
RPC settings — `QBIT_RPC_URL` (or `QBIT_RPC_HOST`/`QBIT_RPC_PORT`),
`QBIT_RPC_USER`, `QBIT_RPC_PASSWORD` and `PRISM_RPC_TIMEOUT_SECONDS` — and no
signing seed, no chain setting and no instance ID. `--apply` needs the
frontend's full configuration, exactly as `self-check`, `broadcast-ctv` and
`fatal-state clear` do: database, qbit RPC, `QBIT_CHAIN`/genesis, payout
policy and the signing seeds, because the audit is rebuilt from the
candidate's stored inputs and signed with this frontend's seeds, and the
command verifies the node's genesis/chain and the cluster fingerprint at
connect. Run it from a frontend's environment. Setting `PRISM_INSTANCE_ID`
(for example `operator-recovery-INC-123`) is recommended, so that
`candidates list` names the recovery as the claim holder while it runs.
Frontends do not need to be stopped: the durable claim is the fence. A row
another instance holds is refused (exit 5), and while the recovery holds a
row no frontend's claim lane can take it. (`2.x.x` required stopping the
coordinator because its runner used the writer lease; the native command
does not.) `--apply` connects as a one-shot tool (`Ledger::connect_tool`,
#412), as `abandon` does: no heartbeat, no `qbit_prism_instances` row left
behind, a halted cluster refused at connect with `cluster halted: ...`
(exit 1), and every write refused while a legacy Python writer lease is live
(exit 1).

**Plan.** Without `--apply` the command plans and writes nothing, ever. It
reads the outbox rows for the listed hashes on a
`default_transaction_read_only=on` pool with one connection, the shape
`list` uses, so taking a claim is impossible by construction. It loads no
payload: `candidate` and `block_bytes` are not in the projection, and the
stored height is extracted server-side exactly as `list` extracts it. It
calls the node read-only — `getblockheader` for each hash and `getblockhash`
at its height — to prove each block is on the active chain and to learn its
parent, and it prints the selection ordered by height ascending, parent
before child, one table and one summary line on stdout:

```
block_hash                                                        height  state           parent                                                            claim                                              action
<hash>                                                            184018  reconciliation  <parent hash>                                                     -                                                  recover
<hash>                                                            184019  pending         <parent hash>                                                     prism-frontend-b until 2026-09-16T15:03:50+00:00   recover
<hash>                                                            184020  submitted       <parent hash>                                                     -                                                  complete
plan: 2 to recover, 1 already complete; rerun with --apply to land them
```

`action` is `recover` for an unfinished row the node proves active, or
`complete` for a `submitted` row whose accounting is proven — a `confirmed`
`qbit_pool_blocks` row and an audit row — which `--apply` verifies and
skips. `claim` is rendered as in `list`: `<instance> until <expiry>`,
`expired` or `-`. A live claim is reported in the plan but does not fail it;
it is a moment-in-time fact, and `--apply`'s own claim is the fence. When
nothing is left to recover the summary reads `plan: nothing to recover;
every listed block is already complete`. The plan exits zero whenever the
selection is valid.

The selection fails closed: every listed hash must pass, or the whole plan is
refused. The plan reports every problem it finds on stderr, one line each,
and exits with the code of the first one, in argument order. The allowlist
itself is checked at the entry boundary, before any connection is opened:
one to 32 hashes (the bound of the `2.x.x` runner, #259), each 64 lowercase
hex characters, no duplicates. Zero hashes or an out-of-range
`--timeout-seconds` is refused by the argument parser (exit 2, as for every
command); a duplicate, more than 32 or a malformed hash is refused by the
command itself (exit 1). There is no "recover everything" mode.

**Apply.** `--apply` runs the plan first, and a refused plan applies nothing.
Then, for each planned block in height order:

1. A block the plan marked `complete` rechecks its current outbox state,
   confirmed accounting, audit presence and active-chain membership before
   printing `verified <hash> at height <h>: already complete` on stdout and
   skipping it idempotently. A changed or unproven result stops the command
   without claiming that block or attempting later blocks.
2. Otherwise the command prints `recovering <hash> at height <h> from
   <state>` and takes the durable, token-fenced claim on that row by hash,
   through the existing claim mechanism: `attempt_count` increments,
   `claim_instance_id` and `claim_expires_at` name this process, and the
   ordinary lease heartbeat renews the claim while the work runs. The claim
   statement's `WHERE` is the safety property — an unfinished state, no live
   claim, `storage_version = 1` and a document this release wrote, the same
   shape test `abandon` uses. Another holder's claim is over only once this
   command has itself watched it go unrenewed for its whole lease, as a
   frontend does (#581): it prints `candidate <hash> is claimed by <instance>;
   waiting <N> s for the claim to go unrenewed for its whole lease`, waits
   once when the deadline leaves room, and takes the row over by compare and
   set on the version it watched. A holder that renews meanwhile is live, and
   its refusal (exit 5) is the answer. `--unsafe-database-clock-expiry`
   restores the pre-021 rule instead, `claim_expires_at` before the database
   clock; it is wrong by the size of any database clock step (a forward step
   takes a live holder's row), so use it only when the holder is known to be
   gone and the database clock has not stepped. A row parked with `next_attempt_at =
   'infinity'` is claimable here, because a parked row is operator work,
   but its schedule is left untouched.
3. It decodes and authenticates the row exactly as the claim lane does
   (document digest, block digest, window columns, header hashes to
   `block_hash`), then verifies the block against the node: it is on the
   active chain at its height, the node's header height equals the
   candidate's recorded height, and the node's `previousblockhash` equals
   the parent in the candidate's block bytes.
4. A `pending` row is first adopted into `reconciliation` with the node's
   evidence, exactly as the coordinator's pre-offer probe adopts an active
   pending block. From that commit on, no claim on any frontend can ever
   offer it, whatever happens next.
5. It runs the normal post-offer landing: builder admission, the audit
   rebuild from the as-issued balance snapshot (or the current balances when
   they still hash to the reference), signature and coinbase verification,
   the durable range proof, and `land_candidate_at_revision` at the chain
   revision observed immediately before the landing transaction. An audit
   that already landed is authenticated against the block and not rebuilt
   over.
6. It observes the chain again and finishes the row as `submitted` at a
   revision proven now — the same `finish_candidate_at_revision` the
   coordinator uses — which confirms the pool block and credits any deferred
   share, then prints `recovered <hash> at height <h>`.

The final line is `recovered N, verified M already complete`, and the command
exits 0. Rerunning the same allowlist after a success prints only the
`verified` lines and exits 0.

**Deadline.** `--timeout-seconds N` (1 to 3600, default 600) is one deadline
carried across the whole operation: the plan's database read, every node RPC
call, the coordinator connection, and each candidate's claim, window read,
audit rebuild, landing transaction and confirmation, including revalidation
of already-complete blocks. A verification timeout exits 11 with
`exceeded (verifying); candidate <hash> was not verified`; it takes no claim
on that block. When the deadline expires during recovery the
command attempts a bounded release of the in-flight candidate's claim and
exits 11 when cleanup confirms release. If cleanup fails or times out, the
command exits 1 and reports that the claim may remain until its lease expires.
During landing, if the token no longer matches, it exits 1 and reports that
the candidate may have completed or changed owners; inspect the row before retrying.

**Failure and resume.** On any failure the command stops at that candidate
and attempts to release its claim (bounded). A confirmed release records the
reason in the row's `last_error`,
leaves the row in whatever unfinished state it is in — a pending row that
was adopted stays `reconciliation`, and a landed audit stays landed and is
reused by the next attempt — leaves `next_attempt_at` untouched, and exits
nonzero. Later blocks in the plan are not attempted. Repeating the same
allowlist resumes: finished blocks are verified and skipped, and the failed
one is retried.

Messages are written to stderr; only the exit-0 output above is on stdout.
Codes shared with `abandon` keep their meaning.

| Exit | Outcome | Message |
| --- | --- | --- |
| 0 | Plan printed, or every listed block recovered or verified complete. | The stdout described above. |
| 1 | Configuration, database or node failure, including unconfirmed claim cleanup, a halted cluster, a live legacy Python writer lease, a node that is unreachable or not caught up, and an allowlist the command refuses (a duplicate, more than 32 or a malformed hash). | The underlying error, as for every other command. |
| 2 | A listed hash has no outbox row. | `no candidate row for <hash>` |
| 4 | A listed row is terminal and cannot be recovered. | `candidate <hash> is already abandoned; its evidence was released and it cannot be recovered`, `candidate <hash> is already orphaned; its candidate payload was released and its accounting remains in the ledger. Leave chain changes to reconciliation`, or `candidate <hash> is submitted but its accounting is not proven complete (<what is missing>); inspect qbit_pool_blocks and qbit_pool_audit_bundles before retrying` |
| 5 | A listed row is held by a live claim (`--apply` only; the plan reports the holder). | `candidate <hash> is held by <instance>, whose claim this command must watch go unrenewed for <N> more seconds of its lease (database clock estimate: until <expiry>); the deadline leaves no room for that, or the holder renewed while this command waited and is live. Retry with a longer --timeout-seconds, or once the holder has released it`; with `--unsafe-database-clock-expiry`, `candidate <hash> is held by <instance> until <expiry>; retry after the claim expires` |
| 7 | Unsupported storage version; evidence preserved. | Names the version, as for `abandon`. |
| 8 | A pre-migration `2.x.x` document parked at `storage_version = 1`; evidence preserved. | As for `abandon`, ending in `drain it with the pinned 2.x.x image` |
| 9 | Not on the active chain: the node does not hold the block at its height. Nothing to recover; `recover` never offers. | `candidate <hash> is not on the active chain (<node detail>); nothing to recover. recover never offers a block: a block the node never accepted stays with the coordinator (or, while pending, may be abandoned); a block a reorg removed stays in reconciliation` |
| 10 | Selection refused: an unfinished parent is not in the allowlist, or the stored height is unreadable or disagrees with the node. | `candidate <hash> has an unfinished parent <parent> (<state>) that is not in the allowlist; add --block-hash <parent> so it lands first` or `candidate <hash> is stored at height <h> but the node holds it at height <node height>` |
| 11 | The deadline expired; cleanup confirmed release, or this attempt no longer holds the claim. Unconfirmed cleanup exits 1 instead. | `recovery deadline of <N> seconds exceeded (landing); candidate <hash> was left recoverable and its claim released`; planning and connecting say `nothing was claimed`; a claim-phase timeout says `candidate <hash> is no longer claimed by this attempt` after cleanup succeeds. |
| 12 | Landing refused or failed; the candidate was left recoverable with the reason in `last_error`. | `recovery of <hash> stopped: <reason>; the candidate was left recoverable` |

Codes 3 (offered; never abandonable) and 6 (pending but landed) do not occur
for `recover`: every unfinished state is recoverable, and a landed audit is
exactly what an idempotent landing reuses.

A native recovery, step by step:

1. Plan the exact hashes. Take them from `candidates list`, run
   `candidates recover --block-hash <hash> ...` without `--apply`, and add
   every unfinished parent the plan names (exit 10) until it exits zero and
   the table shows what you expect.
2. Apply from a frontend's environment, with a named `PRISM_INSTANCE_ID`
   such as `operator-recovery-INC-123`, by rerunning the same allowlist with
   `--apply`. Frontends may stay up.
3. Check the exit status and the final line (`recovered N, verified M
   already complete`). On a nonzero exit read the stderr line and the row's
   `last_error`, resolve the cause, and rerun the same allowlist to resume:
   finished blocks are verified and skipped, the failed one is retried.
4. Verify with `candidates list` — the recovered rows are gone, because
   `submitted` rows are finished work — and with the audit and dashboard
   reads for the landed blocks.

`recover` is the one command of the three that takes an allowlist — at most
32 hashes, named one by one, never "everything" — and none of the three
offers a block.

**Offer phase.** The minimum before the one `submitblock` call: the proof was
validated at Stratum admission and the row authenticated at claim (document
digest, block digest, window reference); an ordinary candidate passes the
cached staleness screen, where a stale cached tip or payout revision triggers
one authoritative chain probe that abandons a proven-superseded block or, for
a block the chain already holds, adopts the row into `reconciliation` with the
node's evidence and lands it without any offer; a leased candidate (#350)
skips the screen and is offered as issued. The request is prepared, the
reservation is committed, the strictly-live claim token is renewed
immediately before the bounded RPC, the call is made and its outcome
recorded. Nothing here waits for a builder permit or a window read, and on
the cached fast path nothing here takes the settlement lock; only the
authoritative probe a stale cached tip or revision triggers observes the
chain, which records the observation under `SETTLEMENT_LOCK` before the
reservation. That screen is kept: it is what keeps proven-superseded backlog
off the node.

**Queue and measurement.** Each frontend runs one submit loop, and it
processes claims serially: a claim's whole post-offer phase, its landing
included, completes before the loop takes the next claim, so a block found
while another is being settled waits in the outbox to be claimed, and on a
single frontend every block admitted in that time waits behind it. The offer
phase bound above is measured from the claim, on the cached fast path, with
isolated sequential blocks (`tests/offer_latency.rs`, which holds the builder
permits and the landing while it measures); it excludes the time a candidate
spends in the outbox before it is claimed and establishes neither
proof-to-offer latency under load nor concurrent throughput, both of which
include the serial loop's queue delay. A stale cached tip or revision never
shortens that path: the authoritative probe keeps its chain observation under
`SETTLEMENT_LOCK` and its abandon-or-adopt decision under the claim. The
ordinary payout-revision screen applies to every never-offered candidate; an
issued lease (#350) is its one approved exception. That queue has a material
economic window: the offer precedes the accounting confirmation, so an
ordinary candidate found on the offered block's tip and queued while that
block is being settled carries the revision current at its admission, and
when the settlement's confirmation advances the payout revision the screen
abandons the queued candidate as superseded work, even though its parent is
still the active tip. The screen stays: valid proof of work on a superseded
payout snapshot is not authorization to offer it, and only an issued lease is
exempt. More frontends can reduce the queue delay, with no throughput
guarantee; removing it, by settling one claim's post-offer phase while the
next claim is offered, is a separate concurrency change and not part of 011.

**Post-offer phase.** Builder admission, the audit rebuild from the as-issued
balance snapshot (or, for a row enqueued without one, from the current
balances when they still hash to the reference), signature and coinbase
verification, the durable range proof, the landing at the chain revision
observed after the rebuild, and a fresh observation of the chain before the
row is finished as `submitted`. A failure here (a stored builder version or
signer pair this binary cannot rebuild, a window read failure, a landed audit
that does not authenticate against the block, a landing refused by its fences,
a node or database error, a block not on the active chain) settles the row in
`reconciliation` with its reason and every piece of evidence. No post-offer
error returns a row to `pending` or abandons it. Only when that settlement
itself cannot be written does the error propagate, and the row keeps its
reservation or offer record for the next claim.

**Recovery.** Every unfinished state is claimable once its lease is over, on
any frontend (a frontend that has watched the claim go unrenewed for its
whole lease takes it over, #581), and counts toward the candidate backlog and
retention. A
recovered `offer_reserved` row is delivery unknown: the call may or may not
have been made, so it is never offered again even when the node reports the
block unknown; it lands its audit and waits in `reconciliation` for the chain.
A recovered `offered` or `reconciliation` row lands its audit, or
authenticates an already-landed audit against the block rather than rebuilding
over it, and is finished once the block is active. A duplicate offer is
therefore impossible across crashes and takeovers. The price is that a crash
between the reservation commit and the call loses that delivery; the row
reports it as unknown and reconciles rather than retrying. An attempt that
fails in that window instead of crashing knows it sent nothing, and returns
the reservation to `pending` itself (below). A claim another frontend has
taken over meanwhile is left alone: the new holder cannot know whether the
call was made, and settles the block as unknown.

A frontend whose attempt fails releases its claim at once, so the row does
not wait for the lease. When that release fails too, because the database
stopped answering (a PostgreSQL failover drops the pool's connections with
the old primary), the frontend retries the same token-fenced release about
once a second, alongside its other work, until the database answers or the
lease ends, and once more at shutdown (#529). The release runs only after the
failed attempt has stopped, and changes nothing once another frontend has
taken the row. Since 3.1.2, an attempt that held an offer reservation and
provably sent nothing (it failed, or its heartbeat or a shutdown dropped it,
after the reservation committed and before the `submitblock` request could
leave, or after the node's answer proved the call did not run) releases with
`release_unsent_offer` instead, or `release_unmade_offer` when the row is due
at once: the same retries, fenced on the token, on `offer_reserved` and on an
empty offer record, return the row to `pending` with `last_error` starting
`offer not sent`, and it is offered again. A row the carry gate withdrew, and
any row returned once the frontend is shutting down, is due again at once;
any other after the pending backoff. If the row turns out to be held
by this claim but no longer reserved (a failover lost the reservation's
commit), the ordinary release frees the claim at once. The frontend logs `the
attempt failed holding an offer reservation the node never ran` when that
release starts. If the database does not answer before the lease ends, or
by the shutdown's last try, the row keeps its reservation and the next claim
settles it as unknown, as before, and the frontend logs that loss as an
`ALERT` (see "An unsent reservation that could not be returned" below). The
frontend logs `candidate claim release deferred` when it
starts retrying, and `deferred candidate claim release succeeded` or
`... expired with its lease` when it stops. A claim whose frontend was lost
with the old primary still waits for its 120 s lease.

**A graceful shutdown mid-offer (#578).** From just before the reservation
until the node's answer is recorded (or an unsent reservation is returned to
`pending`), a graceful shutdown does not drop the attempt: the submit loop
keeps driving it, bounded by the send's deadline, the standby wait's bound
and the lease's bound for each of the reservation, the renewal before the
send and the recording, and logs `shutdown waits for a found block's offer
in flight`. Everything the submit loop does after the shutdown signal
(this wait, handing back its claim and the deferred releases) finishes
within 20 s, inside the server's 30 s shutdown; since 3.1.2 an attempt that
still holds a reservation it never sent when only the lease's 5 s bound of
that budget is left is cut then, logging `shutdown stops waiting for a found
block's offer that was never sent`, so that the hand-back has that bound to
return it (an attempt that is sending or recording keeps the whole wait, and
so does one that is writing its unsent reservation back to `pending` itself:
cut, that write would run on in the database holding the row lock that the
hand-back's same write then waits for). If the section's own bound ends
during that write, the shutdown first logs its `ALERT` line (`ALERT: shutdown
stopped waiting for a found block's offer in flight; its reservation may have
been sent or not, and recovery reconciles it as unknown`), which then does
not apply, and keeps
driving the write to the end of the 20 s budget,
logging `shutdown leaves a found block's attempt to finish returning its
unsent offer reservation to pending`. No new row is claimed
once the signal arrived. Only then does it stop;
the landing that follows is left to the next claim, which lands the `offered`
row without another offer. Without this, a restart between the reservation
and the call left an `offer_reserved` row that was never sent and is never
offered again. If the wait ends before the request was sent, the claim's
hand-back returns the reservation to `pending`, due at once (since 3.1.2):
the frontend logs `the shutdown stopped an attempt holding an offer
reservation the node never ran`, after the cut's line above or, when the
section's own bound ran out first, after the shutdown's `ALERT: shutdown
stopped waiting for a found block's offer in flight; …` line, which then does
not apply, and the block is offered again. A hand-back that fails, runs out of its bound, or finds no
budget left (an attempt whose own return was still running at the end of
the budget) logs the `ALERT` below instead. A crash in the same window
still recovers as delivery unknown.

**A call that never connected (#522).** When `submitblock` fails before its
connection is established, the request provably never reached the node. That
covers connection refused (the node or its RPC server restarting), a name or
route failure, and the 5-second connect timeout. Since #762 it also covers a
new connection that is not ready by half the submit deadline
(`PRISM_BLOCK_SUBMIT_RPC_TIMEOUT_SECONDS`, 1 s by default), and never later
than 4.9 s (`rpc::relay_connect_budget`): a lost SYN, a full accept queue on
the node or a slow name lookup. A call still waiting for its connection stops
there, with `last_error` naming that share, as in `... the connection could
not be established (no connection within 500ms, its share of the call's 1s
deadline)`, rather than letting the deadline pass while connecting, which
could not be told from a request already written. A call that took a pooled
connection meanwhile was sent on it instead, and keeps that request's outcome
(see below). The connect itself runs on, up to the 5-second connect timeout,
and once established it serves the client's next call, so the re-offer finds
the connection ready; the client hands it out only while the kernel reports
it open and unread, and only within the 20-second idle bound. Since #816 it
also covers a request the HTTP client hands back unwritten because the
connection it was given closed or failed before the client wrote it: for
example a spare or pooled connection the node or a proxy closed after the
client checked it, as in `... the connection closed before the request was
written (connection closed before message completed)`. The attempt
that holds the
reservation returns the row to `pending`, and the next claim runs the
pre-offer phase again: an ordinary candidate whose parent was superseded
meanwhile is abandoned there, and a leased candidate is offered without that
screen, as every leased candidate is (#350). Among connection failures, nothing else is treated this way. A reset, any other closed connection, lost
reply or timeout after the connection was established, and any HTTP or
JSON-RPC error but the node's own refusals before dispatch (3.1.2, below),
stay unknown and are never offered again, because the request
may have been written. That includes a connection the node closed before the
client handed it the request at all, which the client reports as it would a
close after the write. So does a deadline that passes on a request that went
out on a pooled connection while this call's own connect was still running. A crash or a lost claim between the failed connect and
the row update leaves `offer_reserved`. Recovery treats that row as delivery
unknown, since nothing durable proves the call was not made. Such an attempt
records no outcome and no first-offer sample. While the node refuses, the
row stays `pending` and counts toward
`qbit_prism_block_candidate_oldest_unacknowledged_seconds`, like any block the
node has not accepted. It never counts as an unknown outcome.

**A call the node refused before dispatch (3.1.2).** qbitd answers HTTP 503
before it dispatches a request in exactly two places (Qbit Core v1.0.1,
`src/httpserver.cpp`): when its HTTP work queue is full (`-rpcworkqueue`, 64
in the shipped configuration), with the body `Work queue depth exceeded`, and
once its HTTP server is shutting down, when every request, on kept-alive
connections too, gets libevent's 503 page. Neither request reaches a handler,
so a `submitblock` refused either way returns its reservation to `pending`
like a refused connection, with `last_error` naming the refusal (`... refused
before dispatch (HTTP 503 Service Unavailable): the node's HTTP work queue was
full ...` or `... was shutting down ...`). Only those exact bodies count. A
reverse proxy in front of the node answers 503 with its own page when it has
no healthy backend or its upstream timed out, possibly after it forwarded the
request, so any other 503 body stays unknown and is never offered again. A
proxy that passes the node's own reply through keeps the proof for the one
node it sent the request to; one that rewrites error pages or compresses
bodies only turns the refusal back into an unknown outcome. A node built
against another libevent than the release's 2.1.12 writes another shutdown
page, which also stays unknown. qbitd's `Unhandled request` (HTTP 500) is not
counted: it can also follow a handler that ran. As for every call that
provably did not run, the attempt writes the row back to `pending` itself.
If that write fails, or the heartbeat drops it, the attempt's own release
returns the row instead (the deferred release above). A graceful shutdown
leaves the write to finish within its 20 s budget rather than cutting it
(above).

**An unsent reservation that could not be returned (3.1.2).** When the
frontend's last try to return a reservation the node never ran fails (the
hand-back at shutdown failed, ran out of its bound or had no budget left, a
deferred release ended with the claim's lease or failed at shutdown, or the
return found the reservation held by another claim, or by none), it logs at
ERROR, once, the same line on every path:

```
ALERT: the reservation of a found block whose submitblock call the node never ran could not be returned to pending; the block will be settled as delivery unknown and not offered again unless an operator recovers it
```

`block=` holds the block hash, `why=` why nothing was sent (as in `the
attempt holding the reservation taken by <instance> stopped before its
submitblock call was sent`, or a refusal the node answered), and `failure=`
which try failed, as in `its return at shutdown timed out after 5s` or `its
deferred return expired with the claim's lease`. An ordinary claim release
that fails the same way keeps its WARN. Nothing in the pool returns the
reservation after this line: the
next claim, on any frontend, settles the block as delivery unknown and never
calls `submitblock` for it. Act at once, because the block can only win
while its parent is still the chain tip:

1. Read the row with `qbit-prism-server candidates list`, or
   `SELECT state, offered_at_ms, offer_outcome, last_error FROM
   qbit_block_candidate_outbox WHERE block_hash = '<hash>'`. If it is
   `pending`, finished, or has an `offered_at_ms`, a write the frontend had
   stopped waiting for committed after all, or another frontend offered it:
   nothing to do.
2. On a 3.1 dual-writer frontend, never submit it by hand: the frontend
   checks its carry gate immediately before every send, partly from state
   held in the process, and a hand submission cannot repeat that check. If
   `why=` says the carry gate moved, or this node's journal stopped claiming
   ownership, the block was withheld on purpose. Leave the row to its
   settlement.
3. On a single-writer frontend, if it is still `offer_reserved`, or
   `reconciliation` with outcome `unknown`, and has no `offered_at_ms`, the
   block was never sent. To offer it, submit its stored bytes to the node by
   hand while its parent is still the tip, on standard input, since a
   block's hex is larger than one command-line argument may be, through a
   libpq service entry for the ledger database (here `prism-current`), so
   no password appears on a command line: `PGSERVICE=prism-current psql
   -XAt -c "SELECT encode(block_bytes,'hex') FROM
   qbit_block_candidate_outbox WHERE block_hash = '<hash>'" | qbit-cli
   -stdin submitblock`. The settlement reads the chain, not the offer, so
   once the block is active the row lands and finishes `submitted`, as any
   recovered reservation does. Never set the row back to `pending` by hand:
   a claim may be settling it.
4. If the parent is no longer the tip, the block cannot win: leave the row
   to its settlement.

**Parked candidates.** A claim parks a row it must not use instead of
retrying it. Two cases park: an unsupported `storage_version`, or a version-1
row without its JSONB body (#285); and, since #387, a supported row whose
persisted input fails the claim's validation. That covers a missing window
reference or an inline pre-007 document, and JSON that is not a supported
candidate. It covers a `candidate_sha256` or document block hash that
disagrees with the row, and window columns that disagree with the document
or cannot hold its range. It also covers missing, truncated or mis-hashed
block bytes, an empty or non-hex coinbase suffix, stored inputs that
contradict the window reference, and an offer outcome this binary does not
know, persisted on a claimed unfinished row. (A claim selects only the four
unfinished states, so a row in an unknown state is never claimed and never
reaches this path.) The decode runs after the claim commits, and parking is
one `UPDATE` in a follow-up transaction behind the writer fence. That update
matches the row's database block hash, the claim's token and the state the
claim selected, so a replacement owner's claim, or a row that has since moved
to another state, is never parked. It clears `claim_token`,
`claim_instance_id` and `claim_expires_at`, records the reason in
`last_error` and sets `next_attempt_at` to `infinity`. The state, document,
digest, block bytes, window columns and offer record stay unchanged, and
`attempt_count` keeps the claim's increment. A validation reason reads
`candidate <block_hash>: validation <kind>: <diagnosis>`, at most 1024 bytes,
where `<kind>` is one of `lifecycle`, `window_reference`, `document`,
`document_digest`, `document_identity`, `window_columns`, `block`,
`coinbase_suffix` or `reference_invariants`. The claim still fails, so the
submit loop logs `candidate polling failed`. The ledger logs the full
diagnosis with one of three messages, and only the first means the row is
parked:

| Log message | Meaning |
| --- | --- |
| `parked a candidate that failed validation; operator action required` | The update matched exactly one row and its commit succeeded. |
| `a candidate failed validation and was not parked` | Nothing was committed: the transaction could not begin, the writer fence refused, the claim was no longer this attempt's, or the transaction failed before its commit. A row still held by that claim is claimed again after its lease and parking is retried. |
| `a candidate failed validation and whether it was parked is unknown; inspect the row` | The commit returned an error, so the outcome is unknown. |

Nothing else parks a row. A claim or decode failure that is not one of these
validation failures is not evidence about the stored candidate: a database or
connection error while claiming, an executor or join failure, a column that
cannot be read, or an error serializing the parsed document. Such a claim
parks nothing and is left to expire and be retried. A failure of the parking
transaction itself is reported as in the table above; in particular, a
parking commit error can leave the row durably parked with an unknown
outcome.

Find parked rows and their reasons with:

```sql
SELECT block_hash, state, storage_version, attempt_count, last_error, updated_at
FROM qbit_block_candidate_outbox
WHERE state IN ('pending', 'offer_reserved', 'offered', 'reconciliation')
  AND next_attempt_at = 'infinity'
ORDER BY updated_at;
```

Nothing unparks a row automatically. No binary resets `next_attempt_at`,
whether it is the one that parked the row or an earlier release. Reverting
the binary therefore leaves every parked row parked, because a claim selects
only due rows. Recovery is explicit operator work. `candidates recover`
(above) is the one command that claims a parked row, and only to land a
block the node already holds: it authenticates the row exactly as the claim
lane does and leaves the schedule untouched, so it does not make a row that
failed validation pass. First preserve the
row, from a backup or with `SELECT to_jsonb(o) FROM
qbit_block_candidate_outbox o WHERE block_hash = '<hash>'`. Then establish
why the stored evidence disagrees. Never edit the document, its digest, the
block bytes or the window columns to make a row pass: they are what the
claim authenticates. Once the cause is resolved, an operator may return the
row to the claim lanes with `UPDATE qbit_block_candidate_outbox SET
next_attempt_at = clock_timestamp() WHERE block_hash = '<hash>' AND
next_attempt_at = 'infinity'`. A row that still fails validation is parked
again with a fresh reason. Resetting the schedule of an `offer_reserved`,
`offered` or `reconciliation` row never grants another offer (see
**Recovery** above).

**Timing.** `proof_observed_at_ms` is the enqueuing frontend's wall clock as
the locally validated block proof entered the coordinator; `offered_at_ms` is
the offering frontend's wall clock immediately before its `submitblock` call.
`qbit_prism_block_submit_seconds` observes their difference once per block,
on the frontend that made the call, after the call returned; that difference
includes the wait in the outbox before the claim, which the claim-to-offer
bound above excludes. The reservation
time is never substituted for the call time; a row without a proof time
(written before 011, or by a bare enqueue) yields no sample; a negative
interval is clock skew between the two hosts and yields none; a recovery on
another frontend records none. A crash between the call and the outcome
commit may lose that block's sample with the process (unless a scrape had
already read it), and the recovery never emits one, so the histogram is at
most once per block, not exactly once across crashes.

**Rolling upgrade and quiesce.** A pre-011 frontend keeps a row `pending`
through its whole attempt and offers it after landing, or before landing for
a leased candidate; a post-011 frontend would reserve and offer such a row
again. The two must never share an outbox. Stop every pre-011 frontend and
let their claims expire (at most the 120 s lease) before migrating. Keep
supervisors and automatic restarts disabled throughout the cutover. Every
`qbit_prism_instances` row must explicitly report `stopped` or `drained`;
011 names and refuses any other instance, even with an empty outbox or a
stale heartbeat. Heartbeat age proves only that reporting stopped, not that
an idle or paused frontend cannot resume. Resolve blockers through graceful
shutdown; do not edit or delete instance evidence to bypass the check.
The scan holds a table lock through migration commit to serialize heartbeat
registration and updates. 011 also refuses any pending row with a live claim,
refuses an attempted
pending row that lacks its block bytes or window reference, quarantines every
pending row a pre-011 frontend attempted as `reconciliation` with an unknown
outcome (recovered without any offer, confirmed if the chain holds the block,
otherwise kept with its evidence for the operator), leaves never-attempted
rows pending, and declares the `candidate_offer_lifecycle` capability, which
a pre-011 binary refuses at connect and a post-011 binary requires at every
start and before any migration DDL: a database at 011 whose declaration is
missing or holds another value (a selectively restored capability table) is
refused with nothing changed, the refusal names the remedy, and the server
never repairs the declaration itself. 011 replaces only the lifecycle rules it
knows (001's state and payload rules, or #258's dual-format rule), recognised
by their definitions rather than their names; every other CHECK constraint on
the outbox that references neither `state` nor `completed_at` (by the
catalog's column dependencies) is kept exactly as it is, and one that
references either column, or a foreign constraint under one of 011's own
names, is refused by name with nothing changed, for the operator to drop and,
if it still holds for the offer lifecycle, re-create after the migration.
This conservative catalog policy writes no synthetic rows and executes no
operator predicate; it does not prove a kept CHECK compatible with later
writes, and a kept CHECK that rejects the quarantine or a lifecycle write
fails that write's transaction as any CHECK would. Signer rotation is
refused while any unfinished row stores other keys, in every unfinished
state.

**Startup fence (012).** The instance-table lock alone cannot reject an old
startup queued behind migration. Migration 012 adds a database CHECK that
requires `candidate_offer_lifecycle: 1` in every `starting` heartbeat. This
binary writes that marker; a pre-011 binary cannot finish registering even
if it checked capabilities before the cutover. The constraint is checked
after the lock wait, including an upsert that would reuse a stopped instance
ID. Shutdown and historical health evidence are retained. Migration 012 and
011 commit together on a pre-011 database. A database already at 011 must
also stop all frontends gracefully before applying 012; it uses the same
explicit shutdown check. Restart with this binary after cutover. The new
`instance_offer_startup = 1` capability rejects earlier binaries at their
ordinary startup gate, and this binary refuses a missing or changed
012 declaration. Recovery exports require the same schema and declaration.

**Orphan disposition upgrade (015).** Stop all frontends gracefully before
applying 015, including frontends already using the offer lifecycle. Keep
supervisors and automatic restarts disabled until migration finishes, and
restart only binaries that understand `candidate_orphan_disposition`. As with
011/012, every recorded instance must explicitly report `stopped` or `drained`;
an old heartbeat is not proof that a frontend cannot resume. The migration
refuses active instances before replacing the outbox constraints, and uses the
configured database lock timeout. Run it during a maintenance window: replacing
and validating CHECK constraints requires an exclusive outbox lock.
The capability gate runs at connect and does **not** evict an older frontend
that is already connected. Migration 012's startup marker proves support for
the offer lifecycle, not for the later orphan disposition; it cannot fence a
pre-015 startup already waiting on the migration lock. The shutdown and restart
procedure is therefore required, including disabling automatic restarts.
Migration 015 refuses modified named lifecycle rules and additional CHECKs that
reference `state` or `completed_at`, leaving the schema unchanged on refusal.
Resolve those constraints explicitly before retrying; do not bypass the check.

PostgreSQL and qbitd do not share a transaction. Accounting effects are
idempotent and claim-fenced. Do not infer active-chain acceptance from a
socket write or a missing RPC reply: an offered block is confirmed only by a
fresh active-chain observation.

## Candidate claim leases and database clock steps (021, #581)

Every outbox deadline used to be the database clock: `next_attempt_at`
(`clock_timestamp()` + backoff) and `claim_expires_at` (`clock_timestamp()` +
lease), compared with `clock_timestamp()` by the claim lanes and by every
write the holder made. A database clock step moved all of them by the step.
Forward, a live claim looked expired at once, another frontend took the row
while the holder was still offering its block, and the holder's next write
was refused. Backward, a dead holder's row waited lease + step, and a retry
waited backoff + step (the #586 clock-jump test's stranded reconciliation
row, two hours). Since 021 neither decision reads the database clock's
estimate of a lease, and a retry the clock stepped back over is due at once.

**Leases.** A claim's version is (`claim_token`, `claim_renewals`): a claim
writes renewals 0, every renewal adds one. Its lease is
`claim_lease_seconds`, written by the claim and by every renewal (1 to 600,
120 for the submit loop and for `candidates recover`).

- Every claim poll (`Ledger::claim_survey_sql`) reads the version and lease
  of every claimed unfinished row, and the frontend starts its own monotonic
  clock for a version the first time a reply shows it. That reply arrives
  after the commit that wrote the version, which comes after the instant the
  holder started the renewal its own lease is measured from, so the holder's
  lease always ends first, whatever either wall clock or the database clock
  reads.
- A frontend takes a claimed row over only once it has watched the same
  version for the whole lease, and only by compare and set on that version
  (`FOR UPDATE SKIP LOCKED`, so a landing transaction holding the row is
  never taken mid-commit). Any renewal, release or other takeover since
  changes the version, and the takeover changes nothing. A takeover runs
  before the dispatch probe and the claim lanes and takes no scheduling slot;
  the lanes and the probe serve unclaimed rows only.
- A claimed row is taken over whatever its `next_attempt_at`, unless it is
  parked (`infinity`). Its schedule is the one it was claimed with, on the
  clock of that moment, and nothing rewrites it while the claim lasts, while
  every renewal rewrites `updated_at`: after a backward step and one renewal,
  neither says the row is due, and a dead holder's row would otherwise wait
  out the step. The lanes claim only due rows, so only a `candidates recover`
  claim of a row still in backoff can be taken over before its backoff ends.
- The holder's writes are fenced on its token alone. Its lease is its own
  monotonic deadline (`with_tracked_heartbeat`: the start of its last
  successful renewal plus the lease), which stops its work before any
  observer's clock can end the lease. A renewal that times out on lock
  contention only proves the token still holds the row; it never extends the
  deadline.
- `claim_expires_at` is still written, as the database clock's estimate of
  the lease's end, for `candidates list` and the operator. No decision reads
  it, except `candidates abandon` and `candidates recover` with
  `--unsafe-database-clock-expiry`.

What this costs: a frontend that starts while a dead holder's claim is in the
table times it from its own first reply, so that takeover comes up to one
lease (120 s) later than the claim's true end, never earlier. A claim taken
before 021, which recorded no lease, is timed as the 600-second maximum.
Monotonic clocks are not wall clocks: a holder whose host was suspended past
its lease resumes believing its lease is live, exactly as before 021, and
its token fence and the offer-before-landing lifecycle (a recovered
`offer_reserved` row is never offered again) keep that safe.

**Retries.** Every statement that schedules a retry writes `updated_at` from
the same database clock as `next_attempt_at`. A row whose last write is later
than the clock now proves the clock stepped back since, so its deadline is
due at once: each claim poll reschedules such unclaimed rows to the clock (and
logs `candidate retries were last written later than the database clock reads
now, so the clock stepped back`). `candidates recover`'s release keeps the
row's schedule, which its claim's own write may have hidden a step from, but
never further ahead than the row's own backoff (`min(60, attempt_count)`
seconds, `min(3600, 10 * attempt_count)` in reconciliation). A backward step
therefore delays a retry by less than its own backoff, never by the step. A
forward step makes a retry due early by up to its backoff; retries are pacing,
not a safety property. A row parked for the operator (`next_attempt_at =
'infinity'`) is never made due. A deadline set far ahead without a later
`updated_at` (a test or operator hold) stays held by the claim polls, but a
`candidates recover` release pulls it in to the row's own backoff.

**Revoking a claim.** `ledger::revoke_candidate_claims` sets
`claim_lease_seconds = 0` (and moves `claim_expires_at` into the past), so the
next frontend to read the claim takes it over at once. The holder's token
stays until then. The lease tests use it where waiting out a real lease is not
deterministic. An operator may run the same statement only once the holder is
known to be gone (its process stopped, or its host down for good):

```sql
UPDATE qbit_block_candidate_outbox
SET claim_lease_seconds = 0,
    claim_expires_at = LEAST(claim_expires_at, clock_timestamp() - interval '1 second')
WHERE block_hash = '<hash>' AND claim_token IS NOT NULL;
```

**Upgrade (offline, per D5).** 021 adds the two columns, the
`qbit_block_candidate_outbox_claimed_idx` partial index the claim poll reads
claimed rows through, and the `candidate_claim_observed_lease = 1`
capability. A pre-021 frontend takes claims over by the database clock and
never writes the columns a post-021 frontend times, so the two must never
run together. As for 018: stop every earlier frontend and one-shot tool,
disable automatic restarts, and let every `qbit_prism_instances` row report
`stopped` or `drained`; the migrator refuses any other instance before
applying 021 and holds the registration lock through the commit. The
capability refuses older binaries at every later connect; it cannot evict one
that is already running. Start only post-021 binaries after the commit.
Removing the capability or the columns is not a supported downgrade.

CTV fanout claims follow the same contract since 022; see the next section.

## CTV fanout claim leases and database clock steps (022, #654)

Before 022 a CTV fanout claim was decided as candidate claims were before
021: the claim lane took a fanout once `claim_expires_at` was before
`clock_timestamp()` and its `next_broadcast_attempt_at` was due, and every
write the holder made required `claim_expires_at` in the future. A forward
database clock step made a live claim look expired: another frontend took the
fanout over and broadcast the identical transaction (the node deduplicates
it), and the holder's settlement write was refused and the attempt retried.
A backward step made a dead holder's claim wait lease + step, and an attempt
or a confirmation check scheduled before the step wait its delay + step.
Nothing was broadcast twice in a way the node does not deduplicate; the cost
was liveness. Since 022 a fanout claim is timed exactly as a candidate claim
is (previous section):

- **Leases.** A claim's version is (`claim_token`, `claim_renewals`) on
  `qbit_ctv_fanout_artifacts`, and its lease `claim_lease_seconds` (1 to
  600; the broadcaster takes 120 at every claim and renewal). Every fanout
  claim poll (`Ledger::fanout_claim_survey_sql`) reads every claimed fanout's
  version through the `qbit_ctv_fanout_artifacts_claimed_idx` partial index,
  and a frontend takes a claimed fanout over only once it has watched the same
  version for the whole lease on its own monotonic clock, by compare and set
  on that version (`FOR UPDATE SKIP LOCKED`, so a holder's fenced write that
  holds the row is never taken over mid-commit). The takeover runs before
  the lane, which takes only unclaimed, due fanouts. A claimed fanout is taken
  over whatever its schedule (the one it was due at when claimed, on the
  clock of that moment), unless it is held at `infinity`.
- **Holder.** Every write the holder makes (renewal, scan progress, CPFP
  reservation, package and wallet cleanup, settlement and the hand-backs) is
  fenced on its token alone. Its lease is its own monotonic deadline: one
  attempt runs for at most 90 seconds, less than the 120-second lease every
  renewal takes, and every renewal is sent inside the attempt, so the attempt
  ends before any observer can end the lease of any version it wrote. Its
  completion after that deadline is a compare and set on the token, refused
  once a takeover has replaced it.
- `claim_expires_at` is still written, as the database clock's estimate of
  the lease's end, for operators. No decision reads it.

What this costs is what it costs candidates: a frontend that starts while a
dead holder's claim is in the table times it from its own first poll, so that
takeover comes up to one lease (120 s) later than the claim's true end, never
earlier. The one-shot `broadcast-ctv` times claims from its own first poll
too, so within one pass it takes over only a revoked claim; a running
frontend's broadcaster takes over a dead one's. To push a dead holder's
fanout with `broadcast-ctv` while no frontend is running, revoke its claim
first, as below. A claim taken before 022, which recorded no lease, is timed
as the 600-second maximum.

**Attempts and checks.** Every statement that schedules
`next_broadcast_attempt_at` writes `updated_at` from the same database clock.
Each fanout claim poll makes due, at once, every unclaimed fanout the lane
could take whose last write is later than the clock now, which proves the
clock stepped back (it logs `CTV fanout attempts were last scheduled later
than the database clock reads now, so the clock stepped back`). A claim handed
back at shutdown (`release_fanout_claim`) keeps its schedule, but never later
than the clock: the fanout was due when it was claimed, and the release's own
`updated_at` would otherwise hide a step from every claim poll. A backward
step therefore delays an attempt or a confirmation check by less than its own
delay, never by the step; a forward step makes them due early. A fanout held
at `infinity` is never made due, and a schedule set far ahead without a later
`updated_at` (a test or operator hold) stays held while the fanout is
unclaimed. A claimed fanout is held only at `infinity`: its own schedule is no
hold, because after a backward step it reads ahead although its holder died,
so the takeover does not wait for it.

**Revoking a claim.** `ledger::revoke_fanout_claims` sets
`claim_lease_seconds = 0` (and moves `claim_expires_at` into the past), so the
next frontend to read the claim takes it over at once; the holder's token
stays until then. The fanout tests use it where waiting out a real lease is
not deterministic. An operator may run the same statement only once the
holder is known to be gone:

```sql
UPDATE qbit_ctv_fanout_artifacts
SET claim_lease_seconds = 0,
    claim_expires_at = LEAST(claim_expires_at, clock_timestamp() - interval '1 second')
WHERE fanout_txid = '<txid>' AND claim_token IS NOT NULL;
```

**Upgrade (offline, per D5).** 022 adds the two columns, the
`qbit_ctv_fanout_artifacts_claimed_idx` partial index and the
`fanout_claim_observed_lease = 1` capability. A pre-022 frontend or
`broadcast-ctv` takes fanout claims over by the database clock and never
writes the columns a post-022 one times, so the two must never run together.
Upgrade exactly as for 021, and together with it when both are pending: stop
every earlier frontend and one-shot tool, disable automatic restarts, and let
every `qbit_prism_instances` row report `stopped` or `drained`; the migrator
refuses any other instance before applying 022 and holds the registration
lock through the commit. The capability refuses older binaries at every later
connect; it cannot evict one that is already running. Start only post-022
binaries after the commit. Removing the capability or the columns is not a
supported downgrade.

### The claim lane and settled history (024, #668)

Settled fanouts stay in `qbit_ctv_fanout_artifacts`: a fanout's row remains
after its 1,000th confirmation, and mainnet adds about 65,000 to 130,000 a
year at #521's block rate. Before 024 the claim lane's selection matched them
on its status and schedule predicates and dropped them only after reading
them, a sequential scan of the whole table on every claim. A broadcaster pass
claims once per fanout it attempts, up to `PRISM_CTV_BROADCASTER_LIMIT`.

Since 024 the lane (`Ledger::fanout_lane_sql`) gathers its candidates first,
into one array, and looks only those up by primary key:
- the due fanouts among those it may still claim, which are every fanout
  still to broadcast or check (`broadcastable`, `broadcast_submitted`,
  `failed`) and every confirmed one under 1,000 deep. They are read from the
  partial index `qbit_ctv_fanout_artifacts_lane_idx`, keyed by
  `next_broadcast_attempt_at`, as two ranges of it: never attempted (`NULL`)
  and scheduled at or before `statement_timestamp()`;
- the newest deep fanout, the checkpoint reconciliation keeps watching,
  through `qbit_prism_fanout_checkpoint_idx`.

It then applies its full predicate and order to them, as before. Due is read
at `statement_timestamp()` so the index can serve it as a bound, which only
means a fanout falling due during the claim statement itself waits for the
next poll. The candidate query repeats the index's predicate, which must stay
identical to it, or the planner cannot use the index.

The survey every claim poll opens with (#654) reads the fanouts scheduled
later than now through the broadcast index (`settlement_status`,
`next_broadcast_attempt_at`): the watched fanouts waiting for their next
check, never the settled ones, whose schedules are past.
`ledger_postgres::fanout_lane_plan` plans and runs both statements, prepared,
over 20,000 settled and 500 watched fanouts. It fails if either plans a
sequential scan of the table, if the lane does not read its index or visits
more rows than the few due, or if the survey visits more than the watched
fanouts.

Measured on PostgreSQL 16 with a warm cache, the lane statement prepared, per
claim, with 7,500 watched fanouts: several times the 1,000 to 2,000 that
today's block rate keeps under 1,000 deep.

| settled fanouts | due now | before 024 | after 024 |
| ---: | ---: | ---: | ---: |
| 100,000 | 377 | 63 ms, sequential scan | 1.6 ms |
| 100,000 | 7,502, all | 67 ms, sequential scan | 28 ms |
| 1,000,000 | 377 | 357 to 372 ms, sequential scan | 1.8 to 2.0 ms |
| 1,000,000 | 7,502, all | 412 ms, sequential scan | 38 ms |

After 024 a claim costs what the due fanouts cost: one index entry and one
primary-key lookup each, then a sort for the first. The settled history only
deepens the primary key. A confirmed fanout under 1,000 deep is checked again
5 seconds after each check, so a broadcaster that cannot check every watched
fanout that often finds most of them due, and each claim then reads them all,
as in the second and fourth rows. The survey took under 6 ms in the same
runs.

**Upgrade.** 024 is additive, as 019 and 020 are: no capability and no
shutdown proof, and it needs no frontend stopped. A binary that does not know
the index never reads it. It is applied online, as 013 is: on an existing
ledger `migrate` (or a start with `PRISM_POSTGRES_INIT_SCHEMA=1`) builds the
index with `CREATE INDEX CONCURRENTLY` after the migration transaction
commits, on its
own connection without statement or lock timeouts, and records 24 once the
index is valid. No write to `qbit_ctv_fanout_artifacts` waits for the build,
a found block's landing and the broadcasters of frontends still running
included. The build reads the table twice and waits for the transactions
already open to finish: about 0.6 s for 1,000,000 settled fanouts on a warm
cache, against 0.2 s for a plain `CREATE INDEX`. Until 24 is recorded every start
of a 024 binary refuses the database, as for any missing migration. An
interrupted build leaves an invalid index that the next run drops and
builds again. A fresh or empty source applies 024 inside the migration
transaction. With every frontend and tool stopped,
`migrate --offline-indexes` builds it with a plain `CREATE INDEX` in one
transaction instead, as it builds 013's
([migration 013](prism-rust-migration.md#migration-013-the-share-ledger-index-trim-applied-online)).

## Chain observation epoch upgrade (018)

Migration 018 adds `qbit_prism_cluster.chain_epoch` and declares
`chain_observation_epoch = 1`. The counter changes atomically with every
accepted chain checkpoint and payout revision. Accounting-only revision
updates do not change it. Equal-work observations bind their transition to
the original epoch before node I/O, so a peer's A-to-C-to-A round trip cannot
be mistaken for accounting-only drift. Fresh retries retain that original
epoch; cancellation, unknown COMMIT outcomes and failed publication cannot
rearm them. Lower-work refusals retain the previous local tip without
restoring consumed retry authority.

Epochs order fresh observation attempts against committed cluster changes;
they do not timestamp node choices that occurred between polls. A new
observation started after a completed peer round trip can establish a new
transition from the currently accepted predecessor, using the current epoch.
That is distinct from retaining an older in-flight witness across the round
trip. Subsequent unchanged polls cannot repeat the replacement.

A scheduler tick or wake permits at most one immediate fresh retry after a
definite accounting-only refusal. Another refusal returns to normal polling,
and shutdown prevents the extra attempt. The original witness epoch and all
publication checks still apply; repeated concurrent interference has no
unconditional two-second completion guarantee.

This is an **offline development-line upgrade**, not a rolling upgrade.
Stop every earlier frontend and one-shot writer, disable automatic restarts,
and finish or cancel any old startup already past its capability check.
Every registered instance must explicitly report `stopped` or `drained`;
do not delete instance rows or treat heartbeat expiry as shutdown. The
migrator holds the registration lock through the schema commit and refuses
active instances before applying 018. That database check cannot discover an
unregistered old tool or evict an already connected process: excluding all
old writers is an operator prerequisite. Start only epoch-aware binaries
after commit. No production deployment is implied by this development change.

Existing checkpoint and accounting values are preserved; epoch begins at zero
because old processes and their observations no longer exist at the offline
boundary. Restart, accounting, policy changes and fatal-state recovery never
reset it. The capability refuses older binaries on subsequent connection,
including operator tools that use the same gate. Removing the capability or
resetting the counter is not a supported downgrade. Restoring an older full
backup requires all writers stopped and the existing accounting-reconciliation
procedure; post-upgrade shares and candidates must not be silently discarded.

Recovery evidence includes every nonzero epoch in `chain_checkpoint`, while
the zero default preserves pre/post-migration evidence equivalence. Restore
the whole cluster checkpoint, never its epoch independently. Issued balances,
WindowRef, prepared/job/candidate payloads, protocol and payout/candidate
revision fences are unchanged. A cold conflicting equal-work frontend still
waits for convergence or more work; this introduces no authoritative-node
setting. Migration numbers 016/017 belong to the separate share-partitioning
change; 018 is independently required on this branch.

## Blocks, balances, and reorgs

Core durable tables remain:

| Table | Purpose |
| --- | --- |
| `qbit_share_ledger` | Canonical accepted share history |
| `qbit_pool_blocks` | Pool blocks and active-chain/maturity state |
| `qbit_pool_payout_entries` | Per-recipient payout records |
| `qbit_payout_carry_forward` | Auditable balance deltas |
| `qbit_pool_audit_bundles` | Canonical audit metadata and stored body |
| `qbit_ctv_fanout_sets` | Committed fanout sets |
| `qbit_ctv_fanout_artifacts` | Transactions, maturity, and broadcast state |

Current balances replay active confirmed carry-forward deltas. Zero net balances
need no current row; negative balances remain visible debt offsetting future
rewards. `qbit_carry_forward_integrity_report()` checks stored prior, candidate,
and carry values against replay. The legacy operator report added
`audit_head_sha256` over active carry rows; the SQL function alone does not
calculate it. The recovery export below reproduces that exact head. Preserve it
with independent release/recovery records.

At production size the report takes about a minute, longer than the 15 s
`PRISM_DATABASE_STATEMENT_TIMEOUT_MS` gives every ledger statement by default.
`self-check` runs it in a read-only transaction under a statement timeout of its
own, 300 s, and `fatal-state clear` under the time its bound leaves it
([fatal-state recovery](#recovery-commands)), so neither needs that setting
raised (#737).

The `/audit/carry-forward-integrity` and `/audit/ledger-integrity` routes on a
frontend's operator listener run it the same way: in a read-only transaction
under a statement timeout of its own, the time left to the run's 300 s
deadline, and at most one run at a time per frontend (#737). A run reads the
`payout_divergence` line in that transaction first, under the session's
statement timeout as before, then the report, and closes its connection when
it ends. A
request that arrives during a run waits for that run and gets its outcome.
The server ends the report by the run's 300 s deadline, and the frontend
gives up on the run 5 s after that, 305 s after it started, should the server
or the network not have answered by then; so a request waits at most until
then. A client that gives up sooner leaves the run going, and its outcome
answers the next request. Each report served carries three fields
more than before:

- `computed_at`: when its run started (RFC 3339). Its figures were read from
  then until the run ended.
- `age_seconds`: how long before this response its run started.
- `run_seconds`: how long its run took. That bounds the report's own time
  from above: the run also waits for its connection and reads the divergence
  line.

A report is served for 5 minutes after its run ends; only the first request
after that starts another run. A run that fails or times out answers 503 with
the code `integrity_report_unavailable` and, in `error`, the reason (the step
that failed and how), when that run started and when the next may start,
never a report (see [operator route errors](#operator-route-errors)). The
routes answer the same for as long as that run took, at most 5 minutes, so a
brief failure, a moment without a free connection say, is retried soon. So
polling the routes, however often, starts a run on each frontend at most once
per run time plus 5 minutes after a report, and after a failure at most once
per twice the failed run's time: a run that keeps failing holds its
connection at most about half the time. A frontend nobody asks runs none. For a report on demand, run `self-check`.

A stopping frontend abandons its run in flight and starts no other: the
waiting requests answer 503 `frontend_stopping` at once, the run's
connection closes, and PostgreSQL ends the report within about a second
(`client_connection_check_interval`, set for the run's connection where the
server supports it, PostgreSQL 14 and later), so a stop never waits on a
report.

The report holds one snapshot for its whole run, about a minute at production
size today. While a frontend before 3.1.1 serves the database, every share it
appends updates the cluster row, so on a primary serving miners at high share
rates that snapshot piles up dead versions of the row and slows the share
append (#738); below about 200 shares/s it's harmless. From 3.1.1 an append
no longer updates the row (#801), so once every frontend runs 3.1.1 or later this
reason is gone. While an earlier frontend serves at higher rates, run the
report on a hot standby with `hot_standby_feedback` off and its
replay paused instead, as the admission gate's
`PRISM_INTEGRITY_REPORT_DATABASE_URL` does (#740; see
[drain and migrate](prism-rust-migration.md#drain-and-migrate)), or run
`self-check` while the share rate is low.

`/audit/latest` on the operator listener (the newest confirmed block's
evidence, with the lifetime `accepted_share_count` and `distinct_miner_count`)
follows the same one-run-at-a-time pattern since #859, on the ledger pool the
share writer uses, though not in one read-only transaction: its statements run
under the pool's statement timeout (`PRISM_DATABASE_STATEMENT_TIMEOUT_MS`,
15 s by default), and an abandoned one runs on, up to it, holding its writer-pool
connection until it ends. One run computes it at a time per frontend, bounded
by 60 s; a request that arrives during a run waits for that run and gets its
answer, and a client that gives up sooner leaves the run going for the next
request. An answer is served for 10 s after its run ends, with the same three
fields as the integrity reports (`computed_at`, `age_seconds`, `run_seconds`),
added to the keys it always had; only the first request after that starts
another run. So after an answer, polling the route, however often, starts a
run on each frontend at most once per run time plus 10 s, and an answer is at
most that old: its counts can trail the ledger by up to 10 s plus the run's
own time, and a newly confirmed block shows up after at most as long. A failed
run is not served again, so while runs fail each request after one starts the
next.

A run reads the newest confirmed block with an audit bundle, the counts and
the block's payout entries every time, in that order. Last, it decodes the
bundle, which counts its shares, but only when the newest block, its bundle
digest or its payout manifest differs from the previous answer's, so a
frontend decodes each new piece of evidence once; a run that fails before the
decode decodes nothing. A failure is never served again: the request that
waited for it gets its error (404 `not_found` while no evidence exists or
when the newest bundle's stored body cannot be served, 503 `read_timeout`
when the run or one of its reads timed out, 503 `frontend_stopping` when the
frontend stopped, 500 `internal_error` for any other failure, the run's task
dying included), and the next request starts a run. A stopping frontend abandons its run in flight and starts none.

The 60 s is a fixed bound, as the integrity reports' is, not the run's worst
case. A run makes up to seven statements (the evidence key, the rollup check,
the counts, the payout count, then, for new evidence, the bundle row and its
canonical bytes, or its share snapshot and window), and each may wait up to
15 s for a connection from the share writer's pool and then run up to the
statement timeout (`PRISM_DATABASE_STATEMENT_TIMEOUT_MS`, 15 s by default).
So while share appends keep every connection of that pool busy and checkouts
queue for seconds, each under the 15 s at which one fails, or after the
statement timeout has been raised, a valid run can pass 60 s every time. Then
every request waits up to 60 s and gets `503` with the code `read_timeout`
("the latest evidence run did not finish within its 60 s"), nothing is
served, and each abandoned run's statement in flight runs on and holds its
writer-pool connection until it ends, while the next request starts the next
run. Before #859 the route answered slowly instead. A checkout that waits the
full 15 s fails the request at once with `503 read_timeout` and "the read
timed out; try again shortly", the message a statement past its statement
timeout also gives, as before #859.

The decode can be another cause. It runs last, after a wait for one of the
`PRISM_POSTGRES_READ_CONCURRENCY` decode permits that the operator listener's
audit bundle and settlement-artifact reads share (a legacy `body_uri` row
takes none), with no statement timeout. A run whose reads and decode together pass 60 s fails, and
its decode runs on, holding its permit and the body, while the next request
starts another decode of the same bundle; until a run fits, those decodes
overlap and the bundle reads queue behind them. The route answers again once
a whole run fits in 60 s, whatever made it slow.

A landing writes the block's payout and carry rows from the immutable payout
manifest of the audit its coinbase commits to, whatever the canonical balances
are when it lands, and since migration 011 marks the block with that audit's
digest (`qbit_pool_blocks.as_issued_audit_sha256`) in the same transaction. A
pending, never-offered candidate whose reference balances are no longer
current is refused (it is superseded work); an offered block lands as issued.
Current balances still sum the active per-block `(gross − onchain)` deltas, so
a block that lands after another block moved a miner's balance adds its own
issued deltas, and a miner paid a carried balance on chain by both blocks
carries the difference as visible debt. No commitment is rebuilt. Each block
whose work predates a landing pays that landing's paydown again, so a carry can
be paid a third time by a third such block; see
[block capture and payout divergence](#block-capture-and-payout-divergence-478)
for how every such landing is recorded and bounded. `qbit_carry_forward_integrity_mismatches()` validates a
marked block against that manifest: the arithmetic of every manifest account,
fee recipients included; each carry row field by field against the matching
miner account; and the payout entries against every account. A marked block
whose audit or manifest is missing is a finding by itself. Blocks landed before
011 keep the sequential rule. `qbit_carry_forward_current_drift()` is unchanged.

Since migration 025 (#708), the sequential rule follows each payout program's
chain, as 2.x keeps it: `qbit_current_carry_forward_balances()` sums a
program's rows whatever label they carry.
- **One program, two labels.** Stratum keeps the address as the miner typed
  it, and bech32 is case-insensitive, so one program can be paid under an
  uppercase and a lowercase label.
- **What 025 fixed.** On union, one program's balance runs across both
  labels. Before 025, the rule partitioned by
  `(miner_id, payout_order_key, p2mr_program)` and reported 5,506 false
  mismatches there, which `self-check` and `fatal-state clear` refuse. Per
  program it finds none over all 2,753,849 active rows.
- **Labels are untouched.** The labels stay as written; the as-issued
  manifests name them too.
- **The recovery export.** The summarizer re-checks the legacy chain per
  program from the exported active carry rows. It clears only the findings
  2.x's per-label rule makes on a chain that holds, so a 2.x source and its
  migrated copy summarize alike.
- **Migration order.** 025 replaces the validator 011 defines, so `migrate`
  runs 025 again whenever it runs 011.

Since migration 026 (#737), `qbit_carry_forward_integrity_report()` runs the
validator and `qbit_carry_forward_current_drift()` once each. Before 026 it
ran each twice, once to count its rows and once to list them.
- **The time.** On union's 2,753,849 active rows EXPLAIN ANALYZE put the
  validator at 20.29 s and the drift check at 9.14 s, and the report took
  about 57 s. Once each is estimated at about 29 s, their sum, not a timed
  run. `self-check`, `fatal-state clear` and the import admission gate all
  wait for it.
- **The same report.** 026 keeps 001's subqueries word for word, runs them
  in 001's order and takes each count from its listing, so the report is
  evaluated the same way as 001's. Findings that tie on the listing's sort
  keys come out in the order those subqueries leave them, as in 001: a
  block's findings without a carry row share its height and a NULL
  `carry_forward_seq`.

Coinbase maturity is 1,000 blocks: a height-H payout becomes mature only at tip
height H+1,000 or later. An immature disconnected block is marked inactive, so
its balances stop contributing; it can reactivate. Terminal reversal preserves
audit history and marks payout/carry rows reversed. A mature disconnect sets a
shared fatal state and stops ordinary accounting until investigated. Other
instances must not continue with a different interpretation of that event.

### Operator route errors

A route on the operator listener (`/audit/*`, `/owed`, `/owed-balances`,
`/miners/<id>/status`, `/payouts/<id>/status`) answers an error with a JSON
object: the message under `error`, as before, and since 3.1.2 the error's code
under `code`. A 404 for a block, a fanout or an audit commitment also names
it, under `block_hash`, `fanout_txid` or `audit_commitment_leaf_hex`, as
before. For example:

```json
{"code":"read_timeout","error":"the latest evidence run did not finish within its 60 s; try again shortly"}
{"block_hash":"<64 hex>","code":"not_found","error":"unknown PRISM block"}
```

Every code an operator route sends, and the listener's own refusals, which
send none:

| `code` | Status | Meaning | What a probe does |
| --- | --- | --- | --- |
| `bad_request` | 400 | The route refuses a path segment or parameter, such as a malformed hash | Fix the request; retrying it unchanged fails the same way |
| `not_found` | 404 | No such route, block, fanout or audit commitment; no evidence yet for `/audit/latest`; or an audit view whose stored body cannot be served, as before 3.1.2 | Expected for an object that does not exist; investigate when it must exist. Only `error` tells a stored body that cannot be served from an absent object |
| `read_timeout` | 503 | Any route but the integrity routes: a statement was cancelled, by its statement timeout or by an operator (`pg_cancel_backend`), or a connection checkout waited out its pool's timeout; or an `/audit/latest` run passed its 60 s | Ask again shortly; one that persists means a slow or saturated database or ledger pool |
| `integrity_report_unavailable` | 503 | The integrity routes have no current report: their run failed, timed out or ended without an outcome (`error` says which, and when the next run may start), on a stopping frontend too | Ask again later: until the next run may start the same answer is served and no run starts, so polling sooner costs nothing. When it persists, read the failing step in `error` and run `self-check` |
| `frontend_stopping` | 503 | This frontend is shutting down: a request it holds when it stops, waiting on the run the stop abandons or asking for a run it no longer starts | Not a database or node fault: ask the other frontend, or this one again after its restart |
| `internal_error` | 500 | Any other failure; the frontend's log has the cause | Alert; read the frontend's log |
| none | 401 | `{"error":"unauthorized"}`: `PRISM_OPERATOR_BEARER_TOKEN` is set and the request does not present it | Fix the probe's credential |
| none | 405 | `{"error":"method not allowed"}`: a method other than GET, HEAD or OPTIONS | Use GET or HEAD |

A code is one of these fixed values and never carries request input. The
message is for the operator reading the answer, and its wording may change
between releases; match probes and alerts on the status and `code`, not on
`error`. A timeout, a missing integrity report, a stopping frontend and a
server fault each have their own code; within the integrity routes one code
covers every way a run fails, and `error` names which.

A stopping frontend's operator listener accepts no new connection from the
moment it stops, and answers only the requests it already holds, with
`frontend_stopping` where they waited on a run. So during a planned restart
a probe is mostly refused a connection rather than answered; treat that the
same way, and ask the other frontend.

The key is added; nothing is renamed or removed, so a client that reads
`error` is unaffected. A frontend before 3.1.2 sends the same body without
`code`. While a pair is upgraded one frontend at a time, or after a rollback
to 3.1.1, a probe that matches on `code` must treat a missing `code` as not
reported, never as a match or as healthy, and fall back to the status; from
such a frontend only the message tells the 503 causes apart.

`/healthz` and `/metrics` keep their own bodies. The `/public/v1/*` routes, on
either listener, keep their unchanged `prism.dashboard.error.v1` body,
`{"schema":"prism.dashboard.error.v1","error":{"code":...,"message":...,"request_id":null}}`
(see [the public dashboard API](public-dashboard-api/README.md)).

## Block capture and payout divergence (#478)

Every own block that lands bumps the payout revision twice on the same tip:
once when a frontend observes the block as the new tip, and once when the
block's landing is confirmed and its payout changes the canonical balances.
Work issued between the two carries the earlier revision. Before #478 a block
found on such work was refused `stale-job` at submit and a pending one was
abandoned at offer, so a valid block on the active tip was dropped with its
whole coinbase.

A block-bearing proof on the active tip is now captured whatever its payout
revision. Its share is deferred: it is credited only if the block confirms,
never against the current revision. Plain shares on superseded work are still
refused. Work a Stratum session retired at a same-parent payout replacement
is kept for a block only: it holds no username reservation, it gets no stale
grace, parent grace or deferred share, and it is dropped once its parent is
no longer the tip. A block found on it is captured, and its share is refused
`stale-job`.

### The overpay a captured block can cause

A captured block's coinbase pays the prior balances its work was issued with.
If a landing has paid those balances down by the time the captured block's
rows start to count, the miner is paid twice against one balance. The additive
balance carries the difference as debt. The ledger stays exact: on-chain
amounts equal the coinbases, and `qbit_carry_forward_integrity_report()` shows
no mismatch or drift, because a marked as-issued landing is validated against
its own manifest.

Debt is realized when a landed block's rows start to count, at its
confirmation. Per account `m`, it is the increase in `max(0, −balance(m))` at
that moment.

The payout policy never pays an account more than its candidate balance. So a
block's on-chain amount minus its gross is at most `max(0, issued(m))`, and
the debt the block creates for `m` is at most `max(0, issued(m))`. This holds
whatever confirms before or after it. Summed over accounts, a block's realized
debt is at most `F`, the positive as-issued float: the sum of
`max(0, issued(m))` over the accounts of its own as-issued balances. A bound
computed from the balances at the offer is not enough. A later block that is
current at its own offer can confirm first and pay the same carry out, which
leaves the captured block to realize its whole float.

The offer reservation first reads the payout revision `FOR SHARE`. Every
revision bump updates that row, so no bump commits between that read and the
reservation's commit: a block whose revision is still current there is
reserved current. For a block whose revision was already superseded, the
reservation reads the block's own immutable as-issued snapshot and computes
`F`. It then records the decision and reserves the block, or refuses it, in
one transaction.

- **Within the ceiling.** If `F` is at most
  `PRISM_CAPTURE_OVERPAY_CEILING_BPS` of the block's coinbase value (default
  100 bps, 1%), the block is reserved for its one offer.
- **Over the ceiling.** The block is abandoned without being offered. The
  bound and the ceiling go in `last_error`, a WARN log is written, and
  `qbit_prism_capture_offer_decisions_total{decision="abandoned_ceiling"}`
  counts it. Its miner is answered `stale-job`, counted under
  `payout_revision`, as base answered such a proof at submit. Whenever the
  pool's positive carry float exceeds the ceiling, captures are refused. The
  pool then loses those blocks exactly as it did before #478.
- **Unknown.** If the bound cannot be computed, for example because of a
  database error or a missing as-issued snapshot, nothing is reserved and
  nothing is abandoned. The offer fails and is retried like any other offer
  failure.
- **Off.** `PRISM_CAPTURE_OVERPAY_CEILING_BPS=0` is the pre-#478 behaviour:
  - Such a proof is refused `stale-job` at submit.
  - A pending block whose revision moved is abandoned at offer with
    `payout revision or parent superseded`.
  - The abandonment is recorded as decision `disabled`, with no bound
    computed, and counted as `abandoned_disabled`. This holds on the ordinary
    pre-offer path and when a reservation races the bump.

A captured block abandoned before its offer because its parent is no longer
the tip (a lost race) is answered `stale-job` too, counted under
`parent_grace`. An abandonment before the offer is the pool's own staleness
decision on a block the ledger wrote correctly, so it never answers
`ledger-confirmation-failed`. That answer feeds the share-append failure
warning. The same holds after the offer (#885): a block the node held only
off its best chain (a side-chain reply, `inconclusive`, `duplicate` or
`duplicate-inconclusive`) that the chain observation then found not active,
or one settled as a proven orphan that the node did not refuse as invalid,
lost a tip race, and its deferred share is
answered `stale-job` under `parent_grace`. A block the node refused as
invalid, or one it refused with a side-chain reply whose landing or
post-offer processing then failed, keeps `ledger-confirmation-failed`. A race the node first accepted (a `null`
reply) and then reorganised away is not settled within the acknowledgement
bound at the default `PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS` (6) and is still
answered `ledger-outcome-unknown`; with that setting at 1 its orphan proof can
arrive within the bound, and it is then answered `stale-job` too.

The ceiling bounds, in every order of confirmations, each block whose payout
revision was already superseded when its offer was reserved. It does not
bound:

- a block reserved current that lands divergent because an earlier landing
  confirmed after its reservation, which is the pre-#478 double-payment
  class;
- a leased candidate (#350), which is reserved without the check, as base
  offers it before any supersession check.

Both are recorded at their confirmation, without an offer decision.

### Every divergence is recorded

Migration 020 adds `qbit_prism_payout_divergences`, with one row per block
that either had an offer decision or diverged at its confirmation:

- The offer decision: `offered`, `abandoned` by the ceiling, or `disabled`
  because capture is off. The row also holds the observed revision, the bound
  `F` (none for `disabled`) and the ceiling in sats.
- The confirmation: the digest of the canonical balances the block's rows
  met, `divergent_accounts`, `overpay_sats` (the debt this confirmation
  created), `overpaid_debt_after_sats` and `pool_debt_after_sats`.
  `divergent_accounts` counts every account whose balance moved between
  issue and confirmation, whether it was overpaid or underpaid. The overpaid
  ones are the rows in `qbit_prism_payout_divergence_accounts`.

The confirmation is recorded in the transaction that makes the rows count:
the settlement's confirmation or the chain reconciler's, in height order when
several blocks confirm together. A re-confirmation after a reorg replaces
these fields. `qbit_prism_payout_divergence_accounts` has one row per overpaid
account, with its as-issued and current priors, gross, on-chain, overpay and
resulting debt.

For the blocks that count now, the recorded `overpay_sats` sum to the debt
those confirmations created. The debt fields are read from the current
balances. They equal that sum until an indebted miner's later gross repays
part of it; after that they are lower.

The integrity report served at `/audit/carry-forward-integrity`, and printed
by `self-check`, carries a `payout_divergence` line from
`qbit_prism_payout_divergence_report()`. The line never fails a check. It
shows:

- the confirmed divergent landings and their total overpay
  (`divergent_landings`, `overpay_sats`);
- the offers abandoned by the ceiling (`offers_abandoned_by_ceiling`);
- the offers refused because capture is off (`offers_refused_capture_off`);
- the debtor count, the total debt and the largest debt, from the current
  balances (`debtor_count`, `debt_sats`, `largest_debt_sats`);
- the live positive float, `positive_float_sats` (#506): the sum of
  `max(0, balance)` over the current balances, one per account. It is the `F`
  that work issued against these balances would be held to if it were
  captured. See [Sizing the ceiling](#sizing-the-ceiling).

The line is read in one statement, so the float and the debt fields come from
the same snapshot. The routes read it in the report's run and read-only
transaction, just before the report, and serve it with that report, as old
as its `computed_at`. Sats amounts are decimal strings. `positive_float_sats` is
added by the frontend, not by migration 020, so a line served by a frontend
without #506 does not have it. A missing field means that frontend cannot
report the float; it does not mean the float is zero.

The metrics:

- `qbit_prism_capture_offer_decisions_total{decision}` counts the offer
  decisions.
- `qbit_prism_divergent_landings_total` and
  `qbit_prism_divergent_landing_overpay_sats_total` count divergent
  confirmations and their debt, on the frontend that committed them.
- `qbit_prism_carry_forward_debt_sats` is read from the canonical balances
  after every balance change and every full refresh a frontend commits.

### Accepted cost and its bound

A miner's debt is recovered only from that miner's later gross. A miner who
stops mining keeps it, and it is typically the miner whose carry the earlier
landing paid out. The remaining miners then bear it as claims the pool cannot
fund from that miner. This is an accepted cost of capturing blocks that were
previously dropped whole, within these bounds:

- **Per captured block, in every order:** the debt it creates is at most its
  positive as-issued float `F`. The offer holds `F` to the ceiling, so it is at
  most 1% of the block's coinbase value by default. `F` is the positive carry
  float of the pool when the block's work was issued. It grows with the
  number of miners holding a balance below the payout floor (14,720 sats by
  default): about 2.9·10⁷ sats at 2,000 such miners, against a 5·10⁷-sat
  default ceiling. See [Sizing the ceiling](#sizing-the-ceiling).
- **Per day, at the #224 cadence** (35 own blocks in a trailing hour, pairs
  18 to 20 s apart; at most 840 own blocks a day): at most 840 times the
  ceiling, 8.4 coinbase values at the default. That worst case needs every
  own block to be a capture and each capture to pay its whole float out
  again. A capture needs an own parent and a block found between that
  parent's observation and the delivery of its post-landing work. That window
  is `W`, about 1 s at the #275 bar. The realized figure is
  `qbit_prism_divergent_landing_overpay_sats_total` and the report line.
- **What it replaces:** each capture keeps a coinbase the pool previously lost
  entirely. At the ceiling, a capture still keeps at least 99% of its value
  for the pool.

The same double payment also happens without capture, for a block offered
before an earlier landing confirmed. Such a confirmation is recorded the same
way, without an offer decision, and is not held to the ceiling.

### Sizing the ceiling

The default of 100 bps is a starting point, not a value known to fit a given
pool. A capture is refused whenever its float `F` exceeds the ceiling, so a
ceiling below the pool's positive carry float refuses every capture and the
pool loses those blocks as it did before #478.

- **Check it against the live float** before relying on capture, and again
  as the miner count grows. The live float is `positive_float_sats` on the
  report's `payout_divergence` line. It equals the sum of `balance_sats` over
  `/owed-balances` and
  `SELECT sum(owed_balance_sats) FROM qbit_current_owed_balances()`. Each
  offer decision also records the `F` it was checked against, in
  `qbit_prism_payout_divergences.overpay_bound_sats`, next to
  `overpay_ceiling_sats`.
- **Compare it with the ceiling in sats.** A block's ceiling is
  `floor(coinbase_value_sats × PRISM_CAPTURE_OVERPAY_CEILING_BPS / 10000)`.
  Work issued now can be captured if `positive_float_sats` is at most that.
  The smallest setting that admits it is
  `max(1, ceil(positive_float_sats × 10000 / coinbase_value_sats))` bps,
  because 0 turns capture off. If that exceeds 10000, the largest accepted
  setting, no setting admits the float. The line
  shows no headroom because the ceiling depends on the next block's coinbase
  value, subsidy plus fees, and on each frontend's setting, and the database
  holds neither. Use the lowest coinbase value you expect, since a block with
  fewer fees gets a lower ceiling.
- **Leave margin above the float you read.** A capture is held to the float
  as it was when its work was issued, before the landing that superseded it.
  A landing pays some balances out and accrues others, so the float in a
  report can differ from the `F` of the next capture. Size against the
  highest float you see across landings, or against the recorded
  `overpay_bound_sats`, and add margin for miner growth.
- **Example.** Each miner below the payout floor carries under 14,720 sats.
  At 2,000 such miners the float is at most about 2.9·10⁷ sats, inside the
  5·10⁷-sat default (1% of a 5·10⁹-sat coinbase). At about 3,400 miners all
  near the floor it can exceed the default on its own, and the default then
  refuses every capture.
- **Raise the ceiling if captures are abandoned by it.** Captures refused by
  the ceiling show as
  `qbit_prism_capture_offer_decisions_total{decision="abandoned_ceiling"}`,
  as `offers_abandoned_by_ceiling` on the report's `payout_divergence` line,
  and as a WARN log naming the bound and the ceiling. Raise
  `PRISM_CAPTURE_OVERPAY_CEILING_BPS` above the recorded bounds, on every
  frontend, and restart them all. The setting accepts up to 10000 (100%).
  The per-capture and per-day bounds above scale with it.
- `F` is conservative. A block superseded only by a balance-neutral bump,
  such as a maturity or fatal-clear bump, can create no more debt than a
  current block, but it is still held to `F`.

### Known record limitations

These affect the divergence records and counters only. The balances, the
report's `debt_sats` and the `qbit_prism_carry_forward_debt_sats` gauge are
read from the canonical balances and stay exact.

- **Reorg order.** The chain reconciler confirms and deactivates in one pass,
  in height order. If one reconciliation confirms an own block below an own
  block it deactivates, the lower block's confirmation is recorded against
  balances that still count the higher block. Its `overpay_sats` can then be
  too low (the deactivated block accrued to the account) or too high (it paid
  the account down). This needs own blocks on both branches of a reorg.
- **Observed revision.** For a superseded block, the offer reads the revision
  and computes `F` in one transaction and records the decision in a second.
  A bump between them leaves `offer_observed_payout_revision` one revision
  behind the one current at the decision. `F` does not depend on it; the
  column is the revision at which the supersession was observed.

### Upgrade and operations notes

- **Rolling upgrade.** A frontend without #478 abandons a claimed captured
  block with `payout revision or parent superseded`, exactly as before, and
  its deferred share stays uncredited. The miner, waiting on a new frontend,
  is answered `stale-job`. A frontend without #478 that lands or confirms a
  block writes the as-issued rows and the ALERT log line, but no
  `qbit_prism_payout_divergences` row and no metrics. That includes a
  captured block a new frontend reserved. The records and metrics are
  complete only once every frontend runs this release. Until then the
  report's `divergent_landings` and `overpay_sats` can undercount, while
  `debt_sats`, read from the balances, stays exact. Capture is reliable only
  once every frontend runs this release.
- **The ceiling is per frontend.** `PRISM_CAPTURE_OVERPAY_CEILING_BPS` is read
  by each frontend at startup and is not part of the cluster fingerprint.
  Each offer is decided by the frontend that claimed it. Set the same value
  for every frontend (the Compose file passes one value to all of them). To
  change it, including to turn capture off with 0, restart every frontend.
  Until the last one restarts, the others keep deciding with the old value.
- **Fatal-state clear.** The clear bumps the revision without moving the tip,
  so a pre-fatal pending block on a still-current tip is now offered after the
  clear, within the ceiling, instead of being abandoned. The clear already
  requires stopped frontends and a clean integrity report.
- **Rejection causes.** A block-bearing proof from ordinary work on the
  active tip is captured, not refused, so it no longer counts under
  `stale_job_rejections_total{cause="payout_revision"}`. Answers still counted
  there or under `parent_grace`:
  - retired, block-only work: its plain shares, and the share of a block
    captured from it, under `payout_revision`, or under `parent_grace` after a
    tip change. Before #478 these were answered `unknown-job` with no cause
    series.
  - a capture abandoned before its offer: under `payout_revision` for a
    ceiling refusal or capture off, under `parent_grace` for a lost race.
  - a capture that lost a tip race after its offer, by a side-chain reply or
    a proven orphan the node did not refuse as invalid, under `parent_grace`
    (#885).
- **Acknowledgement.** A block captured from ordinary work defers its share:
  the miner is acknowledged when the block confirms and the share is
  credited, within the block-only acknowledgement bound (60 s), as for every
  block-only proof, and the session's next work waits for that answer. A
  block found on block-only work is enqueued with no deferred share, and its
  share is refused `stale-job` as soon as the enqueue settles, because nothing
  will ever credit it.

## Dual writer: carry owner and peer settlement (3.1)

PRISM 3.1 can run two independent writers, node A and node B, each with its own
PostgreSQL primary (`PRISM_DUAL_WRITER=1`). Only one of them, the **carry
owner**, pays carried balances down. Everything in this section applies only in
dual-writer mode. With `PRISM_DUAL_WRITER` off, every statement, coinbase and
audit is 3.0's.

### Carry-free work

The node that is not the carry owner builds **carry-free** work. Its jobs' prior
balances are empty, so:

- each eligible miner (window gross at or above the payout floor) is paid
  exactly its gross;
- sub-floor gross is swept to the pool-fee output and stays owed to its miner
  as carry, as the policy already does;
- every miner's delta, `gross - onchain`, is zero or more (CONTRACT.md §4,
  invariant 2).

A carry-free block can therefore never raise any account's debt, whatever the
other node paid meanwhile, and two writers can never pay one carry twice.
Carry-free work also does not recover debt: a debtor is paid its gross, and its
debt waits for the owner's work.

One switch, the **carry gate** (`ledger/carry.rs`), decides which prior balances
work is built on. It covers the snapshot a job is built on, and the refresh probe
and `payout_state` that compare published work with the ledger. A landing that
rebuilds a window from current balances, because its as-issued balance snapshot
is gone, reads the balances of the window's own mode, whatever the gate says
then.

- **The gate starts closed (carry-free).** Only the owner guard opens it.
- **Every change is fenced.** The gate moves first, and then the payout revision
  is bumped once. A snapshot reads the gate after it has read the revision under
  `SETTLEMENT_LOCK`, which the bump also takes. So work built under the old mode
  is always at a superseded revision: its shares are no longer credited, and a
  block on it is offered only through the #478 capture bound.
- **The bump can fail** (for example while the cluster is halted). The change
  then stays in force and the bump is retried every 2 s. While the gate is
  closed, or a change of it awaits its bump, an offer never takes a block on
  carry-paying work for current work, whatever its revision: it goes through
  the #478 capture bound, or is abandoned with capture off. The gate is checked
  again right before the send: if it moved after the reservation of a block on
  carry-paying work (closed, unfenced, or closed and reopened), or this node's
  journal no longer claims ownership (a `carry-owner release` the gate has not
  seen yet), nothing is sent, and the reservation returns to `pending`, due
  again at once.
- **Canonical balances elsewhere.** Landing, confirmation and the #478 records
  always measure against the canonical balances. The debt gauge
  (`qbit_prism_carry_forward_debt_sats`) is never fed from carry-free work.

### The owner guard

Each frontend runs a guard (`carry_owner.rs`) every 2 s. Work pays carried
balances only while all of these agree:

- **The node identity.** The database's `qbit_prism_node_identity` names
  `PRISM_NODE_INDEX` (D-9).
- **The setting.** `PRISM_CARRY_OWNER=true`.
- **The journal.** This node's latest row in `qbit_prism_node_roles`, the
  append-only ownership journal that peer sync copies, holds ownership.
- **The peer.** A live read of the peer's journal through
  `PRISM_PEER_DATABASE_URL`, since this process started, showed the peer has a
  journal row and does not claim ownership. The fallback is read when the
  primary fails, but it may lag behind the primary, so its answer only stops
  payments (a claim it shows counts) and never confirms the peer or lets this
  node seed its journal. A claim in the synced copy of the peer's rows counts
  too.

**Unreachable peer.** Once confirmed, the owner keeps paying while the peer
cannot be read. The peer can only acquire ownership after it has read this
node's `release` row (see "Moving the carry owner"), so a dead or cut-off peer
can never become a second owner.

**After a restart.** A frontend that has not read the peer since it started
builds carry-free work until it reads it over `PRISM_PEER_DATABASE_URL`; the
fallback alone never confirms. A restore from an old backup could have
resurrected an ownership claim the pair has since moved. A restore or a
rebuild can also bring a carry owner back without landings its peer had not
pulled: before it is started, see
[which node gives way](#which-node-gives-way).

**After the peer's release.** Once the peer's latest row is a `release`, only a
claim that `carry-owner transfer` made after reading that release pays: its
`acquire` records the peer epoch it read. Transfer is what waits for the release
to be buried and checks that every pool block is landed here. Any other claim
facing a release reports `claim_not_vetted`, for example a node re-seeded after
a restore, or the survivor of two claims after the operator released the other.

**A journal rolled back under a running frontend.** The journal is append-only,
so a node's latest epoch never falls. If it does, the database was rolled back
under the frontend in a way the peer sync's lineage check (D-17) cannot see,
such as a filesystem snapshot that keeps the WAL timeline, and it may have lost
a release the peer acted on. The guard reports `own_journal_rolled_back` until
the rows are back, and never seeds an emptied journal again. Such a rollback
leaves the lineage check satisfied, so a running frontend does not pull its
lost rows back, and a restart alone recovers them only if the peer is
reachable at that start and its first pass neither fails nor is refused.
Otherwise the restarted frontend can set its own-log latch from the
verification the database still records, and recovery then does not run for
as long as that frontend does. So once the cause is understood, stop every
frontend of the node and clear the verification as after any restore that
keeps the timeline ([restoring a node](#restoring-a-node-from-its-own-backup)).
On a carry owner, always set `PRISM_CARRY_OWNER=false` on every frontend
first: it may have lost landings the peer had not pulled
([which node gives way](#which-node-gives-way)).
Only then start them: each waits for the peer, and its own-log check at start
(D-8) recovers the rows from it, if it completes. It can stop instead, on a
share the node appended after the rollback at a `share_seq` the peer had
already read past, and a frontend that went on taking shares after the
rollback has probably appended one. The journal rows are then not read back,
no frontend of the node sets its latch, and the node, which served carry-free
until its frontends were stopped, serves nothing. Nothing repairs that state
in place: a rebuild of the node from its peer ends it, and loses every row
the peer had not pulled, so the node's database is stopped and kept first
([own shares after a rollback](#own-shares-after-a-rollback), which says
when recovery meets such a share, what it logs and what the rebuild costs).

**First start.** The first dual-mode start of a frontend seeds this node's
journal from `PRISM_CARRY_OWNER`. It writes one `seed` row, only if the node has
none, and only once:
- the node identity matches;
- the peer sync's own-log check has passed (D-8);
- a live read shows the peer holds no row of this node either.

A node restored from a backup older than its first row therefore does not seed
a new claim: own-log recovery brings its rows back from the peer, a carry
owner's claim among them
([which node gives way](#which-node-gives-way)).
Each node's database must be reachable from the other for the first seed.

**Cutover order.** Start B (the non-owner) first, then A. If A starts first, it
reports `peer_not_seeded` until B has seeded B's journal. Every fresh start
passes through `no_journal_row`, and A may pass through `peer_not_seeded`. Both
are quiet only during start-up: for 2 minutes after the node's own-log latch
(D-8) is first set, or for the first 10 minutes of the frontend if it never is.
After that they alert whenever they occur, also when the latch is lost later
(a detected rollback, which the peer sync alerts on too).

`qbit_prism_carry_owner_state{state}` shows the guard's state (1 for the
current one); `qbit_prism_carry_owner_alert` is 1 when it needs an operator.

| State | Work | Alert | Meaning and action |
| --- | --- | --- | --- |
| `paying` | pays carry | no | This node is the only carry owner. |
| `not_owner` | carry-free | no | The configured non-owner. |
| `peer_unconfirmed` | carry-free | no | An owner waiting for its first live read of the peer since it started. Check `PRISM_PEER_DATABASE_URL` and the link if it lasts. After a restore or a rebuild, read [which node gives way](#which-node-gives-way) first: once the peer is read, the owner pays. |
| `setting_pending` | carry-free | after 30 min | On a carry owner restored or rebuilt, leave `PRISM_CARRY_OWNER=false` until `carry-owner transfer`, run there without `--confirm` or `--from-height` and with every earlier coinbase tag and fee program, shows `chain_scan` ok with `scan.tip_height` at the network's tip ([which node gives way](#which-node-gives-way)). Otherwise: `carry-owner release` or `transfer` changed the journal, and `PRISM_CARRY_OWNER` was not changed to match yet. Change it and restart the frontend. |
| `config_mismatch` | carry-free | yes | On a carry owner restored or rebuilt, leave `PRISM_CARRY_OWNER=false` until `carry-owner transfer`, run there without `--confirm` or `--from-height` and with every earlier coinbase tag and fee program, shows `chain_scan` ok with `scan.tip_height` at the network's tip ([which node gives way](#which-node-gives-way)). Otherwise: `PRISM_CARRY_OWNER` disagrees with this node's journal, not through a transfer. Fix the setting. |
| `node_unidentified` | carry-free | yes | The database has no node identity, or another node's. See D1's `node-identity`. |
| `no_journal_row` | carry-free | after start-up | Not seeded: the own-log check has not passed, the peer could not be read, or the peer holds rows of this node that own-log recovery has not restored yet. Read the frontend log. |
| `own_journal_behind_peer` | carry-free | yes | The peer holds a newer row of this node's than this node does: a rolled-back database. Only a node that claims ownership reports this. Stop every frontend of the node, clear the own-log verification ([restoring a node](#restoring-a-node-from-its-own-backup)), set `PRISM_CARRY_OWNER=false` on every frontend ([which node gives way](#which-node-gives-way)), and start them: the own-log check at start then waits for the peer and pulls the lost rows back from it. It can stop instead, on a share the node appended after the rollback at a `share_seq` the peer had already read past: the node then serves nothing, nothing repairs that state in place, and a rebuild of the node from its peer ends it at the cost of every row the peer had not pulled, so stop the node's database and keep it first ([own shares after a rollback](#own-shares-after-a-rollback)). A restart without that recovers them only if the peer is reachable at that start and its first pass neither fails nor is refused. Set `false` first: with `true`, once recovery restores the claim, this alert ends and the node pays, although it may lack landings its peer had not pulled. |
| `own_journal_rolled_back` | carry-free | yes | This node's latest journal row is older than one this frontend already read: its database was rolled back under it. Find out why, then stop every frontend of the node, clear the own-log verification ([restoring a node](#restoring-a-node-from-its-own-backup)), on a carry owner always set `PRISM_CARRY_OWNER=false` on every frontend ([which node gives way](#which-node-gives-way)), and start them: the own-log check at start then waits for the peer and pulls the lost rows back from it. It can stop instead, on a share the node appended after the rollback at a `share_seq` the peer had already read past: the node then serves nothing, nothing repairs that state in place, and a rebuild of the node from its peer ends it at the cost of every row the peer had not pulled, so stop the node's database and keep it first ([own shares after a rollback](#own-shares-after-a-rollback)). A restart without that recovers them only if the peer is reachable at that start and its first pass neither fails nor is refused. |
| `claim_not_vetted` | carry-free | yes | The peer released ownership, but this node's claim is not the `acquire` that `carry-owner transfer` wrote after that release. Run `carry-owner release` and then `carry-owner transfer` on this node. After a restore or a rebuild of this node, read [which node gives way](#which-node-gives-way) first. |
| `peer_claims_ownership` | carry-free | yes | Both nodes claim ownership, so both build carry-free work. Run `carry-owner release` on both, then `carry-owner transfer` on the one that should own. After a restore or a rebuild of either node, read [which node gives way](#which-node-gives-way) first. |
| `peer_journal_behind` | carry-free | yes | The peer's live journal claims ownership behind, or against, a newer row of the peer's this node holds: the peer's database was rolled back, or a lagging path answered. Do not release this node. If the peer's database was rolled back, stop every frontend of the peer, clear its own-log verification ([restoring a node](#restoring-a-node-from-its-own-backup)) and start them, so that its own-log check waits for this node and recovers its rows: a restart alone recovers them only if this node is reachable at that start and the peer's first pass neither fails nor is refused. That check can stop instead, on a share the peer appended after the rollback at a `share_seq` this node had already read past: the peer then serves nothing, nothing repairs that state in place, and a rebuild of the peer from this node ends it at the cost of every row this node had not pulled, so stop the peer's database and keep it first ([own shares after a rollback](#own-shares-after-a-rollback)). This node pays again once the peer's journal is back. |
| `peer_not_seeded` | carry-free | after start-up | The peer answers but has no journal row, so it may be running without the dual-writer rules. Start its frontend in dual-writer mode. |
| `layout_mismatch` | carry-free | yes | The peer's newest prepared record held here was issued with another `PRISM_COINBASE_TAG` or `PRISM_STRATUM_EXTRANONCE2_SIZE` than this node's (`carry-owner status` prints both). No zero-fee fanout is sponsored as its finder or taken over, and no block is adopted, until they match. Set the same values on both nodes and restart their frontends; the state clears once the peer's new work is synced here. |

**Every state except `paying` is safe.** Carry-free work never reduces a
balance, so carry payments only wait. `carry-owner status` prints what the guard
reads and the decision a freshly started guard would make.

### Peer blocks

Peer sync copies a peer's landed block whole, in one transaction:
- the pool block;
- its payout and carry rows;
- its audit and snapshot;
- its CTV fanouts.

The block arrives `prepared` and `immature`, with every local column at its
default (D-1, D-10). **This node's own reconciler** then treats it like any
other block:
- it confirms it once this node's chain view shows it active;
- it deactivates it on a reorganisation;
- it matures it 1,000 blocks deep;
- it sets `fatal_error` if it is disconnected after maturity.

Each change bumps the payout revision once, so the owner's balances include a
peer's landed blocks exactly once its own chain view confirms them.

**Peer blocks are never divergent here.** No `qbit_prism_payout_divergences` row
is written for them: their node records its own blocks. They are not counted as
found blocks (`found_block_count`, `qbit_prism_blocks_total`). No deferred share
is credited for them: the peer credits its own, and it arrives as a share row.

**Why missing peer blocks are safe.** A peer block is carry-free, so its deltas
are never negative. An owner that has not received one yet only pays less than
it could; sync lag delays carry and never overpays. A peer block the owner still
counted after a reorganisation disconnected it could overpay. That is why the
reconciler runs before every job is built, as it always has
(`tests/carry_owner_invariants.rs` has both cases).

**The #478 race is unchanged.** It comes only from the owner's own blocks.

### Peer fanouts

A peer's CTV fanouts become `broadcastable` once their block is mature here.
Either node's broadcaster can then send them: the transaction is identical,
claims and leases are per database, and each attempt re-verifies the chain.

A zero-fee fanout needs a CPFP child funded from a wallet. Only one node
sponsors it: the node whose work its block was found on. That node is read from
the extranonce1 in the block's coinbase, since each node hands out its own half
of the extranonce1 space; it does not matter which node landed the rows.
Extranonce1 is read at this node's `PRISM_STRATUM_EXTRANONCE2_SIZE`, and only
where the coinbase tag sits right before it. A block issued with another width
or tag therefore names no finder here. Such a block counts as this node's own
only if this node offered it, meaning it carries this node's origin and this
node holds its outbox row (the outbox is local and never copied). That covers
this node's own block found before the width or tag changed. A block this node
adopted has no outbox row, so a cross-width adoption is sponsored here only by
takeover. A dual writer refuses to start with a
`PRISM_COINBASE_TAG` shorter than 4 bytes (the default `/PRISM/` has 7). The
width and the tag must be the same on both nodes. The pair's fingerprint
compares neither, so each node reads the other's from the newest prepared
record it has synced, or, holding none (the jobs stream refused or lagging),
from the peer's primary database (`PRISM_PEER_DATABASE_URL`, never the
fallback) at each carry owner guard check, keeping the last it showed while
that database is out of reach. Only when neither shows the peer's work is its
layout unknown and taken to match, so a peer whose records here expired and
whose database is gone does not hold the survivor carry-free. (A mismatch the
primary showed before it went out of reach, with none of the peer's records
synced since, holds until this frontend restarts.) While they differ, a coinbase could name a finder at
either node's offset, so both nodes refuse: work is carry-free
(`layout_mismatch`, an alert), no zero-fee fanout is sponsored as its finder or
taken over (a CPFP package already held is finished), and no block is adopted.
Change either on both nodes together, while both are up and landing their
blocks, and give one-shot commands the frontends' values. The node that did not
find the block only
watches the fanout until it is overdue for a takeover (below),
so the two nodes do not fund conflicting children, which would leave a wallet
coin locked.

**Takeover.** A zero-fee fanout must not wait for a finder that is down. The
other node's broadcaster sponsors it itself, and logs a warning, once the
fanout is overdue and its finder silent:
- **Overdue** (the ledger's fence on the funding reservation): the block
  matured here, and the newest work (prepared record) of the finder's that this
  node holds was published, at least 30 minutes ago.
- **Silent:** the finder's own database, read through every peer URL, shows
  its newest work, aged by its own clock, to be at least 30 minutes old. A
  database that answers with no work of its node at all (a frontend just
  started, or its expired work pruned), through any peer URL that answers, is
  not silent until the checks have found none for 30 minutes; another URL's
  older copy does not override that answer, while work under 30 minutes old on
  any URL always shows the finder alive. With `PRISM_PEER_DATABASE_URL` out of
  reach, a fallback's stale or empty answer is no evidence either (a fallback
  may lag): it counts as an outage, as below. Or that database has failed three checks in a row,
  over a minute at least; then the stale copy here decides. When this node holds
  no work of the finder's at all (none synced yet, or its copies expired),
  nothing here dates the silence, so the outage itself must last 30 minutes. A
  blip or two only waits. One check runs at a time, and its verdict serves
  every fanout for 30 seconds.

A frontend that is alive publishes work every few minutes (the reanchor and the
template's maximum age), so a living finder whose database answers keeps its
fanouts. A finder whose frontend died with its database still reachable, or a
finder whose whole node is gone, has its fanouts taken over. The broadcaster
acts only while the fanout is neither confirmed nor in its own node's mempool.
A node that holds a CPFP package for a fanout always finishes it, so a reserved
coin is not left behind.

With the finder's database out of reach, its work is aged by this node's clock,
so a clock skew between the nodes shifts the takeover by as much. A finder that
is alive but cut off from the other node for 30 minutes looks dead to it, and
can still fund a conflicting child. One of the two funding coins then stays
locked in its wallet until an operator releases it.

Fee-bearing fanouts, the mainnet configuration, need no sponsor and are sent by
either node.

### Blocks found by a dying node (S8)

A node offers a found block only after the peer has ingested the block's
prepared record and its window's own shares, within a bound (D-19). If the
finder then dies with its disk, the block is on the active chain with no landing
rows anywhere. The survivor adopts it (`coordinator/adoption.rs`); every 30 s it:
1. reads the coinbases of the last 1,440 blocks of the active chain and keeps
   the pool blocks (the `PRISM_COINBASE_TAG` in the scriptSig, or a payment to
   the pool-fee program) that are at least 60 deep (about an hour) and have
   neither landing rows nor an unfinished candidate row here. That depth gives
   a living finder time to land the block and sync it first, so a short link
   cut adopts nothing;
2. takes the prepared records on the block's parent whose template holds exactly
   the block's transactions, rebuilds each one's audit with the block's own
   coinbase suffix, and lands the first whose audit commitment root is the
   block's coinbase witness reserved value. The rebuilt coinbase must also be
   the block's, byte for byte.

**How an adopted block lands.** It lands `prepared` with this node as its
origin, and the reconciler confirms it. If the finder returns and lands the same
block from its own candidate, whole-block sync keeps one copy on each node
(D-10). The block still counts as the finder's: this node does not count it as
found, records no divergence for it, and sponsors its zero-fee fanouts only by
takeover.

**Before the own-log latch.** An adopted block's rows are this node's own, so adoption
starts only once the own-log latch is set, as the submit loop does. A node
restored from a backup therefore adopts nothing until its own-log recovery has
pulled back the landings it lost that the peer holds and raised its sequences,
and if it waits for a peer that is down, until the peer returns (a restored
carry owner:
[which node gives way](#which-node-gives-way)). If the peer cannot be read at
start, a plain restart still sets the latch, so a survivor that restarts goes
on adopting. Until the latch is set, adoption reports nothing either. The last
ALERT below comes only from a running loop: a block that leaves the 1,440-block
lookback (about 24 hours) while none runs, with the frontend down or waiting
for its latch, is not reported.

**The solving share.** An adopted block credits no share for the miner who
solved it. That share was the finder's deferred row, which never reached this
node (D-11): it is part of the dead node's unsynced tail, one share per adopted
block.

**While the peer sync lags.** While the peer's database is reachable and the
sync is still pulling landed blocks or prepared records it lags behind on, as
during a heal or a catch-up, a pass adopts and reports nothing: the rows are on
their way. A lag holds passes back only while its pulls keep succeeding, and for
at most 10 minutes in a row, so a refused or stuck sync cannot hide a block.

**When adoption is impossible.** A block with no adoptable record is logged as
an ALERT and tried again every 10 minutes. When it leaves the 1,440-block
lookback unlanded, a last ALERT says so. Causes:
- an empty-window bootstrap block;
- a record past retention;
- a record built by another builder version or other keys;
- a window holding a peer share, or a prepared record, that this node's sync
  refused as a conflict (`qbit_prism_peer_sync_conflicts`).

A pass recognizes the pool's blocks only by the current `PRISM_COINBASE_TAG`
and pool-fee program. A pool block found under an earlier tag or fee recipient
is therefore not adopted, so change either only while both nodes are up and
landing their blocks.

The peer's prepared records, and the templates and balance snapshots they
reference, are kept here until 24 hours after their own expiry.

### Moving the carry owner

Moving the owner is deliberate and guarded, never automatic. Every command
prints one JSON report (`qbit.prism.carry-owner.v1`). `release` and `transfer`
fail after printing if a check refuses, or without `--confirm`. On a carry
owner that a restore or a rebuild brought back, read
[which node gives way](#which-node-gives-way)
first: there a `release` leaves only the chain scan before a second payment.

**Procedure:**

1. **On the current owner:**
   `qbit-prism-server carry-owner release --reason <text> --confirm`.
   - Checks: the node identity matches, and this node holds ownership.
   - In one transaction under `SETTLEMENT_LOCK` it journals `release`, with the
     tip height read under the lock, and bumps the payout revision,
     superseding its carry-paying work.
   - Work is carry-free from the release's commit, because every snapshot
     reads this node's journal under that lock. Its guard closes the carry
     gate at its next check, within about 2 s.
   - Work built just before the release can still find a block on the next
     tip, so step 2 waits.
2. **Wait for the release to be buried.** The tip must be at least
   `PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS` (6, and never fewer than 2) blocks
   past the release height, and the old owner's last blocks must have synced.
3. **On the new owner:**
   `qbit-prism-server carry-owner transfer --reason <text> [--from-height H] [--also-tag T]... [--also-fee-program P]... --confirm`.
   The chain scan recognizes pool blocks by the current coinbase tag and
   pool-fee program. If either changed since the peer's last claim of ownership,
   pass every earlier one with `--also-tag` and `--also-fee-program` (repeatable),
   or the scan misses the blocks found under them.
   It refuses unless all of these pass:
   - `node_identity`: the node identity matches.
   - `this_node_not_owner`: this node does not already hold ownership.
   - `peer_answered`: the peer's journal is read live, over
     `PRISM_PEER_DATABASE_URL` only. An unreachable peer may still act as
     owner, and there is no override. The fallback is never read, since it may
     reach a copy that lags the peer's journal. If the first path is down, run
     the command with `PRISM_PEER_DATABASE_URL` naming another path to the
     peer's own database, never a replica.
   - `peer_not_owner`: the peer's latest row is not an ownership claim, and
     neither is its live journal's (a peer restored from a backup behind a
     newer row of it this node holds). A peer with no row is refused.
   - `own_journal_current`: the peer holds no newer row of this node's.
   - `release_depth`: the tip is buried as in step 2.
   - `scan_start`: `--from-height` is at least 1,000 blocks (the coinbase
     maturity) below the tip the peer's last claim of ownership recorded (its
     `acquire`). Below that height the peer found no carry-paying block; the
     margin covers a reorganization after the claim to a fork below its tip,
     on which the peer, already owner, found blocks under it. A peer that owned since its seed has no
     recorded height, so only `--from-height 0` passes. The check fails if the
     peer's claims cannot be read live, or if the peer has released but no
     claim of its can be read. The peer's latest rows and its latest claim are
     read in one snapshot through one URL.
   - `chain_scan`: reading the active chain from `--from-height` (default 0, the
     whole chain) to its tip, every pool block is landed and confirmed in this
     node's ledger. The scan follows a moving tip and reorganisations. A foreign
     block that copies the coinbase tag also refuses the transfer.

   Then it re-reads the peer. If the peer's latest row is no longer the one the
   checks read, nothing is written. Otherwise it copies that row into this
   node's journal as the peer sync does, exactly as the peer wrote it, and
   journals `acquire`, recording the peer epoch it read. With the copy, a peer
   rebuilt from this node's database gets its release back. The copy is the
   peer's own row, which the sync copies anyway, so it stands even if the
   acquire is then refused. Right before the acquire, under the lock, it
   checks that the scanned tip is still on the active chain: after a
   reorganisation, the new branch could hold a carry-paying block of the peer's
   that the scan never saw, so nothing is acquired and the command asks to be
   run again. Blocks found on top of the scanned tip are above the release
   depth, so carry-free.
4. **Finish the change.** Set `PRISM_CARRY_OWNER=true` on the new owner and
   `false` on the old one, and restart both frontends. Until then both report
   `setting_pending` and build carry-free work; nothing is paid twice.

**Two claims.** If both nodes claim ownership (`peer_claims_ownership`), run
`release` on both, then `transfer` on the one that should own.

**If the owner's disk is lost**,
[rebuild it from the peer](#rebuilding-a-node-from-its-peer) (S7, D-16). Its
journal comes back from the peer's copy, and, if the peer had pulled its
claim, it is the owner again. No transfer is possible while the owner cannot
be read, and none is needed if the claim came back. Always start
the rebuilt node's frontends with `PRISM_CARRY_OWNER=false`, whatever the
peer sync showed when the disk was lost, and leave it so until step 7's check
of [which node gives way](#which-node-gives-way) passes: the peer's copy
lacks the owner's landings it had not pulled, so it still shows as owed the
carried balances those blocks paid, and as the owner the node would pay them
a second time. No state of the sync proves that the copy holds them all: a
sync that succeeds can still be catching up, or have passed a block by as a
recorded conflict, and a block found shortly before can still be landed
nowhere. Where that check can never pass (step 7), no carry is paid from
then on.

**No single-writer restarts.** A database that has run in dual-writer mode
refuses a single-writer start (`PRISM_DUAL_WRITER=0`) unless
`PRISM_DUAL_WRITER_DOWNGRADE=1` is set (D-12). A node restarted by mistake as a
single writer would pay carry from its own balances while the owner pays too.
Once a carry owner's database was lost, restored or rebuilt, whatever the
peer sync showed, start neither node as a single writer before step 7's
`chain_scan` check of [which node gives way](#which-node-gives-way), run on
the node to be started with every frontend of the other node stopped for
good, passes there: a single writer pays carried balances from its own
ledger, whatever `PRISM_CARRY_OWNER` says.

## Audit storage and retention

Native accepted-block audits store the non-share bundle fields and a
`share_snapshot_sha256` reference to `qbit_prism_audit_snapshots`. A snapshot
records the canonical share interval, anchor, count, and digest. Its shares are
reconstructed from the immutable ledger. Bootstrap snapshots may retain their
synthetic share inline. The reader verifies the reconstructed share digest and
canonical bundle SHA before returning a logical v1/v1.1 bundle. A row whose
shares have been archived is served from stored canonical bytes instead: before
a partition leaves the ledger every audit whose snapshot intersects it is
sealed, the artifact rebuilt from the still-online shares and checked against
its advertised `audit_bundle_sha256`, and the bytes kept in
`canonical_audit_bytes`, exactly as an imported legacy audit keeps them.
Readers prefer stored bytes over reconstruction whatever the row's shape, so
the artifact route, the audit bundle route and the operator tools keep serving
the block under its published digest. The snapshot metadata row stays: it
records the range and digest those bytes were proved against.

Share UPDATE, DELETE, and TRUNCATE are prohibited, on the partitioned parent
and on every leaf. Migration 017 installs the immutability trigger on the
parent, and `qbit_prism_share_partition_create` installs it on each partition
it creates, because PostgreSQL does not clone a statement trigger to a
partition. Removing a share could break both future accounting and already
published audit hashes, and nothing in the native runtime deletes one: shares
are immutable and are never deleted.

Retention is not deletion. Space is reclaimed a whole partition at a time,
after the partition has been sealed, written to an archive outside PostgreSQL,
and verified against the live rows: `DETACH PARTITION ... CONCURRENTLY`, then
`DROP TABLE` of the detached relation, with the archive as the copy of record
from then on. `qbit-prism-server share-archive` is that path and the only one;
there is still no row-level prune or share-compaction command, and no `DELETE`
runs on the ledger. Keep the canonical share history and all referenced
snapshot rows online until that procedure clears them, and keep the archive
under the same retention plan as the database backups. The procedure is
[below](#share-ledger-partitions-and-retention); the decision behind it is
decision D6 in [the design record](prism-share-ledger-partitioning.md).

### Public audit artifact admission

An artifact read of a native block is window-sized work: an unsealed block is
rebuilt from its share range, a sealed one has its stored bytes digested and
parsed, and neither result fits the public response cache at production window
sizes, so every distinct request repeats it.
`PRISM_PUBLIC_AUDIT_REBUILD_CONCURRENCY` (default 1) is how many of those run at
once, and it is deliberately not derived from `PRISM_POSTGRES_READ_CONCURRENCY`:
a larger read pool serves more dashboard reads without admitting a second
window into memory *on this route*. The limit does not extend to
`/public/v1/blocks/<hash>/settlement-artifacts`, which falls back to the
audit-bundle reader for a block with no CTV fanout set and rebuilds or decodes
the window under the shared imported-audit decode limit, still sized from
`PRISM_POSTGRES_READ_CONCURRENCY`; that route admits as many windows as the read
concurrency allows. Moving it under the artifact limit would change another
route's behaviour and is left as a follow-up. A request waits for its slot inside its own read deadline
(`PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS`, default 20 s) and answers 503
`read_timeout` if the deadline runs out first, exactly as a slow query does.

`PRISM_PUBLIC_AUDIT_ARTIFACT_MAX_IN_FLIGHT` (default 32) caps how many audit
artifact requests may run or queue at once. Past the cap a request is refused
immediately, after the route's two indexed point lookups and before any audit
read, with HTTP 503, the error code `audit_artifact_busy` and `Retry-After: 5`
— the only `Retry-After` the server sends. The refusal is never cached
(`Cache-Control: no-store`) and is counted in
`qbit_prism_public_audit_artifact_refusals_total` on the public service's
`/metrics`. CTV fanout manifests, which the same route serves from stored JSON,
are neither counted nor refused. With the response cache enabled (the default),
identical concurrent requests for one artifact collapse into a single
computation and occupy one place under the cap, so the cap bounds distinct
artifacts, not clients. A sustained stream of refusals means
either an unusually wide fan-out of distinct blocks or a rebuild concurrency
too low for the traffic; raise the cap only after checking that the memory bound
in [prism-storage-sizing.md](prism-storage-sizing.md#memory-bound-on-artifact-reads)
still holds.

Imported historical external audits retain their verified canonical bytes;
they are not silently rewritten into references to potentially incomplete
legacy share history. Import preserves their published canonical SHA. Legacy
body-ref and v2 segment formats remain supported by the Rust offline loaders.
Back up external bodies and their segments until import and restore validation
are complete, and retain the original backup under the migration retention plan.

## CTV recovery and broadcasting

Committed fanout artifacts are durable database records. Broadcasting requires
a mature active parent and a current claim. Workers record transaction/package
outcomes and retry state so another instance can resume after a crash. Failed,
reorged, or completed artifacts remain visible through the audit/public API.

To reconstruct missing artifact sets from verified database audits:

```sh
qbit-prism-server backfill-ctv
```

Run `import-audits` first for historical file-backed bodies. Backfill verifies
the trusted ledger key, canonical digest, and recorded coinbase before repairing
rows; matching existing artifacts are idempotent. It processes stored audits,
replacing the former Python tool's individual-path and block-filter CLI.

**A held row that is not the verified set stops the run (#739, #934).** From
3.1.2, a held CTV set must equal the block's verified set in every column the
set determines, with its text, jsonb and digest all in one form: 3.x's, or the
sorted-key form 2.x stored. A row that is neither is refused and never
rewritten, and so is an artifact that differs from its verified manifest. The
command then fails with one of

```
existing CTV manifest set conflicts with verified audit: block <hash> differs from the verified set's <2.x|3.x> form in <columns>
existing CTV artifact conflicts with verified audit: fanout <txid> of block <hash> differs from the verified manifest in <columns>
existing CTV artifact conflicts with verified audit: another artifact holds chunk <n> of block <hash>, not fanout <txid>
existing CTV artifact conflicts with verified audit: block <hash> holds <n> artifacts, the audit <m>
```

That block's transaction rolls back everything it wrote, and the run ends
there: blocks before it, in `created_at` order, stay repaired, and blocks after
it are not repaired. 3.1.1 accepted one such row: sorted-key text stored under
the 3.x struct-order digest, which 2.x's `backfill_ctv_fanouts.py` could write
from an operator-supplied `--path-manifest-set-sha256`. 3.1.2 refuses it as
`… differs from the verified set's 3.x form in manifest_set_json`: it is one
column from either form, and the message names the form whose digest the row
holds.

Before running `backfill-ctv` on a ledger with 2.x history, find such rows
with this read-only query on a replica:

```sql
SELECT block_hash FROM qbit_ctv_fanout_sets
 WHERE manifest_set_sha256 <> encode(sha256(convert_to(manifest_set_json,'UTF8')),'hex')
    OR manifest_set_json::jsonb <> manifest_set
UNION
SELECT a.block_hash FROM qbit_ctv_fanout_artifacts a JOIN qbit_ctv_fanout_sets s USING (block_hash)
 WHERE a.manifest_set_sha256 <> s.manifest_set_sha256
    OR a.manifest_sha256 <> encode(sha256(convert_to(a.manifest_json,'UTF8')),'hex')
    OR a.manifest_json::jsonb <> a.manifest;
```

Every block it lists stops the run when its turn comes. No command in this
release repairs those rows. Do not edit or delete them to get past the
refusal: record the blocks and the message, and take them to #934, which
tracks them. An empty result does not promise a clean run: the census finds
rows whose text, jsonb and digest disagree, the case 3.1.1 let through, but
`backfill-ctv` also refuses a row that differs from the verified set in
another column (an amount, `parent_coinbase_tx_hex`, an artifact column, a
chunk or the artifact count). Such a refusal names the block and the
columns; handle it the same way.

To process a single batch using the normal broadcaster policy:

```sh
qbit-prism-server broadcast-ctv
```

The integrated periodic worker uses `PRISM_CTV_BROADCASTER_ENABLED=1`. An optional
CPFP wallet and fee configuration must be consistent with the intended operating
policy. Durable claims coordinate work across instances, timed on each
frontend's monotonic clock rather than the database clock (see
[CTV fanout claim leases](#ctv-fanout-claim-leases-and-database-clock-steps-022-654));
node RPCs may still
receive an identical transaction more than once after a lost reply. The one-shot
`broadcast-ctv` verifies the node, the schema and the cluster fingerprint like a
frontend but registers no heartbeat: its claims are fenced by their own claim
tokens, so it never competes with a frontend's broadcaster for the same fanout
and leaves no `qbit_prism_instances` row for fatal-state recovery to refuse.

Confirmed fanouts are observed every five seconds until 1,000 confirmations;
afterward the latest deep checkpoint is checked every 60 seconds. A shallow
fanout disconnect returns the transaction to broadcast work. Disconnection of a
deep checkpoint halts the shared cluster for explicit reconciliation.

Between claimed fanouts a frontend's periodic pass yields to its own template
refresh: it stops at the fanout boundary while the detected tip is unpublished,
or when a tip observed after the pass began differs from the tip the pass
started from, counted by
`qbit_prism_ctv_fanout_broadcaster_tip_refresh_yields_total`, and the remaining
rows stay claimable for a later pass. The unpublished-tip yield lasts at most
`PRISM_TEMPLATE_REFRESH_FAILURE_EXIT_SECONDS` (default 120) from the first
departure, the same replacement-build budget as the published-tip lease, so a
refresh that keeps failing before publication cannot strand settlement. An
observation older than the pass never yields, so a refresh that has not caught
up with the node cannot strand it either, and same-tip polls never yield.

Without transaction indexing, the broadcaster uses a durable block-scan cursor
and chain anchor. `PRISM_CTV_SPEND_SCAN_BLOCKS` bounds each pass (default 32,
range 1–256); a reorg resets the cursor. The node must retain the historical
blocks needed by that scan. A pruned/unavailable block range cannot be treated
as proof that a fanout is unspent.

For positive CPFP sponsorship, use a dedicated wallet. Broadcasters that create
or recover unsigned packages must reach the same sponsorship wallet RPC service;
unrelated wallets with the same name cannot sign each other's reserved inputs.
Other nodes can replay an already signed package without opening that wallet.
The database reserves
funding before wallet locking and preserves the exact signed child before
submission. A replacement process recovers the reservation and replays that
same package rather than selecting fresh funding after a lost reply. Funding
is not unlocked until the node observes it spent, including a mempool spend.
Automatic replacement fee bumps and abandoned-reservation release are not
implemented; retain and reconcile the durable reservation when handling those
cases manually.

## Block submission kill switch for rehearsals

A rehearsal (#291) runs production frontends against a restored copy of the
mainnet ledger and a real mainnet node. Hold the restored ledger itself with
`submission-hold set` before any frontend starts on it
([below](#holding-the-whole-cluster-023-664)), so that it holds every frontend
that connects to it, and start every frontend of the rehearsal with
`PRISM_BLOCK_SUBMIT_ENABLED=0` as well, so that no found block and no
transaction it handles can reach the network:

| Path | With `PRISM_BLOCK_SUBMIT_ENABLED=0` |
| --- | --- |
| Found blocks | Validated, credited and enqueued as usual, and the outbox row stays `pending`. The submit loop claims no row at all, so `submitblock` is never called, and no row, restored ones included, is reserved, offered, settled or abandoned. A block proof below the miner's share target is credited only once its block confirms, so it is answered `ledger-outcome-unknown` after `PRISM_SHARE_COMMIT_TIMEOUT_SECONDS`, as with a stuck outbox. |
| CTV fanouts | The periodic broadcaster does not start, even with `PRISM_CTV_BROADCASTER_ENABLED=1`, and `broadcast-ctv` exits non-zero before it connects. No `sendrawtransaction`, `submitpackage` or CPFP wallet call is made. |
| Everything else | Unchanged: templates, tip polling, readiness, Stratum, share acknowledgement, rollups and every write to the rehearsal database. `candidates recover` still lands blocks the node has already accepted; it never offers one. |

Inside the process, the claim's processing and the broadcaster pass refuse
under the switch as well, and the frontend's node client, its wallet clients
included, refuses every call that would relay a block or a transaction
(`submitblock`, `sendrawtransaction`, `submitpackage` and the wallet's own
sends) before sending it. So no other caller reaches the network either. The
switch is per frontend and is read at startup; `0`, `false`, `no` and `off`
all turn it off. A frontend started without it offers every `pending` row it
can claim, held ones included, so set it on every frontend that shares the
rehearsal database, and restart a frontend to change it. As an independent
second layer, give the rehearsal frontends a node RPC user that cannot call
`submitblock`, `sendrawtransaction` or `submitpackage`, for example with
Bitcoin Core's `-rpcwhitelist` where the qbitd build supports it.

Verify the mode before admitting miners:

- `check-config` prints `WARNING: block submission is disabled by
  PRISM_BLOCK_SUBMIT_ENABLED: ...` as its first line, followed by a second
  warning when a configured CTV broadcaster is held. It still exits 0, in
  production mode too, because a rehearsal on mainnet runs in production mode.
- `self-check` reports `"block_submission": {"enabled": false, ...}` for its
  own environment and repeats the warning on stderr. Its
  `live_instances.instances[].status.block_submission_enabled` is each running
  frontend's own value, read from its heartbeat; every one must be `false`. A
  frontend that is still starting is listed under `inactive_instances` until
  its first health publication, so run `self-check` again once it is up.
- `/healthz` carries `block_submission_enabled`, and `/metrics` reads
  `qbit_prism_block_submission_enabled 0` from startup.
- `qbit-prism-server submission-hold show` reports `"held": true`, and each
  frontend's heartbeat carries `"held": true` in `block_submission_hold`
  ([below](#holding-the-whole-cluster-023-664)).
- Each frontend logs a warning at startup that ends `the submit loop claims no
  candidate`, and, when a broadcaster was configured, one that it is held.

A held block looks like any other pending candidate:
`qbit_prism_block_candidates_pending` and
`qbit_prism_block_candidate_oldest_pending_seconds` count and age it,
`candidates list` shows it `pending`, and the pending-candidate alerts fire as
they would for a stuck outbox. `PrismBlockSubmissionHeld` pages a minute after
each held frontend starts, independently of any found block, because
`qbit_prism_block_submission_enabled` is not 1 (#666). All of that is expected
during a rehearsal. Scrape the rehearsal's frontends under another job or
network, or silence `PrismBlockSubmissionHeld` and the pending-candidate alerts
for the rehearsal, so they do not reach production paging. Scope such a silence
with matchers on the rehearsal frontends' `instance` labels, never on the alert
name alone: that would also hide a production frontend left held, which is what
`PrismBlockSubmissionHeld` exists to page. Keep such a silence until
`PrismBlockSubmissionHeld` has resolved for every rehearsal frontend once the
rehearsal ends: a held frontend that stops being scraped keeps paging for the
carry described below, and a paging evaluation or two more.

`PrismBlockSubmissionHeld` reads a frontend's last
`qbit_prism_block_submission_enabled` sample in the past 4 minutes 30 seconds,
gated on a successful scrape in that window. So it rides over a failed scrape,
and when a held frontend stops being scraped it carries the last reading for 4
minutes 30 seconds from the last successful scrape:
`PrismMetricsEndpointDown`'s 3-minute dwell and one 1-minute evaluation
interval, the standard rule group's default, as
`PrismPayoutRevisionListenerDown` does (#869), and one paging evaluation
interval (#903). The frontend keeps paging, its dwell completing on the
carried reading if it had not yet, until `PrismMetricsEndpointDown` fires for
it. The paging interval is in the window because this rule pages, so it is
evaluated in the paging group, every 30 seconds by default, while
`PrismMetricsEndpointDown` is evaluated in the standard group, and Grafana
offsets each group's schedule by a hash of the group's name and folder, in
whole 10-second scheduler ticks, unless `disable_jitter` is set in its
`[unified_alerting]` settings, which qbit-tools does not set. So the paging
evaluation at which the page resolves need not line up with the standard one
at which `PrismMetricsEndpointDown` fires: with the listener rule's carry
alone, the margin left for a scrape interval, its timeout and any lag could
shrink to one 10-second scheduler tick, less than the scrape interval itself.
The extra paging interval restores it. Whatever the two groups' offsets, no
evaluation is left uncovered while the scrape interval, its timeout and any
ingestion or query lag add up to at most 40 seconds, the paging interval plus
one scheduler tick, and the standard interval divides the 3-minute dwell: the
15-second scrape interval with its timeout (10 seconds by Prometheus's
default) takes 25 seconds. A longer timeout, other intervals or more lag can
leave an evaluation between the two uncovered again. Both intervals are
qbit-tools' defaults
(`qbit_monitoring_stack_grafana_alert_standard_evaluation_interval` and
`qbit_monitoring_stack_grafana_alert_paging_evaluation_interval`); nothing in
this repository reads the deployed values. The cost is a stale reading carried
2 minutes 30 seconds longer than the 2-minute windows before #903: a frontend
that stops being scraped while held keeps paging on a reading up to 4 minutes
30 seconds old (and for the evaluation or two Grafana takes to resolve the
page after that), and a target removed from Prometheus's configuration while
held keeps paging for the carry, with no `PrismMetricsEndpointDown` for its
instance afterwards (only, as no data, for a network left with no target).
Grafana resolves that page as a missing series once the carry ends: at the
next paging evaluation when it was the network's only scraped frontend, or the
second while another frontend is still scraped. A page that resolves while
`PrismMetricsEndpointDown` fires for the same instance does not mean the hold
was cleared: the frontend's state is unknown, and that warning is all that
reports it.

After the rehearsal, do not start a frontend with submission enabled against
the rehearsal database while held rows remain. That frontend would offer each
one to its node, and a leased candidate skips the pre-offer staleness screen.
Discard the database, or first abandon each held row with `candidates
abandon`. Production frontends run with the setting unset or `1`; the
[go-live checks](mainnet-deployment.md#go-live-checks) confirm it.

### Holding the whole cluster (023, #664)

`PRISM_BLOCK_SUBMIT_ENABLED` holds one frontend, and only one started with it.
A hold stored in the ledger holds every frontend that connects to that ledger,
whatever its own setting says, so a frontend started without the variable on
a rehearsal database still sends its node nothing:

```sh
qbit-prism-server submission-hold set --reason "#291 rehearsal on a restored ledger"
qbit-prism-server submission-hold show
qbit-prism-server submission-hold clear --reason "<why>" [--offer-pending-candidates]
```

While the hold is set:

- No frontend claims a block candidate, in any state, so `submitblock` is
  never called and every row stays as it is. That includes `offered` and
  `reconciliation` rows: the landing, crediting and fanouts of a block already
  sent wait for the hold to clear. `candidates recover` still lands a block
  the node has already accepted, and never offers one.
- An offer's reservation reads the hold in its own transaction, `FOR SHARE`
  on the hold's own row, which `set` locks `FOR UPDATE`. A hold therefore
  commits either before a reservation, which is then refused and leaves its
  row `pending`, or after one that already reserved, whose single offer
  completes. Nothing else locks that row and the read takes no lock on the
  cluster row, so it adds no wait behind a landing or blob GC: a leased
  candidate's reservation still locks nothing there.
- No frontend's CTV broadcaster claims or sends a fanout, and `broadcast-ctv`
  refuses; confirmation tracking of fanouts already sent waits too. A hold set
  during an attempt hands its claim back unattempted before the send; a send
  already past that check completes.
- Everything else runs as usual, as under `PRISM_BLOCK_SUBMIT_ENABLED=0`.

Running frontends obey a hold at their next claim, within a submit-loop tick,
and report it at their next health publication:

- Each logs `the cluster holds block submission` once, and logs again when
  the hold is cleared.
- `/healthz` and the heartbeat keep `block_submission_enabled` as the
  frontend's own setting, so a frontend started without the variable still
  shows, and carry the hold as `block_submission_hold`: `held`, `reason`,
  `set_at` and `set_by`, as the frontend last read it. `held` is null until
  its first read succeeds; a later failed read keeps the last one, so a
  database outage does not report the frontend as held.
- `qbit_prism_block_submission_enabled` reads 0 while the setting or the hold
  holds blocks back, and -1 while the setting is on but the frontend has not
  yet read the hold. While a cluster is held, `PrismBlockSubmissionHeld` therefore pages for
  every frontend: scope a rehearsal's or a cutover's alerting as
  [above](#block-submission-kill-switch-for-rehearsals).
- `self-check` reports the hold as `submission_hold` and warns on stderr.
  `check-config` never reads the database and says where the hold is reported.

`set` and `clear` need only `PRISM_DATABASE_URL`, and both require `--reason`.
They use the operator connection, which works while frontends run and on a
halted cluster, and print the resulting hold as JSON. `set` keeps a hold
already in force, with its original reason. `clear` is refused while any
candidate is `pending`, because every frontend with submission enabled would
then offer those blocks; pass `--offer-pending-candidates` only when they
should be offered. `show` opens the database read-only, gives up after 15
seconds, and also reads a ledger from before 023, which reports
`"schema_supports_hold": false`.

Each `set` that holds the cluster and each `clear` that releases it is
journaled in the append-only `qbit_prism_submission_hold_events`, with who ran
it, why, and how many candidates were pending. A `set` that finds a hold in
force, a `clear` that finds none and a refused `clear` change nothing and
record nothing. `show` prints the latest event as `last_event`; the whole
history is:

```sql
SELECT event_id, action, recorded_at, operator_identity, database_role,
       reason, pending_candidates
FROM qbit_prism_submission_hold_events
ORDER BY event_id;
```

Migration 023 adds the hold's row and its journal and declares
`block_submission_hold = 1`, so a binary older than the hold, which would
ignore it, refuses the database at connect. 023 is applied offline in the same
stopped window as the rest of `migrate`, like 021 and 022.

**Rehearsal.** Restore, run `migrate`, then `submission-hold set` before any
frontend starts, and confirm `"held": true` with `show`. Never clear the hold
on a rehearsal database: discard the database afterwards.

**Cutover.** The hold can also keep a freshly migrated production ledger from
the network until the frontends are verified. Run `submission-hold set` after
`migrate`, in the stopped window. Start and verify the frontends. Then run
`submission-hold clear --reason ...`, which a drained source allows because it
has no pending candidates, and confirm `"held": false` with `show` before
admitting miners. The [go-live checks](mainnet-deployment.md#go-live-checks)
require it.

## Retry, replay and deadline contract

The ledger never replays SQL automatically, with two stated exceptions: a
found block's append, which the coordinator runs again after a failure proven
to precede `COMMIT` (below, "Found block's append"), and the return of an
offer reservation that was never sent, which the frontend's deferred-release
loop runs again until the database answers or the lease ends (below, "Offer
lifecycle"). (The share append also
runs once more after the share ledger refused it for want of a partition,
SQLSTATE 23514 with PostgreSQL's English message; see "Lead partitions".) After a `statement_timeout`
(`PRISM_DATABASE_STATEMENT_TIMEOUT_MS`, default 15000), a `lock_timeout`
(`PRISM_DATABASE_LOCK_TIMEOUT_MS`, default 5000), a closed connection or a lost
acknowledgement, the error reaches the caller and the ledger neither re-sends
the statement nor re-runs the transaction. This is distinct from normal
traversal: a paged read sends its page query repeatedly by design, and audit
materialization reads the snapshot row and its share range through separate
pool checkouts. A statement cancelled or a socket closed before `COMMIT`
aborts the open transaction, so the claim and state that authorized the call
remain as they were; that holds only when the transaction did not commit. A
`CommandComplete` received before `COMMIT` proves execution, not durability. A
`COMMIT` whose acknowledgement is lost leaves the outcome unknown to the
caller: the transaction may or may not have committed. The caller's next
observation must come from the durable claim and state, never from a replay.
Every later attempt is a separate public operation with its own claim.

| Operation (public API) | Class | Automatic re-execution | What runs later, and who authorizes it | Coverage |
| --- | --- | --- | --- | --- |
| Candidate terminal disposition: `finish_candidate`, `finish_candidate_at_revision` | never-retried mutation | none | The same live claim may invoke again after a reported error; otherwise the worker calls `retry_candidate`. A consumed claim is rejected and writes nothing. | dynamic: `candidate_terminal_timeout_executes_once` |
| Candidate backoff: `retry_candidate` | explicit later operation | none | Releases the claim, records the error and advances `next_attempt_at` by `min(60, attempt_count)` seconds, or `min(3600, 10 × attempt_count)` for a `reconciliation` row. It does not re-run the failed write and never changes the row's lifecycle state. A fresh `claim_candidate` after that time is the next attempt, with a new token; the old token stays rejected. | dynamic: `candidate_backoff_requires_new_claim`; `offer_lifecycle::every_unfinished_state_is_claimable_retained_and_reserved_only_once` |
| Offer lifecycle: `reserve_offer`, `record_offer`, `release_unsent_offer`, `adopt_active_candidate`, `reconcile_candidate` | never-retried mutations, claim-fenced; the return of an unsent reservation is the exception | none, except the return of an unsent reservation, which the deferred-release loop runs again | Each is one state transition of the live claim's row (`pending` to `offer_reserved`, `offer_reserved` to `offered`, `offer_reserved` back to `pending` after a `submitblock` that never established its connection (#522), that the node answered from its warmup (#526) or that it refused with one of its two exact pre-dispatch HTTP 503 replies, or after an attempt that failed before its `submitblock` request could leave, `pending` to `reconciliation`, an offered state to `reconciliation`) and is rejected once the claim is lost or the row has moved on. A reported error from `reserve_offer`, or one that may follow the send, leaves the reservation in place: the next claim, on any frontend, treats the row as delivery unknown and never calls `submitblock` for it. An attempt that ends after `reserve_offer` returned but before the request could leave (the renewal before the send failed, the heartbeat or a shutdown dropped it, or the write returning a refused call failed) knows nothing was sent: its failed-attempt release returns the row to `pending` with `release_unsent_offer`, or `release_unmade_offer` when it is due at once (the carry gate, or the frontend shutting down), under the same fences (the token, `offer_reserved`, no `offered_at_ms`, no `offer_outcome`), retried by the deferred-release loop until the database answers or the lease ends; a graceful shutdown leaves an attempt's own write of that return to finish within its 20 s budget instead of cutting it, so no second write waits for its row lock. When that write's fence misses while this claim still holds the row in another state (a failover lost the reservation's commit), the ordinary release frees the claim instead. A row another claim has taken is left alone. A reservation whose COMMIT reply was lost (it reports an error before the attempt knows it holds one), a crash, an aborted or panicked submit-loop task, or a return that never got through before the lease ended or by the shutdown's last try still leaves the reservation, recovered as unknown; the last case logs the ERROR `ALERT: the reservation of a found block whose submitblock call the node never ran could not be returned to pending …` (see "An unsent reservation that could not be returned"). | `offer_lifecycle::every_unfinished_state_is_claimable_retained_and_reserved_only_once`, `candidate_lease_tests::token_loss_between_heartbeats_is_fenced_immediately_before_submitblock`, `candidate_lease_tests::crash_after_offer_before_landing_recovers_on_another_frontend_without_a_second_offer`, `candidate_lease_tests::offer_not_sent_tests::*` (#522, #526, the pre-dispatch 503 in `offer_not_dispatched_tests`, the failed attempt's return, the shutdown leaving the attempt's own return to finish, and the `ALERT` for one that could not be returned, in `offer_unsent_release_tests`), `candidate_lease_tests::claim_release_tests::*`, `offer_not_executed_tests` (#526), `rpc_not_sent`, `live_regtest::node_outage_tests::node_killed_before_submitblock_lands_the_block_once_after_restart`, `live_regtest::node_outage_tests::node_restarted_into_warmup_before_submitblock_lands_the_block_once` (#526), `live_regtest::lost_reply_tests::lost_submitblock_reply_owner_killed_survivor_lands_the_block_once` (#474: the owning frontend killed with the node's acceptance unheard) |
| CTV attempt journal: `finish_fanout` | never-retried mutation; one journal row per authorized claim | none | Every recorded attempt, `failed` included, releases the claim and schedules `next_broadcast_attempt_at` (10 s per attempt, at most 3600 s). A fresh `claim_fanout` after that time is the next attempt and its own journal row; the old token stays rejected. | dynamic: `fanout_journal_timeout_executes_once`, `broadcast_retry_requires_new_claim` |
| Claims: `claim_candidate`, `claim_fanout`, `renew_candidate_claim`, `renew_fanout_claim` | public reinvocation | none | One token per block hash or fanout. Distinct hashes have independent leases. Candidate terminal dispositions acquire the shared `SETTLEMENT_LOCK`, then `ORDER_LOCK`. The cited test verifies that a disposition does not touch a sibling candidate's locked outbox row; it does not establish concurrent execution of dispositions. | dynamic: `distinct_hashes_hold_independent_claims` |
| Landing: `land_candidate`, `land_candidate_at_revision` | dependency reread, idempotent for an identical audit | none | Re-invocation re-reads the stored audit digest and header bits and accepts only an identical audit. A superseded payout revision is a reported error with no block, audit, payout, carry or fanout row written; recovery at a proven newer revision is an explicit call. | dynamic: `superseded_landing_reports_failure`; existing `ledger_postgres::active_candidate_can_land_at_proven_new_chain_revision` |
| Expired or lost claim across a halt | never revived | none | Clearing `fatal_error` restores authority for new work only; the token that expired during the halt is still rejected by every operation and a new claim is required. | dynamic: `restored_authority_requires_fresh_claim` |
| Share append: `append`, `append_at_revision` | public reinvocation, idempotent by share identity | none | A miner or frontend resubmission is a new call; the share identity and proof-hash registry return the existing row without a second credit. | inventory: `ledger_postgres::global_duplicates_idempotence_and_config_fencing`, `postgres_failover` |
| Found block's append (coordinator): a share-pass append that carries a found block, or a block-only proof's duplicate probe and candidate enqueue | a stated exception: bounded re-execution, idempotent by share identity and block hash | after a failure proven to precede `COMMIT` that is a passing database condition, at most 16 attempts in all, no pause ending later than 60 s after the share's admission, while the job's parent is the observed tip and no shutdown is signalled | The same append, with the same share, revision and candidate, in the task that ran the first attempt. Each attempt finds what is already recorded: the share-pass append probes the share ID under `ORDER_LOCK` and inserts the outbox row only if its block hash has none, and the block-only enqueue checks for the row under `ORDER_LOCK`. Deliberate refusals are never run again. See "Found block's append" below. | dynamic: `commit_reconcile_tests::found_block_retry::*`; classifier: `miner_tests::commit_reconcile::found_block_retry_runs_again_only_for_a_passing_database_failure` |
| Page traversal: `read_window`, `snapshot`, audit materialization | normal page traversal | none | A page is not a retry. `read_window` pages inside one `REPEATABLE READ READ ONLY` transaction and reports an incomplete range as an error instead of a partial window. `snapshot` fixes its anchor and revision in one short transaction, then pages immutable rows at or before that anchor in a second one. Audit materialization reads the snapshot row and the share range through separate checkouts; the share count, snapshot digest and bundle digest authenticate the result, and a mismatch is an error. | inventory: `window_reference`, `window_read_oracle` |
| Dependency reread or repair: `save_issued_job` with a repair payload, `backfill_ctv`, `import_legacy_audits` | dependency reread/repair | none | Cold-path calls that re-read the durable dependency and verify its identity, or rebuild a missing row idempotently. None replays a failed write. | inventory: `issued_job_dependency`, `ledger_postgres::ctv_artifacts_wait_for_maturity_and_claims_are_fenced`, `ledger_postgres::legacy_audit_import_validates_envelope_hash_and_pinned_key` |
| Reconciliation: `pool_blocks_for_reconcile`, `reconcile_blocks`, `reconcile_blocks_at_revision`, `observe_fanout` | public reinvocation, revision fenced | none | Periodic calls. `pool_blocks_for_reconcile` is one query. A stale expected revision (for `observe_fanout`, when the observation carries one) is an error that changes nothing. | inventory: `ledger_postgres::verified_landing_reconstructs_audit_and_reorgs_are_revision_fenced` |
| Session reservation release: `SessionId::release`, drop cleanup | best-effort cleanup | none | A lost cleanup reply leaves the outcome unknown: the reservation may have been deleted or retained. A retained reservation is reclaimed once its owner is recorded as stopped. | inventory: `ledger_postgres::session_sequence` |

"Dynamic" rows are exercised by
`crates/qbit-prism-server/tests/ledger_single_execution.rs` against a disposable
PostgreSQL. The two timeout tests route one ledger pool through a test-only
protocol proxy that frames both directions of the wire and counts the
targeted statement in `Execute` and `Query` frames across every connection,
including a same-text replay the aborted transaction rejects and a second
copy of the statement inside one simple `Query` frame. Server rejections are
recorded separately from executions and every one in the observed window
must be the targeted statement's own failure, so a replay under a different
statement text, which the server refuses at `Parse` without any `Execute`,
also fails the test. An execution whose statement text the proxy did not
learn fails the test instead of escaping the count. The targeted statement
is identified while it runs by a marker NOTICE from a statement-level
fixture trigger on the durable table, not by its SQL text or its position.
They seed a real server `statement_timeout` on the terminal write and a lost
acknowledgement before and after `COMMIT`, and read the durable outcome back
directly; a re-invocation after a lost acknowledgement is checked to run on
a connection other than the one the fault closed. The durability of the
lost-`COMMIT` case is proven by the proxy observing the server's `COMMIT`
completion and by reading the state back, not by the caller's view.
"Inventory" rows are a static review of the code, backed by the existing
tests named; they were not re-tested for this contract.

```sh
PRISM_TEST_DATABASE_URL=postgresql://test_user@127.0.0.1:5432/test_db \
  cargo test --locked -p qbit-prism-server --test ledger_single_execution -- --nocapture
```

### Found block's append

A found block commits with its share (or, for a block-only proof, with its
outbox row), and the outbox row is the only path to `submitblock`. An append
that failed before `COMMIT` used to lose the block: nothing recorded it, so
no claim, gauge or alert ever saw it. The coordinator now runs such an append
again, inside the task that ran it, under these rules:

- **Only a failure proven to precede `COMMIT`.** For a share-pass append,
  its commit gate is still open: the pre-commit hook never let `COMMIT` be
  sent, and the transaction rolled back. For a block-only proof, the
  duplicate probe failed (it writes nothing), or the enqueue failed while a
  gate of its own, one per attempt, was still open (#932: whatever the
  error, a connection terminated while the enqueue waited on `ORDER_LOCK`
  included), or with a severity-ERROR reply. An outcome that may have
  committed (a gate at `Committing`, a lost `COMMIT` reply, a dropped
  connection during the `COMMIT`) keeps its existing answer and is followed,
  never run again.
- **Only a passing database condition**: a pool timeout, a failed
  connection or TLS session, or SQLSTATE class 08 (but 08P01) or 53 (but
  53400), 40001, 40P01, 55P03 (a wait for `ORDER_LOCK` past `lock_timeout`
  included), 57P01, 57P02, 57P03, 57P05 or 25P03. A deliberate refusal is
  never run again: a
  closed commit gate, a moved payout revision with capture off, a window
  this primary does not hold (#619), a lost own log (D-8, D-9), a
  configuration fingerprint that is not this frontend's, a halted cluster, a
  live legacy writer, a duplicate or conflicting share or candidate, a
  candidate that fails its own checks. Neither is any other error: a closed
  pool, a read-only database, or a protocol error. A cancelled statement
  (57014, which an operator's `pg_cancel_backend` and an expired
  `statement_timeout` both send) is passing only when the attempt had run all
  but a tenth of the ledger sessions' `statement_timeout` (#932): a storage
  stall that outlasts the timeout is run again, as a lock wait past
  `lock_timeout` is, while an operator's cancel sooner than that still ends
  the append. A cancel after a long wait for a connection or a lock is taken
  for the timeout too. With `PRISM_DATABASE_LOCK_TIMEOUT_MS` at or above
  `PRISM_DATABASE_STATEMENT_TIMEOUT_MS`, a wait for `ORDER_LOCK` ends in
  57014 and is run again by the same rule. Each attempt that runs out the
  timeout under `ORDER_LOCK` holds that lock for the whole timeout, so a
  block whose own statements stall can hold up other appends for several
  timeouts inside the 60 s window. `pg_terminate_backend` sends
  57P01, as a server shutting down does, so terminating a found block's
  append does not end it: it runs again while its parent is the tip.
- **Bounded.** Pauses of 0.25, 0.5, 1, 2, then 4 s between attempts; at most
  16 attempts; no pause that would end later than 60 s (one block interval)
  after the share's submit checks admitted it, enough for a lock stall, a
  saturated pool or a failover. The candidate is built again after the
  pause, so an attempt can start a little past the 60 s. Attempts that wait out `lock_timeout` or
  the pool's acquire timeout meet the 60 s first; the
  count ends attempts that fail at once after about 48 s of pauses. An
  attempt already running keeps its own pool, lock and statement timeouts.
- **Only while the block can matter.** Before and after each pause the job's
  parent must still be the observed tip.
- **Never past the frontend.** No attempt (and no retried block-only
  enqueue after its probe) starts once the shutdown is signalled (the first
  step of every shutdown, before the session drain and the stopped marker),
  once the ledger pool has closed (its last step), or
  once the own log is lost (a `FrontendStop`) or behind; the shutdown signal
  and the pool's close also wake a pause at once. An attempt already running
  finishes under its own timeouts, and its result stands, but a lost own log
  is read again right before its `COMMIT` (#884): a share append, a found
  block's or a plain one, and a block-only enqueue that were already past
  their entry check when the frontend stopped roll back instead of
  committing an own row into the database the stop declared untrustworthy.
  The check is a read an instant before `COMMIT`, not a fence: an append
  whose `COMMIT` was already sent, or that read the flag just before the stop
  set it, can still commit.

A retried attempt cannot credit the share twice or write a second outbox
row: the attempt before it wrote nothing, a share-pass attempt probes the
share ID under `ORDER_LOCK` (an existing share is a duplicate) and writes
the outbox row only when its block hash has none, and a block-only attempt
probes the share ID first and then checks for the outbox row under
`ORDER_LOCK` before writing it.

The miner's answer keeps its deadline. Within `share_commit_timeout` it is
the outcome of the attempts so far: accepted (or, for a block-only proof or a
capture, its block's disposition), `ledger-confirmation-failed` once the
retry has ended with nothing written, or the refusal's own answer. An append
still being run again at the deadline is answered `ledger-outcome-unknown`,
counted in `block_proof_ack_capped_total`, and followed. Each attempt run
again logs a WARN `found block's append failed before COMMIT; appending it
again`; a block recorded by a later attempt logs a WARN `found block recorded
after its append was run again`; an append that ends with the block
unrecorded logs an ERROR `found block not recorded: ...` with `block_hash`,
`share_id`, `attempts` and `stopped` (`not-transient`, `refused`,
`shutdown`, `own-log`, `parent-changed`, `attempts`, `window` or
`rebuild-failed`). That block is never offered.

Since #932 that ERROR is logged at every such end, the first attempt's
included: a found block whose first attempt met a deliberate refusal
(`refused`: a window this primary does not hold, #619, or a moved payout
revision with capture off), a lost own log (`own-log`) or an error that is not
a passing condition (`not-transient`: 25006, a protocol error, a 57014 sooner than the statement timeout) is still
not retried and keeps its answer, but now logs the line too. So does a COMMIT
the server refused with a severity-ERROR reply, which rolled back
(`not-transient`). A duplicate, whose share or header is already recorded with
its block, logs nothing, nor does an enqueue's candidate or deferred-share
identity conflict, which means the block's outbox row already exists. Three ends before the append exists log it too,
without `attempts` or `path`:

- `aborted` (#892): the submission was dropped before its append's task was
  spawned, in its submit checks or its candidate's build. Its session's task
  was aborted at the end of the session drain of a shutdown (10 s) or of a
  withdrawal for a fault (3 s), or at once at a `FrontendStop`, while a check
  still waited on a lock, the node or the ledger. Nothing was written.
- `submit-check`: the submit checks could not reach the ledger or the node,
  and refused a block-bearing proof `backend-database-unavailable` or
  `backend-rpc-unavailable` before any append: the payout revision could not
  be read (the ledger pool timed out, the connection failed, or the database
  is no serving primary), readiness had aged out or was revoked, or the tip
  authority could not be proven. Its retry never starts.
- `refused`: the submit check refuses a block on the current tip
  `stale-job` because its job's CTV fee fails the current relay floor, or,
  with capture off (`PRISM_CAPTURE_OVERPAY_CEILING_BPS=0`), because its
  payout revision moved or it was found on block-only work, as before #478;
  or it refuses it for any other reason before its append exists (a share
  lease that no longer proves the job, say).

A candidate that could not be built at all ends `rebuild-failed` the same way.
A block-bearing proof whose parent is no longer the observed tip, or that was
admitted on a share lease (the published tip diverged), is none of these. The
guard errs toward a count: one dropped before its submit checks have compared
it with the tip still counts `aborted`, and one refused while a poll or a
publication holds the tip's lock, for microseconds, is counted too.
A block whose outcome is unknown (its COMMIT may have been sent) is followed,
not counted, and a block recorded and then orphaned or refused by the node is
none of these.

**Alert on `found block not recorded`.** Each line is a block the pool found
and will never offer: no outbox row exists for the candidate gauges,
`candidates list` or the claim lanes to see. Match the message's start,
`found block not recorded`, in the frontends' logs and page on it.
`qbit_prism_found_blocks_not_recorded_total{stopped}` counts the same ends,
one per block, with `stopped` as the line names it. No alert rule reads it
yet, and it cannot replace the line: it is process-local, and a block lost
while the frontend stops (`shutdown`, `aborted`) may be counted after the last
scrape before the process exits.

**A block recorded while its frontend stops can wait for that frontend's
restart.** Once the shutdown is signalled its submit loop claims no new
candidate. Another frontend on the same database claims the row as usual, but
when the stopping frontend is the only one on its database, as each node's
frontend is in a dual-writer pair (whose outbox is never copied), no other
frontend can offer it. There, a found block whose append or enqueue
commits during the stop (a submission still in hand, or an attempt already
running) is offered only when that node's frontend starts again and its
own-log check has passed; if a newer block has arrived on the network by
then, its parent is no longer the tip and it is abandoned as superseded. To
keep that window short, take a frontend out of the balancer and let its
miners move before stopping it, and bring it back promptly.

### Deadlines

The legacy writer's final-partial-batch and progress-between-batches deadline
workflow has no native counterpart. There is no batch writer: each accepted
share commits in its own transaction, so no deadline can expire inside a
batch and no batch is retried as a unit. The first two entries below are the
native mechanisms that stand in for it; the last two record how
`import-audits` rows and difficulty-hint writes are bounded:

- Issued-job late expiry. `save_issued_job` checks the job's absolute
  deadline after taking the shared settlement lock and before locking its
  dependency row, and again just before commit, so a deadline that elapsed
  while waiting on row locks is a reported error that retrying cannot reset,
  and the job is not saved. The runtime pruner runs every two seconds with
  no overlapping batches. First, `prune_expired_jobs` removes at most 4096
  expired rows as a separate statement, without advisory locks and with the
  configured database timeout. Its outer expiry recheck preserves concurrent
  renewals. Then `prune_unreferenced_blobs` starts a fresh five-second deadline
  and first reads, without any lock, up to 256 template keys and 256 balance
  keys with the shared writable fence, and asks whether any of them is
  unreferenced. A page with no orphan is passed: no lock is taken. Otherwise
  it takes `SETTLEMENT_LOCK`, `ORDER_LOCK`, then cluster `FOR UPDATE`, and
  only then reads the page and the writable fence again and deletes with
  fresh reference scans; nothing from the unlocked read is used. References from
  every surviving job and every candidate retain their blobs, regardless of
  job or claim expiry. Per-table cursors advance only after commit or after a
  passed page, skip live prefixes and wrap to find later orphans even when no
  jobs expire. A halted cluster still permits the original expiry statement
  but refuses blob GC.
  Blob failure or cancellation rolls back both blob deletes and leaves the
  cursors unchanged; it does not undo previously committed expiry. Successful
  nonzero counts are logged per phase, and failures warn on each pruning tick.
- Per-item import failure and restart. `import-audits` processes one legacy
  audit at a time, each verified, and its statement's parameters encoded,
  off the runtime threads, and stored in its own transaction. A failing item
  stops the command with an error that names it; earlier items stay
  imported, there is no partially imported item, and rerunning the command
  resumes with the rows that still lack canonical bytes.
- `import-audits` and `SETTLEMENT_LOCK` (#765). Each row's UPDATE is sent
  and run first, holding only that row's lock; only then does the command
  poll for `SETTLEMENT_LOCK` (`pg_try_advisory_xact_lock`, never queued),
  check the write guard under it and commit; the guard also runs before the
  write, so a halted cluster is refused before anything is sent. Settlement
  waits for that check and the commit, never for a legacy body to be sent or
  stored. The one exception is a lock holder that needs the very row being
  imported (a re-landing of that block filling its `found_block_bits`): it
  waits for that row's UPDATE to finish, and then goes first, because a poll
  that misses the lock and finds the lock's holder waiting for the importer
  rolls the row back. A stopped or killed importer's row is rolled back
  within a second even mid-UPDATE, because its connection sets
  `client_connection_check_interval` (PostgreSQL 14 or later on Linux;
  elsewhere the server finds out at the write timeout). Transaction-local timeouts bound each phase:
  `PRISM_IMPORT_AUDITS_WRITE_TIMEOUT_MS` (60 s) the write, and
  `PRISM_IMPORT_AUDITS_LOCK_TIMEOUT_MS` (5 s) the wait for the lock and,
  once it is held, any statement or client pause, after which PostgreSQL
  ends the session and the lock with it. A row that exceeds one is rolled
  back. SIGTERM (`docker stop`) or SIGINT stops the command before the next
  row, or rolls back a row that has not been granted the lock, and it exits
  1; a second signal exits at once. Each imported row prints one
  `import-audits: block_hash=...` line on
  stderr with every parameter's encoded size and the prepare, write, lock
  wait, lock hold and total times.
- Difficulty-hint writes (#856, #872). Each listener's hint writer gives a
  vardiff resume hint's write and its read-back one bound (500 ms), and runs
  them as one transaction on one pool checkout whose every statement before
  `COMMIT` PostgreSQL ends by that bound. Each statement runs under a
  transaction-local `statement_timeout` of what is left of the bound less a
  tenth of it: the first is set in the `BEGIN`'s own round trip, and another
  only when a statement sent under the one in force could end later than the
  deadline less half the tenth, to what will be left, less the tenth, once
  that setting's own round trip (the last one measured) is over (at most
  twice per statement). A statement is not sent unless it would end under
  the timeout in force by the deadline less half the tenth, or a new timeout
  of at least a millisecond is left for it once the tenth and that setting's
  round trip are taken off what is left (for the first statement, the tenth
  alone); nor is a `COMMIT` with less than the tenth and a millisecond left. PostgreSQL turns the
  statement timer off before it commits, so the transaction also sets
  `synchronous_commit = local` for itself: a hint's `COMMIT` waits for the
  local WAL flush only, never a standby (see the
  [HA reference](prism-ha-reference-architecture.md), D3). That flush is the
  one part no server-side timer bounds; the writer's own bound is its outer
  limit, and a bound that passes during `COMMIT` leaves the outcome unknown,
  counted `timed_out`.
  A hint that runs out of time before its `COMMIT` therefore rolls back and
  leaves no statement running and no connection busy, and the connection
  goes back to the pool
  at `PRISM_DATABASE_STATEMENT_TIMEOUT_MS` (or, when the frontend's own
  bound passed first with the server's cancel still on its way, SQLx closes
  it with a warning, `error occurred while testing the connection
  on-release`). These statements run under the hint's bound in place of that
  setting, even where it is set lower: they are hints, never share credit.
  `PRISM_DATABASE_LOCK_TIMEOUT_MS` still applies to their lock waits, as
  before, and a lock wait it ends counts as `failed`. The row lock a hint's
  write takes is held through its read-back and `COMMIT`, a few round trips
  and the local flush. While database round trips stay within that
  tenth (50 ms at 500 ms), no statement before `COMMIT`
  holds it past the bound; a local flush that stalls holds it, and its
  connection, until the flush ends, and a connection that stalls
  mid-transaction holds it until PostgreSQL ends the session at the
  transaction's idle bound (#930, below). Another
  frontend's hint for the same worker waits for it under its own bound, and
  the pruner skips locked rows. A hint whose statement PostgreSQL ended at
  its timeout counts as
  `timed_out` in `qbit_prism_stratum_difficulty_hints_total`, told from an
  operator's `pg_cancel_backend` by SQLSTATE 57014 and by having run its
  timeout, all but a tenth, never by the server's message, and PostgreSQL
  logs one `canceling statement due to statement timeout` (in the language
  of its `lc_messages`) per such hint. Before #872 the writer gave up on a
  slow hint after its bound while the statement ran on, up to the 15 s
  statement timeout, holding its connection as the writer moved on to
  another. A `BEGIN` with the timeout that the server refuses, or whose
  caller is cancelled before its reply is read, closes its connection
  instead of returning it to the pool, so neither a transaction nor a hint's
  timeout outlives it.

  The transaction also sets `idle_in_transaction_session_timeout` for
  itself (#930), to the bound and at least a second (1 s at the default
  500 ms bound). If the frontend stops sending mid-transaction (a lost or
  paused frontend host, a network path that drops packets, a hung frontend
  process), PostgreSQL ends the session once the transaction has waited
  that long between statements, rolling the hint back and releasing its
  locks. That reaches beyond the hint row: an evidence hint's probes read
  the share ledger, so its transaction holds `ACCESS SHARE` on
  `qbit_share_ledger` and every partition, which `share-archive detach`
  waits for (see
  [If `share-archive detach` waits](#if-share-archive-detach-waits)). A
  3.1.2 frontend's hint transaction stays open in that case until TCP ends
  the session: up to about 2 h 11 min at stock keepalive settings, or never
  for a hung process on a host that still answers. The server starts the
  timer each time it reports itself ready for the next statement, so it
  never ends a hint its writer still waits for: one wait that long has
  already outlasted the writer's bound, and the hint is counted
  `timed_out`. PostgreSQL logs a session ended so as `terminating
  connection due to idle-in-transaction timeout` (SQLSTATE 25P03, in the
  language of its `lc_messages`). A frontend that can still reach the
  server logs SQLx's `error occurred while testing the connection
  on-release` warning as the pool replaces the connection; across a path
  that drops packets, that release waits on TCP retransmission and holds a
  pool slot meanwhile (#886), though the server has already released the
  locks. Like the statement timeout, the setting replaces a lower one of
  the role or database inside the hint's transaction, and nowhere else. A
  transaction an error aborted has already released its locks, and its
  `LOCAL` settings with them, so it is not covered and holds nothing.

### A ledger future cancelled inside `BEGIN` (#482)

Every D1 run of #447 logged PostgreSQL's `WARNING: there is already a
transaction in progress` on the frontend, 10,303 times across the 33 runs on
`a1937054`: 8,431 in `slow_database`, 1,866 in the drain after it, five in
flush-control phases, and one in the `steady_state` of
`d1-dense400k-fe1-async-r1`, a phase with no share-commit cancellation. The
warning is what PostgreSQL says to a `BEGIN` that arrives on a connection
whose transaction block is already open. Every run reconciled exactly. This
section names the trigger, records why nothing could commit or stay locked
across it, and describes the guard that now keeps such a connection out of
the pool.

**The trigger.** SQLx 0.8.6's `PgTransactionManager::begin`
(`sqlx-postgres/src/transaction.rs`) queues the `BEGIN`, awaits the reply
with `wait_until_ready`, and only then increments `transaction_depth`. The
guard it drops on cancellation calls `start_rollback`, which does nothing at
depth 0. A future dropped between the write and the reply therefore hands
its `PoolConnection` back with `transaction_depth == 0` while the server has
opened a transaction: the pool's release ping (`Sync`, then
`wait_until_ready`) consumes the `BEGIN` reply and offers the connection as
idle, and the next checkout's `BEGIN` lands inside the leftover transaction.
`crates/qbit-prism-server/tests/ledger_cancelled_begin.rs` reproduces this
deterministically by holding the `BEGIN` reply at the wire proxy and
cancelling the future there; against the code before this guard,
`pg_stat_activity` showed the cancelled checkout's backend `idle in
transaction` with `query = BEGIN` while it sat in the pool, the proxy saw
`BEGIN`, `BEGIN` on that connection with no `ROLLBACK` between, the next
transaction ran on the same backend pid, and SQLx relayed the warning while
it ran. The futures that can be dropped there:

- the persist task aborted at `share_commit_timeout` (`AppendTask::abort`,
  the #324 mechanism), logged as `share commit deadline passed before COMMIT
  was sent`: the bulk of the `slow_database` and drain occurrences;
- the persist task aborted because the submit handler itself was dropped
  (`AppendTask::drop`), which is what a miner disconnect during a submit
  does. Nothing is logged for it, so it is the likeliest reading of the one
  `steady_state` occurrence;
- the metrics collector's three-second deadline around its snapshot
  transaction (`metrics database collection unavailable` with `deadline
  exceeded` in the log), which runs every ten seconds in every phase;
- session allocation under the subscribe timeout (`session allocation timed
  out`), and any other `tokio::time::timeout` around a ledger transaction.

**Why no advisory lock can be held across it.** `ORDER_LOCK` and
`SETTLEMENT_LOCK` are taken by `pg_advisory_xact_lock` inside a transaction
that has completed its `BEGIN`, so the connection is at depth 1 from then on.
Dropping the `Transaction` at any later await queues `ROLLBACK`
(`start_rollback`), and SQLx's pool return flushes the queued protocol and
waits for its replies before the connection is released, so a lock taken by
a cancelled append is released before the pool can offer that connection.
The one await that cannot queue a rollback is the `BEGIN` reply itself, and
a transaction cancelled there has run nothing but `BEGIN`: it holds no lock
and contains no statement. The tests assert the absence of both keys in
`pg_locks` after the cancellation.

**What the leftover could still do.** Nothing on the share path: the next
append's `BEGIN` joined the empty transaction, and its own `COMMIT` or
rollback ended it with nothing foreign inside. The hazard was a statement
that runs without a transaction of its own, on a connection checked out
directly: the heartbeat, a session-reservation `DELETE`, a difficulty
record, the landed-audit-bits `UPDATE`. Inside the leftover such a
statement is reported successful but is neither durable nor visible until
the connection's next transaction user ends the block, and a later dropped
`Transaction` on that connection rolls it back; its row locks are held while
the connection sits idle in the pool; an error in it leaves the block
aborted, and the pool would keep re-offering that connection until SQLx's
default `max_lifetime` of thirty minutes; and the collector's
`transaction_timestamp()` ages would be measured from the leftover `BEGIN`.
None of this was observed in #447, and the exact reconciliation says the
share path was never affected; it is why the outcome is guarded rather than
only documented.

**The guard.** Three places, one per form of `BEGIN`:

- `ledger::shielded_begin` runs `Transaction::begin` on an already
  checked-out connection in a task of its own and joins it. `Ledger::begin`
  (every owned transaction: session allocation, configuration, divergence,
  archive, the startup migration) and the metrics collector use it. A caller
  dropped or aborted mid-`BEGIN` detaches from the task; the task still reads
  the reply, and the transaction it then drops queues the `ROLLBACK` that the
  pool return flushes. The connection returns clean and serves the next
  transaction; the wire shows `BEGIN`, `ROLLBACK`, `BEGIN`.
- The share append borrows its connection through the admission guard
  (`AppendConnection`), so its `BEGIN` cannot be moved into a task. The guard
  now records whether `BEGIN` completed, and when it did not, its drop
  retires the connection: `PoolConnection::detach` leaves the pool
  synchronously, size and permit included, so the pool opens a replacement
  and can never see that connection again, and the socket is closed on the
  runtime the append ran on (a close that is never polled, at shutdown,
  drops the raw connection, which closes the socket and makes the server
  abort whatever it held). Retirement was chosen over a rollback issued from
  the drop because a drop must not block and must never return a connection
  whose server side may be in a transaction: a rollback would have to run on
  the captured runtime before the connection re-enters the pool, could not
  run at all while that runtime is shutting down, and would then need the
  close as its fallback anyway. The cost is one reconnect per append
  cancelled inside `BEGIN`, on the order of three hundred per D1 run in
  `slow_database` and none in steady state. The append opens its
  transaction with `BEGIN; SET LOCAL plan_cache_mode = force_generic_plan`
  (#479) as one simple query. SQLx reads every reply of that batch through
  its `ReadyForQuery` before `begin` returns, so the guard records
  completion only once the whole batch is in: a cancel after the `BEGIN`
  reply but before the end of the batch retires the connection as well. The
  test proves it by also holding only the batch's closing `ReadyForQuery`.
- The difficulty-hint write (#872, #930) opens its transaction with
  `BEGIN; SET LOCAL statement_timeout = N; SET LOCAL idle_in_transaction_session_timeout = Y; SET LOCAL synchronous_commit = local`
  as one simple query, through `connect::CustomBegin`. It borrows the
  connection as the append's guard does and retires it the same way once the
  statement has been handed to SQLx, unless the reply was read whole. A
  guard that sent nothing returns its connection untouched.

On the successful path the guard changed nothing: before #802 an append was
the same ten round trips on one connection, followed by SQLx's own release
ping. Since #479 they carried eleven server statements: the opening simple query is `BEGIN` plus
`SET LOCAL plan_cache_mode = force_generic_plan`, which applies to every
statement of the append transaction and makes the share_id probe planned once
per connection, and `pg_stat_statements` shows the `SET`. The test prints the
trace after the retirement so the count can be compared with the trace
recorded before the guard. Since #802 a share without a block takes three
round trips instead, four server statements: the same opening
`BEGIN; SET LOCAL` query, one call of 032's `qbit_prism_append_share`, and
`COMMIT`, then the release ping. A share that carries a block keeps the ten
round trips; one whose own fields fail the checks takes the statements too,
and is refused after the first read.

**Rejected alternative.** A pool-level `after_release` hook in the ledger's
pool builder that rolls back any open transaction would cover every
cancellation source in one place, but SQLx exposes no client-side
transaction status: `PgConnection::in_transaction` is crate-private, and
`Connection::is_in_transaction` reports SQLx's own depth, which is exactly
the number that is wrong here. Detection therefore needs a statement round
trip on every release, in addition to the release ping, and an unconditional
`ROLLBACK` would warn in the server log on every release. That is roughly one
extra round trip per checkout on a path that, for a share without a block,
costs `BEGIN`, `SET LOCAL`, one call and `COMMIT` and a ping since #802
(eleven statements in ten round trips and a ping before), paid as connection occupancy in the pool-bound `slow_database` phase,
with the `ORDER_LOCK` hold time unchanged. `idle_in_transaction_session_timeout`
was rejected too: it reaps an idle leftover only after its timeout, does
nothing under load, where the leftover is reused within milliseconds, and
would end legitimate transactions that idle between statements. The
difficulty hint sets one for its own transaction only (#930), which none of
these reasons touches: it is `LOCAL`, it bounds a stalled connection rather
than reaping leftovers, and it is at least the hint's whole bound, which no
wait between the hint's statements reaches while its writer still waits for
it.

**Residual.** Partition maintenance (`partitions::ensure_with_metrics`, which
the share append's missing-partition retry also calls) and the rollup sweep
(`rollups::advance_with_metrics`) open their transactions through
`shielded_begin` as well, since 3.1.2, and `scripts/check_prism_pool_acquires.py`
rejects a plain `Transaction::begin` on a fresh pool checkout. The issued-job
batch writer's `BatchConnection` begins on the connection it holds, in a batch
task the batcher spawns. Shutdown, the batch's shared deadline or the loss of
all its callers can drop it mid-transaction; its drop rolls back explicitly, or
retires the connection, before the batch's flight is released. The integrity
report's run (`api/integrity.rs`) begins plainly on a connection of its own
that closes when dropped, so it leaves nothing behind. The one plain
`BEGIN` left under a timeout on a pooled connection is on the peer pool:
`PeerJournal::view` (`carry_owner.rs`). A leftover there ends with its session at the peer role's
5 s `idle_in_transaction_session_timeout`.

```sh
test/prism-native-tests.sh cargo-args --locked -p qbit-prism-server \
  --test ledger_cancelled_begin --test maintenance_cancelled_begin -- --nocapture
```

### Native snapshot rejection and legacy segments

A native audit body references an immutable share snapshot in
`qbit_prism_audit_snapshots`. Landing rejects a snapshot that is empty, out of
canonical order, or different from the ledger's rows for its range, before any
obligation is recorded. Materialization verifies the share count, the
reconstructed share digest and the canonical bundle digest, and returns an
error instead of a repaired or substituted body. Imported canonical bytes are
checked on both read paths: raw canonical-byte serving requires the declared
digest and a JSON object, and materialization into a logical body
additionally rejects an audit envelope and parses the bytes as a flat bundle.

The legacy `audit-body-ref` and v2 segment envelopes are still parsed by the
shared audit parser and the offline loaders, for import and verification. The
legacy segment lifecycle (gap backfill from the ledger, quarantine of a
segment when the ledger has no rows, and the conflicting-duplicate raise)
belonged to the retired filesystem audit store and is not a native lifecycle:
natively, a body is either reconstructed exactly from immutable rows or served
from imported canonical bytes, and a mismatch is a read error to investigate,
never a repair or quarantine step.

## HA database and shutdown

Point every instance at the same writable primary endpoint. Do not route ledger
queries to a lagging read replica or distribute writes among independent
PostgreSQL primaries. Budget database connections for all frontends together:
each frontend uses up to `PRISM_DATABASE_MAX_CONNECTIONS` + 1 database
connections (its payout-revision listener, #752), + 2 more in dual-writer mode
(its health pool). Reserve capacity for migrations, monitoring, backup, and
failover administration. A role or database `CONNECTION LIMIT` on the
frontends' login must allow the same sum. A frontend whose listener cannot
connect keeps serving, and warns `PrismPayoutRevisionListenerDown` once it has stayed down
with miners for the rule's dwell ([runbook](#a-payout-revision-listener-that-stays-down-843)).

The cluster records its highest observed cumulative chain work. A node that is
still synchronizing, follows a lower-work tip, or disagrees at equal work cannot
advance accounting. Share commits are fenced by the current revision as well.
This prevents a lagging node from reversing another frontend's accepted blocks.
For manual regtest invalidation/reconsideration, extend the intended branch past
the previous work record before expecting the pool to resume; do not clear the
record to accommodate a lagging production node.

Keep PostgreSQL `fsync=on`, `full_page_writes=on`, and
`synchronous_commit=on`. A local durable commit protects against a coordinator
crash. Zero acknowledged-share loss on database-primary failure additionally
requires synchronous standby flush and a promotion policy restricted to a
standby containing acknowledged commits. An HA endpoint does not establish this
by itself. Test primary failure and client reconnection using the actual
replication, proxy, and storage configuration. From 3.1.3 the ledger's
connections set TCP keepalive and a 10 s TCP user timeout and ask the server for
the same (#886), so after an unclean primary loss whose fence leaves their
established connections silent, a frontend drops them within about 10 s and
reconnects through the moved writer endpoint. Restart a frontend in the cases
[the failover procedure's step 5](prism-ha-reference-architecture.md#promotion-fencing-and-the-stable-writer-endpoint)
names: still failing a minute after the move, behind a proxy that keeps its
connections open, or running 3.1.2 or earlier unless the move reset its
connections.

### Found blocks and the failover standby (#529)

Under asynchronous D3 a found block's candidate row and offer reservation can
be lost with the primary after the block was offered, leaving it on chain with
no ledger record. With `PRISM_OFFER_STANDBY_APPLICATION_NAME` set to the
dedicated failover standby's `application_name` (and `pg_monitor` granted to the
writer role), each frontend waits after the reservation commits, up to
`PRISM_OFFER_STANDBY_FLUSH_WAIT_MS` (default 250 ms), for that standby's
`flush_lsn` to cover the block's rows, then offers it. Shares are unaffected.
The wait never holds the block: when the standby is not connected, is still
behind at the bound, or its position cannot be read, the block is offered at
once or at the bound, and the frontend logs a WARN line whose message starts
`block offer standby wait unconfirmed`, with the fields `block` (the hash),
`standby`, `outcome` (`absent`, `lagging` or `failed`), `waited_us`, and
`lag_bytes` or `error`. A confirmed wait is logged at INFO with its `waited_us`.

`qbit_prism_block_offer_standby_wait_total{outcome}` counts every wait and
`PrismBlockOfferStandbyUnconfirmed` warns on any that did not confirm.
`self-check` refuses the setting when the writer role cannot read replication
positions or the name matches no single connected standby reporting its flush
position.

**After a failover, reconcile the logged hashes.** Collect every hash logged
`block offer standby wait unconfirmed` before the primary was lost, and follow
[promotion step 6](prism-ha-reference-architecture.md#promotion-fencing-and-the-stable-writer-endpoint):
a hash whose candidate survived on the promoted primary needs nothing; one with
no candidate that is not on the node's active chain lost only its reward; one
with no candidate that **is** on the active chain is an accounting-loss
reconciliation, because its coinbase paid balances the promoted ledger still
carries. `candidates recover` cannot land it: it refuses a hash with no
candidate row. The HA reference's
[found-block section](prism-ha-reference-architecture.md#found-blocks-a-bounded-standby-flush-before-the-offer-529)
has the measurements and the accepted-loss statement.

### Work from a lost replication gap (#619)

An asynchronous promotion can also lose the end of the share history that
work was read from: shares credited in the gap, after the standby's last
received WAL. The promoted sequence then hands their `share_seq` values out
again to other shares. Every frontend tags the work it prepares with the
writer timeline its window was read on (PostgreSQL increments it at every
promotion), and every check below revalidates on the primary that would hold
the result:

- **Refresh.** A changed timeline replaces published work at the next poll,
  even on an unchanged template, revision and balances. The rebuild is
  counted under `qbit_prism_refresh_seconds{trigger="writer_timeline"}` and
  logged as `refresh published` with `trigger=writer_timeline`.
- **Issuance and resume.** Work read on another timeline, or reconstructed
  from a stored record, is issued only while the primary holds its window's
  last row as the window's own row. Until the refresh rebuilds, a new session
  is sent no job: nothing is answered on the wire, and the session retries its
  build on its timer and at the next publication. The frontend logs `job
  preparation deferred` (or `job persistence deferred`) with `window_not_held:
  the work's window is not held by this primary after a writer timeline change
  (#619)`. A prepared record is never written back, by the repair or by
  `save_compact_prepared`, unless its window is held.
- **Found blocks.** The candidate enqueue, in the transaction that would write
  the candidate, refuses a block whose window this primary does not hold. The
  miner is answered `stale-job`, the share the proof carried is not credited,
  `qbit_prism_stale_job_rejections_total{cause="window_not_held"}` counts it
  and a WARN names the block: `block refused stale-job before its offer: this
  primary does not hold the window its coinbase pays, which a promotion lost or
  reissued (#619)`. Nothing is enqueued or offered. The ledger counts the
  refusal itself, so one that finishes after the miner's acknowledgement
  deadline is counted too; that miner was answered `ledger-outcome-unknown`.
  A block whose window replicated, including on work prepared before a planned
  switchover or on a job resumed after the promotion, lands as before.

**Precondition: synchronized database clocks.** The check compares the window's
last row with the window's anchor by time: the row must be accepted and issued
no later than the anchor. A share reissued after the promotion is stamped with
the promoted host's clock, so it fails the check only while that clock does not
lag the old primary's by more than the time from the last gap work to the first
reissued share, a few seconds. Keep every database host NTP-synchronized. If the
promoted host's clock lags further, a block on gap work can pass the check, be
offered, and end in `reconciliation` with a window digest mismatch, as before
#619; reconcile it as below.

A refused block is a lost reward, like a block found in the gap and never
offered. Record each WARN's hash with the failover's reconciliation. The design
note [`prism-async-promotion-gap-blocks.md`](prism-async-promotion-gap-blocks.md)
has the analysis and the options that were weighed.

**A candidate already in `reconciliation` after a promotion.** A block offered
before this check existed, or by a frontend still running an older release
during a rolling upgrade, can be on chain while its window is not held. Its
landing fails with a `last_error` that starts `window not held by this
primary` (older releases: `window range incomplete: … read 0`; under the clock
precondition above: a window digest mismatch). The row is retried read-only and never offered again, and
`abandon` refuses it, because it is not `pending`. Treat it as an
accounting-loss reconciliation, as
[promotion step 6](prism-ha-reference-architecture.md#promotion-fencing-and-the-stable-writer-endpoint)
does for a block on chain with no candidate:

1. Confirm the block is on the node's active chain (`getblockheader <hash>`,
   `confirmations` of at least 1) and record its coinbase.
2. Record the divergence. The coinbase paid the lost window and the as-issued
   prior balances, which the promoted ledger still carries, so the next
   landings pay those balances again, up to the block's positive as-issued
   float. The block's accruals (gross it carried for accounts below the payout
   floor) are never credited.
3. **With CTV settlement on,** the coinbase's covenant outputs can only be
   spent by fanout transactions built from the lost window, and there is no
   pool spend key. No tool rebuilds a fanout from exported rows today, and
   `candidates recover` cannot land a window the primary does not hold, so
   recovering those outputs needs engineering work; record the block for it.
   What the operator can do now is keep that recovery possible: do not
   rewind the fenced old primary, rebuild it from the new primary or start it
   as a writer until the window's rows (the candidate's
   `window_first_share_seq..window_last_share_seq`, on the old timeline) have
   been copied out of an isolated copy of its data directory. Without those
   rows the covenant amount stays unspendable.

SIGTERM closes listener admission and asks tasks to drain before the database
pool closes. The native server bounds shutdown drain to 30 seconds; unfinished
candidate/CTV intents remain in PostgreSQL and become reclaimable after their
claims expire. There is no legacy writer-lease release barrier. Observe each
frontend's health before restoring traffic after a restart.

Backups require the database, signing-key recovery material, and any unimported
external audit bodies/segments. Use independent base backups plus WAL archives
for point-in-time recovery; replication is not a replacement for backups.
Restore into isolation and verify share order, audit hashes, carry-forward
integrity, CTV state, and API reads before declaring recovery complete.

## One-way migration and isolated-restore reconciliation

Decision D5 in #260 chooses one-way native migration with forward repair. No
down-migrations are provided for native 002–010, including 006/007/008. Never
remove native guards to run a legacy writer. The publication-ordinal revert
refuses native schemas and names this recovery path. The data-loss boundary,
matching the [3.0.0 release notes](../doc/release-notes-3.0.0.md#migration-and-recovery-d5), is:

> Before the first native share is acknowledged, restore the complete
> pre-migration database and artifact backup and restart the pinned old image
> in isolation from the migrated database. After the first native share is
> acknowledged, restoring an older database loses those accepted records.
> Any rollback that discards acknowledged history requires an explicit
> accounting reconciliation and recovery decision; it is not an ordinary
> image rollback. Keep every native frontend stopped while performing an
> isolated restore/recovery operation against its replacement database.

1. **Preconditions and stop boundary.** Pin the source/native image digests and
   retain keys, configuration, database backups/WAL and every external audit
   body/segment. Before an actual cutover, drain legacy candidates with the
   supported source release as described in the [migration guide](prism-rust-migration.md#supported-2xx-source-schemas).
   Stop all Python/native frontends, public services and CTV/candidate workers;
   block their access to the isolated restore. Keep the latest database intact.
   Treat an unknown first-ACK boundary as post-ACK. Lost replies and background
   settlement can leave committed work even before a successful native ACK.
2. **Numbered pre-migration canonical backfill rehearsal.** Restore a source
   copy and artifact backup in isolation, then run native `migrate` and
   `import-audits --root /var/lib/qbit-prism/audit` there. This is the native
   canonical backfill: it reconstructs bytes from recoverable inline or
   external bodies when the sidecar never existed, preserving the published
   SHA and verifying the trusted ledger key and coinbase. Require zero
   `missing_stored_bodies` and `missing_canonical_bytes` before migrating the
   real source. A corrupt present sidecar fails closed. Restore missing
   evidence and rerun import; do not invent replacement history. This uses
   the native equivalent and does not run the `2.x.x` command blocked by
   #174/#176. Record timings and history size; use a production-sized copy.
3. **Save and compare exact accounting evidence.** Configure protected libpq
   services `prism-source`, `prism-current` and `prism-restore` for distinct
   databases with the correct ledger `search_path`. With the source drained:

   ```sh
   umask 077
   PGSERVICE=prism-source pg_dump --format=custom --file=pre-native.dump
   PGSERVICE=prism-source psql -XqAt -v ON_ERROR_STOP=1 -v FETCH_COUNT=10000 \
     -f scripts/prism-recovery-evidence.sql > source.rows.jsonl
   python3 scripts/prism-recovery-evidence.py source.rows.jsonl > source.summary.json
   ```

   The [exact SQL](../scripts/prism-recovery-evidence.sql) exports ordered share
   rows, block/publication order, audit SHAs, payouts, carry rows, candidate and
   CTV state in one read-only snapshot. It leaves out migration 027's
   `origin_node`, a row's provenance in a 3.1 dual-writer pair, so a `2.x.x`
   source and its migrated copy export the same rows. The [streaming summarizer](../scripts/prism-recovery-evidence.py)
   records counts and digests and reproduces the legacy `audit_head_sha256`;
   compare that head to the mirrored pre-cutover report. It refuses incomplete
   exports and carry mismatches/drift. It checks legacy carry rows per payout
   program (#708): a finding of `2.x.x`'s per-label rule that the program's
   chain clears is named in a `note:` on stderr and left out of the summary.
   Require `unfinished_candidates` zero. Protect the evidence as accounting
   data and budget disk for the share export.
   `FETCH_COUNT` makes psql print rows in batches instead of buffering each whole
   result, which took 63 GB and was OOM-killed at 65.9M shares (#705). The script
   defaults it to 10000 since #705; the flag covers copies from before that.

   The serial export took 85 minutes at 65.9M shares (#712). The
   [parallel export](../scripts/prism-recovery-evidence-parallel.py) prints the
   same rows byte for byte, so the summaries and every `cmp` in this runbook are
   unchanged. It can replace the `psql` line of any export here:

   ```sh
   umask 077
   PGSERVICE=prism-source python3 scripts/prism-recovery-evidence-parallel.py \
     --jobs 8 > source.rows.jsonl
   ```

   A coordinator session runs the script's checks and exports its snapshot.
   `--jobs` sessions import that snapshot. They export the shares in
   `share_seq` ranges, the share hashes in header-hash ranges, and the other
   kinds as the script does. Each range's sort may use `--work-mem` (default
   256MB) before it spills to disk. Size `--jobs` to the database host's idle
   cores; the export opens one connection more. No session may prompt for a
   password, so keep it in the service's password file. Parts wait in
   `--work-dir` (default: the current directory) until they can be printed in
   order, so budget the export's size there as well. If any session fails,
   the output has no completion marker, so the summarizer refuses it. On a
   6M-share copy (4.6 GB of rows, a shared 16-core host), 8 jobs took 24 s
   against 115 s serially on the `2.x.x` source, and 12 s against 57 s once
   migrated.

   The summarizer parses in parallel as well: `--jobs` worker processes
   (default: the CPU count, at most 8) parse and canonicalize newline-aligned
   ranges of the rows, and one process applies every check in file order. Its
   summary, notes and refusals are those of `--jobs 1`, the serial summarizer,
   byte for byte. From a range a worker cannot read as a text-mode read does
   (invalid UTF-8, a read error) on, it reads the rows serially from the start,
   so even a decoding error is the serial one. Size `--jobs` to the host's
   idle cores. The serial pass ran at about 29 MB/s on the 65.9M-share restore
   (about 80 GB, so about 45 minutes). On 3.25 GB of share and header rows on
   a 16-core host, 8 jobs took 5.7 s against 36 s serially, and 12 jobs 4.4 s.
4. **Exercise the isolated pre-ACK restore.** Provision a separate empty
   database with compatible PostgreSQL, roles and extensions. Restore the full
   database and artifact backup, never over the current database:

   ```sh
   pg_restore --exit-on-error --single-transaction \
     --dbname='service=prism-restore' pre-native.dump
   PGSERVICE=prism-restore psql -XqAt -v ON_ERROR_STOP=1 -v FETCH_COUNT=10000 \
     -f scripts/prism-recovery-evidence.sql > restored.rows.jsonl
   python3 scripts/prism-recovery-evidence.py restored.rows.jsonl > restored.summary.json
   cmp source.summary.json restored.summary.json
   ```

   Only exact equality permits testing the pinned old image on the isolated
   legacy database, with mining and broadcasting disabled. Stop it again before
   migrating the restore. For a post-ACK incident, continue to step 6 even if
   this pre-migration comparison passes.
5. **Repair forward and enforce import.** Verify `PRISM_DATABASE_URL` targets
   the isolated restore and set the original trusted
   `PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX`; no signing seed is needed for import.
   Run `time qbit-prism-server migrate --offline-indexes` then
   `time qbit-prism-server import-audits --root /var/lib/qbit-prism/audit`.
   Nothing else runs against the isolated restore, so `--offline-indexes`
   builds 013's, 024's and 031's indexes with a plain `CREATE INDEX`
   ([migration 013](prism-rust-migration.md#migration-013-the-share-ledger-index-trim-applied-online)).
   With a release before 3.1.1, if import stops on a legacy body with
   `audit body ref hash mismatch` because a range's shares carry non-ASCII
   text,
   [prove it and write its sidecar](prism-rust-migration.md#legacy-bodies-whose-range-digests-use-pythons-escaped-json-709),
   then rerun import; 3.1.1's import verifies such a body as it is. Repeat
   the export as
   `migrated.rows.jsonl`/`migrated.summary.json` and require
   `cmp source.summary.json migrated.summary.json` to pass. Both import
   completeness counts must be zero. Native snapshot-backed audits count as
   canonical available without duplicating their share window as stored bytes.
   Availability counts do not replace digest/signature verification. Run
   `backfill-ctv` only after this comparison and explain any intentional CTV
   repair delta in later evidence. With `migrate --defer-share-hashes`, the
   migrated summary marks `share_hashes` deferred: compare every other record
   with `jq 'del(.records.share_hashes)'` on both summaries, and the share
   hashes once
   [`backfill-share-hashes` has recorded 2 after go-live](#finish-a-deferred-share-hash-backfill-after-go-live)
   ([Recovery evidence while the backfill is pending](prism-rust-migration.md#recovery-evidence-while-the-backfill-is-pending)).
6. **Reconcile all post-ACK differences.** Export `prism-current` using the same
   SQL to `current.rows.jsonl`/`current.summary.json`. Compare against the
   restored summary and inspect the ordered rows for every changed digest.
   Run these queries against current state, supplying the source summary's
   integer `last_share_seq` as the psql variable `source_last_share_seq`:

   ```sql
   SELECT share_seq, share_id, miner_id, share_difficulty, credit_policy
   FROM qbit_share_ledger
   WHERE accepted AND share_seq > :source_last_share_seq ORDER BY share_seq;
   SELECT state, count(*) FROM qbit_block_candidate_outbox GROUP BY state ORDER BY state;
   SELECT qbit_carry_forward_integrity_report();
   ```

   A native share tail is accepted history the older restore would lose. Also
   reconcile block states, the carry head/balances, payouts and CTV broadcasts
   against chain evidence; share counts alone are insufficient. Preserve the
   current database and prefer forward repair with a compatible native image.
   Any plan discarding acknowledged history requires an explicit accounting
   owner's recovery decision. Do not copy rows ad hoc into the legacy schema.
7. **Verify service and record the rehearsal.** Sample exact canonical artifact
   bytes/SHA/ETag through the isolated public API, then repeat through the actual
   public edge after cutover. Use the exact `curl`, `shasum`, and ETag commands
   in [recovery step 5](prism-rust-migration.md#recovery-and-rollback); require no
   missing-canonical fallback header. Include old history, sidecar-only and
   reconstructed imports. Resolve stale missing edge cache entries before
   admission. Run production `self-check` with the intended services available;
   its JSON must show zero audit-completeness and integrity failures and its
   exit status must be zero. Lab mode reports incomplete audits without making
   that condition fatal; production mode refuses them. Retain every duration,
   row count, comparison, artifact sample and image digest. #291 rehearses this
   on production-sized history and retains the exact data-loss boundary when
   completing the 3.0.0 release notes before approving rollout.

## Finish a deferred share-hash backfill after go-live

`qbit-prism-server migrate --defer-share-hashes` takes migration 2's
share-hash backfill out of the cutover's outage: it maps the legacy shares
within 1,000 template heights of the tip, permits serving at
`share_hash_backfill_pending = 2`, and leaves the rest of the legacy ledger
unmapped
([Serving with the backfill pending](prism-rust-migration.md#serving-with-the-backfill-pending-fence-2)).
Until the rest is mapped and 2 recorded, `self-check` warns, and
`share-archive restore`, and `detach` and `drop` of every partition, refuse:
archiving waits for 2 (`plan`, `seal`, `archive` and `verify` are
unaffected). Finish it once frontends serve, at a time of ordinary load.

1. **Check the state.** `self-check` reports `share_hash_backfill` with
   `"state": "pending"`, `fence` 2, the cursor (`next_seq`, `end_seq`,
   `remaining_seqs`) and the recent range. `"state": "unknown"` means it
   could not read the backfill: the `error` says why. Without the field there
   is nothing to do.
2. **Choose the throttle.** The defaults suit a primary taking up to a few
   hundred shares a second: batches of at most 5,000 `share_seq`, each
   statement cancelled after 2 s and retried at half its size, and a rest as
   long as each batch took. While a frontend before 3.1.1 serves the
   database, every native share it appends updates the cluster row inside
   `ORDER_LOCK`, and a snapshot held on the primary keeps that row's dead
   versions, so `ORDER_LOCK` saturates after 18 to 20 seconds of held horizon
   at about 400 shares a second (#738). From 3.1.1 an append no longer updates
   the row (#801), but the backfill can't tell which releases serve, so it keeps
   the bound as a conservative choice: each of its statements, its
   double-credit check's and its record's included, runs in a transaction of
   its own and is cancelled at the statement timeout, which is at most 5 s.
   A statement the timeout cancelled is told from one an administrator
   cancelled with `pg_cancel_backend`, which stops the run, by its SQLSTATE,
   57014, and by having run the timeout, all but a tenth of slack for the
   server's clock, never by PostgreSQL's message,
   so a server whose `lc_messages` is not English halves and retries the
   same way (#824).
   If even the smallest batch times out, rerun with a smaller `--max-batch`
   first, and only then a larger `--statement-timeout-ms`. Lower `--duty-cycle` (down to 0.01) to
   spare the primary more; the run takes longer in proportion.
3. **Run it** where it survives a disconnect, with the cutover's
   `PRISM_DATABASE_URL`:

   ```sh
   RUST_LOG=info qbit-prism-server backfill-share-hashes \
     --max-batch 5000 --statement-timeout-ms 2000 --duty-cycle 0.5 \
     2>backfill-share-hashes.log
   ```

   At the defaults expect about 5,500 `share_seq` a second at the measured
   cost per row, three to four hours for 65.9M shares. A `migrate` started
   meanwhile waits for it on the runners' lock: run none.
4. **Watch it.**
   - `share-hash backfill progress` every ten seconds in its log: `next_seq`,
     `end_seq`, `mapped`, `percent`, `seqs_per_second` and `remaining_s`.
   - The cursor, from any session:
     `SELECT next_seq, end_seq, updated_at FROM qbit_prism_share_hash_backfill;`
   - On the primary, `qbit_prism_database_order_lock_hold_seconds{holder="append"}`
     and the percentiles of `qbit_prism_share_ack_seconds{result="accepted"}`,
     against the same hour without it, and the run's own backend in
     `pg_stat_activity`: its `xact_start` within a few seconds of now, and its
     `backend_xmin` moving on with every batch, the attempts to record 2
     included.
   - If `ORDER_LOCK` holds or share acknowledgements climb, stop it (Ctrl-C or
     SIGTERM). Each batch committed with the cursor, so only the batch in
     flight is lost. Run it again later, or with a lower `--duty-cycle`; it
     resumes at `next_seq`.
5. **It ends** by checking every native share for a header an accepted legacy
   share holds, throttled the same way, and recording 2 in one short
   transaction. That transaction waits at most 2 s for the migration lock or
   the cursor table's lock, and is tried again after a backoff for about ten
   minutes; a refusal that something held either through every attempt leaves
   2 unrecorded, and a rerun once it is released goes straight to the check
   and the record. An attempt that recorded 2 but lost its reply ends the run
   as a success: the run reads that 2 is recorded before it would try again,
   on a fresh connection if the attempt's own one was lost. If the lost
   connection shows 2 unrecorded when checked, the run stops, as the runners'
   lock went with that connection: run it again. A COMMIT still in flight
   there, waiting for a synchronous standby say, can land moments later, and
   the rerun then finds 2 recorded; otherwise it records 2.
   A run that records 2 prints one JSON object with `"recorded": true`. A
   rerun on a database whose backfill finished already prints
   `"already_complete": true` and succeeds. If it refuses with `native share <id> ...
   repeats header <h> ... so that header was credited twice`, frontends may
   keep serving: report the double credit and reconcile it before anything
   records 2, and never record 2 by hand. Its other refusals are in
   [the refusal table](prism-rust-migration.md#serving-with-the-backfill-pending-fence-2).
6. **Afterwards** `self-check` no longer reports the field, the archive steps
   work again, and the share hashes can be compared with the source's
   ([Recovery evidence while the backfill is pending](prism-rust-migration.md#recovery-evidence-while-the-backfill-is-pending)),
   on a standby with replay paused, never on the primary.

Plain `qbit-prism-server migrate` at fence 2 runs the same backfill at the
default throttle, after any other pending migration.

## Share ledger indexes

`qbit_share_ledger` is append-only and every insert maintains every index,
so an index nobody scans, or INCLUDE payload nobody reads, is write
amplification without a reader. Migration 013 (#153) trimmed the secondary
indexes to the native query set below. The table is what to check against
before adding an index or a query that reads the ledger.

Migration 017 (#144) changed where that set lives, not what is in it. The
ledger is a partitioned table now, so the parent carries the primary key and
the four secondary indexes as partitioned indexes and every leaf carries one
index of its own for each of them, adopted from the release table for
`qbit_share_ledger_p0` and created with the partition for every cell after it.
The definitions below are the parent's; `pg_stat_user_indexes` reports the
leaves, one row per partition per index, and that is where sizes and scan
counts are read. Each leaf's indexes are cache-resident while the partition is
hot and are never touched again once it is not.

The one index that could not survive the conversion is the global
`UNIQUE (share_id)`: a unique index on a partitioned table must include the
partition key, and `share_id` is not it.
`qbit_share_ledger_share_id_key` is now the leaf index
`qbit_share_ledger_p0_share_id_key`, and every partition created afterwards
gets its own `<partition>_share_id_key` from
`qbit_prism_share_partition_create`. The authority on `share_id` uniqueness
across the whole ledger is `qbit_prism_share_hashes`, which the native append
already wrote one row of per share, in the same transaction as the ledger row,
keyed by the header hash with `UNIQUE (share_id)`. It is not partitioned, its
rows are never removed, it stays O(1) per share, and the append path consults
it first: a header hash it holds under the same `share_id` is an exact replay,
under another `share_id` it is the cross-identity duplicate refused as before,
and a header hash it does not hold is a new share.

| Index | Definition | Native readers | Plan |
| --- | --- | --- | --- |
| `qbit_share_ledger_pkey` | `(share_seq)` | every `share_seq` walk that projects share rows: the payout page walk of `snapshot`, the audit range reads, `qbit_prism_window`'s ranking pass, the rollup batch in `rollups.sql`, the latest-share probe | index scan, then the heap for the projected columns |
| `<partition>_share_id_key` | `(share_id)`, unique, one per leaf, no partitioned parent | the replay comparison in the append path, the block-only reconciliation probes, the vardiff evidence lookup, `share_accepted_at_ms` | index scan on the leaves a bounded probe leaves after pruning |
| `qbit_share_ledger_accepted_seq_walk_idx` (013) | `(share_seq DESC) INCLUDE (job_issued_at, accepted_at, share_difficulty) WHERE accepted` | `qbit_prism_window`'s newest-first page walk (pool snapshot, reward leaderboard), the landing durable-range count under the settlement lock, `max(share_seq)`, the rollup boundary and tail passes | index-only |
| `qbit_share_ledger_accepted_recent_idx` | `(accepted_at DESC) INCLUDE (share_difficulty, miner_id, share_seq) WHERE accepted` | pool hashrate series, leaderboard window, pool snapshot rollups, the miner summary's pool figure, evidence counts | index-only |
| `qbit_share_ledger_accepted_miner_history_idx` (013) | `(miner_id, accepted_at DESC) INCLUDE (share_difficulty, share_seq, share_id) WHERE accepted` | miner share summary, worker rows (`share_id` carries the worker name), miner hashrate series and rollups (`share_seq` against the watermark) | index-only |
| `qbit_share_ledger_accepted_block_suffix_idx` | `((lower(right(share_id, 64))), accepted_at DESC, share_seq DESC) INCLUDE (miner_id, share_difficulty, network_difficulty) WHERE accepted AND length(share_id) >= 65` | the block-solver lookup in blocks, leaderboard, reward leaderboard and pool snapshot | index scan, one row per block |
| `qbit_share_ledger_origin_seq_idx` (031) | `(origin_node, share_seq)` | the 3.1 dual writer only: the peer sync's share pull (the other node's rows after its cursor, in `share_seq` order) and the window cut (this node's newest share, under `ORDER_LOCK`) | index scan within one node, bounded by the cursor or a backward probe |

Migration 031 (CONTRACT D-14) builds its index online, but not as 013 built
its own: PostgreSQL cannot build an index of a partitioned table
`CONCURRENTLY`. `migrate` builds one leaf per partition with
`CREATE INDEX CONCURRENTLY`, named `<partition>_origin_seq_idx` as every
later partition names its own, then creates the index `ON ONLY` the parent and
attaches each leaf, catalog work whose locks it takes with a 2 s lock timeout
and retries, and records 31 once PostgreSQL has marked the index valid. No
`share-archive` command runs while it builds. The
[migration guide](prism-rust-migration.md#migration-031-the-share-ledgers-origin-index-applied-online)
describes the run, its refusals and how it resumes.

Dropped by 013, with no native reader:

- `qbit_share_ledger_accepted_seq_window_idx`, `share_seq DESC` with seven
  INCLUDE columns. Every `share_seq` walk was planned on the primary key, so
  the payload never earned an index-only read; the narrow replacement is the
  one the planner takes.
- `qbit_share_ledger_accepted_miner_recent_idx`: its `payout_order_key`
  INCLUDE had no reader.
- `qbit_share_ledger_accepted_window_idx`, `(job_issued_at, share_seq DESC)`:
  `job_issued_at` is only ever a filter on a `share_seq` walk.
- `qbit_share_ledger_template_height_idx`: no native query filters on
  `template_height`. `qbit_shares_since_template_height`, the 001 operator
  replay function, is its only caller and now reads the primary key with a
  filter; if a native consumer appears, restoring it is one
  `CREATE INDEX CONCURRENTLY ... ON qbit_share_ledger (template_height, share_seq) WHERE accepted`.

`WHERE accepted` stays on every partial index. The native writers only
insert accepted rows, but every reader excludes rejected rows by contract
(the window and rollup tests write `accepted = false` rows to prove it), and
the predicate is what lets the frozen `qbit_prism_window` walk stay
index-only without carrying the column.

**The probe floor rule for any new `share_id` query.** A `share_id` lookup
with no `share_seq` bound has to descend one leaf index per attached
partition, because uniqueness is per leaf and the executor cannot prune on a
column that is not the partition key. Every native `share_id` read of the
ledger therefore carries
`share_seq >= qbit_prism_share_probe_floor()`, a `STABLE` function that
returns the lower bound of the attached partition two below the one the next
`share_seq` lands in, read from `qbit_prism_share_partitions`, so PostgreSQL
prunes to at most three leaves holding rows (plus the empty lead) at executor
start, whatever width each partition was created with. The proof is
`Subplans Removed` in the plan of the query. Carry the same bound in any new query that looks a
share up by `share_id`; if the question is only whether a header was ever
credited, read `qbit_prism_share_hashes` instead and do not touch the ledger
at all. An unbounded probe stays correct and gets slower with every partition:
the design spike measured 31 buffers against 8.

The one place that still probes without the bound is the append path's replay
comparison, and only on a miss: when `qbit_prism_share_hashes` says the header
was credited under this `share_id` but the bounded probe does not find the row,
the append probes once more without the bound, so a replay of any online row is
still compared field by field. A row that has left the online ledger cannot be
compared and is refused as the duplicate it is
(`duplicate-share: header already credited globally, and its share is
archived`). The coordinator's replays are seconds old, so that refusal is
unreachable in practice and safe if reached.

One invariant this leaves is worth stating plainly. A row inserted around the
append path, by a direct `INSERT` from an operator or a harness, with a
`share_id` already present in another partition is not refused by PostgreSQL.
The native writers cannot create one; `share-archive plan` and the archive
verification report any `share_id` present in more than one attached leaf.

Known full scan: the boundary and tail passes of
`dashboard_hashrate_rollups.sql` bound `accepted_at` through CTE values the
planner cannot estimate, so each is a full index-only scan (of
`accepted_seq_walk_idx` after 013, of `accepted_recent_idx` before it). That
predates 013 and is a query change, not an index change.

### Measuring the trim on production

Run these on the production database after 013 and before scheduling #144,
in this order. The `ANALYZE` comes first: the statistics captured for #144
were hundreds of times below the row count, and every plan is provisional
until they are current.

```sql
ANALYZE qbit_share_ledger;

-- Statistics after the ANALYZE, against the real row count.
SELECT c.reltuples::bigint, s.n_live_tup, (SELECT count(*) FROM qbit_share_ledger) AS rows
FROM pg_class c JOIN pg_stat_user_tables s ON s.relid = c.oid
WHERE c.relname = 'qbit_share_ledger';

-- Whether vacuum has run, so the visibility map is set and index-only scans
-- do not fall back to the heap; stats_reset bounds the scan counts below.
SELECT s.last_vacuum, s.last_autovacuum, s.last_analyze, s.last_autoanalyze,
       s.n_tup_ins, s.n_dead_tup, age(c.relfrozenxid) AS frozen_age,
       pg_postmaster_start_time(), d.stats_reset
FROM pg_stat_user_tables s JOIN pg_class c ON c.oid = s.relid
JOIN pg_stat_database d ON d.datname = current_database()
WHERE s.relname = 'qbit_share_ledger';

-- Every index with its size and scan count; a zero-scan index has had no
-- reader since stats_reset.
SELECT indexrelname, pg_size_pretty(pg_relation_size(indexrelid)) AS size,
       idx_scan, idx_tup_read, idx_tup_fetch
FROM pg_stat_user_indexes WHERE relname = 'qbit_share_ledger'
ORDER BY pg_relation_size(indexrelid) DESC;

-- The gate: the payout page walk as the pool snapshot runs it, with the
-- network difficulty of the moment. "Heap Fetches" near zero on
-- qbit_share_ledger_accepted_seq_walk_idx means the covering index earns
-- index-only reads; large Heap Fetches mean the visibility map is cold
-- (VACUUM qbit_share_ledger, then run it again).
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*), sum(counted_difficulty)
FROM qbit_prism_window(clock_timestamp(), (<network difficulty> * 8)::numeric);
```

Record the index sizes before and after 013, the scan counts, the
`Heap Fetches` lines of the page walk, and the share acknowledgement latency
histogram from `/metrics` before and after, in #153 and #144.

## Share ledger partitions and retention

Nothing ever left `qbit_share_ledger`, and everything that touches it paid for
that: every insert maintained the primary key, a global `UNIQUE (share_id)` and
four secondary indexes at ever-growing depth, and vacuum, base backups, restore
drills and cache hit rates all degraded with the lifetime share count. What
reads the table is narrow. The payout window reads the newest slice bounded by
difficulty, the audit of a landed block reads its own range, the dashboard
aggregates cover at most the last 24 hours, and a handful of probes by
`share_id` run seconds after the share was written. Since #267 a landed block's
audit is rebuilt from the ledger at read time rather than stored, so no aged
share row is needed online except by the audits that still depend on it.

Migration 017 (#144) gives the ledger a shape whole partitions can leave from,
and decision D6 of #260 says when one may: shares are immutable and are never
deleted, and
retention is detach-and-archive of a whole partition after the audits that
depend on it have been sealed. This section is the operator procedure. The
reasoning, the reader inventory and the archive format specification are in
[the design record](prism-share-ledger-partitioning.md), and the conversion
itself is in
[the migration guide](prism-rust-migration.md#migration-017-the-share-ledger-partition-conversion-applied-online).

### The layout

The ledger is `RANGE (share_seq)`. `share_seq` is the routing key every ordered
read already carries, a `bigserial` routing key cannot fail, and
`PRIMARY KEY (share_seq)` survives on the parent. There is no DEFAULT
partition: a missing partition would otherwise silently collect rows that a
later ATTACH would have to move.

Partitions are cells of a grid. Each new one is `partition_rows` wide and
starts where the highest attached one ends, so with the width unchanged cell k
covers `[k*rows, (k+1)*rows)`; `rows` is `partition_rows` in
`qbit_prism_share_partitioning`. The default is 2^24 = 16,777,216 rows, about
7.5 GB of heap plus about 20 GB of indexes at the production row shape, five
days at 39 shares per second and nine hours at 500. Names are
`qbit_share_ledger_p<n>`, n one above the highest number the catalog has ever
recorded in any state (`qbit_prism_share_partition_next_number()`): a name is
never reused, and never derived from the width. Changing the width affects
partitions created afterwards only; bounds already attached stay as they are,
and the next partition starts at the last bound with the new width. The
probe floor (`qbit_prism_share_probe_floor()`, below) is read from the
attached bounds, not from the width, so raising the width does not widen the
probes over the narrower partitions still attached. The
release table becomes `qbit_share_ledger_p0`, `[MINVALUE, bound)`, and spans
as many cells as it needs.

Two catalog tables record the settings and what happened to each partition.
PostgreSQL's `pg_inherits` remains the authority on what is attached and with
which bounds; the catalog adds what happened to a partition after it left, and
every `share-archive` command cross-checks the two.

`qbit_prism_share_partitioning`, one row:

| Column | Meaning |
| --- | --- |
| `singleton` | always true, the primary key of the one row |
| `partition_rows` | the grid width in rows (default 16,777,216, accepted range 1,048,576 to 1,073,741,824) |
| `lead_partitions` | how many empty partitions to keep attached ahead of the sequence (default 4, accepted range 1 to 64) |
| `conversion_bound` | the exclusive upper bound chosen for the release table when 017 prepared the conversion |
| `converted_at` | when the swap completed; NULL until then, and the maintenance function does nothing while it is NULL |
| `updated_at` | when this row last changed |

`qbit_prism_share_partitions`, one row per partition:

| Column | Meaning |
| --- | --- |
| `partition_name` | the relation name, the primary key |
| `lower_seq`, `upper_seq` | the recorded bounds; `lower_seq` is NULL for MINVALUE, which only `qbit_share_ledger_p0` has |
| `state` | `attached`, `detached` or `dropped` |
| `attached_at` | when the partition joined the ledger |
| `sealed_at` | when the last audit row depending on this partition got its stored canonical bytes |
| `archive_uri`, `archive_manifest_sha256` | where the archive was written and the SHA-256 of its manifest |
| `archive_rows`, `archive_rows_sha256` | the row count in the archive and the SHA-256 of the uncompressed row stream |
| `archived_at`, `archive_verified_at` | when the archive was written and when it was last re-read and compared |
| `detached_at`, `dropped_at` | when the partition left the ledger and when its relation was dropped |

The table's own CHECK constraints hold the lifecycle: an archive URI implies a
manifest digest and an `archived_at`, a verification implies an archive, a
`detached` state implies `detached_at`, a `dropped` state implies both
timestamps, and any state other than `attached` implies
`archive_verified_at IS NOT NULL`. A partition cannot be recorded as having
left without having been archived and verified first.

### Lead partitions

`qbit_prism_share_partition_ensure()` keeps `lead_partitions` empty partitions
attached above the next `share_seq`, about 67 M rows of headroom at the
defaults. Every instance calls it at startup and then every
`PRISM_SHARE_PARTITION_ENSURE_INTERVAL_SECONDS`, default 60. The call takes
an advisory lock of its own, class 1347571027 (0x50524D53) with the schema as
the second key, which the conversion to partitions takes too, so it is
serialized per schema, two frontends never race on one partition name, and no
partition is created while a conversion is swapping the table. It is not the
online migration runner's lock class (0x50524953), so the two do not
serialize each other through it. It creates
nothing when the lead is intact and returns the number it created.

A new partition is a standalone table `LIKE` the parent with a validated bound
`CHECK`, its own `UNIQUE (share_id)` and the immutability trigger, and is then
attached. The attach takes only SHARE UPDATE EXCLUSIVE on the parent: appends
and reads continue. A name already held by any relation is refused and never
adopted:

```
refusing to create share ledger partition qbit_share_ledger_p7: a relation already holds that name
```

Should an insert ever find no partition for its `share_seq`, PostgreSQL
refuses it with SQLSTATE 23514 and the append path runs `ensure` once and
retries the share, so a lead that ran out costs one retry rather than a lost
share. The append recognises that refusal by PostgreSQL's English message, `no
partition of relation`: on a server whose `lc_messages` is not English it
does not retry, and the share fails as on any other ledger error (#883).
That is the recovery, not the plan: if it is reached, the ensure task is
not running on any instance, or the lead is too small for the share rate.
Alert on the distance between the highest attached `upper_seq` and
`qbit_prism_share_next_seq()`, and raise `lead_partitions` rather than relying
on the retry:

```sql
SELECT (SELECT max(upper_seq) FROM qbit_prism_share_partitions WHERE state = 'attached')
         - qbit_prism_share_next_seq() AS lead_rows,
       (SELECT lead_partitions * partition_rows FROM qbit_prism_share_partitioning WHERE singleton) AS target_rows;
```

### The online horizon

A share row stays online while any of these holds. All five are properties of a
whole partition, `share-archive plan` checks each one and names its blocker,
and a partition leaves only when all five clear.

1. **It can still be in a payout window.** Its `share_seq` is at or above the
   floor of the current window taken at four times the requested weight,
   `qbit_prism_window(clock_timestamp(), 8 * D * 4)` with D the network
   difficulty the operator supplies, so a difficulty rise of up to 4x between
   two retention runs cannot reach into archived history.
2. **It is younger than the retention age**, 30 days by default. The longest
   dashboard read of raw rows is 24 hours, so this covers every one of them
   with margin.
3. **The hashrate rollup watermark has not reached its newest row.** While
   `qbit_hashrate_rollup_progress` is behind the partition's newest committed
   `share_seq`, or the share sequence has not yet passed the partition's upper
   bound, the permanent rollup tables do not yet hold its whole contribution.
   The mark is the newest row, not the bound: the sweep advances only to rows
   that committed, and a `share_seq` an append drew and rolled back is never
   folded. On a 3.1 dual writer the safe peer mark must also have passed the
   partition, since the peer's rows can still land in it until then (see
   "The peer sync").
4. **A landed block's audit still depends on it**, that is, an audit row whose
   share snapshot intersects the partition and that has no stored
   `canonical_audit_bytes`. Sealing clears this condition.
5. **An unfinished block candidate references it, or it holds a deferred share
   that can still be credited again.** A candidate counts while it is
   unfinished and names a `share_id` in the partition or reads its payout
   window from it. A deferred share (a found block's solving share, credited
   only when the block confirms) is credited again by every later
   confirmation of its block, and that repeat credit needs the share's row
   online: once the row is archived the confirmation fails on every retry
   (see the design record's
   [Deferred shares and the fifth rule](prism-share-ledger-partitioning.md#deferred-shares-and-the-fifth-rule)).
   So since 3.1.2 a deferred share pins its partition until its block is
   `confirmed` and `mature` on this node **and** its candidate is `submitted`,
   `abandoned` or `orphaned`; a mature block's share no longer pins it once
   its candidate has settled. Each node judges its own deferred shares: they
   are never copied between the two nodes of a dual writer. `plan` names the
   blocks behind each case, five and then `and <n> more`, and says what to
   wait for:

   - `<n> deferred share(s) belong to block candidates that are still unfinished (<blocks>): finishing a candidate credits its share again, which needs the share's row online, so let the outbox settle each one as submitted, abandoned or orphaned, or land a stuck one with candidates recover`
   - `<n> deferred share(s) belong to blocks that are not yet mature (<blocks>): a reorganisation can still take such a block out and bring it back, which credits its share again, so wait until the reorg reconciler marks each one mature`
   - `<n> deferred share(s) belong to immature blocks that are off the active chain (<blocks>): a reorganisation that brings one back credits its share again, so each pins the partition until its block returns and matures; no command releases it`
   - `<n> deferred share(s) belong to blocks with no qbit_pool_blocks row on this node (<blocks>): a later landing or adoption of such a block credits its share, so whether it can be credited again is unknown; find out why the block never landed here before this partition leaves`
   - `<n> deferred share(s) belong to a candidate or block in a state this rule does not recognise (<block> (candidate <state>, block <chain state> and <maturity state>), ...), so whether they can be credited again is unknown; investigate them before this partition leaves`

   - `<n> pool block(s) have no solver stored, and their solving share is in this partition (<blocks>): the blocks page and both leaderboards read the solver from here until it is stored, so run share-archive seal <partition>, which stores it`

   The last part is the block's solver, not its deferred share: a block that
   landed before its solving share was credited (every deferred-share block)
   has no `solver_*` columns, and the dashboards read its solver from the
   attached ledger until they are written, so the partition holding that
   share stays until `seal` stores it. On a dual writer each node stores its
   own, since the peer sync never updates a block row it copied.

   The first three deferred-share parts and the solver part are `blocked`;
   the other two are `unknown`, never `clear`.
   Beside a blocked part, or an unfinished candidate, the condition is
   `blocked`, and an unknown part still says so in its own words.
   The unfinished-candidate part keeps its wording, `<n> unfinished block
   candidate(s) name a share_id in this partition or read their payout window
   from it; let the outbox finish or reconcile it first`, and the parts are
   joined with `; `. When the condition clears, it counts the deferred shares
   it no longer pins on: `no unfinished block candidates name a share_id in
   this partition or read their payout window from it, no deferred share in
   it can be credited again, and every pool block whose solving share is
   in it has its solver stored (<n> deferred share(s) in it belong to mature
   blocks whose candidates are settled)`. Once the partition is sealed,
   archived and verified (before that, `detach` names the missing step
   first), `detach` refuses with the same text, for example:

   ```
   refusing to detach qbit_share_ledger_p0: pending_references: 1 deferred share(s) belong to blocks that are not yet mature (<block hash>): a reorganisation can still take such a block out and bring it back, which credits its share again, so wait until the reorg reconciler marks each one mature. Clear each with share-archive plan and run it again; there is no override
   ```

   A confirmed block matures on its own once the active tip is 1000 blocks
   above it; a `prepared` one is confirmed by the reconciler first. Never delete a row from `qbit_prism_deferred_shares` to clear
   this condition: the row is what a later confirmation credits from.

### Sealing, per D6

Before a partition is detached, every audit row whose snapshot intersects it is
sealed: the canonical artifact is rebuilt from the still-online shares, its
digest is checked against the advertised `audit_bundle_sha256`, and the bytes
are stored in `canonical_audit_bytes`, exactly as imported legacy audits are
stored since #325. The block then keeps serving under its advertised digest
after its shares are gone, through the artifact route, the audit bundle route
and the operator tools alike, because readers prefer stored bytes over
reconstruction whatever the row's shape.

The price is the artifact size back per archived block, about 111 MB
uncompressed at 100,000 shares, TOAST-compressed in the column. The
alternative, pinning every landed block's window online forever, would have
left cost scaling with blocks found, which is what this work exists to stop.
Sealing is idempotent and can run ahead of any detach, so run it early and
keep it out of the critical path of the detach.

Two documented reader changes follow from a detach, and both are intended:

- A miner's `last_share_at` in the miner share summary is the newest share
  within the online horizon, so a miner whose last share is older than the
  retention age reads `null`.
- `/audit/share-window?anchor=` for an anchor inside an archived range returns
  `rows: []`. The shares are in the archive and in every sealed artifact whose
  window covers them. An anchor-to-archive index is deferred.

Everything else that was lifetime-scoped keeps working across a detach. Block
solver attribution moved onto `qbit_pool_blocks.solver_*` in migration 016,
written at landing and backfilled for every existing block.
`accepted_share_count` and `distinct_miner_count` in `/audit/latest`
and `GET /public/v1/hashrate-series?range=all` are served from the permanent
rollup tables plus the raw tail above the watermark, which condition 3 keeps
online until the sweep has folded it.

### The operator procedure

`qbit-prism-server share-archive <command>` runs as the operator against the
primary, with the frontends running. Nothing here needs a maintenance window.

| Command | Effect |
| --- | --- |
| `plan --network-difficulty D [--retention-days N] [--window-multiple M] [--check-duplicates]` | every partition with its bounds, row count, age, and each of the five conditions above with its blocker named; nothing is changed |
| `seal <partition>` | first stores the solver (`solver_*`) of every pool block that has none and whose solving share is online, with migration 016's attribution statement in bounded statements (`solvers_attributed` in its output); then stores canonical bytes for every audit row whose snapshot intersects the partition and has none, verifying each against its advertised digest; records `sealed_at` when none is left. Run it again after a block lands whose solving share is in the partition |
| `archive <partition> --dir <root> [--force]` | writes `<root>/qbit_share_ledger/<partition>/<manifest-sha256>/rows.ndjson.gz` and `manifest.json`, records the URI, digests and row count; refused while the share sequence has not passed the partition, since appends could still land in it, and refused out of order, so the chain of manifests stays contiguous, and refused over a predecessor whose archive is not verified, so every link is to a certified manifest; `--force` writes an archive again, clearing its verification and that of every later archive, which must then be written and verified again in order, each over its verified predecessor, and is refused once a later archived partition has left the ledger |
| `verify <partition> --dir <root>` | re-reads the archive, checks both digests and that the manifest chains, without a gap, to the nearest archived partition, whose own archive has to be verified, and, while the partition is attached, streams the live rows again and compares; records `archive_verified_at` for that full comparison, and only once the share sequence has passed the partition |
| `detach <partition> --network-difficulty D [--retention-days N] [--window-multiple M] [--check-duplicates]` | requires every plan condition, sealed, archived and verified, and counts the live rows against the archive again; `DETACH PARTITION ... CONCURRENTLY`, or FINALIZE for an attempt interrupted after PostgreSQL marked the partition detach-pending, held to every condition again because the mark does not tell a `share-archive detach` from a statement run by hand; a pending partition that fails one is brought back with the `FINALIZE` and `ATTACH PARTITION` statements the refusal prints. The table stays as a standalone relation. A partition PostgreSQL no longer holds, whether an earlier run's catalog update was lost or the DDL ran by hand, is only reconciled into the catalog as sealed and verified; otherwise it is attached again under its recorded bounds and sealed first |
| `drop <partition> --dir <root>` | requires `detached`, sealed and verified; reads the recorded archive back from disk, checking both digests against the catalog, and counts the rows against it again; `DROP TABLE`; the archive is the copy of record |
| `restore <manifest> --dir <root> [--attach]` | recreates the partition table from the archive, verifies count and digests, and optionally attaches it under its recorded bounds |

`plan` also reports the attached partition count, the lead ahead of the
sequence, and any `share_id` present in more than one attached leaf. While a
partition carries the detach-pending mark PostgreSQL hides its rows from every
new query of the parent, including the payout window, so `plan` counts the
hidden rows into that condition itself; the rollup sweep cannot, so never run
`DETACH PARTITION` by hand on a partition whose rows are not yet folded.

A session that retires the oldest partition, with the network difficulty of the
moment and the default retention age:

```sh
ARCHIVE_ROOT=/var/lib/qbit-prism/share-archive

qbit-prism-server share-archive plan --network-difficulty 402304 --retention-days 30
qbit-prism-server share-archive seal qbit_share_ledger_p0
qbit-prism-server share-archive archive qbit_share_ledger_p0 --dir "$ARCHIVE_ROOT"
qbit-prism-server share-archive verify qbit_share_ledger_p0 --dir "$ARCHIVE_ROOT"
qbit-prism-server share-archive detach qbit_share_ledger_p0 --network-difficulty 402304 --retention-days 30
qbit-prism-server share-archive drop qbit_share_ledger_p0 --dir "$ARCHIVE_ROOT"
```

Run `plan` again after `drop` and keep its output with the run. `verify`
compares the archive against the live rows only while the partition is still
attached, so the order above is the order that gets that comparison: archive,
verify, then detach. Both refuse a partition the share sequence has not passed,
because a comparison of a partition that can still receive rows proves nothing
about the rows still to come; and since ledger rows are immutable, `detach` and
`drop` each count the rows against the archive again before acting, so an
append that committed after the comparison is refused rather than lost. `drop`
also reads the archive back from disk under `--dir` right before `DROP TABLE`:
`archive_verified_at` proves the archive was complete when it was compared, not
that its files are still there, and a copy of record that went missing or was
altered in between is refused rather than made the only copy.
Between `detach` and `drop` the rows are still on disk
under the standalone relation and can be read directly by name, which is the
last chance to look at them without a restore; do not collapse those two steps
into one to save a command. Read the catalog back afterwards:

```sql
SELECT partition_name, lower_seq, upper_seq, state, sealed_at, archived_at,
       archive_verified_at, detached_at, dropped_at, archive_rows,
       archive_uri, archive_manifest_sha256, archive_rows_sha256
FROM qbit_prism_share_partitions ORDER BY upper_seq;

-- What PostgreSQL actually holds attached, which is the authority.
SELECT c.relname, pg_get_expr(c.relpartbound, c.oid) AS bounds
FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'qbit_share_ledger'::regclass
ORDER BY c.relname;
```

### If `share-archive detach` waits

`DETACH PARTITION ... CONCURRENTLY` waits, with no timeout, for every
transaction that held a lock on `qbit_share_ledger` when it marked the
partition detach-pending, and `share-archive detach` holds the archive's
lifecycle lock while it waits, so every other `share-archive` command waits
behind it. Each node of an HA pair writes its own database: run the queries
below on the database the command runs against.

A transaction whose frontend has stopped sending (its host lost, paused or
hung, or a network path dropping packets) stays open on the server until
PostgreSQL ends its session. With stock settings that takes up to about
2 h 11 min for a host that no longer answers (`tcp_keepalives_idle` 0 is the
kernel's 7200 s, then nine probes 75 s apart; about 15 min instead when the
server's last reply was never acknowledged, as TCP retransmission gives up),
and never happens for a frontend process that is hung on a host that still
answers.

A 3.1.2 frontend's difficulty hint can be such a holder, in a mixed pair or
after a rollback. A 3.1.3 frontend's hint transaction holds its locks only
until it has waited the hint's bound, and at least a second (1 s at the
default 500 ms bound), for its next statement: PostgreSQL then ends it
(#930). Other ledger transactions caught the same way, such as a share
append, still last until their session ends.

Run the queries as a role with `pg_read_all_stats` (or a superuser): for
another role's sessions PostgreSQL hides the state, the times and the
statement, so these queries leave them out, and an empty result proves
nothing. Ending a session also needs `pg_signal_backend` or the same role.
Without them, escalate.

```sql
-- The waiting detach and the transactions it waits for now.
SELECT pid, now() - query_start AS waiting, wait_event_type, wait_event,
       pg_blocking_pids(pid) AS blocked_by, left(query, 100) AS query
FROM pg_stat_activity
WHERE datname = current_database()
  AND query LIKE 'ALTER TABLE qbit_share_ledger DETACH PARTITION%';

-- Transactions on this database idle far longer than any frontend
-- transaction should be.
SELECT pid, usename, application_name, client_addr, state, xact_start,
       now() - xact_start AS in_transaction, now() - state_change AS idle,
       backend_xid, left(query, 120) AS last_statement
FROM pg_stat_activity
WHERE datname = current_database()
  AND state IN ('idle in transaction', 'idle in transaction (aborted)')
  AND now() - state_change > interval '30 seconds'
ORDER BY xact_start;

-- Every relation and advisory lock each of them holds. ORDER_LOCK is the
-- advisory lock classid 1347570003, objid 1291845634; SETTLEMENT_LOCK is
-- classid 1347570003, objid 1291845635.
SELECT l.pid, l.locktype, c.relname, l.classid, l.objid, l.mode
FROM pg_locks l
LEFT JOIN pg_class c ON c.oid = l.relation
JOIN pg_stat_activity a ON a.pid = l.pid
WHERE l.granted AND l.locktype IN ('relation', 'advisory')
  AND a.datname = current_database()
  AND a.state LIKE 'idle in transaction%'
  AND now() - a.state_change > interval '30 seconds'
ORDER BY l.pid, l.locktype, c.relname;
```

While the detach waits on `virtualxid`, it waits for the transactions that
held a lock on `qbit_share_ledger` one at a time, and `blocked_by` names only
the one it waits for now: the next one shows once that one is gone. While it
waits for its lock on the partition, or runs `FINALIZE`, `blocked_by` can
name several: check each in turn. A transaction in `blocked_by` is a stalled
difficulty hint only if all of these hold:

- the second query lists it (it has been idle in transaction for 30 s);
- it holds no advisory lock. A hint takes none, while the ledger's
  settlement, landing and share-append transactions hold `ORDER_LOCK` or
  `SETTLEMENT_LOCK` as advisory locks and run the same write guard;
- every relation it locks is `qbit_share_ledger` or one of its partitions,
  `qbit_prism_share_partitions`, `qbit_prism_cluster`,
  `qbit_ledger_writer_lease`, `qbit_worker_difficulty`, or an index of
  one of them (each name starts with one of these; a relation lock with no
  name is not a hint's);
- its `last_statement` is one only a hint runs: a share probe
  (`SELECT floor(extract(epoch FROM accepted_at)*1000)::bigint FROM qbit_share_ledger ...`),
  its write (`INSERT INTO qbit_worker_difficulty...` or
  `UPDATE qbit_worker_difficulty...`), or its read-back
  (`SELECT difficulty::text AS difficulty,...`). A hint also runs the
  write guard (`SELECT c.fatal_error,...`) and
  `SELECT set_config('statement_timeout',$1,true)`, but other ledger
  transactions run them too: a session whose last statement is one of
  those two is not told apart here, so escalate it.

A hint's statements follow one another within a round trip, so one idle for
30 s has lost its frontend. End it, guarded so that only that same
transaction is ended (its `xact_start` exactly as the second query printed
it):

```sql
SELECT pg_terminate_backend(pid) FROM pg_stat_activity
WHERE pid = <pid> AND state = 'idle in transaction'
  AND xact_start = '<xact_start>';
```

`t` means it was ended, which rolls back one resume hint, and resume hints
never determine credit. No row means nothing was ended: the session moved
on, or the value did not match. Then run all three queries again, and
repeat for each transaction `blocked_by` names until the detach finishes,
or until it names one that is not a stalled hint.

Leave the detach running throughout: it finishes by itself once its last
holder is gone. If it was interrupted, the partition stays detach-pending,
its rows hidden from the parent, and running the same
`share-archive detach <partition> --network-difficulty D` again, with the
same retention options, finalizes it.

Any other holder is outside this procedure: identify its frontend from
`client_addr` and escalate. In particular, a session holding `ORDER_LOCK`
blocks every share append on that database, and one holding
`SETTLEMENT_LOCK` blocks every other ledger transaction that takes it.

Optionally, as an operator action, server-side TCP settings for the
frontends' ledger role make PostgreSQL end the session of a host that stops
answering within about a minute, for any transaction and either frontend
version (not for a hung process on a host that still answers). The
keepalives cover an idle connection; `tcp_user_timeout` covers one whose
last reply was never acknowledged:

```sql
ALTER ROLE <frontend role> SET tcp_keepalives_idle = 30;
ALTER ROLE <frontend role> SET tcp_keepalives_interval = 10;
ALTER ROLE <frontend role> SET tcp_keepalives_count = 3;
ALTER ROLE <frontend role> SET tcp_user_timeout = 60000;
```

Read the production settings first: `SHOW tcp_keepalives_idle`,
`SHOW tcp_keepalives_interval`, `SHOW tcp_keepalives_count` and
`SHOW tcp_user_timeout` from a frontend's session, the kernel's
`net.ipv4.tcp_keepalive_*` where PostgreSQL runs, and the idle timeout of
any proxy between the frontends and PostgreSQL. Shorter values may already
be in place, and the values above are an example, not a tested setting. They
apply to sessions opened afterwards: check with the same `SHOW` from a new
frontend session.

### What to keep outside PostgreSQL

The archive is the copy of record for every share that has left the ledger, so
the archive root is accounting data. Keep it off the database volume, back it
up with the same retention and encryption as the database backups, and keep it
in the isolated-restore evidence set described in
[one-way migration and isolated-restore reconciliation](#one-way-migration-and-isolated-restore-reconciliation).
A share range that has left the online ledger is proved from its manifest
chain, not from a database export.

The layout under the root:

```
<root>/qbit_share_ledger/<partition_name>/<manifest-sha256>/
    rows.ndjson.gz     gzip; one JSON object per line, share_seq ascending
    manifest.json      UTF-8, no trailing newline
```

Every `archive` run writes into a new version directory named after the
SHA-256 of the manifest it holds, and the catalog points at that version only
once both files and their directory entries are durable: `archive_uri` is the
full path of the recorded `manifest.json` and `archive_manifest_sha256` is the
directory's name. A partition directory can hold more than one version after
`--force` or an interrupted run; the earlier ones stay on disk so that a failed
catalog update cannot destroy the copy of record, but only the version the
catalog records is that copy, and `verify` reads that one. An archive written
before this version scheme, with both files directly under the partition
directory, is still read by `verify`, which checks its digest against the
catalog as for any other.

A row is the whole ledger row with a fixed key order: difficulties are decimal
strings (`numeric(78,0)`), timestamps are microseconds since the epoch (exact
for `timestamptz`), the P2MR program is hex.

```
{"share_seq":1,"share_id":"alice:…","miner_id":"alice","payout_order_key":"…",
 "p2mr_program_hex":"…","share_difficulty":"1","network_difficulty":"100",
 "template_height":100,"job_id":"job","job_issued_at_us":1000000,
 "accepted_at_us":1758000000000000,"ntime":1,"accepted":true,"reject_reason":null,
 "credit_policy":null,"writer_id":"…","writer_epoch":0}
```

A 3.1 dual writer's rows also carry the node that originated them
(`origin_node`, migration 027). It is written last, as `"origin_node":1`, only
on a row that is not node A's, and such an archive declares
`qbit.prism.share-archive.v2`. An archive whose rows are all node A's, which
is every archive of a database that never ran a dual writer, stays v1 byte for
byte, and a 3.0 binary still reads it. A restore writes each row, and an
attached import each header mapping, under its archived origin, never the
restoring database's own. Archive and restore a dual-writer database's
partitions only with a 3.1 binary: an earlier one would drop the origins.

The manifest carries `schema` (`qbit.prism.share-archive.v1`, or `v2` as
above), the recorded
bounds, what the rows hold (`row_count`, first and last `share_seq`, first and
last `accepted_at_us`; zero rows is a valid archive), the digests and sizes of
both the uncompressed stream and the file (`rows_sha256`, `rows_gz_sha256`,
`rows_bytes`, `rows_gz_bytes`), the chain link, the
`qbit_prism_schema_migrations` versions at archive time, and who created it
when. The full field list is in
[the design record](prism-share-ledger-partitioning.md#archive-format-v1).

**The manifest chain.** `previous_manifest_sha256` and `previous_upper_seq`
point at the archived partition with the next-lower `upper_seq`, and are null
only for the first. A gap between one manifest's `previous_upper_seq` and its
own `lower_seq` means a partition is missing from the chain; `archive` refuses
to write such a manifest and `verify` refuses to certify one, so partitions are
archived in `upper_seq` order. The manifest's own SHA-256 is what the catalog
and the next manifest record, so a manifest cannot be rewritten without
breaking both: `archive --force` clears the verification of every later
archive along with its own, and each has to be written again with `--force`,
in `upper_seq` order, and verified again. That order is enforced, not
assumed: a link proves one hop, and `verify` checks only the manifest's own
link, so both `archive` and `verify` refuse a partition whose nearest archived
predecessor has no `archive_verified_at`. A verification therefore stands for
the whole chain below it, and a repair proceeds from the rewritten partition
up, verify then archive then verify; a later partition cannot be written
against a middle manifest whose own link is obsolete, certified on that one
hop, and detached over a chain that can then never be repaired. The rewrite
is refused once a later archived partition has been detached or dropped,
because that partition can no longer be archived from its live rows; bring
the missing files back from a copy of the archive root instead.

**Verifying an archive by hand.** `rows_sha256` is the SHA-256 of the
uncompressed byte stream, so a verifier streams the file without materializing
it. Start from the version directory the catalog records, which is the
`archive_manifest_sha256` from the catalog read above (the `archive` command
prints the same value); the off-host copy has no catalog to ask, so carry the
digest along with it:

```sh
MANIFEST_SHA256=…                        # archive_manifest_sha256 for qbit_share_ledger_p0
cd "$ARCHIVE_ROOT/qbit_share_ledger/qbit_share_ledger_p0/$MANIFEST_SHA256"
gzip -dc rows.ndjson.gz | sha256sum      # must equal the manifest's rows_sha256
sha256sum rows.ndjson.gz                 # must equal the manifest's rows_gz_sha256
gzip -dc rows.ndjson.gz | wc -l          # must equal the manifest's row_count
sha256sum manifest.json                  # must equal $MANIFEST_SHA256, the directory's name,
                                         # and the next manifest's previous_manifest_sha256
gzip -dc rows.ndjson.gz | head -1        # the first row; its share_seq is first_share_seq
gzip -dc rows.ndjson.gz | tail -1        # the last row; its share_seq is last_share_seq
```

Do this on the archive copy that was written off the database host, not only on
the one the tool just produced; the point of the check is the copy that will
outlive the rows.

### Restoring a partition

`share-archive restore <manifest> --dir <root>` recreates the partition table
from the archive and verifies count and digests. With `--attach` it also
attaches it back under its recorded bounds, which makes the rows readable
through `qbit_share_ledger` again. Restore into an isolated database for
inspection wherever the question does not require the production ledger.
Attaching back into production is for reconciliation, not for routine reads:
the partition's rows are outside the online horizon by construction, so every
dashboard query that reaches them pays for a leaf that nothing else needs.
After an inspection, run `verify` and then `detach` and `drop` again rather
than leaving the partition attached.

### Measuring before and after

Acceptance criterion 4 of #144 is this same set of measurements on a
production-sized copy, before and after 017, taken by the operator. It needs
production access. Run `ANALYZE qbit_share_ledger` first, both times: the
statistics captured for #144 were hundreds of times below the row count, and
every plan is provisional until they are current. After 017 that statement
analyzes the parent and every attached leaf.

**Insert latency.** The share acknowledgement histogram
`qbit_prism_share_ack_seconds{result="accepted"}` in `/metrics` is the
end-to-end bound on a share: `mining.submit` frame arrival to completed
response write. Scrape it on every coordinator before the conversion and again
after, over comparable load, and compare percentiles from the bucket counts
rather than the average. These are elapsed ACK bounds, not measured ledger
deadlines, so read them alongside
`qbit_prism_database_pool_acquire_seconds` and
`qbit_prism_database_advisory_lock_wait_seconds` to tell an ingest change from
a database one.

**Vacuum duration.** The point of the conversion is that vacuum stops scanning
lifetime history, so measure it per partition and against the recorded
duration of the old whole-table run:

```sql
\timing on
VACUUM (VERBOSE, ANALYZE) qbit_share_ledger_p0;
VACUUM (VERBOSE, ANALYZE) qbit_share_ledger_p1;
```

Record the elapsed time, the index scan lines and the page counts of each, and
the sum against the single pre-017 `VACUUM (VERBOSE, ANALYZE) qbit_share_ledger`.

**Sizes and scan counts per partition.** After 017 there is one row per leaf
per index, which is where a partition that no reader touches becomes visible:

```sql
SELECT c.relname AS partition,
       pg_size_pretty(pg_total_relation_size(c.oid)) AS total_with_indexes,
       pg_size_pretty(pg_relation_size(c.oid)) AS heap,
       s.n_live_tup, s.last_vacuum, s.last_autovacuum, s.last_analyze
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
WHERE i.inhparent = 'qbit_share_ledger'::regclass
ORDER BY c.relname;

SELECT relname AS partition, indexrelname,
       pg_size_pretty(pg_relation_size(indexrelid)) AS size,
       idx_scan, idx_tup_read, idx_tup_fetch
FROM pg_stat_user_indexes
WHERE relname LIKE 'qbit\_share\_ledger\_p%'
ORDER BY relname, pg_relation_size(indexrelid) DESC;
```

`idx_scan` is counted since `stats_reset`; read
`SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()`
with it.

**The page walk.** The payout window read is the query the conversion must not
regress. Run it as the pool snapshot runs it, with the network difficulty of
the moment, before and after:

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*), sum(counted_difficulty)
FROM qbit_prism_window(clock_timestamp(), (<network difficulty> * 8)::numeric);
```

Record the total buffers and the `Heap Fetches` line on
`qbit_share_ledger_p<k>_accepted_seq_walk_idx`. Heap fetches near zero mean the
covering index is earning index-only reads; large heap fetches mean the
visibility map is cold, so vacuum the leaf and run it again. After 017 the walk
should touch the newest leaves only, and the older ones should not appear in
the plan at all.

**The bounded `share_id` probe.** This is the plan that proves the probe floor
is doing its job. `Subplans Removed` must be present and must account for every
leaf outside the floor's three:

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT share_seq, share_id, accepted_at
FROM qbit_share_ledger
WHERE share_id = '<a recent share_id>'
  AND share_seq >= qbit_prism_share_probe_floor();
```

For contrast, and to keep the number that justifies the rule, run the same
query without the `share_seq` predicate and record its buffer count. It must be
the one that grows with the attached partition count.

#### Container evidence

Container evidence (PostgreSQL 16.15) is lock-semantics and phase-shape
evidence on a synthetic ledger, not a production absolute. It belongs here so
the production numbers above have something to be read against.

Taken on 2026-09-16 in Docker on an Apple M-series laptop: a synthetic
ledger of 1,000,000 production-shaped rows (1,000 MB with its indexes, 500
miners), `VACUUM (ANALYZE)` before each read, insert latency from 2,000
single-row inserts timed in PL/pgSQL with `clock_timestamp()`.

| Measurement | Before 017 | After 017 | Notes |
| --- | --- | --- | --- |
| Prepare, validate, swap | | 2.3 ms, 47 ms, 16.7 ms | the validation scan is the only term that grows with the table (about 300 MB of heap here); the swap renamed, created the parent, adopted five indexes, attached and created two lead partitions |
| Insert latency p50 / p95 / p99 | 0.031 / 0.048 / 0.066 ms | 0.032 / 0.047 / 0.069 ms into the release partition; 0.025 / 0.038 / 0.061 ms into a fresh lead partition | a hot leaf's indexes are small and cache-resident |
| `VACUUM (ANALYZE)` duration | 0.32 s | 0.44 s for every partition; 0.02 s for one lead partition | retention bounds the set vacuum visits |
| Page-walk plan, `qbit_prism_window` over about 200k shares | 15,809 shared buffers | 17,353 shared buffers | the same recursive page walk through the partitioned parent |
| Bounded `share_id` probe | | 8 shared buffers over the three attached leaves | `Subplans Removed` appears once the floor clears a partition; at 1 M rows the floor is still 0 |
| Unbounded `share_id` probe | | 6 shared buffers | one index descent per attached leaf; grows with the attached count, which is the cost the bound removes |

## Offline pool-fee and CTV fee-rate changes

`qbit-prism-server policy-transition --to /protected/next.env` changes the
cluster's pinned fee policy after **every frontend has stopped**. It supports
pool-fee enablement, recipient and basis-point changes, and explicit/automatic
CTV fee rates and premiums. Signing keys, genesis, username fallback, output
ordering, payout thresholds, CTV enablement and settlement layout must stay
unchanged. Signing-key rotation has its own command,
[`signing-transition`](#signing-key-rotation); multi-epoch verification
remains deferred.

1. Preserve the current configuration, signing material and database backup.
   Prepare a protected env file containing the target overrides. For example,
   for an already-enabled pool fee and CTV settlement:

   ```dotenv
   PRISM_POOL_FEE_BPS=200
   PRISM_CTV_FANOUT_FEE_MARKET_RATE_BITS_PER_1000_WEIGHT=2000
   PRISM_CTV_FANOUT_FEE_PREMIUM_BPS=12000
   ```

   These are examples, not market-rate recommendations. The command validates
   the target CTV fee against the node's current relay and mempool floors; it
   can replace an old rate that is already below those floors. Mainnet still
   requires an explicit rate. Rates can change again before restart.

   Every target must keep a pool fee, in either settlement mode (#525, #535):
   `PRISM_POOL_FEE_ENABLED=1` with a recipient, `PRISM_POOL_FEE_BPS=0`
   allowed. Without one, sub-floor dust cannot be settled and the first
   balance below the payout floor fails every work build, so `run`,
   `check-config`, `self-check` and this command's target all refuse it. The
   current configuration is still read when it lacks a fee, so this command
   is also how a cluster that ran without one enables it. A frontend that ran
   before #535 with the fee off, including one started from an older
   `.env.example` or from `compose.yaml`'s fee-off default, refuses to start
   until it does:
   stop every frontend and run this command with a target such as

   ```dotenv
   PRISM_POOL_FEE_ENABLED=1
   PRISM_POOL_FEE_BPS=0
   PRISM_POOL_FEE_ADDRESS=<reviewed P2MR fee address>
   ```

   then set the same values in the frontends' environment. A 0-bps fee takes
   no share of the coinbase. It adds a coinbase output only when dust must be
   swept or when window work pays out to the fee address itself (#822): that
   work's gross is paid in the fee output. A frontend or verifier before
   3.1.2 refuses such a window
   ([during an upgrade](#work-paid-to-the-pool-fee-address-during-a-311-to-312-upgrade-822)).

2. Disable automatic restarts and stop every frontend and standalone candidate
   or CTV worker. Graceful SIGTERM closes miner admission and drains workers;
   in the bundled stack use
   `docker compose stop --timeout 45 prism-coordinator prism-coordinator-2`.
   Confirm every `qbit_prism_instances.status.state` is `stopped`. A stale,
   `starting`, `draining`, `drained`, unknown or live heartbeat is refused by
   instance name. There is no force flag. If a crashed instance cannot record
   its own stopped marker, escalate for reviewed recovery; do not manufacture
   markers with SQL. Keep the qbit node and database available.

3. With the **current** configuration in the command's environment, run:

   ```sh
   qbit-prism-server migrate
   qbit-prism-server policy-transition --to /protected/next.env
   ```

   Migration `014` adds the immutable transition journal (`013` is used for
   the share ledger index trim). The command creates no frontend heartbeat.
   The target file overlays current `PRISM_*` and `QBIT_*` variables; omitted
   values retain their current values, and an empty value clears an optional
   setting. It supports dotenv quoting and `export`, never shell execution.
   Other stack variables are ignored. The target database URL must be unchanged.
   Both effective policies are checked with the normal configuration parser
   and pool-fee address resolution. The current fingerprint must match the
   database, and the target must actually change the policy.

4. Save the returned JSON. Under the settlement and ordering locks, with
   concurrent frontend registrations excluded, one transaction updates the
   fingerprint, increments `payout_revision` once, and journals the old/new
   public policies, revisions, database login, instance snapshot and candidate
   counts. It abandons unoffered pending candidates with `epoch-superseded` and
   releases their retained window/block payloads. A pending candidate with an
   already-landed block is refused until reconciled. Offered, offer-reserved
   and reconciliation candidates retain their original bytes, policy and keys;
   their old claims are fenced and they can resume immediately on restart
   without another offer. Parked rows stay parked for operator recovery.
   Existing audit and CTV manifest bytes are unchanged. Recovery evidence
   exports include the transition journal and its allocation sequence.

   A failure before commit leaves the policy and candidate dispositions intact.
   A timeout or lost commit response can mean success: inspect
   `qbit_prism_policy_transitions` and the cluster fingerprint/revision before
   retrying. Repeating a committed transition with the old environment fails
   the current-fingerprint check and does not increment the revision again.
   The journal contains public keys, never signing seeds or credentials.

5. Apply the effective target configuration to **all** frontends, run the normal
   `check-config`, then restart and verify health before restoring miner traffic.
   Restarting with the old policy is rejected and names the active payout
   revision. Miners disconnect during the stop and receive fresh work after
   reconnecting; revision-bound jobs prepared before the transition cannot be
   issued. Historical verification continues to use the unchanged public keys.

## Signing-key rotation

`qbit-prism-server signing-transition --confirm` resets the pinned cluster
fingerprint so that frontends configured with new signing keys can pin theirs.
It is the guarded form of the reset the rotation rehearsal (#291) performs by
hand, and it leaves a durable record. The fingerprint is the SHA-256 of the
policy document, which includes both public keys (`ledger_key`,
`manifest_key`), so any key change is a fingerprint change, and
[`policy-transition`](#offline-pool-fee-and-ctv-fee-rate-changes) keeps
refusing it. Migration `019` adds the immutable journal
`qbit_prism_signing_transitions`; run `qbit-prism-server migrate` first.

The one outcome the command exists to exclude is a reset while a frontend
still holds a claim, an offer reservation or a fresh heartbeat. Its checks and
its one write happen in one transaction that holds the settlement and order
locks, the instance registration lock, and the cluster row `FOR UPDATE`, the
same row lock every `configure` takes and every candidate writer reads `FOR
SHARE`: a concurrent startup or write serialises behind it and then sees the
reset. There is no force flag. Without `--confirm` the command prints what it
would check and do, reads neither its configuration nor the database,
changes nothing and exits non-zero.

1. Preserve the current configuration, both old signing seeds, their public
   keys and a database backup. Generate the new key pair; keep the old public
   keys (they also end up in the journal): every bundle signed before the
   rotation verifies only with them.

2. Disable automatic restarts and stop every frontend and one-shot tool.
   Confirm the candidate outbox is drained: the command refuses while any
   candidate is `pending`, `offer_reserved`, `offered` or in `reconciliation`,
   whatever keys it carries (stricter than `configure`, which only refuses
   other keys), and names the counts, states and first block hashes. Let
   offered candidates land or settle through their existing recovery
   procedures; `candidates abandon` handles a pending one.

3. With the **current** (old-key) environment, the one the cluster is pinned
   to, run:

   ```sh
   qbit-prism-server migrate
   qbit-prism-server signing-transition --confirm
   ```

   The command refuses when the pinned fingerprint is not this environment's:
   the journal must record the keys being retired. It refuses a halted
   cluster: clear the fatal state with the current keys first, because
   `fatal-state clear` compares the pinned fingerprint. It refuses while any
   registered frontend is live. A row is quiescent when its status is
   `stopped`, or when its heartbeat is older, by the database clock, than the
   freshness window `self-check` uses: three `PRISM_HEALTH_REFRESH_SECONDS`,
   never less than fifteen seconds. Run the command with the frontends'
   cadence in its environment. A killed frontend never writes `stopped`; its
   row stops refusing once its heartbeat is stale. A `starting` or `running`
   row with a fresh heartbeat, a status this binary cannot read, or a
   future-dated heartbeat (an unknown age) refuses by instance name. If the
   fingerprint is already unset, the command reports the last journal row and
   writes nothing, so a lost commit response is resolved by running it again.
   That rerun assumes nothing pinned a fingerprint in between, which is why
   restarts stay disabled from step 2 until step 5: if an old-key process did
   start after a reset that had in fact committed, the rerun finds the old
   fingerprint pinned again, refuses while that process is live, and otherwise
   resets a second time and writes a second journal row. After an ambiguous
   outcome, inspect `qbit_prism_signing_transitions` and
   `qbit_prism_cluster.config_fingerprint` before rerunning.

4. Save the returned JSON: the journal row (`transition_id`, the old
   fingerprint, the old policy document with both old public keys, every
   instance row with its measured heartbeat age and the window applied, the
   unchanged payout revision, the database login) and the next steps. The
   payout revision does not change: a rotation is not a payout-policy change.
   Existing audit and CTV manifest bytes are unchanged. 120 seconds is the
   ceiling for the whole command (the node calls, the transaction and its
   commit); it does not bound a lock wait. Each wait for the settlement and
   order locks, the instance table or the cluster row ends after
   `PRISM_DATABASE_LOCK_TIMEOUT_MS` (5 seconds by default), and any one
   statement after `PRISM_DATABASE_STATEMENT_TIMEOUT_MS` (15 seconds by
   default). A failure or timeout before commit leaves the fingerprint pinned
   and the journal without a row. On `canceling statement due to lock
   timeout`, something still holds the cluster row, the instance table or
   those locks, which is what a running frontend or tool does: confirm every
   frontend and tool is stopped and run the command again. Do not raise the
   timeout blindly.

5. Start the new-key frontends. The cluster fingerprint is unknown until the
   first of them configures: **the first `configure` after the reset pins the
   fingerprint, whatever keys it brings.** An old-key frontend or one-shot
   tool started by mistake pins the old fingerprint again; that is safe (the
   new-key frontends refuse with `cluster configuration fingerprint mismatch`)
   and the command can be run again. Once a new-key frontend has pinned,
   old-key starts are refused with the same message, and `signing-transition`
   in the old environment refuses because the pinned fingerprint is no longer
   its own. `fatal-state clear` again works with the new environment.

6. Do not run `backfill-ctv` or `import-audits` with the new key against
   audits signed before the rotation: every ledger-attestation verifier checks
   one configured key, and both commands abort on the first old-key row.
   Multi-epoch verification remains deferred; the journal's `previous_policy`
   is the anchor for it. The public API and the read tier verify no
   signatures and are unaffected.

**Halted while the fingerprint is unset.** The fatal-state writers (a mature
pool block or a deep CTV fanout disconnected) are not fenced on the
fingerprint, and a partitioned-but-alive old frontend is indistinguishable
from a killed one once its heartbeat is stale. If such a process halts the
cluster between the reset and the first new-key pin, `fatal-state clear`
refuses (the fingerprint is missing) and no frontend can start (halted). The
exposure is the same as the by-hand reset's. Recovery, as the database owner:
restore the old fingerprint from the journal row, taking the row lock first
as every authority write must,
`BEGIN; SELECT singleton FROM qbit_prism_cluster WHERE singleton FOR UPDATE; UPDATE qbit_prism_cluster SET config_fingerprint=(SELECT previous_fingerprint FROM qbit_prism_signing_transitions ORDER BY transition_id DESC LIMIT 1) WHERE singleton; COMMIT`,
make sure the process that wrote the halt is really gone, run
`fatal-state clear` with the **old** key environment, then run
`signing-transition --confirm` again; the journal keeps both rows.

## Fatal-state recovery

A disconnected mature pool block or deep confirmed CTV fanout records a shared
fatal state in `qbit_prism_cluster.fatal_error`. The message names the
`block_hash` or `fanout_txid`, says `manual reconciliation required`, and names
`qbit-prism-server fatal-state clear --reason <text>` as the recovery command. Every
ledger write transaction then fails with `cluster halted: ...`, and commands
that open the ledger for writing fail at startup. Only the audited command below
ends the halt; there is no public API route and no force flag.

Clearing restores authority for new work only. It does not approve or forgive
accounting, and claims that expired during the halt still require fresh claims.

### Recovery commands

```sh
qbit-prism-server migrate
qbit-prism-server fatal-state show
qbit-prism-server fatal-state clear --reason "<nonblank explanation>" [--timeout-seconds <10 to 3600>]
```

Apply migration 010 with `migrate` before recovery. It adds the
`qbit_prism_fatal_state_events` audit table, works while the cluster is halted,
and does not register a frontend. Confirm on the writer:

```sql
SELECT version FROM qbit_prism_schema_migrations WHERE version = 10;
```

`fatal-state show` reads PostgreSQL only. It neither starts nor registers an
instance and needs no signing configuration. It prints JSON with `fatal_error`,
`set_at`, `block_hash`, `fanout_txid`, and `halted`, and exits nonzero while
halted and zero otherwise. `set_at` is null for a state recorded before
migration 010, whose set time is unknown. A database read failure is also a
nonzero exit, so keep the JSON with the exit status.

`fatal-state clear` uses the normal server configuration (database, qbit RPC,
chain/genesis, payout, and signing settings) to verify cluster identity. Under
the settlement, ordering, and instance locks it refuses unless:

- every stored `qbit_prism_instances` row has `status.state` `stopped` or
  `drained`;
- no live legacy writer lease exists;
- the node's chain still contains every mature pool block and every deep
  confirmed fanout checkpoint, and still holds the tip the command captured
  (below); and
- normal block reconciliation leaves no unresolved disconnection and the
  carry-forward integrity report passes.

It asks the node for the active chain's block at each height it checks only
once (#690), however many pool blocks and deep confirmed fanouts share that
height, one call at a time while it holds those locks.

Every check is made against the tip the command captures from the node when it
starts. The chain may grow during the run, which takes about a minute at
production size: blocks on top of the captured tip leave every block at or
below its height as it was, so every observation stands, and the command goes
on and records the new tip (#737). It accepts a moved tip only when the node's
new best block leads back, header by header, to the captured tip at the
captured height. When the tip has already moved by the time the block and
fanout checks end, the command first repeats their node queries, once per
height again, since
a chain that went over to a fork during them and came back onto a longer chain
would leave answers read on the fork. It refuses, clearing nothing:

- when the chain reorganized during the run: an answer asked again differs, or
  the new best block descends from another block at the captured height, is
  not above that height, or is unknown to the node;
- when the tip moved while a pool block row lies above the captured height,
  since a new block could be that one; and
- when the tip moved more than 1,000 blocks.

Each of these refusals ends with `retry fatal-state clear`.

Once its database connection is open, the recovery, its node calls and the
integrity report included, must reach its commit within `--timeout-seconds`
(120 by default, 10 to 3600). The integrity report runs under a statement timeout of its
own, the time left in that bound less what is kept for the closing tip check and
the commit, 5 s plus one node RPC timeout (`PRISM_RPC_TIMEOUT_SECONDS`, 15 s by
default), whatever `PRISM_DATABASE_STATEMENT_TIMEOUT_MS` gives the other
statements, so that setting needs no override. With less than 6 s plus one RPC
timeout of the bound left when the report would start (21 s by default), the
command refuses with `raise --timeout-seconds`. A report that runs out of time
is cancelled by PostgreSQL before the bound ends, so no statement and no lock
outlives the failed command. It is told from an administrator's cancel of the
report by its SQLSTATE and by having run its timeout, all but a tenth, not by
PostgreSQL's message, so the advice to raise `--timeout-seconds` comes
whatever the server's `lc_messages` (#824). The closing tip check must itself end 5 s before
the bound, however many headers a moved tip makes it walk on a slow node;
otherwise the command refuses with nothing committed (`the closing tip check
did not finish 5 s before the fatal-state recovery bound`), so the `UPDATE` and
the event `INSERT` keep their 5 s. The commit itself runs outside the bound:
once it is sent, the command waits for its outcome, which under
`synchronous_commit=remote_apply` includes a standby's replay.

The clear and its audit `INSERT` commit in one transaction. Failures before
commit roll both back and leave the cluster halted; a lost response during
commit requires checking the durable state before retrying. The event records `fatal_error`,
`fatal_error_set_at`, `reason`, `operator_identity` (PostgreSQL `session_user`),
`database_role` (`current_user`), `cleared_at`, the `instances` snapshot, and
`reconciliation`: `genesis_hash`; `tip_hash` and `tip_height`, the captured
tip; `final_tip_hash`, the node's best block at the check just before the
commit, which descends from the captured tip (its headers lead back to it), and
`tip_extended`, whether that differs from the captured tip; `blocks_checked`,
`deep_fanouts_checked`, and `integrity`.

The event identifies a database login, not a person. Prefer an individual
PostgreSQL login for `clear`. When a shared login is unavoidable, put the
incident ID, operator identity, and evidence reference in the reason.

### 1. Preserve evidence first

Collect evidence before stopping, restarting, or reconfiguring anything, and
store it with the incident record:

1. The `fatal-state show` JSON and exit status.
2. The disconnected block or fanout record, pool blocks at the affected heights,
   and their stored audit bundle digests.
3. The current qbit chain from every node the frontends use: tip hash, height,
   chainwork, and the confirmations of the named block or fanout.
4. The complete carry-forward integrity report and any reconciliation output.

Query the writer endpoint, not a replica, in a read-only session (for example
`PGOPTIONS='-c default_transaction_read_only=on' psql`). For a fanout, use its
parent block's height as `<affected_height>`.

```sql
SELECT fatal_error, updated_at, payout_revision, best_tip_hash,
       best_tip_height, best_chainwork
FROM qbit_prism_cluster WHERE singleton;

SELECT block_hash, block_height, parent_hash, coinbase_txid, chain_state,
       maturity_state, matured_at, inactive_since, disconnected_at
FROM qbit_pool_blocks WHERE block_hash = '<block_hash>';

SELECT fanout_txid, block_hash, chunk_index, settlement_status,
       confirmed_block_hash, confirmed_block_height, confirmed_depth, updated_at
FROM qbit_ctv_fanout_artifacts WHERE fanout_txid = '<fanout_txid>';

SELECT b.block_hash, b.block_height, b.chain_state, b.maturity_state,
       a.audit_bundle_sha256
FROM qbit_pool_blocks b
LEFT JOIN qbit_pool_audit_bundles a USING (block_hash)
WHERE b.block_height >= <affected_height>
ORDER BY b.block_height, b.block_hash
LIMIT 200;

SELECT fanout_txid, confirmed_block_hash, confirmed_block_height,
       confirmed_depth
FROM qbit_ctv_fanout_artifacts
WHERE settlement_status = 'confirmed' AND confirmed_depth >= 1000
ORDER BY confirmed_block_height DESC, fanout_txid DESC
LIMIT 20;

SELECT qbit_carry_forward_integrity_report();
```

```sh
qbit-cli getblockchaininfo
qbit-cli getblockheader <block_hash>
qbit-cli getrawtransaction <fanout_txid> true <confirmed_block_hash>
```

A header `confirmations` of -1 means the block is not in that node's active
chain.

### 2. Stop every frontend

Stop every `run` frontend gracefully with SIGTERM (bundled stacks:
`docker compose stop --timeout 45 prism-coordinator prism-coordinator-2`). Shutdown closes
admission and drains tasks and sessions for up to 30 seconds. Only then does the
server record `stopped`, and only if no session guard remains. If that marker
fails, the process exits with an error and its row keeps its previous status.
Keep deployment supervisors and automatic restart (Compose restart policies,
systemd units, orchestrators, HA managers) disabled until the final
verification.

Inspect every instance row:

```sql
SELECT instance_id, started_at, heartbeat_at,
       round(extract(epoch FROM clock_timestamp() - heartbeat_at)::numeric, 1)
         AS age_seconds,
       status->>'state' AS state, status->>'schema' AS schema,
       status->'ready' AS ready
FROM qbit_prism_instances
ORDER BY instance_id
LIMIT 200;
```

Every row must show `stopped` or `drained`. A running frontend's row holds its
health payload (`qbit.prism.audit-health.v1`) and no `state`. A `starting` row
never became ready. Only `run` frontends write rows: the one-shot commands
`self-check`, `import-audits`, `backfill-ctv` and `broadcast-ctv` pass the same
startup gates (schema and capabilities, the halt guard, the cluster
fingerprint) without registering, so a normal or failed exit leaves nothing
behind, and a run under a live frontend's `PRISM_INSTANCE_ID` leaves that row,
including its session-owner token, untouched. A `starting` row under a
generated UUID that an earlier 3.x.x build's one-shot command left behind is
still refused and still needs the investigation below; nothing removes it
automatically. Stale does not mean stopped: a heartbeat older than the
`self-check` window (`max(3 * PRISM_HEALTH_REFRESH_SECONDS, 15)` seconds) shows
only that reporting stopped. The process may be hung, paused, cut off from
PostgreSQL, or on an unreachable host, and
may resume. `clear` therefore rejects missing, `starting`, unready, unknown,
and old live states, however old the heartbeat.

Resolve each blocker by finding the process for that `instance_id` and stopping
it gracefully so it records its own marker. Do not insert, update, or delete
`qbit_prism_instances` rows, move `heartbeat_at`, or set or clear `fatal_error`
with SQL. The crashed-owner step in
[retained reservations](prism-session-sequence.md#retained-reservations-and-recovery)
is a different procedure and does not authorize a marker for this recovery. If
an instance cannot record `stopped` itself, stop and escalate for a separately
reviewed decision.

### 3. Reconcile before clearing

Establish whether the halt reflects the canonical chain. Compare the evidence
from independent nodes with `best_tip_hash` and `best_chainwork`. A node on a
lower-work or minority branch is repaired at the node, never by clearing.

If the block or fanout really is disconnected, resolve the chain and accounting
discrepancy (affected payouts, carry-forward balances, and fanout settlement)
through a separately reviewed reconciliation before running `clear`. This
runbook provides no SQL for that change. `clear` is not approval to forgive a
still-disconnected mature payout: it refuses while any mature pool block or deep
checkpoint is missing from the chain, and success means only that its checks
passed. Record the review reference, then repeat the evidence queries.

### 4. Clear the fatal state

Run `clear` from a host with the frontends' normal configuration, using the
operator's own database login:

```sh
set -o pipefail
qbit-prism-server fatal-state clear \
  --reason "<incident>: <operator>; <block or fanout> reconciled per <review>; evidence <ref>" \
  | tee fatal-state-clear.json
```

Save the success JSON with the incident record, along with the audit event:

```sql
SELECT cleared_at, operator_identity, database_role, reason, fatal_error,
       fatal_error_set_at, instances, reconciliation
FROM qbit_prism_fatal_state_events
ORDER BY cleared_at DESC
LIMIT 5;
```

A validation or reconciliation failure clears nothing and writes no event. Correct the reported blocker
and rerun deliberately; do not loop. Three refusals report a chain that moved
during the run rather than a blocker, and only ask for a rerun: `the chain
reorganized during fatal-state recovery`, `the tip moved and a pool block lies
above the captured height`, and `the node's tip moved <n> blocks during
fatal-state recovery`. Rerun once the node's tip has settled; if a
reorganization recurs, investigate the chain first (step 3). A tip that only grew
during the run does not refuse. When the integrity report did not finish in the
time the bound left it, the command says to raise `--timeout-seconds`: rerun
with a larger bound. When the command exceeded its bound (`fatal-state recovery
exceeded <n> seconds before its commit`), nothing was committed and the halt
stays: rerun, with a larger `--timeout-seconds` if it ran out of time. The commit
runs outside the bound, so only a connection that drops during the commit leaves
the outcome unknown: then check `fatal-state show` and the event table before
rerunning.

### 5. Restart and verify

1. Confirm `qbit-prism-server fatal-state show` exits zero, and save its JSON.
2. Record the ledger head before admitting traffic:

   ```sql
   SELECT share_seq, accepted_at FROM qbit_share_ledger
   WHERE accepted ORDER BY share_seq DESC LIMIT 1;
   ```

3. Re-enable supervisors and start the frontends. Each `/healthz` must return
   200 (see [health checks](#health-diagnostics-and-validation)), and each
   instance row must carry a fresh, ready health payload.
4. Confirm new accepted shares. The step 2 query must return a higher
   `share_seq` with a later `accepted_at`, and each frontend's
   `qbit_prism_accepted_shares_total` and
   `qbit_prism_share_ack_seconds_count{result="accepted"}` must increase.
5. Keep the evidence, reconciliation reference, clear JSON, audit event, and
   these checks together.

If a frontend reports `cluster halted` again, a new fatal state was recorded.
Start again from evidence collection.

## Dual-writer node identity (027)

PRISM 3.1 can run two nodes, A (`0`) and B (`1`), each writing only to its own
PostgreSQL and pulling the rows the other originated
([settings](prism-configuration.md#dual-writer-31)). Migration 027 prepares
every ledger for it, whether or not the dual writer is ever turned on:

- `origin_node smallint NOT NULL DEFAULT 0` on each table the peer sync
  copies: `qbit_share_ledger` (and every partition), `qbit_prism_share_hashes`,
  `qbit_pool_blocks`, `qbit_prism_audit_snapshots`, `qbit_pool_audit_bundles`,
  `qbit_pool_payout_entries`, `qbit_payout_carry_forward`,
  `qbit_ctv_fanout_sets`, `qbit_ctv_fanout_artifacts`, `qbit_prism_templates`,
  `qbit_prism_balance_snapshots`, `qbit_prism_jobs` and
  `qbit_prism_node_roles`. Every row from before 3.1 is node 0. No `CHECK`
  constrains it on the existing tables: on the share ledger one would scan
  every partition under the migration's lock.
- `sync_seq` on `qbit_pool_blocks` and `qbit_prism_jobs`, drawn by
  `qbit_prism_next_sync_seq()` from `qbit_prism_sync_seq` under the sync
  barrier, an advisory lock the drawing transaction holds shared until it
  ends. It orders the two streams that are not shares (landed blocks, and
  prepared jobs): the peer reads the sequence while it holds the barrier
  exclusively, never waiting for it, so it never passes a number whose
  transaction may still commit. Rows from before 027 keep `NULL` and are never
  pulled.
- `qbit_prism_node_roles`, the append-only carry-owner journal: which node
  pays down carried balances, as each node last recorded it. It is copied like
  the tables above, and the carry-owner guard writes it.
- `qbit_prism_node_identity`, which node this database is, and
  `qbit_prism_node_lineage`, where this node's own rows start and when its own
  log was last proved complete. Both are empty until the database is
  personalised.
- `qbit_prism_peer_sync_cursors`, how far this node has pulled each stream of
  the peer's rows, with `qbit_prism_peer_share_mark()`, the safe peer mark:
  every peer share row at or below it is committed here, and none below it can
  arrive later. `qbit_prism_peer_sync_conflicts` holds rows the peer sync found
  under an identity this node already holds with other content.

Migration 031 adds the index the peer sync's share pulls and the window cuts
read, `qbit_share_ledger_origin_seq_idx` on `(origin_node, share_seq)`, built
online leaf by leaf ([share ledger indexes](#share-ledger-indexes)).

The identity, lineage, cursors and conflicts are local state and never copied.
With `PRISM_DUAL_WRITER` off nothing reads or writes any of this except the
defaults, which leave every existing statement's result unchanged, and one
startup read: a single-writer frontend refuses a database whose carry-owner
journal holds rows, unless `PRISM_DUAL_WRITER_DOWNGRADE=1` marks the deliberate
rollback to one writer. Once a carry owner's database was lost, restored or
rebuilt, never start one before step 7's `chain_scan` check passes on the
node to be started, with every frontend of the other node stopped for good
([which node gives way](#which-node-gives-way)).

### Personalising a database

`qbit-prism-server node-identity set --index N` makes a database node A's
(`0`) or node B's (`1`). The bootstrap and cutover steps run it once per
database, before the node's first dual-writer start; a frontend never does.
Stop every frontend on the database first: a frontend reads whether its
database is personalised only at start (a single writer's rollup sweep, for
one, takes the progress row first only on a database personalised when it
started). It needs only `PRISM_DATABASE_URL`, takes `SETTLEMENT_LOCK` and
`ORDER_LOCK`, and in one transaction:

- sets every copied table's `origin_node` default to `N`, so every row the
  node writes carries its index without any statement naming it;
- gives `share_seq`, `payout_entry_seq` and `carry_forward_seq` the node's
  parity: they step by 2, node A on even values and node B on odd, continuing
  above every value the database holds, so keys two nodes allocate never
  collide;
- confines the session sequence to the node's half of the extranonce1 space,
  `[1, 2^31-1]` for A and `[2^31, 2^32-1]` for B, cycling within it, where
  migration 009's reservations still keep a wrapped value from being reused;
- records the identity and the floors of the node's own rows.

Run again on a database that is already node `N`'s, it restores anything lost
since and changes nothing else. A database that is the other node's is
refused: a physical copy of the peer's database is re-personalised instead
([below](#rebuilding-a-node-from-its-peer)). `node-identity show` prints the
identity and lineage as JSON.

A dual-writer frontend checks its database at start. If a default, a key
sequence's parity or the session range was changed after personalisation, it
refuses to start, naming each, until `node-identity set` runs again. A
database with no identity, or the other node's, is reported: the frontend runs,
but the peer sync does not, and the frontend admits no miners. The peer sync
checks the database again every 30 seconds. Once it has seen the database
ready, a change of any of these while the frontend runs stops the frontend with
an `ALERT`, refusing every share until it has exited. Its restart applies the
checks above.

### The peer sync

With `PRISM_DUAL_WRITER` on, each frontend runs one peer sync task. It pulls
the rows the peer originated, by identity, over `PRISM_PEER_DATABASE_URL` as
the peer's read-only `prism_peer_sync` role, moving to
`PRISM_PEER_DATABASE_URL_FALLBACK` when a path fails and back to the first path
every 30 seconds. It passes every `PRISM_PEER_SYNC_INTERVAL_MS`, or at once
while a batch of `PRISM_PEER_SYNC_BATCH_ROWS` was full; after a failed pass it
waits longer each time, up to 5 seconds or the interval, whichever is longer. Every read on the peer is one
statement: the peer session runs with an 8 s `statement_timeout`, under the
client's 10 s bound, and never holds a transaction open, so a sync that dies
mid-read leaves the peer no snapshot to hold (#738).

Each pass first checks that this database is personalised as this node, that
the peer's is personalised as the other node, that the peer runs this
cluster's fingerprint, and that both carry the same columns of every copied
table. If any check fails it syncs nothing, says why in an `ALERT` log line,
and sets `qbit_prism_peer_sync_refused{reason}`. What a refusal for differing
columns costs while it lasts, and the upgrade order that keeps it short, are
under
[upgrading, rolling back and restoring a pair](#upgrading-rolling-back-and-restoring-a-pair-across-a-schema-change).
After the checks it pulls, in this order:

1. **Shares** and their header mappings, in `share_seq` order. The pull scans
   the peer's whole ledger from its cursor. Each node commits its own shares
   in `share_seq` order under `ORDER_LOCK`, and raises its own sequence above
   every peer share, under `ORDER_LOCK`, before it inserts it. So once a
   position is visible on the peer, no share of the peer's below it can still
   commit, and the cursor never passes a share the peer may yet commit. The
   cursor is the safe peer mark, `qbit_prism_peer_share_mark()`: every peer
   share at or below it is in this database, and none below it can arrive
   later. Partitions are attached before a share beyond the lead is inserted.
2. **The carry-owner journal**, re-read whole every pass.
3. **Landed blocks**, each whole in one transaction, block row first: the
   block with its audit snapshot and bundle, payout entries, carry rows and
   CTV fanouts. Only the immutable landing facts are copied. The block lands
   here `prepared`, its payouts and carry `immature`, and its fanouts
   `awaiting_maturity` with no claim, so nothing counts until this node's own
   reconciler confirms the block. A block whose hash this node already holds,
   its own landing or an adoption, is skipped whole, and its facts are
   compared. A block waits until the share mark covers its window.
4. **Prepared jobs**, each with its template and balance blob, the blobs
   first, in chunks of at most 1,000 jobs and 2 MiB of JSON (#785). Each chunk
   is its own transaction under the cluster row's `FOR KEY SHARE`, the
   blob-GC fence, and advances the cursor through its last job. A chunk that
   fails stops the pass: the chunks before it stay applied, and applying them
   again changes nothing. A job whose blobs alone exceed 2 MiB goes alone.

Landed blocks and prepared jobs have no lock that orders their commits, so
their pulls stop at the peer's sync barrier: every `sync_seq` is drawn under an
advisory lock the drawing transaction holds shared until it ends. The puller's
one statement, `qbit_prism_sync_barrier()`, tries the lock exclusively for its
own transaction only, never waiting, and reads the sequence under it. Every
row at or below that position has committed or never will, and a stalled
puller can never leave the lock held.

**Conflicts.** A pulled row under an identity this node holds with other
content is never written over. Examples are a share whose header this node
credits to another share, a block with other landing facts, or a payout or
carry key reused. Each is recorded once in `qbit_prism_peer_sync_conflicts`,
counted on every sighting in `qbit_prism_peer_sync_conflicts_total{table}`, and
logged as an `ALERT`, and the stream moves past it. Any other failure to apply
a row, such as a lock or statement timeout, stops that stream's cursor before
the unit that failed: what the pull committed before it (whole blocks, whole
chunks of prepared jobs) stays and is counted, and the next pass applies the
rest again; the other streams go on meanwhile. The
stream's `qbit_prism_peer_sync_lag_seconds` grows while it fails, and after
20 failed passes in a row an `ALERT` line names it, repeated every minute
while it lasts. In normal operation the conflicts table stays empty:
investigate any row in it.

A refused peer share or prepared job is quarantined for good. It stays in the
conflicts table, is never inserted and is never read again. The pull moves
past it and nothing ever moves back, so the safe peer mark only rises, and no
peer share is inserted at or below a mark already passed: a window cut there
stays whole. The highest refused key of each of the two streams is kept as
that stream's `ingested_through` in `qbit_prism_peer_sync_cursors` (NULL
while none was refused); the node holds every peer row it scanned above it.
Adopting a block needs every row of its window and its prepared record, so
the peer's found-block wait confirms a block only when its window starts
above the highest refused share and its prepared record lies above the
highest refused one. Until the windows have moved past a quarantined share,
each wait runs to its bound and counts `timed_out`. There is nothing to
reset.

**The own-log latch.** `qbit_prism_peer_sync_own_log_caught_up` is the peer
sync's one readiness input. Until it is set, the Stratum listeners, the
refresh and the submit loop wait. It is unset at start, and is set once this
node holds every row it originated that the peer holds. The node pulls back
any it lacks (its own shares, landings, prepared jobs and journal rows).
Landings and prepared jobs commit out of order, so it reads every one of its
own the peer holds since the node was personalised: the key and a digest of
the immutable facts of each landing, then whole only the landings missing
here or held with other facts, and each prepared job whose expiry has not
passed (it prunes expired ones itself). It then raises its own
sequences and ledger clock above everything the peer has seen of it, and
records the system identifier and WAL timeline it verified on in
`qbit_prism_node_lineage`. If the peer cannot be reached or read at start, the
latch is set when the database is still on that server, so a plain restart
or a crash recovery serves. A new identifier or timeline, or no record, is
rollback evidence: the latch stays unset, `qbit_prism_peer_sync_rollback_evidence`
reads 1, and the node waits for the peer. Once recovery finds an own row
missing, the node first forgets its last verification, so a recovery cut
short (a peer that fails partway, a crash) leaves it waiting for the peer
even after a restore that kept the timeline. If an own row that recovery
compares differs from the one here, the own log has diverged: the
conflict is recorded, the verification is forgotten, and the latch stays
unset, with or without the peer, until an
operator decides. Losing the peer later never clears the latch. A change of
identifier or timeline while the frontend runs, a restore or promotion under
it, stops the frontend with an `ALERT`, refusing every share until it has
exited. Its process manager restarts it, and the restart serves nothing until
own-log recovery completes. A carry owner restored under its frontends can
lack landings its peer had not pulled, and pays them again once that recovery
completes: stop its frontends before any restore
([which node gives way](#which-node-gives-way)).

**Found blocks.** A dual-writer node has no failover standby, so
`PRISM_OFFER_STANDBY_APPLICATION_NAME` and `PRISM_OFFER_STANDBY_FLUSH_WAIT_MS`
stay unset. Before a found block's `submitblock`, the node waits up to
`PRISM_PEER_INGEST_WAIT_MS` (250 ms by default) for the peer's cursors to cover
its shares through the block's window and the prepared record the block was
built on, the one its issued job names, with none of them quarantined there as
a conflict: what the peer needs to adopt the block if this node dies. The bound
covers the node's own read of those needs too; if that read fails, or the
issued job or its prepared record is no longer held here (pruned while the
block waited), the block is offered at once, counted `unreachable`. The wait
keeps one connection open to the peer on each path, tries the path that
answered last first, and gives each path an even share of the time left, so a
path that hangs cannot use up the other's. The block is offered whatever the
wait finds, counted in `qbit_prism_peer_sync_offer_waits_total{outcome}`.

**Hashrate rollups and the share archive.** Both assume a row never commits
below one already folded, which holds for a node's own shares but not for
the peer's: the sync inserts them later, below shares this node already
holds. The rollup sweep runs as on a single writer, and a peer share that
lands below its watermark is folded into the rollups by the pull that
inserts it, in the same transaction; the two serialise on the rollup progress
row, which every frontend on a personalised database takes before its sweep,
`PRISM_DUAL_WRITER` on or not. Before the first sweep there is no row: that
sweep creates it first, and a pull that finds none locks the table against
it until the pull commits, so the two serialise from the start. A pull never
writes the row, so a missing row still means no sweep has run. So the rollups never wait for the peer. The
archive does: `share-archive
plan` holds back every partition the safe peer mark has not passed (its
`rollup_watermark` condition says so), since the peer's rows can still land
in it. While the peer is down, partitions stop leaving. If the peer will be
rebuilt from this node (below), its rows this node has not pulled are lost
anyway; declare so, and the archive goes on without the mark:

```sql
UPDATE qbit_prism_node_lineage SET peer_tail_lost_at = clock_timestamp();
```

Clear it (`SET peer_tail_lost_at = NULL`) once the rebuilt peer syncs.
`node-identity repersonalise` clears it on the rebuilt node. `share-archive
plan` reads the database, which stays personalised: after a downgrade to a
single writer (`PRISM_DUAL_WRITER_DOWNGRADE`; once a carry owner's database
was lost, restored or rebuilt, never before step 7's `chain_scan` check
passes on the node to be started, with every frontend of the other node
stopped for good,
[which node gives way](#which-node-gives-way)),
declare the peer's tail lost too, or the archive waits for a peer that no
longer syncs. Never declare it
for a peer that will come back with its own database: its unpulled shares
could then arrive into a partition that has left, where the share stream
stops until the partition is restored.

**The peer's sync role.** Each node's database grants the other node's
pulls one login role, `prism_peer_sync`, with no write right anywhere, and
these grants only. `tests/dual_writer_sync.rs` runs every read of the sync,
the own-log check and the found-block wait as a role holding exactly these:

```sql
GRANT CONNECT ON DATABASE <prism database> TO prism_peer_sync;
GRANT USAGE ON SCHEMA <prism schema> TO prism_peer_sync;
GRANT SELECT ON qbit_share_ledger, qbit_prism_share_hashes, qbit_pool_blocks,
    qbit_prism_audit_snapshots, qbit_pool_audit_bundles, qbit_pool_payout_entries,
    qbit_payout_carry_forward, qbit_ctv_fanout_sets, qbit_ctv_fanout_artifacts,
    qbit_prism_templates, qbit_prism_balance_snapshots, qbit_prism_jobs,
    qbit_prism_node_roles TO prism_peer_sync;
GRANT SELECT ON qbit_prism_node_identity, qbit_prism_node_lineage,
    qbit_prism_peer_sync_cursors TO prism_peer_sync;
GRANT SELECT (config_fingerprint) ON qbit_prism_cluster TO prism_peer_sync;
GRANT SELECT ON SEQUENCE qbit_prism_sync_seq, qbit_share_ledger_share_seq_seq TO prism_peer_sync;
```

Reads of the share ledger go through its parent, so new partitions need no
grant. The sync also calls `qbit_prism_sync_barrier()` and reads the catalogs,
which every role may do by default. Each frontend holds up to two connections
for its sync and, on each path, one for the found-block wait, one for the
carry-owner guard and one for the broadcaster's check of a silent finder. Allow
the role at least five per frontend, or eight with a fallback path, plus one
per path while a `carry-owner` command runs, with room for a restarted
frontend's old sessions until the peer drops them. The role's settings bound what a dead
puller can hold on the peer: `default_transaction_read_only = on`,
`statement_timeout = '8s'`, `lock_timeout = '2s'`,
`idle_in_transaction_session_timeout = '5s'`, and TCP keepalives with a 10 s
`tcp_user_timeout`. Every frontend also sends these settings when it
connects.

**Watching it.** `qbit_prism_peer_sync_lag_rows{stream}` and
`qbit_prism_peer_sync_lag_seconds{stream}` measure how far each stream is
behind. `qbit_prism_peer_sync_peer_reachable`, `qbit_prism_peer_sync_path{path}`
and `qbit_prism_peer_sync_failures_total{path}` show the peer and its paths.
`qbit_prism_peer_sync_rows_total{table}` counts the rows inserted. While a
`qbit_prism_peer_sync_refused` reason is 1 no pull measures the lag:
`lag_rows` stays what the last pull found, or 0 on a frontend started
since, and proves nothing, while `lag_seconds` keeps growing from when the
stream was last caught up, or from that frontend's start
([the signal](#upgrading-rolling-back-and-restoring-a-pair-across-a-schema-change)).

### Restoring a node from its own backup

Stop every frontend of the node, then restore the node's own backup. If the
two databases' schema migrations differ, migrate the one that is behind
before the restored node's frontends start (the end of this section says
how). A restore that is to take a migration back has to end before that
`migrate` ([taking a migration back](#taking-a-migration-back)). Then, after
a restore that keeps the timeline, clear the verification (below). If the
node is the carry owner, always set
`PRISM_CARRY_OWNER=false` on every frontend first: it may have lost landings
the peer had not pulled, as during a peer-sync halt, while a sync that
succeeds was still catching up, where the peer passed a block by as a
recorded conflict, or, with the sync healthy, when a block was found shortly
before
([which node gives way](#which-node-gives-way); where step 7's check there
can never pass, no carry is paid from then on).
Only then start the frontends in dual mode as usual. The own-log latch keeps
the node out of service until it has pulled back its own rows the peer holds.
pgBackRest's normal restore
recovers through the WAL archive and starts a new timeline, which the latch
reads as rollback evidence even with the peer down, so the node waits for the
peer. A restore that keeps the timeline, such as a base backup started without
recovery or a filesystem snapshot rollback, is caught only when the peer is
reachable at start and its first pass neither fails nor is refused, which
cannot be known before the start. After every such restore, clear the
verification first, so the node waits for the peer:

```sql
UPDATE qbit_prism_node_lineage
SET verified_system_identifier = NULL, verified_timeline = NULL, verified_at = NULL;
```

Start the node's frontends only after that, and leave none running through
the restore. A frontend that runs through a restore that keeps the timeline
is not stopped by it and never reads the cleared verification: its latch is
already set, and each of its passes compares only the system identifier and
the timeline, which that restore keeps. It goes on serving on the restored
ledger.

The node's wait for the peer has no end of its own, after either kind of
restore: while it lasts, `qbit_prism_peer_sync_rollback_evidence` reads 1 and
`qbit_prism_peer_sync_own_log_caught_up` reads 0.

**A restored database whose schema differs from the peer's.** Own-log
recovery reads the peer, and while the two databases' copied columns differ
the peer sync refuses the peer before recovery runs
([the peer-sync halt](#upgrading-rolling-back-and-restoring-a-pair-across-a-schema-change)).
What the restored node then does depends on the restore.

After a restore that starts a new timeline, as pgBackRest's normal restore
does, the timeline is rollback evidence, so the latch is not set without the
peer either. A node restored that way while the sync is refused for differing
columns, or to a point before a migration that gave its peer a column
on a table carried whole, never becomes ready by waiting. It logs
`ALERT: rollback evidence: …; this node does not serve until the peer confirms
its own log` once and `ALERT: the peer sync refuses this peer` every pass;
`qbit_prism_peer_sync_own_log_caught_up` stays 0,
`qbit_prism_peer_sync_rollback_evidence` reads 1, and
`qbit_prism_peer_sync_refused{reason="schema"}` reads 1 there. It reads 1 on
the peer too when the peer's binary carries the column that differs; a peer
whose binary keeps that column local does not compare it, and pulls on. The
container healthcheck passes while the own log is behind, so it does not show
this
([the container healthcheck](prism-dual-writer-readiness.md#the-container-healthcheck-dual-mode)).

After a restore that keeps the timeline, a filesystem or volume snapshot, the
node serves at once, on the restored ledger. The latch treats a refused peer
as an unreachable one, so the first refused pass sets it from the node's own
database. Own-log recovery has not run, and only recovery raises the node's
sequences above what the peer has seen of it, so the node issues keys again
that the peer already holds for other rows.

Nothing repairs that afterwards, and little of it can be recorded as a
conflict. While that frontend runs, recovery does not run, since it runs only
while the latch is unset, so the end of the halt changes nothing. A frontend
restarted after the halt has ended does run recovery, and for these rows
recovery never looks at a key that was issued again:

- shares below the position from which it compares the node's own shares
  ([own shares after a rollback](#own-shares-after-a-rollback));
- a landed block's own row, compared by its hash, where no unique index
  holds a `sync_seq`, and its audit snapshot, audit bundle and fanouts, keyed
  by hashes and not by a sequence;
- prepared records, keyed by a random identifier, with their blobs, keyed by
  their digests.

Journal rows are compared by their epoch, which is the greater of the wall
clock in milliseconds and one above the highest epoch the database holds for
either node. With synchronized clocks a restored node does not issue an epoch
again. Where it does, because a lost epoch ran ahead of this node's clock,
recovery stops on it as on any own row that differs.

If recovery finds an own row missing here, it forgets the verification and,
if the database still held one, logs once `ALERT: own rows the peer holds are
missing here although this database showed the evidence of its last own-log
verification (a restore that kept the timeline): the verification is
forgotten, and this node does not serve until it has recovered them from the
peer`. That line says rows were missing, not that a key was issued again:
recovery does not stop on it and no conflict is recorded, and that frontend
serves only once recovery completes.

<a id="own-shares-after-a-rollback"></a>
The node's own shares come first. Recovery compares them with the peer's
copy from the lower of two positions: this database's own cursor over the
peer's shares, and the point where a search down from the highest own share
held here finds that the two copies stop agreeing. That search runs only if
the highest share of this node's that the peer holds, at or below the
highest held here, is missing here or differs. From the starting position
up, in the ranges both databases keep attached, a share the peer holds and
this database lacks is put back. Two kinds are conflicts: a share held here
with other content than the peer's row under the same `share_seq` or share
ID, and an accepted share held here, above the highest share the peer
refused, that the peer's cursor over this node's shares has passed and the
peer does not hold. Each is logged as `ALERT: the peer sync found a row this
node already holds with other content, or could not insert it; the local row
is kept and the peer's is not applied`, recorded in
`qbit_prism_peer_sync_conflicts` with this node as `origin_node`, and
counted in
`qbit_prism_peer_sync_conflicts_total{table="qbit_share_ledger"}`. The local
row is kept. When the comparison ends, recovery stops, before it reads back
landings, prepared records or journal rows, and every later pass meets the
recorded shares again and stops. Each logs `peer sync pass failed` with
`own-log recovery met rows this node holds with other content (…); the own
log has diverged from the peer's copy of it and this node does not serve
until an operator resolves qbit_prism_peer_sync_conflicts`. A restart
changes nothing, with the peer or without it. Nothing in this guide repairs
that state in place (#972). A
[rebuild of the node from its peer](#rebuilding-a-node-from-its-peer) ends
it by giving the database up: the copy holds this node's rows as the peer
holds them, and `node-identity repersonalise` empties
`qbit_prism_peer_sync_conflicts` and sets the node's keys above everything
the peer has read of it. That costs every row the node wrote that the peer
had not pulled, the shares it appended after the rollback that the peer
never read among them, and a carry owner starts with
`PRISM_CARRY_OWNER=false` as after any rebuild
([which node gives way](#which-node-gives-way)). Before the copy of the peer
is taken, stop the node's frontends and then its database, and keep that
database, as for any node that gives way: no other holds the rows the peer
had not pulled, and while it still answers, the peer can pull rows from it
that the copy will lack. No rebuild has been run from this state: this is
read from the code.

A database that was rolled back and then appended to can hold such shares:
its share sequence went back with it, so the shares appended first can lie
at `share_seq` values the peer has already read past, where it holds the
lost shares or nothing. A pull of the peer's shares raises the sequence
above the rows it inserts. Shares appended after a pull that raised it above
everything the peer had read of this node's shares are not among them; on a
node that is taking shares, one appended before such a pull is likely and
not certain. Recovery meets such a share only while its comparison starts
below it. It starts above once the node's own pulls have moved its cursor
past the share and the peer has pulled a share the node appended since: the
highest share of this node's that the peer holds is then alike here, and
nothing is searched for.

If recovery meets no conflict, it completes, raises the sequences and sets
the latch, and the node serves. Shares below the position it started from
are not compared: a lost one stays missing here, a reused key stays
different on the two nodes, and no conflict is recorded (#972, #1004).

Another case that can be recorded is a landed block the restore lost.
Recovery reads such a block back whole, and its payout and carry-forward rows
carry `payout_entry_seq` and `carry_forward_seq`: primary keys, drawn from two
more of the node's sequences, which the restored node issues again. If the node
has landed another block since the restore, that block's rows may hold the
same keys. The insert of the lost block then fails on the duplicate key, the
block is recorded in `qbit_prism_peer_sync_conflicts`, and recovery stops with
`own-log recovery met rows this node holds with other content`. The peer's
pull of the new block can meet the same keys from its side: it records the
conflict there and passes that block by. Neither repairs anything.

The only protection is the procedure above, before the restored node's first
start: with every frontend of the node stopped since before the restore,
clear the verification, so that it waits for the peer whatever the peer
answers, and migrate, so that the wait can end.

Wherever recovery meets an own row that differs here, it stops with that
message and the row is recorded in `qbit_prism_peer_sync_conflicts`. "Does
not serve", in the message, means that frontend alone: its latch stays unset
and it refuses shares, while its process keeps running and the node's
frontends that were not restarted keep serving.

The wait after a new timeline and the serving after a kept one both hold for
a column on a table carried whole. If the two databases differ only in a
column of `qbit_pool_blocks` or `qbit_ctv_fanout_artifacts` that the peer's
binary lists, nothing is refused: the peer's passes fail with `<table> has no
column <name>`
([two tables carried by a fixed list](#two-tables-carried-by-a-fixed-list)),
and a restored node on an older binary, whose list lacks the column, recovers
its own log and serves while they fail. Migrating the restored database ends
that too.

<a id="taking-a-migration-back"></a>
**A restore that takes a migration back.** Where the peer's database cannot
be migrated and this node gives way
([which node gives way](#which-node-gives-way)), the restore must end before
this node's `migrate` committed. A restore through the WAL archive that is
given no recovery target does not: pgBackRest's normal restore
(`--type=default`) recovers to the end of the archive, the `migrate`
included, whichever backup it starts from. The columns then still differ and
the sync still refuses, so the node, which served until it was stopped for
the restore, is on a new timeline and never becomes ready (above).

Before the restore replaces the database, read when `migrate` recorded each
version:

```sql
SELECT version, applied_at FROM qbit_prism_schema_migrations ORDER BY version;
```

`applied_at` is the database server's clock when the version was recorded. A
migration that adds a column records its version in the transaction that
adds the column, before that transaction commits. Take the earliest
`applied_at` among the versions the peer's list lacks, and give the restore
a target time just before it (PostgreSQL's `recovery_target_time`), written
as PostgreSQL prints it, with its UTC offset. With pgBackRest that is
`--type=time` and `--target=<time>`, with `--target-action=promote` so that
recovery ends at the target. With the default action, `pause`, the server
waits in recovery, where it can still hold the table locks of the unfinished
`migrate`: a read of the migration list then waits behind them until
`SELECT pg_wal_replay_resume();` ends recovery. The restore has to start
from a backup that ended before the target, since PostgreSQL cannot recover
to a time before the end of the backup it starts from. pgBackRest chooses
such a backup itself for `--type=time` unless `--set` names one.

When recovery has ended (`SELECT pg_is_in_recovery();` answers `f`), and
before any frontend starts, read both databases' lists (below). The restored
database's must hold no version that the peer's lacks. If it still holds
one, the target was too late: start no frontend, and restore again with an
earlier target, since recovery replays only forward. Migrating the peer,
the advice below for that state, is what could not be done.

Every row this node wrote after the target is lost unless the peer had
pulled it; what the peer had pulled, own-log recovery brings back. The end
of recovery starts a new timeline, which is rollback evidence, so the latch
is unset and the node waits for the peer, as after any restore that starts
one. With the same columns on both databases again, the first pass of each
frontend that reads the peer recovers the node's own log and sets the latch,
and the node is ready again. Start the frontends with the binary they ran
before the `migrate`: one of the newer release refuses the restored database
(below). If the node is the carry owner, this is a restore like any other:
`PRISM_CARRY_OWNER=false` first, as at the head of this section.

No such restore has been run against a pair, and none with pgBackRest: its
options are given here as its documentation (2.60) describes them.

Before the restored node's frontends start, read the migrations each database
records:

```sql
SELECT version FROM qbit_prism_schema_migrations ORDER BY version;
```

If the peer's list holds a version the restored database lacks, run
`qbit-prism-server migrate` on the restored database, with the newest release
whose `migrate` has run on the peer's. A binary of that release refuses the
restored database until then (`database schema is missing migration(s) …`).
An older binary, the kind that serves the peer's migrated database with only
a warning, starts on the restored one, and waits or serves as above. If the
restored database's list holds a version the peer's lacks, the peer's
database is the one to migrate, with the newest release whose `migrate` has
run on the restored one, unless the restore was to take that version back:
then it ended too late, and is run again
([taking a migration back](#taking-a-migration-back)). Once both databases
carry the same columns, the next
pass of a node whose latch is unset recovers its own log and sets the latch.

### Rebuilding a node from its peer

A node whose disk was replaced is rebuilt from a physical copy of its peer's
database (`pg_basebackup`, then promoted). The copy says it is the peer, so
before the rebuilt node's frontend first starts,
`qbit-prism-server node-identity repersonalise --index N` makes it node `N`'s.
If the node is the carry owner, always set `PRISM_CARRY_OWNER=false` on
every frontend before the first start, whatever the peer sync showed when its
disk was lost
([which node gives way](#which-node-gives-way)).
The copy lacks every landing of the owner's that the peer had not pulled, and
no state of the sync proves that there is none: a sync that succeeds can
still be catching up, or have passed a block by as a recorded conflict. And
a block the owner found shortly before the loss can
still be landed nowhere: the peer adopts it only at its 60th confirmation,
about an hour, and logs nothing about it before. An owner rebuilt and paying
before such a block is landed and confirmed in its own ledger pays again
what the block paid. `carry-owner transfer --reason <text>` without `--confirm`
writes nothing and always refuses on an owner. Run it there without
`--from-height` and with every earlier coinbase tag and fee program
(`--also-tag`, `--also-fee-program`), since a scan without them can miss a
block. Check that the report's `scan.tip_height` is the network's tip: while
this node's qbitd catches up, the scan passes without reading the newest
blocks. Read that tip from another synced node, such as the peer's, never
from this node's qbitd. Once its `chain_scan` check shows `"ok": true` at that
tip, set `true` and restart every frontend, unless the report's
`this_node_not_owner` check shows `"ok": true` as well: step 7 of
[which node gives way](#which-node-gives-way) says what comes first then.
Where the check can never pass (step 7), no carry is paid from then on.

Run `node-identity repersonalise` with `PRISM_DATABASE_URL` naming the rebuilt
node's database, once it is promoted, with every PRISM process that uses that
database stopped. It refuses, changing nothing:

- unless the database's identity names the other node;
- while an instance row that is neither `drained` nor `stopped` has a
  heartbeat younger than 60 seconds by the database's clock: a frontend may be
  running on it. The rows the copy carried from the peer's own frontends stop
  counting 60 seconds after the copy stopped following the peer;
- on the server the peer last proved its own log on (the same system
  identifier and timeline): that is the peer's own database, not a promoted
  copy;
- when the copy carries no such proof (a peer never verified, or one whose
  own-log recovery forgot it), since nothing then tells the peer's own
  database from a copy, unless `--unverified-copy` says the operator made
  sure this is the promoted copy;
- when the peer's server, read first over `PRISM_PEER_DATABASE_URL` or else
  `PRISM_PEER_DATABASE_URL_FALLBACK`, reports this database's system
  identifier and timeline: the peer's own database again. If either setting
  is set and neither path can be read within 10 seconds, it refuses too,
  unless `--unverified-copy` is given. That flag also lifts the refusal
  above, so give it only once you have made sure this is the promoted copy;
- while the schema holds a table that the dual-writer table inventory
  (`crates/qbit-prism-server/src/ledger/table_inventory.rs`) does not
  classify, or lacks one it names.

In one transaction, under `SETTLEMENT_LOCK` and `ORDER_LOCK`, it resets what
the inventory classifies as the peer's own state, and keeps the rest:

- **Cleared**, the peer's in-flight work, which this node must neither settle
  nor credit a second time: its found-block candidates and their deferred
  shares, its sessions' reservations, its frontends' registrations, its CPFP
  funding and retired funding, its sync conflicts, and its issued jobs (the
  prepared records stay). The peer's fanout claims are handed back, due at once
  unless held.
- **Kept**, what is derived from rows both nodes hold, or is history this
  database carries: the block, payout and carry states and the publication
  ordinals, the balance summary, the cluster row (payout revision, chain epoch,
  ledger clock, chain view, fingerprint, and any halt), the divergences, the
  broadcast history, the rollups and vardiff hints, the submission hold, the
  operator journals, the partition catalog and the schema record. Cleared, these
  would change balances or audits; this node's workers move them on from the
  copy's values, as after any restart. A halt or a submission hold the peer
  recorded therefore holds here too: check `fatal-state show` and
  `submission-hold show`.
- **Rewritten**, this node's identity and keys: the personalisation `set`
  performs, with every key above every key the database holds and above every
  position the peer reached in this node's old streams, so the peer pulls every
  row this node writes from now on; the floors, with no own-log verification,
  so the check runs before the node serves; and the sync cursors. The shares
  cursor starts at the peer's newest share in the copy, which holds every peer
  share at or below it (each node's own shares commit in `share_seq` order).
  The block and prepared-record cursors start at the peer's floor: those rows
  commit in no `sync_seq` order, so the first pull reads them again, skipping
  each one the copy holds.

It prints the identity and lineage, and under `repersonalised` the identity the
copy carried, the floors, the rows cleared and reset in each table, and the
cursors. Only the rows this node wrote that the peer had not pulled before the
disk failed are lost; the peer never had them.

A node restored from its own backup is not a copy of its peer: its identity is
its own, so the command refuses it, and its own-log recovery completes it. A
new, empty database followed by a full pull is not supported: rows from before
3.1 are never pulled.

### Upgrading, rolling back and restoring a pair across a schema change

Every pass of [the peer sync](#the-peer-sync) reads both nodes' catalogs and
compares the columns it carries of every copied table, before it pulls
anything. When they differ it pulls nothing, so that no cursor passes rows
whose new column this node would drop. Eleven of the thirteen copied tables
are carried whole: every column except the ones the binary names as this
node's own (`maturity_state` of the payout entries and of the carry rows,
`canonical_audit_bytes` of the audit bundles). `qbit_pool_blocks` and
`qbit_ctv_fanout_artifacts` are carried by a fixed list of columns
([below](#two-tables-carried-by-a-fixed-list)).

A release whose migration adds a column to a table carried whole therefore
stops the sync, in both directions, from the moment one node's database has
the column until the other's has it too: a **peer-sync halt**. It is not the
cluster halt of a fatal state, and both nodes keep serving their own miners.
Each frontend compares for itself, so with the old binaries on both nodes
every frontend of both refuses. The first pass after the second database is
migrated pulls again: nothing is restarted and nothing is reset.

No upgrade from 3.1.0 to 3.1.3 halts the sync. Their only migration is 032,
which adds no table or column.

**The signal.** While the halt lasts, every frontend of both nodes logs on
every pass `ALERT: the peer sync refuses this peer`, with `the peer's copied
tables carry other columns: <table> (only here: […]; only on the peer: […])`,
and sets `qbit_prism_peer_sync_refused{reason="schema"}` to 1. The same reason
is set while either database lacks a valid `qbit_share_ledger_origin_seq_idx`
(migration 031), and the log line says which. For the peer's database it is
the same ALERT, with `the peer's database has no valid …`. For this node's
own it is `ALERT: the peer sync does not run`, every 30 seconds, with `this
database has no valid …`, and `qbit_prism_peer_sync_peer_reachable` reads 0,
because that pass stops before it reads the peer.

Watch the refusal gauge, not the lag. A pass that refuses the peer for its
columns has reached it, so during a halt `qbit_prism_peer_sync_peer_reachable`
stays 1, and it publishes each stream's `lag_rows` as the last pull left it
while its `lag_seconds` grows: a stream that was caught up keeps 0 rows while
its seconds grow from the pass that last read it caught up, one that was
behind keeps its rows while its seconds grow, and a frontend restarted during
the halt reads 0 rows on every stream with seconds counted from its start. A
`lag_rows` of 0 proves nothing while a refusal reason is 1.

**The order that keeps the halt short.** Migrate both databases first, and
only then replace binaries.

Confirm that both databases can be migrated before either is: `migrate` has
no dry run, and nothing but a restore takes a migration back. Rehearse the
release's `migrate` on a restored copy of each node's database. Use for each
run the database settings and the role that node's earlier migrations ran
with, and check that each database answers them from where the command will
run. Start when no long transaction is open on either database. Then:

1. Run the new release's `qbit-prism-server migrate` on node A's database and
   then on node B's, back to back, each as a one-off command with that node's
   database settings, while the old frontends of both nodes keep serving. The
   halt lasts from the moment the first database has the new column until the
   second has it.
2. On every frontend of both nodes, check that no
   `qbit_prism_peer_sync_refused` reason is 1 and that
   `qbit_prism_peer_sync_failures_total` does not rise. Across the frontends
   of each node, check that the sum of
   `qbit_prism_peer_sync_rows_total{table="qbit_share_ledger"}` rises again
   while the peer's miners submit shares: a node's frontends pull into one
   database from one cursor, and each counts only the rows it inserted
   itself, so one frontend's counter can stay flat while another's rises.
3. Replace the binaries node by node, as the release's notes describe.

If the second `migrate` fails, the halt goes on until it succeeds, with the
costs below and no time limit of its own. Run it again once its cause is
removed. One that could not take its table locks gives up after ten minutes
with `refusing to wait any longer for the table locks of …`, having changed
nothing, and names what holds them. End a client transaction it names, or
stop that node's frontends for the run. Stopping the frontends does not end
an autovacuum worker it names. One of these does:

- grant the migrate role `SET` on `deadlock_timeout` (`GRANT SET ON
  PARAMETER`, PostgreSQL 15 or later), or migrate as a superuser, so that
  PostgreSQL cancels the pass within an attempt. The refusal names this
  remedy only when the role could not lower the setting, or when that could
  not be checked; for a role that can, `migrate` lowers it itself;
- or an administrator cancels the pass with `pg_cancel_backend`, which for an
  autovacuum worker takes a superuser or, from PostgreSQL 18, a member of
  `pg_signal_autovacuum_worker`;
- or keep autovacuum off that table with `ALTER TABLE … SET
  (autovacuum_enabled = off)` until the migrate is done, and undo it then
  with `ALTER TABLE … RESET (autovacuum_enabled)`.

An anti-wraparound vacuum is left to finish
([the migration guide](prism-rust-migration.md#supported-2xx-source-schemas),
where it describes migration 027's table locks). Then migrate again.

Do not restore the first database to take its migration back while the
second `migrate` can still be made to succeed. That restore ends before the
first node's `migrate`
([taking a migration back](#taking-a-migration-back)) and loses, for good,
every row the node wrote after that point that its peer had not pulled: all
of its rows since the halt began, and what it wrote between that point and
the halt's start that was not yet pulled. Among
them are the shares its miners submitted in that time, and the landings of
the blocks it found in that time, whose accruals are then never landed unless
the peer held what it needs to adopt the block. If the second database cannot
be migrated at all, the other way out is to rebuild the second node from a
physical copy of its migrated peer
([rebuilding a node](#rebuilding-a-node-from-its-peer)), and it costs the
second node the same: every row it wrote that the peer had not pulled, its
shares and its blocks' landings since the halt began among them. Either loss
grows with every minute the halt lasts. A block either node loses that way
also stands in the way of a later `carry-owner transfer`, which refuses while
a pool block in its scan of the active chain has no landing rows on the node
that would acquire ownership (its `chain_scan` check). The scan cannot start
above the other node's last claim of ownership (`scan_start`), so it reads
the lost block, unless the other node never claimed ownership: then nothing
bounds `--from-height`, and a scan started above the block passes. So decide
early how long to keep trying the second `migrate`, and which node gives way
if it does not succeed.

<a id="which-node-gives-way"></a>
**Which node gives way.** Let the node that is not the carry owner give way:
[restore it](#restoring-a-node-from-its-own-backup) to a point before its
`migrate` ([taking a migration back](#taking-a-migration-back)) if its
database was migrated first, [rebuild it](#rebuilding-a-node-from-its-peer)
if second. For
a carry owner that gives way all the same, or that any other restore or
rebuild brings back, whatever the peer sync showed:

1. Stop the node's frontends and keep a copy of its database before the
   restore or the rebuild replaces it.
2. After the restore or the rebuild, set `PRISM_CARRY_OWNER=false` on every
   frontend, then start them.
3. Expect the guard's alert, and leave the setting `false`. No alert comes
   where the journal the node came back with does not claim ownership
   (`not_owner`): the peer may never have pulled the node's `acquire` or
   first `seed`.
4. Start neither node as a single writer before step 7's `chain_scan` check
   passes on the node to be started: stop every frontend of the other node
   for good first
   ([rolling back](../doc/release-notes-3.1.0-rc.1.md#rolling-back)), then
   run it on the node to be started the same way, with that node's
   dual-writer settings. A single writer pays carried balances from
   its own ledger, whatever `PRISM_CARRY_OWNER` says, and adopts nothing.
5. Optional: `carry-owner release --reason <text> --confirm` ends the alert,
   but then nothing alerts while no node pays carry. After it, and wherever
   the node came back without a claim (step 3), run no `carry-owner
   transfer` with `--confirm` on either node before step 7's check passes
   on the node that would take ownership.
6. If a frontend already started as the owner: set `false`, restart every
   frontend, and record every block the node found since; each may have paid
   carried balances a second time, and the reconciliation needs the list.
7. The setting goes back to `true` only when `carry-owner transfer --reason
   <text>` on that node shows `"ok": true` for its `chain_scan` check. Run it
   without `--confirm` and without `--from-height`, and pass every earlier
   coinbase tag and fee program (`--also-tag`, `--also-fee-program`): it
   writes nothing, it refuses on an owner whatever the scan shows, and a scan
   without them can miss a block. Check that the report's `scan.tip_height`
   is the network's tip: while this node's qbitd catches up, the scan passes
   without reading the newest blocks. Read that tip from another synced node,
   such as the peer's, never from this node's qbitd. Compare the report's
   `scan.tip_hash` with that node's block hash at the same height too: a
   qbitd on another branch can show the same height. After a halt that lost
   such landings the check stays false until the ledger is reconciled; an
   owner rebuilt with the sync healthy passes it once its last blocks are
   adopted and confirmed in its own ledger, which only running frontends do,
   and a last block that cannot be adopted keeps it false as a landing lost
   in a halt does.
   A block the other node lost in an earlier halt, or a foreign block with
   the pool's tag, keeps it false for good: safe, but no carry is paid. No
   procedure in this guide ends that state. Before a planned restore or
   rebuild of the owner, run the same command on the peer: a block its
   `chain_scan` names there with `no landing rows`, once more than 60 blocks
   deep, will normally keep the check false afterwards, unless the restore
   brings its landing back. When
   the check passes, read the report's `this_node_not_owner` check too. If it
   shows `"ok": false`, the journal claims ownership: set `true` and restart
   every frontend. If it shows `"ok": true`, the journal does not claim
   ownership, after a `release` (step 5) or because the peer never pulled
   this node's `acquire` or first `seed`: the setting alone then pays
   nothing, so first take
   ownership back with `carry-owner transfer`, this time with `--confirm`
   ([moving the carry owner](#moving-the-carry-owner), step 3), then set
   `true` and restart every frontend.

The reasons follow. Whichever node gives way, stop its frontends and keep a
copy of its database first: no other database holds its lost landings or
their fanouts. The blocks of the node that is not the owner are carry-free,
so the landings it loses paid no carried balance.
The carry owner's did: during the halt the owner goes on paying carried
balances down, and its peer pulls none of those landings. If the owner gives
way, the ledger it comes back with (its backup, with what own-log recovery
reads back from the peer, or a copy of the peer's) holds none of them, and
still shows as owed every carried balance they paid. Only a block found on
work the peer pulled before the halt can still be adopted. Nothing stops the
node from paying as the owner again: the [owner guard](#the-owner-guard)
compares the node identity, the setting and the journal, never landings. Its
next blocks pay those balances a second time.

Both payments are on chain and final, and nothing records the second one. The
lost blocks never land, so no divergence is recorded for them, and the later
blocks agree with the ledger they were built on. The only log lines that
report a lost block are adoption's, on each node, for a block within its
1,440-block lookback: `ALERT: a pool block on the active chain has no landing
rows here and no adoptable prepared record; …`, every 10 minutes from the
block's 60th confirmation, and `ALERT: giving up adopting a pool block …`
when it leaves the lookback. No command lands such a block: `candidates
recover` refuses a hash with no candidate row.

An owner that a restore or a rebuild brings back outside a halt can lack
landings in the same way, and no state of the sync proves that it does not.
A sync that succeeds can still be catching up: a block waits until the share
mark covers its window, and the stream reports that as lag, not as a
failure. A block the peer passed by as a recorded conflict
(`qbit_prism_peer_sync_conflicts`) stays missing while the stream moves on.
A block the owner found shortly before the loss can be landed nowhere until
its 60th confirmation, and adoption logs nothing about it before. So the
setting below is for every returned owner, and step 7's check is what shows
that no landing is missing.

Whenever a restore or a rebuild brings the owner back, to end a halt or not,
set `PRISM_CARRY_OWNER=false` on every frontend of the node before its first
start. A frontend starts with that setting although the journal names its
node the owner. Its guard then
never opens the carry gate: it reports `config_mismatch`, or, where the
node's latest journal row is an `acquire`, `setting_pending`. That frontend
builds carry-free work, and so does the peer (`not_owner`), so neither node
pays a carried balance or recovers a debt while this lasts.

Expect the guard's alert, and leave the setting `false`.
`qbit_prism_carry_owner_alert` reads 1, at once for `config_mismatch` and
after 30 minutes for `setting_pending`. The guard logs `ALERT: carry owner
guard: work is carry-free until an operator resolves the carry owner state;
…` with `reason=config_mismatch`, or `ALERT: carry owner guard: a
carry-owner release or transfer has waited 30 minutes for PRISM_CARRY_OWNER
to match this node's journal; carry payments wait until the setting is
changed and the frontend restarted`. The second line asks for the setting to
match the journal, as [the guard's table](#the-owner-guard) does outside this
case. Here that is `true`, and it starts the second payment. No alert comes
where the journal the node came back with does not claim ownership, as when
the peer never pulled the `acquire` or first `seed` that made the node the
owner: with
`false` the guard reports `not_owner`, which never alerts, and step 7 says
how such a node becomes the owner again.

The setting stops the second payment and repairs nothing. It is read only in
dual-writer mode: a single writer pays carried balances whatever it says, so
either node started as a single writer, which `PRISM_DUAL_WRITER_DOWNGRADE=1`
allows on such a database, pays those balances again. No command corrects the
balances by what the lost blocks paid, and ownership cannot move to the peer
either, whose ledger lacks the same blocks (the `chain_scan` refusal above).
Bringing the ledger back in line with those blocks' coinbases is manual work
for which no procedure exists (#1010).

`carry-owner release` on the returned owner pays nothing and ends the alert.
It checks only the node identity and the journal, and once the journal no
longer claims ownership the guard reports `not_owner`, or `setting_pending`,
still carry-free, if the setting is ever `true` again. It also lets
`carry-owner transfer` run on either node, which the owner's claim refuses
until then, and `chain_scan` is then all that stands before the second
payment. A node that came back without a claim (step 3) is in that position
with no release run. A scan can miss a lost block: one found under an earlier
coinbase tag or pool-fee program that is not passed to it, one above the tip
of a qbitd still catching up, or, on a node that can read no claim of
ownership by its peer, any block below the `--from-height` it is given: the
returned owner facing a peer that never claimed, or the peer where it never
pulled the returned owner's first claim. After a release, or where the node came
back without a claim, run no `carry-owner transfer` with `--confirm` on
either node before step 7's check passes on the node that would take
ownership. Until then no node pays carried
balances, and in neither case does anything alert on it.

A frontend that already started there as the owner pays carried balances once
its guard has read the peer. Set `false` and restart every frontend of the
node: one that is not restarted keeps its gate open. The restart does not
stop payment at once. Until the chain's next block, a block found on
carry-paying work issued before the restart can still be offered. A frontend
whose gate is closed takes it through
[the capture bound](#block-capture-and-payout-divergence-478): it offers the
block when the positive balances its coinbase was built on sum to no more
than `PRISM_CAPTURE_OVERPAY_CEILING_BPS` of its coinbase value (100 basis
points by default), and abandons it over that, or with capture off. Record
such a block with every block the node found as the owner since it returned.

**With CTV settlement on,** a node that gives way, owner or not, also loses
the fanout rows of its lost landings. Those blocks' covenant outputs can only
be spent by their fanout transactions, as after
[a lost replication gap](#work-from-a-lost-replication-gap-619), and
`backfill-ctv` rebuilds a fanout only for a block whose audit the ledger
holds. The copy kept of the node's database holds those rows.

Migrating both databases first works because an older binary starts and
serves on a database that carries migrations it does not know. It only logs
`database has schema migrations this server does not know; a later release
applied them`, which is how 3.1.0's and 3.1.1's `migrate` run while the
previous release serves. The column check
reads catalogs and never versions: with both databases migrated, the old
binaries read the same new columns on both sides, pull again and carry them.
A binary rolled back later does not reopen the halt, since the migration stays
applied on both databases.

Its limits:

- **A release that declares a capability** needs every frontend of a database
  stopped before its `migrate`, whatever the order: an older binary refuses a
  database that declares a capability it does not know
  ([bring up native instances](prism-rust-migration.md#bring-up-native-instances)).
  No capability has changed from 3.0.0-rc.6 to 3.1.3.
- **A column the new release keeps local.** To an old binary, a column a new
  release adds to a table carried whole is a copied column, even if the new
  binary names it as the node's own. With one database migrated it halts the
  sync like any other. With both migrated, each old frontend copies the
  peer's values of it into the rows it pulls, until that node's last old
  frontend is replaced. It compares the column too. An old binary compares a
  journal row or a prepared record it already holds with the peer's copy in
  every carried column, a prepared record's `expires_at` aside. It reads the
  peer's journal whole on every pass, and in own-log recovery, when a
  frontend starts and reads the peer, the node's own journal rows and
  unexpired prepared records as the peer holds them. So if such a column on
  `qbit_prism_node_roles` or `qbit_prism_jobs` differs between the two copies
  of a row, a pass records the peer's journal row in
  `qbit_prism_peer_sync_conflicts` with an `ALERT`, and own-log recovery
  records the node's own row and stops with `own-log recovery met rows this
  node holds with other content`: that frontend does not serve
  ([restoring a node](#restoring-a-node-from-its-own-backup)). No release
  from 3.1.0 to 3.1.3 adds such a column.
- **The two tables carried by a fixed list**: their new columns are neither
  compared nor carried ([below](#two-tables-carried-by-a-fixed-list)).
- **A release that adds a copied table.** The list of copied tables is fixed
  in the binary too. An older binary neither compares nor pulls a table it
  does not list, in any order of upgrade: no refusal announces the table, and
  its rows reach the other node only through a frontend whose binary lists
  it.

**What each state of the pair does.**

| State | The peer sync |
| --- | --- |
| Neither database migrated, old binaries | Pulls. |
| One database migrated, old binaries on both nodes | Every frontend of both nodes refuses with `schema`, if the migration added a column to a table carried whole: the halt. Otherwise it pulls. |
| Both databases migrated, old binaries on both nodes | Pulls again from the next pass. The old binaries carry every new column of the tables carried whole and none of the two fixed-list tables. |
| One node's binaries replaced | Pulls: the two catalogs are the same, and the check compares nothing else. What else differs between the two releases is in the new release's notes; keep this state short. Each frontend runs its own sync, so a node's database is pulled into by the old rules until its last old frontend is gone. |
| Binaries rolled back to an earlier 3.1 release | Pulls: the migration stays applied on both databases, and the earlier binary starts on it with the warning above. It carries by its own rules again: it copies and compares a column the newer release keeps local, the rows it pulls of the two fixed-list tables take the default, for good, in a column the newer release added to the list, and it neither compares nor pulls a copied table the newer release added. Where the two copies of a journal row or a prepared record differ in a column kept local, that is a conflict to the earlier binary, and a frontend whose own-log recovery meets it at start does not serve (the limits above); no release from 3.1.0 to 3.1.3 adds such a column. |
| One database restored to a point before a migration the other keeps | If the migration added a column to a table carried whole, every frontend whose binary carries that column refuses until both databases carry the same columns: the restored node's, and the peer's too unless its binary keeps the column local. Meanwhile a node restored onto a new timeline never becomes ready, and one restored on the same timeline (a filesystem or volume snapshot) serves at once without own-log recovery and issues keys the peer already holds, which nothing repairs later; a lost landed block is detected only if the node has landed another block since: stop every frontend of the node before the restore, and clear its verification and migrate the database that is behind before its first start. A restored carry owner's ledger still shows as owed the carried balances its lost blocks paid, and it pays them again unless every frontend of the node starts with `PRISM_CARRY_OWNER=false`: restore the node that is not the owner (above). If the migration added only a fixed-list column that the peer's binary lists, the peer's passes fail instead of refusing ([restoring a node](#restoring-a-node-from-its-own-backup)). |
| A 3.0.0 or 3.0.0-rc.6 binary on either database | No check written for this case refuses it. Never start one (below). |

**What the halt costs while it lasts.**

- **Found blocks are offered unconfirmed.** Before a found block's
  `submitblock`, the node waits for the peer's cursors to cover the block's
  window and its prepared record. The cursors do not move during a halt, so
  the wait of every block found on work the peer had not pulled before it
  runs to its bound, `PRISM_PEER_INGEST_WAIT_MS` (250 ms by default), and
  counts in `qbit_prism_peer_sync_offer_waits_total{outcome="timed_out"}`. The
  block is offered all the same. Each such block is exposed to an orphan race
  for up to that bound longer, and its wait no longer shows that the peer
  could adopt it.
- **A finder that dies cannot be adopted.** Adoption rebuilds a block from the
  finder's prepared record and its window's shares as held here
  ([blocks found by a dying node](#blocks-found-by-a-dying-node-s8)). During a
  halt those rows are not pulled. If a node dies with its disk, the blocks it
  found on work the survivor had not pulled have landing rows nowhere, and
  their accruals are not landed. Once such a block is 60 deep the survivor logs
  `ALERT: a pool block on the active chain has no landing rows here and no
  adoptable prepared record; its payout data exists only on the node that
  found it`, again every 10 minutes, and when the block leaves the 1,440-block
  lookback, `ALERT: giving up adopting a pool block that left the adoption
  lookback with no landing rows here; its payout data exists only where it was
  found`.
- **After about an hour, the same ALERT names a living peer's blocks.**
  Adoption does not ask whether the finder is alive. It tries every pool block
  60 deep that has no landing rows here, and a sync lag holds it back only
  while pulls succeed. So each node reports, with the first ALERT above and
  every 10 minutes, each block of its peer's whose landing it has not pulled,
  from the block's 60th confirmation until the sync pulls the landing. A
  block found on work this node pulled before the halt began can be adopted
  instead; when the sync resumes, each node skips the block it already holds
  and compares its facts. That an adopted block's facts equal those of the
  finder's own landing has not been established for this case: a difference
  is recorded in `qbit_prism_peer_sync_conflicts` and logged as an `ALERT`.
- **Payouts leave out the other node's work.** A window's cut admits the
  peer's shares only up to the safe peer mark, which stops rising
  ([window cuts](#dual-writer-window-cuts-028)). A block one node finds during
  the halt pays nothing for the work the other node's miners did during the
  halt. Those shares join only windows taken after the halt ends; a window
  already taken keeps its cut.
- **The share archive waits.** `share-archive plan` holds back every partition
  the safe peer mark has not passed, so partitions stop leaving, as while the
  peer is down. Do not declare the peer's tail lost for a halt: the peer comes
  back with its own database.
- **A running node stays ready.** A refusal never clears a set own-log latch.
  A frontend restarted during the halt sets it from its own database, as with
  the peer down, when the system identifier and timeline are the ones it last
  verified on. Neither node is withdrawn.
- **A node restored during the halt does not come back safely by itself.**
  After a restore that starts a new timeline, as pgBackRest's normal restore
  does, it never becomes ready until both databases carry the same columns.
  After one that keeps the timeline, a filesystem or volume snapshot, it
  serves at once on the restored ledger without own-log recovery, and issues
  keys the peer already holds. Nothing repairs that later, and a restart can
  detect it only where its comparison of the node's own shares still reaches
  a reused key, where the node reused a journal epoch, or where the restore
  lost a landed block and the node has landed another since.
  Stop every frontend of a node before it is restored. Before its first
  start, migrate the database that is behind, and after a restore that keeps
  the timeline clear the restored node's verification first
  ([restoring a node](#restoring-a-node-from-its-own-backup)). If the node is
  the carry owner, always set `PRISM_CARRY_OWNER=false` on every frontend
  before that start too
  ([which node gives way](#which-node-gives-way)).
- **Carry ownership stands.** The owner guard reads the peer's journal live,
  on its own connection and not through the sync, so the owner keeps paying
  and a restarted owner confirms the peer as usual. The carry owner does not
  receive the peer's blocks landed during the halt, so it pays less carry than
  it could and never more ([peer blocks](#peer-blocks)). That holds while the
  owner keeps its database. The peer does not receive the owner's landings
  either, so an owner that gives way to end the halt, restored or rebuilt,
  comes back owing the carried balances its lost blocks paid, and pays them
  a second time (above): let the other node give way. `carry-owner
  transfer` during a halt is untested, and its procedure waits for the old
  owner's last blocks to sync, which a refused sync never does: do not
  [move the carry owner](#moving-the-carry-owner) while a refusal reason is 1.

**Rolling back.** Roll back binaries, never the schema. Between 3.1 releases,
replace the binaries with the earlier release's and leave the migration
applied on both databases: the earlier binary starts on the newer schema with
the warning, the two catalogs still match, and the sync goes on. The earlier
binary carries by its own rules, though, so three of the limits above return
for as long as it runs: it copies a column the newer release keeps local, the
rows it pulls of the two fixed-list tables take the default, for good, in a
column the newer release added to the list, and it neither compares nor pulls
a copied table the newer release added. It also compares a column kept local,
in the journal rows and prepared records it already holds: where the two
copies of such a row differ in it, the earlier binary records a conflict, and
a frontend whose own-log recovery meets one when it starts on that binary
does not serve. A rollback restarts every frontend, so check the release's
notes for such a column before rolling back; no release from 3.1.0 to 3.1.3
adds one. The release's notes say what
else returns with the earlier binary. There are no down-migrations, so a
migration leaves one database only through a restore to a point before it.
While the peer's database keeps the migration, that halts the sync.
A node restored onto a new timeline is then not
ready until its database is migrated again; one restored on the same timeline
serves at once without own-log recovery, so every frontend of the node is
stopped before the restore, and its verification is cleared and its database
migrated before its first start
([restoring a node](#restoring-a-node-from-its-own-backup)). Where the
peer's database never had the migration, the restore ends a halt instead,
and the restored database is not migrated again while the peer's cannot be
([taking a migration back](#taking-a-migration-back)). On a carry owner,
`PRISM_CARRY_OWNER=false` is always set on every frontend before the first
start after either restore
([which node gives way](#which-node-gives-way)).

**Never start a 3.0.0 or 3.0.0-rc.6 binary on a personalised database,**
whether or not the database has run as a dual writer. No check written for
this case refuses it today, so count on none. A 3.0 binary accepts the
database's schema: it logs that a later release applied migrations it does
not know, and of a newer schema it refuses only a capability it does not
know, which neither migration 027 nor `node-identity set` declares. Its `run`
does refuse a `PRISM_*` setting it does not know in production mode, so it
stops at the dual-writer settings, and starts once they are removed. Like
every start, it also refuses a database whose stored cluster fingerprint is
not the one it computes (`cluster configuration fingerprint mismatch`). The
function that computes it reads the same in 3.0 and 3.1, but that the two
give one configuration the same fingerprint has not been established by a
test. Once it runs:

- it has no code for the node identity, the carry-owner journal or
  `origin_node`. It runs as a single writer with no owner guard. A 3.1
  single-writer start refuses a database whose carry-owner journal holds
  rows, unless `PRISM_DUAL_WRITER_DOWNGRADE=1` marks the deliberate rollback,
  because it "would pay carried balances beside the carry owner"; 3.0 has no
  such check;
- personalising changed defaults and sequences and no statement, so the rows
  it writes still carry this node's `origin_node` and key parity. Nothing the
  peer checks names a release, and a start never rewrites a stored
  fingerprint, so the peer, still on 3.1, keeps pulling them. The 3.0 node
  pulls nothing back;
- its windows carry no cut. They hold the peer's shares pulled before the
  rollback and none appended after it;
- its `share-archive` archives the peer's rows without their `origin_node`,
  and a restore by it labels every restored row as this node's.

A rollback to 3.0 is supported only from a database that was never
personalised (`node-identity show` prints no identity). A personalised pair
that must return to one writer stays on 3.1
([rolling back](../doc/release-notes-3.1.0-rc.1.md#rolling-back) in the
3.1.0-rc.1 notes). Once a carry owner's database was lost, restored or
rebuilt, whatever the peer sync showed, start neither node as a single
writer before step 7's `chain_scan` check of
[which node gives way](#which-node-gives-way), run on the node to be
started with every frontend of the other node stopped for good, passes
there: a single writer pays carried balances from its own ledger, whatever
`PRISM_CARRY_OWNER` says.

#### Two tables carried by a fixed list

`qbit_pool_blocks` and `qbit_ctv_fanout_artifacts` are copied by a list of
columns fixed in the binary, the immutable facts of a landing, and the column
check reads both catalogs through that list. A column a migration adds to
either table is therefore neither compared nor carried. No `schema` refusal
announces it, and nothing logs or counts it. Every row of the two tables that
a binary whose list lacks the column pulls takes the column's default here,
for good: the cursor passes the block, and a block already held is skipped
whole.

A release that needs such a column copied adds it to the list. Its binary then
requires the column in both catalogs. Beside a peer database that lacks it,
each pass fails with `<table> has no column <name>`: it is logged as `peer sync
pass failed` and counted in `qbit_prism_peer_sync_failures_total`,
`qbit_prism_peer_sync_peer_reachable` reads 0, and no refusal reason is set.
Migrating both databases first avoids that failure. It does not avoid the
default in the rows a node's old frontends pull before they are replaced, such
as the blocks the upgraded node lands meanwhile: no later pull fills those
rows in.

## Dual-writer window cuts (028)

With `PRISM_DUAL_WRITER` on, a node's ledger holds its own rows and the rows it
pulled from the peer, and the peer's rows can arrive after this node's own,
higher-numbered ones. Each payout window therefore records a **cut**: for each
node, the highest `share_seq` of that node's rows the window may include,
`{"0": <share_seq or null>, "1": <share_seq or null>}` (`null` admits none).
With `PRISM_DUAL_WRITER` off, windows carry no cut and every window, statement,
audit and coinbase is 3.0's.

**Eligibility.** A row is in a window when it is eligible as in 3.0 (accepted,
and accepted and issued at or before the window's anchor) **and** its
`share_seq` is at most its own node's entry in the cut:

- this node's entry is its newest own row eligible at the anchor, read under
  `ORDER_LOCK` once the anchor is taken, so every own row appended later is
  above it;
- the peer's entry is the peer's newest row at or below
  `qbit_prism_peer_share_mark()` that is stamped at or before the anchor.

Both entries are rows the window's predicate admits, so the higher one is the
window's newest row, as the accepted cutoff is without a cut.

A peer row that reaches this node after a window was taken is above the peer's
entry, so it is outside that window and joins the next ones. Every proof of a
window applies its recorded cut: the landing's durable-range proof and in-lock
count, the #619 holding probe at enqueue, the re-read a rebuild makes, and the
audit reconstruction. A late peer row therefore never makes a landed or offered
block unverifiable.

**Quarantined peer rows.** A peer row this node's sync refused as a conflict is
quarantined for good (see
[Dual-writer node identity (027)](#dual-writer-node-identity-027)): it is never
inserted here, and the mark moves past it. A window taken here leaves it out and
stays whole, since no peer row is inserted at or below a mark already passed.
The peer holds the row as its own, so a window whose range spans it reproduces
only on the node that took it: the other node's re-read differs by that row,
and its proofs of the window refuse it rather than pay it differently.

**The #619 holding probe.** A dual-writer node has no physical standby, so the
rows it can lose are each log's newest, to a restore. A window is held when its
last row still matches the window's predicate, whichever node wrote it, this
node's entry is its row under that predicate (own-log recovery brings own rows
back in `share_seq` order), and the peer sync's mark is at or above the peer's
entry. A mark a restore rewound, or an own entry it lost, makes the window not
held until the sync and own-log recovery bring the rows back; retention under
the first row still reads as a pruned prefix.

**Clock skew.** The anchor rule applies to every row, the peer's included,
and the peer's entry stops below its first row stamped after the anchor. Each
node's stamps rise with its own `share_seq`, so the cut alone decides which
rows are in, and the anchor rule only confirms it, as the audit verifier's
fold always has. Rows and their stamps are copied verbatim, so both nodes and
every verifier evaluate the same rows: a peer clock running ahead delays that
peer's newest shares by the skew, and can never make a window irreproducible
or a landing fail.

**Where the cut is recorded.**

- In the window reference (`window.cut`) inside the candidate document and the
  prepared-job payload, which are digest-checked; absent without a cut, so
  single-writer documents keep their bytes.
- In `qbit_prism_audit_snapshots.cut_seq_0` and `cut_seq_1` (migration 028):
  both `NULL` without a cut, and `0` for "no row of that node".
- In the audit bundle's `reward_manifest.cut`, which the coinbase commits
  through the reward-manifest leaf. The bootstrap window's bundle has none: its
  one share is synthetic, and its landing proves the empty window against the
  reference's cut.

`qbit-prism-audit-verify`, `qbit-prism-audit-canonicalize` and
`qbit-prism-build-audit-bundle` (input `window_cut`) handle bundles with and
without a cut. A window share above the cut's highest entry is refused, and so
is a dropped, added or altered cut, at the commitment leaf. A 3.0 verifier
refuses a dual-writer bundle rather than mis-verifying it.
`qbit-prism-reorg-verify` reads only policy manifests and is unchanged.

**Reproducing a window from a ledger.** From the audit snapshot row, on
either node, once that node holds each node's rows up to its entry:

```sql
SELECT * FROM qbit_share_ledger
WHERE share_seq BETWEEN :first_share_seq AND :last_share_seq
  AND accepted
  AND accepted_at   <= to_timestamp(:anchor_ms / 1000.0)
  AND job_issued_at <= to_timestamp(:anchor_ms / 1000.0)
  AND (:cut_seq_0 IS NULL                                   -- no cut: 3.0
       OR (origin_node = 0 AND share_seq <= :cut_seq_0)
       OR (origin_node = 1 AND share_seq <= :cut_seq_1))
ORDER BY share_seq;
```

The result has `share_count` rows, and its JSON array hashes to
`snapshot_sha256`.

**The refresh.** Published work keeps 3.0's cadence: a new share, the peer's
included, does not replace it before the next template change or reanchor.
Empty-window (bootstrap) work is the exception, as in 3.0: it is replaced at
once by the first share, and whenever the peer's mark has moved, labelled
`shares`, until a window holds shares. A cached window is not reused for a new
template once the peer's mark has moved, because the peer's newer rows can all
lie below this node's cutoff. Nor is it reused while an accepted peer row at or
below the mark waits above the peer's entry, stamped after the anchor by a peer
clock running ahead: a later anchor admits that row with no new row and no move
of the mark, so the next template's window is read afresh and the row is not
held back to the reanchor. The incremental advance reads each node's rows
between the retired window's cut and the fresh one, at or above the retired
window's first row, and merges the peer's late rows into it in `share_seq`
order, so a late peer row costs a merge, not a full scan (about 0.1 s against
1.5 s for the full scan at a 200,000-row window). The result is proved by the
same leaf witness and eligible-row count as in 3.0, under the fresh cut. A cut
that moved back is counted as `cutoff_regressed` in
`qbit_prism_refresh_window_acquisitions_total`.

**The index.** This node's entry is read under `ORDER_LOCK`. Both entries come
from the `(origin_node, share_seq)` index (migration 031,
`qbit_share_ledger_origin_seq_idx`), in a statement shape only that index can
serve, so a node whose rows all lie under a long run of the peer's never walks
that run. This node's entry is first probed at or above the retained window's
entry, which reads only the newest partitions, usually one, as 3.0's cutoff
does; the probe of every partition runs only for a first snapshot or when that
one finds nothing. Without a valid btree index on those columns, a dual-writer
snapshot refuses before it takes any lock, naming migration 031, and the
frontend publishes no new work. The refresh loop logs that refusal as an
`ALERT` once a minute, not on every attempt, and
`qbit_prism_dual_writer_origin_index_missing` reads 1 until a snapshot finds
the index again.

**Not cut-aware.** The operator route `/audit/share-window` and the
dashboards' current-window figures compute a window by anchor over every row.
Neither is a payout path.

## Health, diagnostics, and validation

`/healthz` returns 200 only when the process has fresh work for its observed tip
and current payout revision and job delivery can progress; otherwise it returns
503. The HTTP handler reads a published snapshot and fails closed when that
snapshot becomes stale. Database or node outages therefore cannot keep an old
green response indefinitely. A tracked task polling beyond two seconds, or an
health/metrics publication exceeding the existing freshness budget, also
returns 503 with
`ok=false`, `ready=false`, and `status="runtime-stalled"`; the corresponding
`qbit_prism_runtime_task_stalled{task="..."}` is 1. This live check requires a
surviving runtime worker to serve the probe; a completed long poll retains
metric evidence without keeping readiness failed. The publication progress
guard ends before heartbeat/prune maintenance; their asynchronous waits do not
mark a just-published snapshot runtime-stalled.

The coordinator health payload also supplies three known 2.x compatibility
aliases: `ledger_backend` is `postgres-native` for the PostgreSQL backend,
`accepted_block` is whether `found_block_count` is positive, and
`accepted_block_count` copies that count. `ready_miner_count` and `max_blocks`
remain unmapped because their native sources have not been agreed.

`/metrics` exports native process health, accepted/rejected share and block
counters, runtime workers, connections, pending builds, current-work delivery
coverage, and delivery outcomes. It also includes share ACK latency and reject
reasons, initial-work waits, candidate backlog, collector pool waits and status,
runtime lag, and RSS; the full [native family inventory](prism-native-metrics.md)
identifies the timing families declared without samples. Scrape every instance
with its own label; process counters reset after restart. Dashboard accounting
is read from PostgreSQL across instances. Detailed Python queue, writer lease, watchdog,
and incremental-refresh metrics no longer describe this runtime.

The coordinator (`run`) serves the last complete metrics publication and adds
three gauges at scrape time:

| Gauge | Meaning |
| --- | --- |
| `qbit_prism_metrics_snapshot_available` | `0` before the first publication; `1` afterward, including when stale |
| `qbit_prism_metrics_snapshot_stale` | `1` when missing or older than the freshness budget; otherwise `0` |
| `qbit_prism_metrics_snapshot_age_seconds` | Monotonic age in seconds; `-1` before the first publication |

The coordinator uses the same budget as `/healthz`:
`max(3 * PRISM_HEALTH_REFRESH_SECONDS, 15)` seconds. The setting is read as an
unsigned whole number of seconds from 1 through 86400, defaulting to 2 when
absent; invalid values fail startup. Compose supplies 5 by default. Both values
give a 15-second freshness budget. The publisher ticks at this configured
interval, so publication cadence and the staleness budget stay aligned.
Once the age exceeds that budget, a scrape sets `qbit_prism_health_state` to `0`
while retaining the other cached samples. Collector age/availability and runtime
state are overlaid from memory at scrape time; this does not refresh the cached
body timestamp or a collector's last-success timestamp.
Scraping neither renews the publication age nor queries the database.

Both `run` and `public-api` return HTTP 200 for `/metrics`, including missing
and stale observations. Inspect the freshness signals and `/healthz` rather
than treating a successful scrape as readiness. GET and HEAD responses carry:

- `Cache-Control: no-store`.
- `X-Prism-Metrics-State: fresh`, `stale`, or `unavailable`.
- `Age`: elapsed whole seconds, rounded down, including `0`; omitted when unknown.
- `Warning: 110 qbit-prism "metrics snapshot is stale; serving last complete payload"`
  only when the state is `stale`.

The public role derives these headers from its existing readiness probe age,
also exported as `qbit_prism_public_ledger_probe_age_seconds`. Its budget is
`max(3 * PRISM_PUBLIC_READINESS_PROBE_INTERVAL_SECONDS, 15)` seconds; the probe
interval defaults to 5 seconds. Before the first completed probe the state is
`unavailable`. A recent failed probe is still `fresh`, with
`qbit_prism_public_ledger_ready 0`; freshness does not mean the database is ready.
The public role keeps its existing metrics body, without the coordinator's
three snapshot gauges.

Useful checks:

```sh
qbit-prism-server check-config
qbit-prism-server healthcheck --url http://127.0.0.1:3341/healthz
curl --silent --show-error --include --max-time 5 http://127.0.0.1:3341/metrics
qbit-prism-server self-check
bash test/prism-native-tests.sh
QBITD_BIN=/path/to/qbitd bash test/prism-native-tests.sh live
```

The database test wrapper starts a private local cluster unless
`PRISM_TEST_DATABASE_URL` is supplied. Its default mode runs the whole workspace
and the three explicit `--ignored` database targets, as CI does, and checks the
integration gate's manifest so no gated test passes without running (see
[the integration test gate](prism-integration-test-gate.md)). Live tests add
actual qbitd regtest and bounded CPU mining. Use an isolated database for tests. The native builder
benchmark measures CPU build/verify work, not end-to-end accepted-share capacity;
see [measurement](prism-payout-artifact-measurement.md) and
[optional qualification](prism-capacity-readiness.md).

The physical failover test uses disposable PostgreSQL primary/synchronous
standby processes and two ledger clients through a stable TCP endpoint. It
checks survival of acknowledged IDs, deduplication, and resumed writes after
immediate primary loss and promotion:

```sh
PRISM_TEST_PG_BIN_DIR=/usr/lib/postgresql/16/bin \
  cargo test --locked -p qbit-prism-server --test postgres_failover -- --nocapture
```

The test skips unless that server-tool directory is provided. Its test proxy
and promotion sequence do not replace validation of a production HA manager.

The live regtest suite (#521) runs the documented promotion procedure against a
disposable primary with one **asynchronous** standby while a found block is
mid-landing (`live_regtest` tests `pg_failover_tests::*`, which need
`QBITD_BIN`, `PRISM_TEST_DATABASE_URL` and `PRISM_TEST_PG_BIN_DIR`). With replication cut before the
failover, the shares committed in the gap are lost and counted, and every
earlier share survives; after a fenced switch that replays through the old
primary's flush LSN, none is lost. Either way the block is offered once and
lands on the promoted primary. When the offering frontend loses the node's
answer with the old primary, the reservation is recovered without another
`submitblock`, usually once its 120-second candidate lease expires, and the
submitted row keeps no offer outcome.

The collector failure/recovery test requires a disposable PostgreSQL database
and is ignored by ordinary `--all-targets` runs. Invoke it explicitly when
running without the wrapper:

```sh
PRISM_TEST_DATABASE_URL=postgresql://test_user@127.0.0.1:5432/test_db \
  cargo test --locked -p qbit-prism-server --test observability_database -- --ignored
```

It verifies valid zero values, a blocked query, pool exhaustion, and recovery;
never point test fixtures at a production database.
