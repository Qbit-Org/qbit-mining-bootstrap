# qbit-mining-bootstrap 3.1.3 Release Notes

Release date: 2026-12-16. Prepared on `3.x.x` (#966) and tagged `v3.1.3` on
its promotion into `main`, as 3.1.2 was.

3.1.3 is a patch release of [3.1.2](release-notes-3.1.2.md): fixes, bounds
and counters, with no migration, no new setting and no changed default.
These notes describe every change merged into `3.x.x` after 3.1.2's version
bump (`80110898`, the tree `v3.1.2` was promoted from) up to `d72c5760`.
The dual writer stays off by default: with `PRISM_DUAL_WRITER` unset, a
frontend runs as one writer, as in 3.1.2.

Operational reasons to take it:
- **Found blocks.** A found block's append is run again in two more cases
  that 3.1.2 lost (#932), and every found block that still ends with
  nothing recorded is logged at ERROR with its hash and counted (#932,
  #892). In 3.1.2 most of those ends left no line that named the block.
- **A silent loss of the database primary no longer wedges a frontend.**
  Every PostgreSQL connection now has TCP keepalive and a 10 s user
  timeout (#886). In 3.1.2 a frontend could refuse every share for 15
  minutes or more after a failover that otherwise succeeded, until it was
  restarted. See [Known issues](#known-issues) for what is not yet
  measured.
- **A Stratum session can no longer make a frontend build and save a job
  per request** by repeating `mining.suggest_difficulty`,
  `mining.configure` or `mining.subscribe` (#882).
- **A dual-writer frontend out of file descriptors keeps running** where
  3.1.2 stopped it at a listener's re-bind (#916), and failed accepts and
  the descriptor limit are now metrics (#933).
- **27 alert rules, seven of them pages, no longer start their dwell over
  or resolve when one scrape fails** (#909).
- **False work-coverage warnings** from connections that authorize and
  never subscribe are gone (#888), and so is the false
  `PrismShareAppendFailures` warning for a block that lost a tip race
  (#885).

The upgrade from 3.1.2 is a binary swap, one frontend at a time, with these
things around it ([Upgrading](#upgrading)):
- **Check each frontend's configuration with the 3.1.3 binary first.**
  With the CTV broadcaster enabled, three values that 3.1.2 started on now
  stop startup, and `check-config` now opens the readiness token file
  (#881, [Settings](#settings)).
- **Re-vendor the alert rules** at a moment when no PRISM alert is firing.
  The rules read 3.1.2 and 3.1.3 frontends alike, so they can go before or
  after the binaries ([Alert rules](#alert-rules)).
- **Log lines to alert on:** `found block not recorded` now covers more
  ends, and two new WARN lines
  ([Log lines to alert on](#log-lines-to-alert-on)).
- **A few things a miner can see**
  ([Stratum behaviour a miner can see](#stratum-behaviour-a-miner-can-see)).

Everything in the [3.1.2 notes](release-notes-3.1.2.md) applies, with the
changes below.

## Changes since 3.1.2

### Found blocks

- **#954 (#932, #892):** every found block that ends with nothing recorded
  is logged and counted.
  - The ERROR `found block not recorded` (block hash, share id, `stopped`)
    is now also logged:
    - when a found block's first append attempt meets a deliberate refusal
      (`refused`), a lost own log (`own-log`) or a lasting error
      (`not-transient`); those attempts are still not retried;
    - when the server refuses a found block's COMMIT (`not-transient`);
    - when a block-bearing submission is dropped before its append starts
      (`aborted`), for example at the end of a shutdown's or a withdrawal's
      session drain;
    - when the submit checks refuse a block on the tip because they could
      not reach the ledger or the node (`submit-check`);
    - when the submit checks refuse a block on the tip at the CTV fee
      floor, or, with capture off, as stale (`refused`).
  - The new counter `qbit_prism_found_blocks_not_recorded_total{stopped}`
    counts the same ends. No alert rule reads it in this release. Keep
    alerting on the log line, which also covers a block lost while a
    frontend stops, after its last scrape.
- **#957 (#932, #884):** a found block's append is run again in two more
  cases, and no append commits an own row after a frontend stops for a
  restored or re-identified database.
  - **A statement that ran out `PRISM_DATABASE_STATEMENT_TIMEOUT_MS`**
    (SQLSTATE 57014 after all but a tenth of that timeout), as in a storage
    stall, is run again. An operator's `pg_cancel_backend` sooner than that
    still ends the retry, as #904 decided.
  - **A block-only proof's candidate enqueue that failed before its
    COMMIT** is run again, a connection terminated or lost while it waited
    on `ORDER_LOCK` included. 3.1.2 followed it as unknown, and it was
    usually lost.
  - Both run within #904's bounds: 16 attempts, 60 s, and only while the
    block's parent is the tip. Each attempt that runs out the statement
    timeout holds `ORDER_LOCK` for that long, so a block whose statements
    stall can delay other appends for several timeouts inside the 60 s
    ([runbook](../docs/prism-ledger-ops.md#found-blocks-append)).
  - **Own log (#884).** An append still queued when its frontend stops for
    a lost own log rolls back at its pre-COMMIT check. A share queued at
    that moment is answered `ledger-confirmation-failed`, and a found block
    among them is logged and counted `stopped="own-log"`.
  - **Operations.** A found block recorded while its frontend stops is
    offered only when that frontend starts again. Take a frontend out of
    the balancer before stopping it.
- **#960 (#885):** a block-only proof, or a captured share-pass proof,
  whose block lost a tip race after its offer is answered `stale-job`, not
  `ledger-confirmation-failed`.
  - It covers a side-chain reply from the node (`inconclusive`) and a
    proven orphan the node did not refuse as invalid. It is counted under
    `qbit_prism_stale_job_rejections_total{cause="parent_grace"}`.
  - So it no longer fires `PrismShareAppendFailures` or logs `share
    persistence failed` on a healthy ledger.
  - A block the node first accepted and a competitor then replaced, or one
    whose landing is still running at the 15 s acknowledgement bound, is
    still answered `ledger-outcome-unknown`. A block the node refused as
    invalid still answers `ledger-confirmation-failed`.

### The database: connections and stalled transactions

- **#947 (#886):** every PostgreSQL connection a frontend or tool opens
  uses TCP keepalive (probes after 5 s of silence, every 2 s, three of
  them) and a 10 s TCP user timeout, and ledger sessions ask the server
  for the same.
  - After a database primary is lost without a reset (a power-off, or a
    fence that drops packets), a frontend drops its connections to it
    within about 10 s and reconnects through the moved writer endpoint. In
    3.1.2 those connections held their pool and append slots for at least
    15 minutes.
  - **The failover runbook's step 5 no longer restarts the frontends**
    ([step 5](../docs/prism-ha-reference-architecture.md#promotion-fencing-and-the-stable-writer-endpoint)),
    except a frontend still failing a minute after the move, one behind a
    database proxy that keeps its connections open, or one running 3.1.2.
  - **In exchange, a network stall longer than about 10 s now ends ledger
    connections,** those of `migrate` and `share-archive` included, which
    then need a rerun.
  - The values are fixed, with no setting: a new `PRISM_*` name would stop
    a 3.1.2 frontend from starting after a rollback.
- **#956 (#930):** PostgreSQL ends a stalled difficulty hint's transaction.
  - Since 3.1.2 a hint reads the share ledger inside its own transaction.
    If a frontend stopped sending in the middle of one (a lost or paused
    host, a path dropping packets, a hung process), the transaction stayed
    `idle in transaction` until the session ended: about two hours with
    stock settings, and never for a hung process. Until then it held
    `ACCESS SHARE` on `qbit_share_ledger` and its partitions, so
    `share-archive detach` waited for it.
  - The hint's transaction now sets `idle_in_transaction_session_timeout`
    for itself only, to the hint's bound and at least 1 s (1 s at the
    default 500 ms bound). PostgreSQL then ends the session and logs
    `terminating connection due to idle-in-transaction timeout`. The
    frontend replaces the connection and logs one SQLx warning.
  - The share-archive runbook gains
    ["If `share-archive detach` waits"](../docs/prism-ledger-ops.md#if-share-archive-detach-waits),
    which says how to tell a stalled hint from a stalled settlement or
    share append before ending anything.

### Stratum: sessions, work and listeners

- **#961 (#882):** `mining.subscribe`, `mining.configure` and
  `mining.suggest_difficulty` build and save a new job only when they
  change something, and at most about one a second per session.
  - A request that changes nothing, a suggestion that clamps to the
    session's current difficulty included, is answered as before and no
    job follows it.
  - A request that changes the difficulty or narrows the version-rolling
    mask is applied at once, or within about 2 s with the latest values
    when the session's previous such change was under a second earlier.
  - A mask that grants new bits is built at once, at most once a second.
    A session alternating masks saves at most about two jobs a second.
  - First jobs, authorization, new tips, payout revisions and the retry
    after a failed delivery are not delayed.
- **#952 (#887):** one deadline covers a whole Stratum job delivery.
  - `PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS` (30 s by default) now runs
    from the start of a delivery's wait through its build and its
    issued-job save. In 3.1.2 the build and the save each had the whole
    deadline, so a slow delivery could hold its session for about 60 s,
    and with it the job for a new tip, a retarget, every request but
    `mining.submit` and `mining.get_health`, and the close of a session
    that never got a job.
  - A delivery that runs out of time fails as before
    (`qbit_prism_job_delivery_failures_total`) and is retried at the next
    event, a second later at most.
- **#949 (#888):** a connection that authorizes but has not attempted to
  subscribe is no longer counted as an authorized client or as waiting for
  its first job.
  - It leaves `qbit_prism_authorized_clients`, the pending first-job
    gauges, the current-work gauges and coverage ratio, the health check's
    job-delivery stall and the accepted-block landing tracker. It still
    counts in `qbit_prism_connections`.
  - In 3.1.2 one or two such connections, reconnecting at the initial-job
    timeout, could hold `PrismTimeToUsableWorkHigh` and, on a frontend
    with few miners, `PrismCurrentWorkGapHigh`,
    `PrismSemanticWorkCoverageLoss` and
    `PrismSemanticWorkCoverageLossCritical`.
  - A miner whose subscribe failed to get a session ID is still counted
    as waiting for work.
- **#953 (#916):** a dual-writer Stratum listener that cannot bind its
  address for want of descriptors or kernel memory (`EMFILE`, `ENFILE`,
  `ENOBUFS`, `ENOMEM`) no longer stops the frontend.
  - The bind happens after a withdrawal, to hold the address, or at an
    admission. In 3.1.2 the listener ended, its sessions were aborted
    without a drain and the frontend exited. Now the listener keeps its
    sessions, the address refuses connections, and the bind is tried again
    every 100 ms.
  - Any other bind error, such as `EADDRINUSE` when another process took
    the port, still stops the frontend.
  - **A descriptor leak no longer restarts the frontend by itself.** When
    the new WARN names `EMFILE`, raise `PRISM_COORDINATOR_NOFILE_SOFT` or
    restart the frontend
    ([runbook](../docs/prism-configuration.md#stratum-listeners-out-of-file-descriptors)).
- **#959 (#933):** what a frontend rides out without stopping is counted.
  - `qbit_prism_stratum_accept_failures_total{kind}` counts every failed
    `accept()` a Stratum listener rode out.
  - `qbit_prism_stratum_authorize_failures_total{reason}` counts a
    `mining.authorize` answered `backend-rpc-unavailable` because its
    payout address validation did not complete, and a WARN reports those
    at most once per 10 s.
  - `qbit_prism_process_max_fds` gives the soft descriptor limit beside
    `qbit_prism_process_open_fds`.
  - Miners see no change. While a frontend has no descriptor left at all
    its metrics cannot be scraped, and `PrismMetricsEndpointDown` is the
    signal.

### Configuration checks

- **#955 (#881):** `check-config` and the server judge one start-up list.
  - `check-config` now judges the readiness endpoint, the database session
    timeouts and the probe gap, and `PRISM_DUAL_WRITER_DOWNGRADE` for a
    single writer. `run` already refused all of these.
  - With the CTV broadcaster enabled, three values now stop startup
    ([Settings](#settings)).
  - The two database timeouts' parse errors now name the setting.
- **#945 (#894):** `make doctor`, and every target that runs it such as
  `make up-prism-pool`, warns on stderr when a production PRISM deployment
  sets `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL=0`, which keeps
  3.1.2's authorize budget off. It does not refuse: 0 stays supported.

### Alerting

- **#951 (#909):** 27 rules that are quiet on no data now read each
  frontend series as its last sample in the past minute, and `up` as a
  successful scrape in it, instead of at an instant
  ([Alert rules](#alert-rules)).

### Dependencies

- **#965:** `serde_json` 1.0.157 replaces 1.0.150, which RUSTSEC-2026-0649,
  RUSTSEC-2026-0650 and RUSTSEC-2026-0659 name.
- **#947:** the vendored sqlx-core gains one patch, which sets the TCP
  options above on each connection it opens. It adds no package: `socket2`
  was already in the lockfile.

### Tests, CI and the release process only

- **#965:** the PostgreSQL test shards take `postgresql-16` from
  PostgreSQL's own apt repository. The runner image's build had been
  replaced by one without message catalogs, and a test of a German server
  failed on every run from 2026-12-08.
- **#963:** the test fixture's database copy no longer fails when an
  autovacuum worker is in the way.

## Operator-facing changes

### Migrations

None. `git diff --stat 80110898` over
`crates/qbit-prism-server/migrations` is empty, so 3.1.3 runs on the
database 3.1.2 left, at 032, and a 3.1.2 binary runs on it after a
rollback.

### Settings

No setting is added, removed or renamed, and no default changes. Every
environment 3.1.3 accepts, 3.1.2 accepts too.

- **New start-up refusals with the CTV broadcaster enabled (#881).** With
  `PRISM_CTV_BROADCASTER_ENABLED=1`, including while
  `PRISM_BLOCK_SUBMIT_ENABLED=0` holds the broadcaster, a frontend refuses
  to start, and `check-config` fails, on:
  - a `PRISM_CTV_SPEND_SCAN_BLOCKS` outside 1..256 or not an integer;
  - a `PRISM_CTV_BROADCASTER_LIMIT` that is not an unsigned integer;
  - a `PRISM_CTV_BROADCASTER_FEE_BITS` (or, without it,
    `PRISM_CTV_BROADCASTER_FEE_SATS`) that is not an unsigned integer.

  3.1.2 started on these values and then failed broadcaster passes.
  `broadcast-ctv` refuses them before it connects. A limit of 0 or above
  1000 is still accepted, and above 1000 it is clamped. With the
  broadcaster off these values are not read.
- **`check-config` opens `PRISM_READINESS_TOKEN_FILE`** when
  `PRISM_READINESS_PORT` is set (#881). A drill that runs `check-config`
  with a frontend's environment file but without the token file mounted
  now fails its preflight: remove both settings from the drill's
  environment, or mount the file.
- **`PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS` now bounds a whole job
  delivery (#887).** On a ledger slow enough that a delivery needs between
  30 and 60 s, it now fails where 3.1.2 delivered, and a session with no
  job yet is closed and reconnects. Raise the setting if that is seen; it
  also bounds subscribe, authorize and job resume.
- **`.env.example`** gains only a comment, on the authorize budget's 0
  (#894).

### Database connections

No change to the budget the
[3.1.1 notes](release-notes-3.1.1.md#database-connections) set.

- **Every connection** has TCP keepalive and a 10 s TCP user timeout on
  the client's socket (#886). The user timeout is a Linux socket option.
- **Ledger sessions** also set `tcp_keepalives_idle=5`,
  `tcp_keepalives_interval=2`, `tcp_keepalives_count=3` and
  `tcp_user_timeout=10000` on the server (#886). `tcp_user_timeout` needs
  PostgreSQL 12 or later; on an older server every ledger connect fails.
- **Behind a database proxy or load balancer** that keeps a frontend's
  connections open, the timers see the proxy, not the lost primary, and
  the failover runbook's restart is still needed.
- **A difficulty hint's transaction** sets
  `idle_in_transaction_session_timeout` for itself (#930).

### Metrics

- **Added:**
  - `qbit_prism_found_blocks_not_recorded_total{stopped}` (#932), with ten
    values of `stopped`: `not-transient`, `shutdown`, `own-log`,
    `parent-changed`, `attempts`, `window`, `rebuild-failed`, `refused`,
    `aborted` and `submit-check`;
  - `qbit_prism_stratum_accept_failures_total{kind}` (#933), by
    `descriptors`, `kernel_memory`, `aborted` or `other`;
  - `qbit_prism_stratum_authorize_failures_total{reason}` (#933), by
    `node_unavailable`, `node_answer_invalid` or `session_deadline`;
  - `qbit_prism_process_max_fds` (#933), -1 when unknown.

  Each counter value is present at zero from startup. The exposition is
  now 112 families, 347 series at startup and 1143 when populated, where
  3.1.2 had 108, 329 and 1125.
- **Changed meaning:**
  - `qbit_prism_authorized_clients`, the pending first-job gauges and the
    current-work gauges and coverage ratio leave out a connection that has
    authorized but not attempted to subscribe (#888). A sum of
    `qbit_prism_authorized_clients` over a mixed pair reads slightly lower
    on its 3.1.3 node.
  - `qbit_prism_stale_job_rejections_total{cause="parent_grace"}` also
    counts a block proof whose block lost a tip race after its offer
    (#885).
- **Renamed or removed:** none
  ([metrics](../docs/prism-native-metrics.md)).

Only 3.1.3 frontends export the new families. A sum over a mixed pair
undercounts, and a rule written on them must treat a missing series as not
reported, never as zero.

### Alert rules

`docs/prism-native-alert-rules.json` holds 45 rules, as in 3.1.2. 27 of
them changed their expression (#909); names, UIDs, labels, dwells and
metrics are unchanged.

- **What changed.** Each of the 27 reads a frontend's series as its last
  sample in the past minute. One failed scrape, or two in a row, no longer
  restarts a dwell or resolves a firing alert where the frontend is the
  rule's only series: a single frontend, a miner-gated rule on a pair
  whose backup has no miners, or a cluster-wide sum. A published reading,
  a cleared one included, counts at the next evaluation.
- **The pages among them:** `PrismSemanticWorkCoverageLossCritical`,
  `PrismWorkRefreshStalledCritical`,
  `PrismBlockCandidateOldestPendingCritical`,
  `PrismBlockCandidateLandingFailedCritical`,
  `PrismDatabaseAdvisoryLockFailuresCritical`, `PrismDatabaseUnavailable`
  and `PrismAcceptedRevisionWorkPendingCritical`.
- **A frontend not scraped for a minute drops out of these rules.**
  `PrismMetricsEndpointDown` reports it once its 3-minute dwell ends, so
  an alert that resolves then has not seen its condition clear.
- **Deploying them.** They reach a deployment with its next re-vendor, and
  they read 3.1.2 and 3.1.3 frontends alike, so the order against the
  binaries does not matter. Grafana restarts the state of each rule whose
  definition changed when it is re-provisioned, so apply them while no
  PRISM alert is firing or pending. A deployment that pins a hash of a
  rule's expression must update the one for
  `PrismPoolResubmissionRejectRatioHigh`.
- **No new rule.** Nothing reads the four new metric families yet.

### Log lines to alert on

- **`found block not recorded`** (ERROR, #904, #932): now logged for every
  end listed under [Found blocks](#found-blocks), with the block's hash and
  a `stopped` field that names the end. Keep paging on it
  ([runbook](../docs/prism-ledger-ops.md#found-blocks-append)). The new
  counter counts the same ends, but a block lost while a frontend stops is
  after its last scrape.
- **`Stratum address could not be bound or listened on for want of
  descriptors or kernel memory`** (WARN, #916), at most once per 10 s per
  listener; its `bind` field is `hold` (withdrawn) or `listen` (admitted).
  The INFO `Stratum address bound again after failed binds` ends it. A
  frontend that admits miners while its address is not bound logs
  `Stratum listener cannot listen yet` once, and
  `qbit_prism_stratum_listener_accepting` reads 0 while
  `qbit_prism_admission_admitting` reads 1.
- **`mining.authorize failed: payout address validation did not
  complete`** (WARN, #933), at most once per 10 s, with the failures since
  the previous line by reason. It means the node is not answering
  `validateaddress`.
- **In PostgreSQL's log, `terminating connection due to
  idle-in-transaction timeout`** (#930) is a stalled hint ended as
  designed. One line now and then needs nothing; a steady run of them
  means a frontend keeps stalling in the middle of hints.

### Stratum behaviour a miner can see

- **No job follows a request that changes nothing (#882).** After a
  `mining.suggest_difficulty` or `mining.configure` that leaves the
  session as it was, the miner gets the same reply as before and then no
  `mining.set_difficulty` and no `mining.notify`. Its current job and
  difficulty stay valid. Firmware that waits for a fresh job after every
  suggestion would wait until the next tip, payout revision or retarget.
- **A second change within a second** takes effect up to about 2 s later,
  with the latest values (#882). After a second mask grant within a
  second, shares rolled with the new bits are refused for up to about 2 s,
  until the session's job arrives.
- **Code 21 `stale job` instead of code 20** for a block proof whose block
  lost a tip race (#885).
- **A found block recovered by a retry** is answered by its outcome,
  accepted or `ledger-outcome-unknown` past the deadline, instead of
  `ledger-confirmation-failed` or `stale-job` (#932).
- **A share queued when its frontend stops for a lost own log** is
  answered `ledger-confirmation-failed` instead of being credited (#884).
- **A miner that authorizes before it subscribes** is sent what it was
  sent before; it is only counted as waiting for work from its subscribe
  (#888).

## Upgrading

- **From 3.1.2:** replace the binaries, one frontend at a time. In a
  dual-writer pair that is one node at a time; frontends that share one
  database are replaced one at a time as well.
  1. **Check each configuration with the 3.1.3 binary before you swap
     it:** `qbit-prism-server check-config` in each frontend's
     environment, with the readiness token file mounted
     ([Settings](#settings)). It does not connect.
  2. **Replace the first frontend's binary.** There is no `migrate` step:
     3.1.3 adds no migration and runs on 3.1.2's database as it is.
  3. **Replace the second** once the first serves cleanly, then the tools
     and the `public-api` service. Nothing makes the mixed window urgent.
  4. **Re-vendor the alert rules** while no PRISM alert is firing or
     pending ([Alert rules](#alert-rules)). This step can also come first.
  5. **Add alerts on the new log lines**
     ([Log lines to alert on](#log-lines-to-alert-on)).
  6. **Once every frontend runs 3.1.3,** the failover runbook's step 5 no
     longer restarts the frontends, with the exceptions it lists.

  **While 3.1.2 and 3.1.3 frontends serve together:**
  - only 3.1.3 frontends run a found block's append again in the two new
    cases, log and count every unrecorded found block, drop their
    connections to a silently lost primary within about 10 s, end their
    own stalled hints, coalesce a session's work requests, keep serving
    through a failed re-bind, and answer a lost tip race `stale-job`;
  - a 3.1.2 frontend's database keeps the old exposure to that frontend's
    stalled hints, and the new runbook section says how to find and end
    one;
  - only 3.1.3 frontends export the four new metric families;
  - 3.1.3 changes no table, no row format and nothing the peer sync
    copies. Each node writes its own database as before.
- **From 3.1.1 or earlier:** as the 3.1.2 notes say, with 3.1.3 in 3.1.2's
  place, and with the correction to their `verify-ca` step under
  [Known issues](#known-issues).

## Rolling back

- **To 3.1.2:** replace the binaries with 3.1.2's, one node (one frontend)
  at a time. Nothing in the database needs undoing, and no environment
  line needs changing: 3.1.3 adds no `PRISM_*` name.
  - **The alert rules can stay.** They read 3.1.2 frontends as they read
    3.1.3's. To return to 3.1.2's rules, re-vendor them; no UID changed, so
    nothing has to be deleted.
  - **What comes back on a 3.1.2 node:** the restart in the failover
    runbook's step 5 after a silent primary loss; a stalled hint holding
    the share ledger until its session ends; a job per work request; the
    60 s delivery bound; a frontend stopped by a failed re-bind; and found
    blocks lost in the two retry cases, or lost without the ERROR line.
  - The new metric families disappear from that node.
- **Further back:** as the [3.1.2 notes](release-notes-3.1.2.md#rolling-back)
  say.

## Verification

Each fix's tests are in its pull request. For this release, CI runs on the
version-bump and promotion pull requests, and `prism-load-l3.yml` runs the
L3 production-window matrix (`l3-full`) on both; the tag promotes the run
whose tree it matches (#608). No ruleset makes CI a
required check: `signed-landing` is the only required check on a version
line, so these runs are the release coordinator's to read.

On the version bump (#966), whose tree `3.x.x` has at `9c81bbcb`, `l3-full`
passed all 33 planned runs, each on its first attempt, and CI passed on its
second attempt. Its first attempt failed in two jobs, neither on a fault in
the server, and both passed when they were run again:
- the qbitd image build got `404 Not Found` from Ubuntu's package archive,
  which had replaced a package version during the build;
- one migration test,
  `a_migrate_that_cannot_lock_027s_tables_by_its_deadline_names_the_holder_and_changes_nothing`,
  failed with "the deadline of 1 s took 5.36 s" on a slow runner. It has
  failed this way three times in 16 days, in code this release doesn't
  change.

The promotion adds only the release date, these paragraphs, the release
guide's record and the two documents 3.1.2's promotion edited on `main`, so
it runs `l3-full` once more, on the released tree. That run is the one the
tag promotes, and the release block refuses to tag a commit whose tree has
no passing verdict.

What no test covers:
- **#886's kernel timers.** Nothing in CI can drop packets, and on one
  machine the kernel acknowledges data and answers keepalive probes, so
  the timers never fire there. The tests prove that the options are set
  on the real sockets and sessions. The 10 s bound after a silent primary
  loss has not been measured.
- **#887 on production data.** Whether any production delivery takes
  longer than 30 s has not been checked.
- **#888's effect on the health check** was read from the code: that
  authorize-only connections could make a quiet dual-writer frontend
  report `job-delivery-stalled`.
- **#916** produced `EMFILE` only; `ENOBUFS` and `ENOMEM` are covered by
  the classifier's test alone.
- **#882** was not run against real firmware.

Another test is known to fail now and then on a slow runner without a fault
in the server: the load harness's CTV settlement test
(`a_ctv_run_pays_the_direct_overflow_through_fanout_and_counts_the_split`)
stops its frontend at the end of the run without waiting for the block's
landing, and reports `measured_blocks` 0.

## Known issues

As in the [3.1.2 notes](release-notes-3.1.2.md#known-issues), with these
changes.

**Fixed in 3.1.3:**
- #886 by #947, except what is listed below;
- #932's four items by #954 and #957, and #884 by #957;
- #930's first item by #956;
- #933's missing accept-failure metric by #959, and #916 by #953;
- #909 by #951;
- #881 by #955, #882 by #961, #887 by #952, #888 by #949 and #894 by
  #945;
- #885's orphaned and side-chain cases by #960.

**Two corrections to the 3.1.2 notes:**
- Their #930 entry says to look for an `idle in transaction` backend and
  end it. That would also match a stalled settlement or share append.
  Follow
  ["If `share-archive detach` waits"](../docs/prism-ledger-ops.md#if-share-archive-detach-waits)
  instead.
- Their upgrade step offers moving a `verify-ca` URL with no
  `sslrootcert` to `verify-full`. Without a root certificate `verify-full`
  trusts only the public roots, so a database behind a private CA passes
  startup and then fails at connect. Give the URL its `sslrootcert`. This
  is most likely on `PRISM_PEER_DATABASE_URL_FALLBACK`.

**Still open:**
- **Found blocks that are still lost, now with a line and a count:**
  - a block-bearing submission dropped before its append starts, at the
    end of a shutdown's or a withdrawal's session drain (#892);
  - a block on the tip refused because the submit checks could not reach
    the ledger or the node;
  - a found block whose first attempt meets a lasting error, such as 25006
    from a read-only database, or whose COMMIT the server refuses.

  No alert rule reads `qbit_prism_found_blocks_not_recorded_total` yet.
- **Own-log recovery (#884's underlying harm).** The new check does not
  reach an own row committed between a restore and its detection, or an
  append whose COMMIT was already in flight. Recovery then still skips the
  peer's copies of lost own rows below that row.
- **#886's remainder:**
  - the 10 s bound is not measured (see [Verification](#verification));
  - a frontend behind a database proxy that keeps its connections open
    still needs the restart;
  - the carry-owner guard's, the broadcaster's and `carry-owner
    transfer`'s connections to the peer's database do not set the
    server-side settings, so a vanished frontend's session there is
    bounded only from the client's side.
- **A share append on a hung frontend.** A share append holds `ORDER_LOCK`
  between its call and its `COMMIT`. #886 ends it when the network is
  dead. A hung frontend process on a live host still holds it until its
  session ends, and every append on that database fails at its lock
  timeout meanwhile.
- **#930's items 2, 3, 5 and 7 to 12** wait for a later release. Item 4 is
  dropped: the hint's bound overriding a lower
  `PRISM_DATABASE_STATEMENT_TIMEOUT_MS` is documented as deliberate.
- **#933's open items:** no alert rule watches the new counters or the
  `payout_validation_busy` refusals; the four validations and the 5 s wait
  are not settings; and the hint writer's tests still put no slow write
  ahead of a decrease. The readiness endpoint still logs every failed
  accept unthrottled.
- **#916's remainder:** a frontend that admits miners while a listener
  stays unbound under `ENOBUFS` or `ENOMEM` still scrapes and answers
  ready; only the WARN and the two gauges show it. A bind that cannot
  allocate the port's bind bucket reads as `EADDRINUSE` and still stops
  the frontend.
- **#885's remainder:** a block the node first accepted and a competitor
  then replaced is still answered `ledger-outcome-unknown` and can still
  fire the warning, and the unknown-job budget refusal still has no reason
  ID.
- **#882's remainder:** with
  `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL=0`, `mining.authorize`
  with rotating worker suffixes is still a rebuild per request. A
  suggestion that changes nothing still resets vardiff, so a client that
  resends one every few seconds keeps its session from retargeting.
- **#887's remainder:** the session's remaining deadline is not carried
  into the issued-job save's own statement timeout, and a delivery a
  publication supersedes still runs to its deadline.
- **#909's remainder:** a page on a frontend whose scrapes stop resolves a
  minute after its last successful scrape, and only the warning
  `PrismMetricsEndpointDown` follows, about three minutes later.
- #883, #860, the share-retention items #946 left open, #934's second
  item, #829, #859's other routes, #816's item 2, #825's items 4 and 5,
  #695 and #878, as the 3.1.2 notes describe them, and #779, #712, #741,
  the dual writer's known limits, and #602, #622, #670, #689 and #704, as
  the 3.1.1 notes describe them.
