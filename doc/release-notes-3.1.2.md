# qbit-mining-bootstrap 3.1.2 Release Notes

Release date: 2026-12-04. Prepared on `3.x.x` (#943) and tagged `v3.1.2` on
its promotion into `main`, as 3.1.1 was.

3.1.2 is a patch release of [3.1.1](release-notes-3.1.1.md): fixes, bounds
and measurements, with no migration and no new setting. One default changes:
`mining.authorize` is now bounded per session (#823). These notes describe
every change merged into `3.x.x` after the `v3.1.1` tag up to `17b05383`.
The dual writer stays off by default:
with `PRISM_DUAL_WRITER` unset, a frontend runs as one writer, as in 3.1.1.

Operational reasons to take it:
- **A coordinator stalled with one CPU pegged.** 3.1.1's vendored sqlx-core
  pool could wrap its idle-connection count, after which its maintenance
  task spun on a runtime thread at 100% CPU. A production 3.1.1 coordinator
  stalled this way for minutes to hours at a time, about every 30 minutes.
  3.1.2 carries sqlx's own fix ([Dependencies](#dependencies)).
- **Found blocks that a database blip lost** are now appended again (#904),
  and blocks the node refused before running their `submitblock` are offered
  again (#906).
- **Dependency advisories:** RUSTSEC-2026-0620 and RUSTSEC-2026-0592 (#929).
- **Share retention can retire partitions again.** A partition holding the
  solving share of one captured block could never be detached (#946); on a
  production pair that blocked the oldest partition on both nodes.

The upgrade from 3.1.1 is a binary swap, one frontend at a time, with these
things around it ([Upgrading](#upgrading)):
- **Three lines an existing `.env` keeps.** An `.env` copied from 3.1.1's
  `.env.example` sets `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL=0`,
  which keeps the new authorize budget off, and pins Qbit Core v1.0.0 with
  `QBIT_GIT_REF` and `QBIT_GIT_COMMIT` ([Settings](#settings)).
- **Check each frontend's configuration with the 3.1.2 binary first.**
  `sslmode=verify-ca` without a root certificate now stops startup, also on
  `PRISM_PEER_DATABASE_URL_FALLBACK` and the public reader's URL, which a
  3.1.1 deployment may never have connected with (#825).
- **Keep the mixed window short.** 3.1.2 builds windows that hold work paid
  to the pool fee's own program (#822), which 3.1.1 refuses. Finish the
  second frontend soon after the first, and before a node goes back to
  3.1.1, check that it holds no unfinished candidate
  ([Rolling back](#rolling-back)).
- **Two new warning rules.** `PrismPayoutRevisionListenerDown` must follow
  the binaries both ways: re-vendor it only once every frontend runs 3.1.2,
  and roll it back before a frontend returns to 3.1.1
  ([Alert rules](#alert-rules)).
- **Log lines to alert on:** above all `found block not recorded` (#904),
  and two more ([Log lines to alert on](#log-lines-to-alert-on)).

Everything in the [3.1.1 notes](release-notes-3.1.1.md) applies, with the
changes below.

## Changes since 3.1.1

### Stratum: authorization and work

- **#828 (#823):** `mining.authorize` is bounded by default.
  - `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL` defaults to 32
    attempts per session per `PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS`
    (60 s by default), in the binary, `compose.yaml` and `.env.example`. It
    was 0, which turns the budget off, and 0 still does. A session's 33rd
    attempt in an interval is answered with error 20 `too many authorization
    attempts`, then the session is closed and counted in
    `qbit_prism_stratum_connection_refusals_total{reason="authorize_budget"}`.
  - A resolved payout identity is cached by its address (the text before the
    first `.`, exactly as typed) instead of by the whole username, so a new
    worker suffix on a known address costs no node `validateaddress` call.
    Ledger `miner_id`s are unchanged.
  - Sessions naming the same new address share one validation, and a
    frontend runs at most four at once. A session that has waited 5 s in
    all, behind another session's validation of its address and then for
    one of the four, is refused with `backend-rpc-unavailable` (`payout
    address validation is busy; retry`) and keeps its connection. Share
    submission, `getblocktemplate` and `submitblock` never wait on this.
    The four and the 5 s are fixed, with no setting, and apply whatever the
    attempt budget is: `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL=0`
    turns off only the per-session count.
  - When the cache (4,096 addresses, an hour each) is full, it drops the
    entries past their hour first, then those whose payout address is not
    the text as typed (the addresses the node refused, which resolved to
    `PRISM_USERNAME_FALLBACK_ADDRESS`), then those older than five minutes,
    and if it is still full, every entry.
  - `PRISM_STRATUM_MAX_CONNECTIONS_PER_IP` stays 0 by default: this
    repository reads no PROXY header, so behind a load balancer every miner
    arrives from the balancer's addresses
    ([configuration](../docs/prism-configuration.md#stratum-per-source-cap-and-per-session-budgets)).
- **#939 (#933):** an authorization refused as busy by that bound is
  counted, once per refused attempt, in
  `qbit_prism_stratum_connection_refusals_total{reason="payout_validation_busy"}`,
  and reported in a WARN that starts `mining.authorize refused as busy`, at
  most once per 10 s, whose `refused` field counts the refusals since the
  previous such line. Before #939, nothing recorded it. A rise after one
  frontend of a pair stops means the survivor's node is validating the
  reconnecting miners' new addresses too slowly. The answer to the miner,
  the four validations and the 5 s are as #828 set them. A session whose
  initial job deadline (`PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS`, 30 s by
  default) is under 5 s is answered `payout address validation timed out`
  first and is not counted.
- **#827 (#822):** work on the pool fee's own P2MR program no longer fails
  template builds.
  - The fee program is published in every audit bundle
    (`payout_policy_manifest.pool_fee.p2mr_program_hex`), so any miner can
    authorize with it, as can an operator mining to its own fee address.
    Before, a share paying it made every work build fail with `pool fee
    account duplicates a miner payout account` until the share left the
    window, so work refresh stayed failed that long.
  - Now that work's gross is paid in the pool fee output and counted in
    `earned_pool_fee_sats`; no miner account is opened for the program. A
    carry the program accrued before it became the fee recipient is held
    unchanged. When such work leaves the other miners too little to clear
    the payout floor, the remainder is swept into the fee output and they
    accrue it, as with any dust sweep.
  - A window without such work builds byte-identical bundles. A window with
    it builds only on 3.1.2, and 3.1.1 still refuses it: see
    [Upgrading](#upgrading) for what that means while both serve, and
    [Rolling back](#rolling-back) for the check before a node goes back.
- **#863 (#856):** a session no longer waits for its vardiff resume hint to
  be written.
  - After an accepted share's acknowledgement, and after a retarget, a
    session awaited the hint's write on the ledger pool, for up to 500 ms,
    before it read its next request. A slow write held up the miner's next
    `mining.submit`, and the share-acknowledgement histogram never saw it.
  - Now the session queues the hint and carries on. Each Stratum listener
    has one queue, at most 4,096 workers with one entry each, and one writer
    that writes one hint at a time, each under the same 500 ms bound. So
    hint writes hold about one ledger connection per listener instead of one
    per waiting session.
  - A worker's queued hints are combined into what their separate writes
    would have left. A decrease that would start its write more than 500 ms
    after the retarget that offered it is not written: the worker's row
    keeps its higher difficulty until a share at the lower one records it.
  - `qbit_prism_stratum_difficulty_hints_total{outcome}` counts every hint
    once: `written`, `failed`, `timed_out`, `aged_out` (that decrease),
    `dropped` (queue full), `superseded` (combined), `abandoned` (its
    listener stopped) or `writer_panicked`. A writer that panics is logged
    as an error and not restarted: that listener writes no more hints until
    the frontend restarts, and keeps serving.
- **#905 (#872):** the server ends a difficulty-hint statement at the
  write's 500 ms bound. Each write is one transaction whose
  `statement_timeout` is what is left of the bound less 50 ms, so a hint
  that runs out of time no longer leaves its statement running, and its
  connection busy, after the frontend has given up on it. Such a hint is
  counted `timed_out`, and PostgreSQL logs `canceling statement due
  to statement timeout` for it, in the server's `lc_messages` language. The
  hint's transaction commits with `synchronous_commit = local`: it waits
  for the local WAL flush, never for a synchronous standby, so a failover
  can lose the last few hints, which changes only a reconnecting miner's
  starting difficulty. Every other statement keeps the pool's
  `PRISM_DATABASE_STATEMENT_TIMEOUT_MS` and commit level.
- **#864 (#861):** the shared part of `mining.notify` is rendered once per
  published work instead of once per session; each session adds only its
  job ID and `clean_jobs`. The bytes on the wire are unchanged. A frontend
  keeps the eight most recently used rendered works, about 3.6 MB at a
  2,600-output coinbase, so its resident floor after a landing
  (`qbit_prism_landing_malloc_trim_resident_bytes`) can read up to that much
  higher.
- **#868 (#860):** issued-job saves run up to two 64-job batch
  transactions at once, started in waves, where 3.1.1 ran one at a time. A
  frontend uses two when `PRISM_JOB_BUILD_EXECUTOR_WORKERS` is at most
  `PRISM_DATABASE_MAX_CONNECTIONS` − 4 (with the default 16 connections, up
  to 12 build workers), and one otherwise; it logs the number at startup
  (INFO `compact issued batches: at most this many transactions in flight`,
  `flights`). No setting, row or statement changes; the saves can now hold
  two of the frontend's ledger connections at once instead of one.
- **#901:** a failed `accept()` no longer stops the frontend.
  - Before, any error accepting a Stratum connection ended its listener and
    the frontend. Now, out of descriptors or kernel memory (`EMFILE`,
    `ENFILE`, `ENOMEM`, `ENOBUFS`) and other passing errors, a listener keeps
    its sessions, pauses 100 ms and accepts again (`ECONNABORTED` and
    `EINTR` are retried at once, without the pause). Only an error of the
    listening socket itself (`EBADF`, `ENOTSOCK`, `EINVAL`, `EFAULT`,
    `EPERM`, `EACCES`) still stops it, with the ERROR `Stratum listener
    accept failed on the listening socket itself: the listener stops`.
  - A listener that keeps failing logs the WARN `Stratum listener accept
    failed: the listener keeps its sessions and accepts again` at most once
    per 10 s, and an INFO line when it accepts again. No metric counts
    these, and a condition that never clears no longer restarts the
    frontend: watch for the WARN, and raise the frontend's `nofile` limit if
    it names `EMFILE`.
  - A dual-writer listener's re-bind after a withdrawal can still stop the
    frontend on `EMFILE` (#916).

### Blocks and offers

- **#904:** a found block whose append fails before `COMMIT` is appended
  again, instead of being lost.
  - A found block commits with its share (or, for a block-only proof, with
    its outbox row), and that row is the only path to `submitblock`. When
    the append failed for a passing database condition (a lock wait past
    `lock_timeout`, a pool timeout, a lost connection or TLS session, a
    server restart or shutdown), nothing recorded the block, and nothing
    offered it.
  - Now the coordinator runs the same append again: at most 16 attempts,
    with no pause that would end more than 60 s after the share was
    admitted, only while the block's parent is still the tip, and never
    after a shutdown starts.
    It cannot credit the share twice or record the block twice. Deliberate
    refusals (a closed commit gate, a moved payout revision with capture
    off, a window not held, a configuration fingerprint that is not this
    frontend's, a halted cluster) and a cancelled statement (57014, from
    `pg_cancel_backend` or an expired `statement_timeout`) are never run
    again. `pg_terminate_backend` sends 57P01, as a shutting-down server
    does, so it no longer ends a found block's append while its parent is
    the tip. A found block whose first attempt fails with any error that is
    not a passing condition is not run again, and logs only what 3.1.1 logged: the WARN `share persistence failed`, which
    names no block hash, when the error came before the miner's answer
    deadline, as a read-only database's 25006 does; when it came after, as an
    expired `statement_timeout`'s 57014 does at the default settings, the WARN
    `share outcome unknown at the acknowledgement deadline` with its
    `block_hash`, then `unknown share outcome resolved` with `outcome=error`
    (`outcome=probe-error` when a block-only proof's duplicate probe failed).
  - The miner's answer keeps its deadline: a block still being appended
    again at `PRISM_SHARE_COMMIT_TIMEOUT_SECONDS` is answered
    `ledger-outcome-unknown`, and the append carries on.
  - Each attempt run again logs a WARN `found block's append failed before
    COMMIT; appending it again`, and a block recorded by a later attempt a
    WARN `found block recorded after its append was run again`. A block the
    retry still could not record logs one ERROR, `found block not recorded:
    its append failed before COMMIT and is not run again, so the block is
    never offered`, with `block_hash`, `share_id`, `attempts` and `stopped`.
    That line is the only trace of such a block: no metric or alert rule
    sees it, so alert on it
    ([runbook](../docs/prism-ledger-ops.md#found-blocks-append)).
- **#906:** a found block the node never ran is offered again.
  - A `submitblock` that qbitd refused before dispatching it, with a 503
    whose body is exactly its work-queue refusal (`Work queue depth
    exceeded`) or its HTTP server's own bare `503 Service Unavailable` page,
    is recognised by those exact replies,
    and its reservation returns to `pending` with a `last_error` that starts
    `offer not sent` and names the refusal (`qbit RPC submitblock refused
    before dispatch (HTTP 503 Service Unavailable): …`). Any other 503, such
    as a reverse proxy's page, stays delivery unknown.
  - An attempt that failed after it reserved the offer but before it sent
    it (a database error renewing the lease, the heartbeat dropping the
    attempt during the standby or peer-ingest wait, a graceful shutdown)
    now returns its reservation to `pending` too, and the block is offered
    again. A shutdown that stops waiting for such an attempt logs `shutdown
    stops waiting for a found block's offer that was never sent, so that its
    reservation can be returned to pending`. If the frontend's last try to
    return it fails (the return cannot be written before the claim's lease
    ends, the hand-back at shutdown fails or runs out of its bound, or the
    return finds the reservation held by another claim), an `ALERT: the
    reservation of a found block whose submitblock call the node never ran
    could not be returned to pending; …` says so. Nothing in the pool offers
    that block again: it is settled as delivery unknown, as before. On a
    single-writer frontend an operator can still submit it by hand while
    its parent is the chain tip; on a dual-writer frontend the row is left
    to its settlement
    ([runbook](../docs/prism-ledger-ops.md#candidate-commands), "An unsent
    reservation that could not be returned").
  - A crash, a lost `COMMIT` reply on the reservation, or a database outage
    longer than the 120 s lease still leave the block delivery unknown.
- **#834 (#816, item 3):** a `submitblock` that the HTTP client handed back
  unwritten is not sent, and its block is offered again. When the node or a
  proxy closed the parked spare connection after its check and before the
  request was written, the call failed as a plain `transport failed`, and
  the block was recorded with an unknown outcome and never offered again,
  although it never left the frontend. It now fails as `transport failed
  before the request was sent: the connection closed before the request was
  written (…)`, the reservation returns to `pending`, and the next offer
  goes out on a new connection. A close that can't be shown to precede the
  write stays unknown.

### Work refresh: the payout-revision listener

- **#834 (#816, item 1):** the payout-revision listener (#752) reports its
  health. `qbit_prism_payout_revision_listener_up` reads 1 while its
  `LISTEN` holds, and 0 before the first one, while it reconnects and once
  it ends. `qbit_prism_payout_revision_announcements_heard_total` counts the
  notifications it heard. A `LISTEN` through a transaction-pooling proxy
  holds and hears nothing, so the gauge reads 1: compare the counter across
  a node's frontends.
- **#851 (#843), #896 (#869):** a new warning,
  `PrismPayoutRevisionListenerDown`, fires when that gauge has read 0 for
  10 minutes on a frontend that had an authorized miner in the last
  15 minutes. It carries a frontend's last reading for 4 minutes after its
  last successful scrape, `PrismMetricsEndpointDown`'s 3-minute dwell plus
  one evaluation interval, so a frontend whose scrapes stop while this
  warns or dwells stays covered until `PrismMetricsEndpointDown` fires. A
  dwell can end on a reading up to 4 minutes old
  ([Alert rules](#alert-rules),
  [runbook](../docs/prism-ledger-ops.md#a-payout-revision-listener-that-stays-down-843)).

### Share appends: where the time goes

- **#850 (#829, #844):** `qbit_prism_share_append_stage_seconds{stage,outcome}`
  times four stages of a share's path to its append: `submit_checks` (the
  checks before the append starts), `admission` (the wait for one of the
  `PRISM_DATABASE_MAX_CONNECTIONS - 1` append slots), `locked_call` (the
  one-call append under `ORDER_LOCK`, on PostgreSQL's clock) and `commit`.
  Each stage is recorded after it ends, outside `ORDER_LOCK`, and the share
  path's results are unchanged. A new warning,
  `PrismShareAppendAdmissionWaitHigh`, fires when a frontend's admission-wait
  p99 over five minutes is above 1 s, from at least 100 admissions, for
  10 minutes ([Alert rules](#alert-rules),
  [runbook](../docs/prism-ledger-ops.md#shares-queued-for-an-append-slot-844)).
- **#907:** that warning's snapshot gate keeps a frontend's last readings
  for one minute, so a single failed scrape no longer restarts its
  10-minute wait; a frontend not scraped for a minute stops counting and is
  left to `PrismMetricsEndpointDown`. Its evidence links name the append
  stage labels again.

### Database URLs, timeouts and the ledger pool

- **#917, #918 (launchbadge/sqlx#4289):** the vendored sqlx-core pool can no
  longer wrap its idle count. In 0.8.6 a connection released while another
  was being taken could leave `num_idle` at about `usize::MAX`; the pool's
  maintenance sweep then looped over an empty idle queue without yielding,
  holding a runtime thread at 100% CPU while the rest of the process
  waited. A production 3.1.1 coordinator stalled this way for minutes to
  hours, on the 30-minute rhythm of the connections' `max_lifetime`. 3.1.2
  takes sqlx's own fix, as `vendor/sqlx-core.patches/0004-sqlx-4289-pool-num-idle-cannot-underflow.patch`,
  with a regression test CI runs (#920).
- **#836 (#825, items 1 and 2):** startup refuses `sslmode=verify-ca`
  without a root certificate, with the connect's message
  `sslmode=verify-ca requires sslrootcert: …`. Since 3.1.1 (#818) every such
  connect fails; now the setting is refused first, by name, on every URL a
  process holds, including one it might never connect with:
  `PRISM_DATABASE_URL` (the frontend, `check-config` and the database
  commands that check it as the server does), the public reader's
  `PRISM_DATABASE_URL`, `PRISM_PEER_DATABASE_URL` and
  `PRISM_PEER_DATABASE_URL_FALLBACK`. The fallback is read only when the
  primary peer path fails, and the public reader is a service of its own, so
  a 3.1.1 deployment may never have connected with either: a frontend or
  `public-api` that started under 3.1.1 can refuse to start under 3.1.2.
  Check them before the swap ([Upgrading](#upgrading)). The mode and the
  certificate are resolved as the connect resolves them: the URL's
  `sslmode` and `sslrootcert` over `PGSSLMODE` and `PGSSLROOTCERT`, and an
  empty `sslrootcert` counts as none. `PRISM_DATABASE_URL` is now also
  parsed at startup with the PostgreSQL client's own parser, as the peer
  URLs and the public reader's already were, so a URL the client can't use
  (`sslmode=sometimes`, say) is refused by name instead of at the first
  connect. `make doctor` relays the public reader's refusal. CI now checks
  that `vendor/sqlx-core` is upstream sqlx-core 0.8.6 plus the patches
  recorded in `vendor/sqlx-core.patches/`, byte for byte
  ([database TLS](../docs/prism-configuration.md#database-tls-and-verify-ca)).
- **#852 (#824):** a statement timeout is told from a cancel by its SQLSTATE
  and its elapsed time, not by PostgreSQL's message, which the server
  translates under `lc_messages`. On a server whose messages were not
  English, 3.1.1's `migrate`, and a start with
  `PRISM_POSTGRES_INIT_SCHEMA=1`, stopped at the first brief lock contention
  in 027 and 028's table-lock attempts instead of trying again; the
  share-hash backfill stopped where it would have halved a batch or retried
  its record of 2, and `fatal-state clear` no longer advised raising
  `--timeout-seconds`. The table-lock requests now wait at most
  80 ms for any one table and 100 ms in all, so a request blocked on one
  table ends with 55P03 (`lock_not_available`), and the retry warning logs
  its `sqlstate=`. A 57014 that arrives before nine tenths of its
  statement's timeout is a cancel request, an operator's, and stops the run
  as before
  ([the migration guide](../docs/prism-rust-migration.md#supported-2xx-source-schemas)).
- **#911:** partition maintenance and the hashrate rollup sweep open their
  transactions the way the ledger does. A shutdown or deadline that
  interrupted one of them while its `BEGIN` was in flight could leave a
  pooled connection inside an unfinished transaction; later writes on that
  connection were never committed and were lost when the pool closed, so a
  frontend's stopped marker could be lost at shutdown, leaving its instance
  row as if it still ran.
- **#946:** a deferred share no longer pins its share-ledger partition for
  good.
  - A deferred share is the solving share of a captured block, credited
    when the block confirms. `share-archive plan` and `detach` refused any
    partition holding one, forever, with `pending_references: … <n> deferred
    share(s) name a share_id in it; let the outbox finish or reconcile it
    first`, although nothing was left to finish. On a production
    dual-writer pair about one found block in 1,100 left such a share, and
    the oldest partition could not be retired on either node.
  - Now such a share stops counting once its block is `confirmed` and
    `mature` and its candidate is `submitted`, `abandoned` or `orphaned`.
    It keeps its partition online while its candidate is unfinished
    (finishing a candidate credits the share again, which needs its row
    online) or its block is not yet mature, and for good while its block is
    off the active chain and immature. A share whose block or candidate
    state cannot be read is reported `unknown`, never clear. The refusal
    names the blocks behind each case and says what to wait for.
  - `share-archive seal` now also stores the solver of every block that
    landed before its solving share was credited, which is every block with
    a deferred share: the blocks page and both leaderboards read such a
    block's solver from the online ledger until it is stored. A partition
    stays while a block without a stored solver has its solving share in
    it (`<n> pool block(s) have no solver stored, and their solving share
    is in this partition …`), and `seal` prints how many it stored as
    `solvers_attributed`. In a dual-writer pair run `seal` on each node
    before its `detach`: peer sync never updates a block row it copied.
  - Each node judges its own deferred shares; they are never copied between
    the nodes of a pair. The credit and landing code is unchanged
    ([ledger operations](../docs/prism-ledger-ops.md#share-ledger-partitions-and-retention),
    [the design record](../docs/prism-share-ledger-partitioning.md#deferred-shares-and-the-fifth-rule)).

### Audits, operator routes and CTV

- **#833 (#737, #690):** the `/audit/carry-forward-integrity` and
  `/audit/ledger-integrity` routes run one report at a time and serve it
  dated.
  - Before, each call ran the report on the writer pool under
    `PRISM_DATABASE_STATEMENT_TIMEOUT_MS` (15 s by default), which the
    report outlasts at production size: every call held a writer connection
    for 15 s and answered 503, and concurrent calls each did the same.
  - Now each frontend runs one report at a time, in a read-only transaction
    under a statement timeout of its own (the time left to the run's 300 s
    deadline), on a connection that is closed when the run ends. Requests
    that arrive during a run wait for it and share its outcome. A report is
    served for 5 minutes after its run ends; a failed run answers 503 for as
    long as it ran, at most 5 minutes ([API behaviour](#api-behaviour)). A
    stopping frontend abandons its run and starts none.
  - `fatal-state clear` asks the node `getblockhash` once per distinct
    height, where it asked once per pool block and once per deep-confirmed
    fanout, one after another, inside its recovery transaction.
- **#865 (#859):** `/audit/latest` is computed by one run at a time per
  frontend, bounded at 60 s, and its answer is served for 10 s, with the
  same three added fields. Before, every call rebuilt it on the share
  writer's pool, decoding the newest block's whole audit bundle, with no
  route timeout and no limit on concurrent calls. Now a frontend decodes
  each new piece of evidence once. A failure is not served again: the
  request that waited for it gets the 404 `no PRISM evidence has been
  produced` as before, or a 503 when the run hit its 60 s.
  [Ledger operations](../docs/prism-ledger-ops.md#blocks-balances-and-reorgs)
  describes what runs past 60 s look like.
- **#940:** an operator route's error body carries its error code. Every
  error from `/audit/*`, `/owed`, `/miners/<id>/status` and
  `/payouts/<id>/status` keeps `"error": "<message>"` and gains a sibling
  `"code"`, for example `{"code":"read_timeout","error":"the read timed out;
  try again shortly"}`; a 404 keeps its resource key (`block_hash`,
  `fanout_txid` or `audit_commitment_leaf_hex`). Before, only `/public/v1/*`
  errors carried a code. A frontend that is stopping answers 503
  `frontend_stopping` on `/audit/latest` and the integrity routes. The
  listener's own 401 and 405 carry no code, and `/public/v1/*` responses are
  unchanged ([API behaviour](#api-behaviour)).
- **#846 (#739):** `backfill-ctv` accepts a CTV set that a 2.x ledger stored
  under its sorted-key digest, and compares every column a verified set
  determines, as 2.x's own repair did. Before, it refused every such set
  with `existing CTV manifest set conflicts with verified audit`, while it
  compared too little of a 3.x row: a tampered `manifest_set_json`,
  `parent_coinbase_tx_hex`, amount or artifact column passed. A held set
  must now be the verified set in one whole form, 3.x's or 2.x's, text,
  jsonb and digest together, and stored rows are never rewritten. A refusal
  names the block, the fanout and the differing columns, rolls back
  everything that block wrote, and ends the run there: blocks before it,
  in `created_at` order, stay repaired, and blocks after it are not
  repaired. One row 3.1.1 accepted is refused now: sorted-key text stored
  under the 3.x struct-order digest, which 2.x's `backfill_ctv_fanouts.py`
  could write from an operator-supplied `--path-manifest-set-sha256`. It
  fails with `existing CTV manifest set conflicts with verified audit:
  block <hash> differs from the verified set's 3.x form in
  manifest_set_json`. Before running `backfill-ctv` on a ledger with 2.x
  history, run the read-only census in
  [CTV recovery and broadcasting](../docs/prism-ledger-ops.md#ctv-recovery-and-broadcasting)
  on a replica; it says what to do with the blocks it lists (#934).
- **#848 (#814):** the operator docs catch up with 3.1.1 (the cluster row,
  the chunked prepared apply, the one-call share append), and
  `scripts/prism_legacy_parts_digest_check.py --with-731-fix` models 3.1.1's
  import, reporting `ok-in-3x` for the 2.x v2 bodies it accepts. Its default
  mode is unchanged. `PrismAcceptedRevisionWorkTrackingUnknown`'s
  description says an idle backup's unknown wait also ends when the block
  matures.

### The public API

- **#862 (#858):** the pool summary, the reward leaderboard and the miner
  pages share one remembered answer to their node calls
  (`getblockchaininfo`, `getblocktemplate`, `getnetworkinfo`). Before, each
  cache miss of each route made its own, so template requests grew with the
  number of distinct miner pages viewed, on the node that also serves the
  mining path. One set of calls runs at a time, and the misses that arrive
  meanwhile wait for it. A failed or degraded answer is not remembered.
  A set still running at `PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS` fails
  with `read_timeout` and is dropped. Response bodies are unchanged; their
  network fields can be older than `Age` says
  ([API behaviour](#api-behaviour)).
- **#902:** the public origin cache keys each route on the query parameters
  that route reads, and the pool summary's network hashrate is remembered
  too.
  - A request that adds a parameter its route does not read, such as a
    `?_=<timestamp>` cache-buster or a tracking tag, now shares the route's
    cached answer instead of recomputing it, and so no longer reaches the
    node or the database. A parameter the route reads is keyed by its first
    non-empty value after URL decoding, so `page=%31` and `page=1` share an
    entry, while `page=01` and `page=1` are still separate ones. An unknown parameter is still ignored, a bad value of
    a parameter the route reads is still a 400, and bodies and `ETag`s are
    unchanged. A CDN in front still keys on the whole query string unless
    it is told otherwise.
  - `network.hashrate_ths` (the node's `getnetworkhashps`, read only by the
    pool summary) is remembered like the other node answers, with the same
    lifetime, one call at a time, and only when the node answered with a
    usable value.
- **#867 (#857):** the miner page, the pool summary and the blocks page read
  less on each cache miss. The miner page drops a whole-pool sum nothing
  read and computes its reward share without ranking every miner. The pool
  summary's hashrate sums and 3-hour participants come from the 5-minute
  rollups plus the raw shares they don't cover yet, as the hashrate charts
  do, and from the raw 24 hours when the rollups lag a day or are absent.
  An `active` blocks page reads `qbit_pool_blocks_public_recent_idx`. The
  answers are the same on the same data, with one exception: on a network
  whose payout window is under a day of shares, after
  `share-archive detach --retention-days 0` detaches shares younger than
  24 hours, `h24` (in the extreme `h3`, `h1` and the 3-hour participants)
  keeps counting them through the rollups, as the charts already do, where
  3.1.1 dropped them.
- **#849 (#688):** `/public/v1/fanouts/pending` and `/audit/fanouts/pending`
  read the fanout status index instead of every fanout, settled ones
  included. The responses are unchanged, byte for byte.

### Qbit Core v1.0.1

- **#876:** the bootstrap builds, downloads and tests against Qbit Core
  v1.0.1 (`0439a7e5b37fb3f7e4ddfb735b68961445a882c8`) instead of v1.0.0
  (`7ebcddb6`). `config/upstream.env`, `config/upstream.env.example` and
  `.env.example` carry the new pin, and CI on `3.x.x` installs and builds
  v1.0.1 only. An existing `.env` keeps v1.0.0 ([Settings](#settings)).
  #876 records why no test expectation changed.

### Dependencies

- **The vendored sqlx-core** gains patch 0004, sqlx's fix for
  launchbadge/sqlx#4289 (#917 on `main`, merged into `3.x.x` by #918, with
  its regression test in #920), described
  [above](#database-urls-timeouts-and-the-ledger-pool). Its code otherwise
  stays upstream sqlx-core 0.8.6 plus patches 0001 to 0003, which #836
  recorded without changing the code.
- **#929:** `ed25519-dalek` 2.1.1 to 3.0.0 in `qbit-pool-builder`, the
  library that signs and verifies payout manifests, a major version. It
  brings `curve25519-dalek` 4.1.3 to 5.1.0 (RUSTSEC-2026-0620, in its
  AVX-512 backend, which builds on stable Rust did not compile in 4.1.3), and
  `ed25519` 3.0.0 and `fiat-crypto` 0.3.0 with them, and adds `sha2` 0.11.3,
  `digest` 0.11.3, `signature` 3.0.0, `block-buffer` 0.12.1,
  `crypto-common` 0.2.2 and `hybrid-array` 0.4.15 to `Cargo.lock` beside the
  versions other crates still use. `url` moves from 2.5.8 to 2.5.9
  (RUSTSEC-2026-0592) and `form_urlencoded` from 1.2.2 to 1.2.3.
  Signatures are byte-identical across the two `ed25519-dalek` versions,
  and a manifest signed on 2.1.1 verifies on 3.0.0 (tested), so a mixed
  3.1.1/3.1.2 pair agrees, and a rollback needs nothing. No toolchain
  change. The fuzz targets' own lockfile,
  `crates/qbit-prism-server/fuzz/Cargo.lock`, takes the same `ed25519-dalek`
  bump and keeps `url` 2.5.8 and `form_urlencoded` 1.2.2: the fuzz targets
  are not shipped, and the dependency audit does not read that file.
- **#880 (#878):** CI's dependency audit accepts RUSTSEC-2026-0543 (`chrono`
  is unmaintained; the advisory reports no vulnerability) until `chrono` is
  replaced, tracked in #878. Nothing changes at runtime.
- **#944:** `pin-project-lite` 0.2.17 to 0.2.19 in both lockfiles. crates.io
  yanked 0.2.17 on 2026-12-02, with 0.2.16 and 0.2.18, for bugs fixed in
  0.2.19: the macro accepted declarations it should have rejected. CI's
  dependency audit denies a yanked version. This repository does not use the
  macro itself; tokio, hyper, axum and other dependencies do.

No other manifest, lockfile or vendored source changed since `v3.1.1`,
but for the version number itself.

### Tests, CI and the release process only

- **Load harness and simulators:** #835 and the harness half of #850 (#829,
  where accepted acknowledgements' time went, split at `ORDER_LOCK`, with
  the WAL syncs and checkpoints behind it), #854 (#842, the host's steal
  and pressure at each tip, and median tip gates on five nightly presets),
  #847 (#695, the weekly reduced L3 measures `mainnet-shape-2600-addresses`
  report-only), #874 (the collate tests after #847 and #854), #845 (#817,
  the side report carries every gate) and #853 (#841, the dual-writer
  simulator waits out a candidate claim nobody renews).
- **CI:** #839 (a pull request whose tree already passed skips the repeated
  work; the `run-full-ci` label runs everything), #845 (the lint job runs
  both generators' `--check`), #866 (the PostgreSQL service image is pinned
  to 16.15, matching the PostgreSQL client tools CI uses), #836's vendored
  sqlx-core check, #920 (the sqlx-core pool regression test), #928
  (CI's Linux build, test and lint jobs run on self-hosted runners), #942
  (so do two more of CI's jobs and five of the load workflows' jobs) and
  #931 (an interrupted HA qualification run always records
  the interruption and still stops its child).
- **Release process and repository rules:** #831, #838 and #875 (`main` is
  a parent of `3.x.x`, the rulesets, and the `signed-landing` check a pull
  request into `3.x.x` must pass); #832 (#825, item 3: the release guide's
  notes rewrite fails closed); #877 (pull requests land as GitHub's squash
  commit of a change a maintainer signed, and `sync-*` branches as merge
  commits) and #879 (the rulesets that keep release tags `v*` from being
  moved or deleted, and the version lines from being deleted or
  force-pushed), both on `main` and merged
  into `3.x.x` by #918; and #899 (the release block tags only a commit on
  `main` whose `VERSION`, dated notes, CI push runs and L3 verdict it has
  checked, and `scripts/check_version_skew.py` also checks the workspace
  crates' version in both `Cargo.lock` files and that
  `doc/release-notes-<VERSION>.md` exists).

None of these changes the server; #853 only exposes server constants to the
simulator.

## Operator-facing changes

### Migrations

None. `git diff --stat v3.1.1` over `crates/qbit-prism-server/migrations`
is empty, so 3.1.2 runs on the database 3.1.1 left, at 032, and a 3.1.1
binary runs on it after a rollback.

### Settings

- **Changed default:** `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL`,
  0 to 32 (#823). An explicit value wins over the default, and 3.1.1's
  `.env.example` shipped `=0`: an `.env` copied from it keeps the budget
  off. Delete the line, or set it to 32. A deployment that sets no value
  gets 32 from the binary, or from `compose.yaml`'s `:-32`. A Stratum proxy
  that sends `mining.authorize` for more than 32 downstream workers over one
  upstream connection within an interval needs a higher value, or 0.
- **Qbit Core pin:** an `.env` (or `DEPLOY_ENV_FILE`) is read after
  `config/upstream.env` by `scripts/prepare-qbit-source.sh` and
  `scripts/check-env.sh`, so one copied from an earlier `.env.example` keeps
  `QBIT_GIT_REF=v1.0.0` and `QBIT_GIT_COMMIT=7ebcddb6…`, and `make doctor`
  reports that checkout verified, since it matches its own `.env`. To build
  v1.0.1, set:

  ```dotenv
  QBIT_GIT_REF=v1.0.1
  QBIT_GIT_COMMIT=0439a7e5b37fb3f7e4ddfb735b68961445a882c8
  ```

  The bootstrap stages and builds the node from that source
  (`scripts/prepare-qbit-source.sh`, which `make` runs), independently of
  the PRISM binaries. A deployment that passes both values in its
  environment is unaffected by the new default.
- **Added, removed or renamed:** none. So, apart from the three lines above,
  the environment is the same for upgrade and rollback.
- **Refused at startup now:** `sslmode=verify-ca` without a root
  certificate on `PRISM_DATABASE_URL`, the public reader's URL and both
  peer URLs, and a `PRISM_DATABASE_URL` the PostgreSQL client can't parse
  (#836). On the URLs a process connects with, these already failed at
  connect in 3.1.1, so only the point of failure moves; on
  `PRISM_PEER_DATABASE_URL_FALLBACK` and the public reader's URL, which
  3.1.1 may never have connected with, a setting 3.1.1 ran with now stops
  startup. Two commands check them with the binary you are about to run,
  without connecting or listening:
  - `qbit-prism-server check-config`, in a frontend's environment, checks
    the whole frontend configuration: `PRISM_DATABASE_URL` and, with
    `PRISM_DUAL_WRITER` on, `PRISM_PEER_DATABASE_URL` and
    `PRISM_PEER_DATABASE_URL_FALLBACK`;
  - `qbit-prism-server check-public-database-config`, in the `public-api`
    service's environment, checks the public reader's `PRISM_DATABASE_URL`.

  A few operator commands read the URLs directly and still fail only at
  connect, with the same message: `fatal-state show`, `submission-hold
  show`, `candidates list`, `recover`'s planning and `node-identity`'s peer
  URLs.

### Database connections

No change to the budget the [3.1.1 notes](release-notes-3.1.1.md#database-connections)
set: each frontend uses up to `PRISM_DATABASE_MAX_CONNECTIONS` + 1, and 2
more in dual-writer mode. What moved inside it: the integrity routes hold at
most one run pool connection per frontend, closed when its run ends (#833);
resume-hint writes hold about one per Stratum listener (#856), and the
server now ends each at its 500 ms bound (#872); and issued-job saves can
hold two ledger connections at once where they held one (#860).

### Metrics

- **Added:**
  - `qbit_prism_payout_revision_listener_up` and
    `qbit_prism_payout_revision_announcements_heard_total` (#816);
  - `qbit_prism_share_append_stage_seconds{stage,outcome}` (#829);
  - `qbit_prism_stratum_difficulty_hints_total{outcome}` (#856);
  - `reason="payout_validation_busy"` on
    `qbit_prism_stratum_connection_refusals_total` (#933), at zero from
    startup.
- **Now counts by default:**
  `qbit_prism_stratum_connection_refusals_total{reason="authorize_budget"}`,
  since the budget is on (#823).
- **Changed meaning:** `qbit_prism_stratum_connection_refusals_total` now
  also counts authorizations refused as busy, one per attempt, so a sum over
  its reasons no longer counts refused connections only (#933).
- **Renamed or removed:** none
  ([metrics](../docs/prism-native-metrics.md)).

### Alert rules

`docs/prism-native-alert-rules.json` holds 45 rules, where 3.1.1 had 43. Two
warnings are added. Neither has a page label, and both answer no data and
evaluation errors with OK:

| Rule | UID | Fires when |
| --- | --- | --- |
| PrismPayoutRevisionListenerDown | `qbit-prism-revision-listener-down` | a frontend's `qbit_prism_payout_revision_listener_up` has read 0 for 10 minutes while it had an authorized miner in the last 15 minutes; a frontend's last reading is carried for 4 minutes after its last successful scrape (#843, #869) |
| PrismShareAppendAdmissionWaitHigh | `qbit-prism-share-append-admission-wait` | a frontend's append-slot wait p99 over five minutes is above 1 s, from at least 100 admissions, for 10 minutes; its snapshot gate keeps the last readings for one minute (#844, #907) |

One existing rule changes: #941 (#903) gives `PrismBlockSubmissionHeld`,
which pages, a carry like the one #869 gave the listener rule. Its two
windows grow from 2 minutes to 4 minutes 30 seconds:
`PrismMetricsEndpointDown`'s 3-minute dwell, one 1-minute standard
evaluation interval, and one 30-second paging interval, since this rule is
evaluated in the paging group on that group's own schedule. So a frontend
holding block submission whose scrapes stop keeps paging until
`PrismMetricsEndpointDown` fires for it, where before neither covered it for
a while. That holds while the scrape interval, its timeout and any lag add
up to at most 40 s (25 s at a 15-second scrape interval and Prometheus's
default 10-second timeout). The cost: a stale held reading, or a held target
removed from Prometheus, pages up to two and a half minutes longer, and a
page that resolves while `PrismMetricsEndpointDown` fires does not mean the
hold was cleared. Its UID, 1-minute dwell and page label are unchanged. It
reads only metrics 3.1.1 already exports, so it can be re-vendored before or
after the 3.1.2 binaries, alone or with the other rules. No other rule's
UID, expression or gate changed, and none was removed. `PrismAcceptedRevisionWorkTrackingUnknown`'s description
changed (#848).

Re-vendor the rules (for qbit-tools, its next re-vendor of the native rules)
in this order:
- **After the last 3.1.1 frontend is gone.** The listener rule counts a
  scraped frontend that does not export the gauge as down, and 3.1.1 does
  not export it. Deployed while a 3.1.1 frontend serves miners, it warns on
  that frontend after 10 minutes. The admission rule stays quiet on a
  frontend without the stage histogram, so it can go first.
- **Unlike 3.1.1's rules,** the listener rule does not survive a binary
  rollback unchanged: roll it back first, as
  [Rolling back](#rolling-back) says. The admission rule can stay.

Both are in [the alert migration](../docs/prism-alert-migration.md#review-and-apply-the-draft).

### Log lines to alert on

No metric counts these yet; match them in the frontends' logs:
- **`found block not recorded`** (ERROR, #904): a found block whose append
  failed for a passing database condition and that the retry could not
  record. It is never offered. Page on it
  ([runbook](../docs/prism-ledger-ops.md#found-blocks-append)). A found
  block whose first attempt met any other error is not retried and does not
  log this line (see Known issues).
- **`Stratum listener accept failed`** (WARN, #901): a Stratum listener
  cannot accept new miners, most often for want of descriptors. The ERROR
  that starts the same way and goes on `on the listening socket itself`
  stops the frontend.
- **`ALERT: the reservation of a found block whose submitblock call the node
  never ran could not be returned to pending`** (ERROR, #906): the
  frontend's last try to return an unsent reservation failed (at shutdown,
  when the claim's lease ended, or because another claim held the
  reservation). Nothing in the pool sends that block again; it is settled
  as delivery unknown. On a single-writer frontend, act at once, as the
  [runbook](../docs/prism-ledger-ops.md#candidate-commands) says under "An
  unsent reservation that could not be returned": check the row, and submit
  the block by hand while its parent is still the chain tip. On a
  dual-writer frontend, never submit it by hand: leave the row to its
  settlement.

### Share retention commands

- **`share-archive plan` and `detach`** (#946): the fifth condition,
  `pending_references`, has new wording. It no longer prints `<n> deferred
  share(s) name a share_id in it`; it names the blocks behind each case
  (candidate unfinished, block not yet mature, block off the active chain,
  no block row, unrecognised state, no solver stored) and reports a state it
  cannot read as `unknown`. A script that matched the old text needs the
  new one
  ([ledger operations](../docs/prism-ledger-ops.md#share-ledger-partitions-and-retention)).
- **`share-archive seal`** (#946) now writes to `qbit_pool_blocks`: it
  stores the solver of every block that has none and whose solving share is
  online, in batches of 128 blocks, and its output gains
  `solvers_attributed`. Run it on each node of a pair, and at a quiet time
  (see Known issues).

### API behaviour

- **Operator route errors** (#940): every error from an operator route,
  one outside `/public/v1/*`, keeps its `"error"` message and gains a
  sibling `"code"`: `bad_request` (400), `not_found` (404), `read_timeout`,
  `integrity_report_unavailable` and `frontend_stopping` (503), or
  `internal_error` (500). A probe that matches on the code must treat a
  missing `code` as not reported, never as a match or as healthy, and fall
  back to the status while any 3.1.1 frontend answers, and after a
  rollback. `/public/v1/*` errors are unchanged.
- **`/audit/carry-forward-integrity` and `/audit/ledger-integrity`** (#833):
  a failed or timed-out run answers 503 with the code
  `integrity_report_unavailable`, and one a stopping frontend abandoned,
  `frontend_stopping`; its message names the step that failed,
  when that run started and when the next may start. A report is reused for
  5 minutes after its run ends, so it can be up to 5 minutes plus its run
  time old, and it adds three fields: `computed_at` (when its run started),
  `age_seconds` (its age when served) and `run_seconds` (how long the run
  took, an upper bound on the report's own time). The first request after a
  report's 5 minutes waits for the next run, up to its 300 s deadline and
  5 s of cancellation grace: give a probe of these routes an HTTP timeout
  longer than that, or read `age_seconds` from a served report instead. A
  fresh report on demand is `self-check`'s.
- **`/audit/latest`** (#859): reused for 10 s after its run ends, so its
  counts can trail the ledger by 10 s plus the run's time; a run is bounded
  at 60 s and then answers 503 with the code `read_timeout` and the message
  `the latest evidence run did not finish within its 60 s; try again
  shortly`. It adds the same three fields. Every key it had keeps its name
  and value.
- **No 304 for an earlier `ETag` from these three routes.** Each answer
  carries `age_seconds`, which changes from one request to the next, and
  the `ETag` is the body's hash, so a request whose `If-None-Match` names
  the `ETag` of an earlier answer gets the full body. `If-None-Match: *`
  still answers 304, as on every route.
- **Public network fields** (#858, #902): on the pool summary, the reward
  leaderboard and the miner pages, the `network` object, including
  `network.hashrate_ths`, and what its `network_difficulty` sizes can be
  older than `Age` says: by up to the shortest cache lifetime of those
  routes, 5 s by default and never more than 15 s, counted from when its
  node calls started, or, for a response that waited for a set of calls
  already running, by however long that set had run. Not at all when the
  public cache is off or any of their TTLs is 0
  ([the public API](../docs/public-dashboard-api/README.md)).
- **Public cache keys** (#902): query parameters a route does not read no
  longer get an origin cache entry of their own, so such a request can be a
  cache hit with a non-zero `Age` where it was a fresh miss.
- **The pending fanouts feeds** (#688) answer as before, byte for byte.

## Upgrading

- **From 3.1.1:** replace the binaries, one frontend at a time. In a
  dual-writer pair that is one node at a time; frontends that share one
  database are replaced one at a time as well.
  1. **Decide the three `.env` lines** ([Settings](#settings)): delete
     `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL=0` or set it to 32
     (higher behind a Stratum proxy), and move both `QBIT_GIT_REF` and
     `QBIT_GIT_COMMIT` to v1.0.1 when you rebuild the node.
  2. **Check each configuration with the 3.1.2 binary before you swap it:**
     `qbit-prism-server check-config` in each frontend's environment, and
     `qbit-prism-server check-public-database-config` in the `public-api`
     service's ([Settings](#settings)). Neither connects. Give a
     `verify-ca` URL its `sslrootcert`, or move it to `verify-full`, before
     the swap.
  3. **Replace the first frontend's binary.** There is no `migrate` step:
     3.1.2 adds no migration and runs on 3.1.1's database as it is.
  4. **Replace the second soon after**, once the first serves cleanly, then
     the tools and the `public-api` service. The mixed window below is
     supported, but keep it short.
  5. **Re-vendor the alert rules** once the last 3.1.1 frontend is gone
     ([Alert rules](#alert-rules)), and add alerts on the
     [log lines to alert on](#log-lines-to-alert-on), above all `found
     block not recorded`.

  **While 3.1.1 and 3.1.2 frontends serve together:**
  - only 3.1.2 frontends apply the authorize budget, share an address's
    validation, append a found block again after a passing failure (#904),
    offer again a `submitblock` handed back unwritten (#816) or refused
    before dispatch (#906), keep serving through a failed `accept()` (#901),
    hand resume hints to a writer (#856), serve the integrity routes and
    `/audit/latest` as above, and put a `code` in operator error bodies;
  - only 3.1.2 frontends export the listener gauge, so deploy its rule
    afterwards ([Alert rules](#alert-rules));
  - payout manifests sign and verify alike on both (#929), and 3.1.2
    changes no table and no row format the peer sync copies;
  - **work paid to the pool fee's own program (#822) is built only by
    3.1.2**, and 3.1.1 refuses it at every build and rebuild. This needs a
    miner (any miner can authorize with the fee address) to send such a
    share while both releases serve. The block's coinbase is right in every
    case; what can wait is that block's ledger accounting, its landed audit
    and its payout and carry rows. While such a share is in the window:
    - a 3.1.1 frontend fails every work build, as in 3.1.1 (WARN `template
      refresh deferred`, its error ending `pool fee account duplicates a
      miner payout account`), and `PrismWorkRefreshStalledCritical` pages
      for it. In a dual-writer pair peer sync copies the share, so this
      holds on the 3.1.1 node whichever node accepted it;
    - **frontends that share one database:** any frontend's submit loop
      claims whichever candidate row is due, whoever found it. A 3.1.1
      frontend that claims a 3.1.2 candidate built on such a window offers
      the block if nobody has yet, then fails to rebuild it and logs at
      ERROR `ALERT: offered candidate could not be processed; kept for
      reconciliation, never offered again`, with a reason that starts
      `post-offer processing failed (…)` and ends with that refusal. The row
      waits in `reconciliation` (`candidates list` shows it with that
      `last_error`), retried `min(3600, 10 × attempt_count)` s apart and
      never offered again, and the landing-failed alerts can fire for it. The
      next claim by a 3.1.2 frontend lands it; each 3.1.1 claim fails again
      and lengthens the wait. If other pool blocks confirm in the meantime,
      its confirmation can record a payout divergence and debt, as for a
      captured block
      ([#478](../docs/prism-ledger-ops.md#the-overpay-a-captured-block-can-cause));
    - **a dual-writer pair:** each node's candidate outbox is local and
      never copied, so a node lands only its own blocks, and a 3.1.1 node
      never builds such a candidate. But a 3.1.1 node cannot adopt a block
      its 3.1.2 peer found on such work and did not land (a block found by
      a dying node, S8): it logs `ALERT: a pool block on the active chain
      has no landing rows here and no adoptable prepared record` with the
      same refusal in its reason, and tries again every 10 minutes, until
      the peer lands the block and peer sync copies it, or this node runs
      3.1.2 and adopts it. Adoption looks back 1,440 blocks, about a day:
      once the block is deeper than that, the node logs `ALERT: giving up
      adopting a pool block that left the adoption lookback with no landing
      rows here; its payout data exists only where it was found`, and
      upgrading it no longer adopts the block. If the 3.1.2 peer stays
      down, upgrade the surviving node within that time;
    - 3.1.1's `qbit-prism-audit-verify` and `backfill-ctv` refuse such a
      block's bundle. Verify bundles with the `qbit-prism-audit-verify` of
      3.1.2 or later, and tell third-party verifiers to use it.

    Each of these clears once that frontend or node runs 3.1.2 (the
    adoption only within its lookback), which is why the second frontend
    should follow the first promptly
    ([ledger operations](../docs/prism-ledger-ops.md#work-paid-to-the-pool-fee-address-during-a-311-to-312-upgrade-822)).
    `AUDIT_BUILDER_VERSION` was not raised and is 1 in both releases, so
    every other candidate and prepared record stays usable by either; the
    cost is that 3.1.1 does not set a fee-program candidate aside as
    another builder's, but tries to rebuild it, fails and keeps it in
    `reconciliation` as above.
- **From 3.1.0:** as in the [3.1.1 notes](release-notes-3.1.1.md#upgrading),
  with 3.1.2 in 3.1.1's place: 3.1.2's `migrate` applies 032 while the
  3.1.0 frontends serve. Then the `.env` lines, the configuration checks and
  the alert rules as above; the rules 3.1.1 changed and the two added here
  are re-vendored together, after the last 3.1.0 frontend is gone. A 3.1.0
  frontend is refused the fee-program window as a 3.1.1 one is.
- **From 3.0.0 or 3.0.0-rc.6:** as in the 3.1.1 notes, with 3.1.2 in
  3.1.1's place. The pre-migrate's table-lock requests now wait at most
  80 ms for any one table and 100 ms in all, and on a server whose
  `lc_messages` is not English they retry contention instead of stopping
  (#824). Its refusal after ten minutes now reads `refusing to wait any
  longer for the table locks of …: … attempts over … s each waited up to
  100 ms for …, 80 ms for any one, and gave up`.
- **From 2.0.x, or from a 3.0.0 candidate before rc.6:** as the 3.1.0 notes
  say, with 3.1.2 in 3.1.0's place. Before `backfill-ctv`, run its census
  (#934, [above](#audits-operator-routes-and-ctv)).

## Rolling back

- **To 3.1.1:** replace the binaries with 3.1.1's, one node (one frontend)
  at a time. Nothing in the database needs undoing.
  - **Roll the alert rules back first,** or at least remove
    `PrismPayoutRevisionListenerDown`. Re-vendoring 3.1.1's rules does not
    remove it from Grafana: provisioning deletes a rule only through
    `deleteRules`, so delete its UID, `qbit-prism-revision-listener-down`,
    explicitly. Otherwise each 3.1.1 frontend that
    has had a miner in the last 15 minutes warns when the 10-minute dwell
    ends, or up to 4 minutes later, because 3.1.1 doesn't export the gauge
    and the rule carries the last reading for 4 minutes (#869).
    `PrismShareAppendAdmissionWaitHigh` can stay: without the stage
    histogram it is quiet. `PrismBlockSubmissionHeld`'s new form can stay.
  - **Check each node before it goes back (#822).** A node rolled back
    while its own outbox holds an unfinished candidate whose window holds
    fee-program work keeps that block's landing waiting: its 3.1.1 frontend
    keeps the row in `reconciliation` with the ALERT above at every retry,
    and only a 3.1.2 frontend on the same database could land it. In a
    dual-writer pair no other node's frontend can claim it, since the
    outbox is never copied: it heals only while the peer still runs 3.1.2,
    which adopts the block once it is 60 blocks deep, lands it, and peer
    sync brings the landing back. No command tells whether a candidate's
    window holds fee-program work, so treat every unfinished row as one:
    1. stop the node's 3.1.2 frontend;
    2. against that node's own database, run
       `qbit-prism-server candidates list`;
    3. if it prints `no unfinished candidates`, start 3.1.1 in its place;
       if it lists a row, land it on 3.1.2 first: start the 3.1.2 frontend
       again, wait until the row is gone from `candidates list`, and start
       over. A row that stays for another reason (its
       `last_error` says which) is handled as that reason requires; keep the
       node on 3.1.2 while it is listed, since nothing tells whether its
       window holds fee-program work.

    Roll back the second node only once the first serves on 3.1.1, so that
    a block stranded on one node can still be adopted by the other. In
    frontends that share one database, the check matters before the last
    3.1.2 frontend goes back: while one runs, it lands what the others
    cannot. Never abandon a row to empty the list
    ([ledger operations](../docs/prism-ledger-ops.md#work-paid-to-the-pool-fee-address-during-a-311-to-312-upgrade-822)).
  - **#822 returns.** While a share paying the fee program is in the
    window, every 3.1.1 frontend fails its work builds again (the check
    above reads the outbox, not the window, so an empty list does not rule
    this out), and 3.1.1's
    `qbit-prism-audit-verify` and `backfill-ctv` refuse the bundles of the
    fee-program blocks 3.1.2 landed: keep a 3.1.2 verifier for them.
  - **Settings:** 3.1.1 reads the same authorize setting and honours the
    value it is given. Only its default differs: 0 in 3.1.1's binary and
    `compose.yaml`, so set the value explicitly if you roll the checkout
    back too. The Qbit Core pin is a separate decision: CI tested 3.1.1
    against v1.0.0 and tests 3.1.2 against v1.0.1.
  - **Probes:** operator error bodies lose their `code`, and the integrity
    routes and `/audit/latest` answer as in 3.1.1.
  - **Share retention:** a partition retired under 3.1.2's rule stays
    retired, and a 3.1.1 frontend credits nothing in it. 3.1.1's
    `share-archive plan` and `detach` go back to refusing every online
    partition that holds a deferred share (#946).
  - The other fixes above go with the binaries, and the issues they fixed
    return, among them the sqlx-core pool's CPU spin (#917).
- **To 3.1.0, 3.0.0 or 3.0.0-rc.6:** as in the
  [3.1.1 notes](release-notes-3.1.1.md#rolling-back), with the alert rules
  rolled back first and each node checked as above.

## Verification

Each fix's tests are in its pull request. For this release, CI runs on the
version-bump and promotion pull requests, and `prism-load-l3.yml` runs the
L3 production-window matrix (`l3-full`) on both; the tag promotes the run
whose tree it matches (#608). No ruleset makes CI a
required check: `signed-landing` is the only required check on a version
line, so these runs are the release coordinator's to read.

On the version bump (#943), whose tree `3.x.x` has at `80110898`, CI passed
and `l3-full` passed all 33 planned runs. One of them,
`dense-cadence-400k-window-2fe-async`'s second repeat, failed its gated
phase on the first attempt and passed when it was run again; its two other
repeats passed the first time. The promotion adds only the release date,
this paragraph and the release guide's record, so it runs `l3-full` once
more, on the released tree. That run is the one the tag promotes, and the
release block refuses to tag a commit whose tree has no passing verdict.

## Known issues

As in the [3.1.1 notes](release-notes-3.1.1.md#known-issues), with these
changes.

**Fixed in 3.1.2:**
- #822 by #827, and #823 by #828;
- #737's open part, the integrity routes and #690, by #833, so 3.1.1's
  "don't poll them" no longer applies;
- #739 by #846, so `backfill-ctv` need no longer be skipped for a 2.x
  ledger (run its census first, #934);
- #688 by #849;
- #816's items 1 and 3 by #834, and #843 by #851;
- #825's items 1 to 3 by #836 and #832;
- #824 by #852, except the case below;
- #829's missing measurements by #835 and #850, and #844 by #850;
- #856 by #863, #857 by #867, #858 by #862, #861 by #864, and
  `/audit/latest` from #859 by #865;
- #869 by #896, #872 by #905, and #903 by #941;
- the coordinator's CPU spin in the sqlx-core pool by #917;
- a deferred share pinning its share-ledger partition for good, by #946;
- #814 by #848.

3.1.2's tests and CI also fix #817 (#845), #841 (#853) and #842's gates
(#854).

**Still open:**
- **After an unclean loss of the database primary (#886),** when the fence leaves
  the frontends' established connections to it silent (a power-off, or a
  rule that drops packets without a reset), a frontend's ledger connection
  that had a request in flight has no TCP keepalive or user timeout to end
  it. It waits for the kernel's retransmissions to give up, at least about
  15 minutes with Linux's default `net.ipv4.tcp_retries2`, which the kernel
  documents as a lower bound, and while it waits it holds its pool slot
  and, for a share append, its append slot. Under load new appends keep
  landing on such connections, since one idle for under 100 ms is reused
  without a probe, so within about a second every append slot is held:
  the frontend then refuses every share with `ledger-confirmation-failed`
  and its other ledger calls fail to get a connection, for as long as the
  kernel waits, after a failover that otherwise succeeded. Every frontend
  that was connected to the lost primary behaves the same way. This is
  read from the code and has not been reproduced. As a precaution, the
  failover runbook
  now restarts both frontends after moving the writer endpoint, unless the
  move resets every established connection
  ([step 5](../docs/prism-ha-reference-architecture.md#promotion-fencing-and-the-stable-writer-endpoint)).
- **#824's remaining case (#883):** a share append that finds no partition
  for its `share_seq` attaches the partition lead and tries once more only
  when PostgreSQL's message is the English `no partition of relation`; on a
  server whose `lc_messages` is not English it fails as any other ledger
  error. Partition maintenance keeps the lead attached ahead of the
  sequence.
- **#930's first item, new with #905:** the difficulty-hint write now reads
  the share ledger inside its own transaction. If the frontend's connection
  to PostgreSQL stalls after one of those statements and before `COMMIT`,
  the `ROLLBACK` cannot be sent, and the backend stays `idle in
  transaction` until its session ends (TCP keepalive on the server, about
  two hours by default). Until then it holds that worker's hint row lock,
  so other frontends' hints for the worker time out, and `ACCESS SHARE` on
  `qbit_share_ledger` and its partitions, so `share-archive detach` waits
  for it. If a detach waits after a database or network interruption, look
  for an `idle in transaction` backend in `pg_stat_activity` and end it.
- **Found blocks that can still be lost (#932):** a block-bearing submit aborted
  before its append starts (#892); a block-only enqueue whose connection
  dropped mid-transaction, which is followed as unknown rather than run
  again; and a found block whose first append attempt fails with an error
  that is not a passing condition, such as 25006 from a read-only database
  or 57014 from an expired `statement_timeout`, which is not run again and
  shows only as 3.1.1 showed it: the WARN `share persistence failed` with no
  block hash, or, for an error after the miner's answer deadline, the WARN
  `share outcome unknown at the acknowledgement deadline` and then
  `unknown share outcome resolved` with `outcome=error`, or `outcome=probe-error`
  when a block-only proof's duplicate probe failed. An append already past its own-log check can still
  commit after a frontend stop (#884).
- **#860:** #868 runs issued-job saves two at a time; the issue stays open.
- **Share retention, left open by #946:**
  - a deferred share whose block left the active chain while immature pins
    its partition for good, and no command releases it;
  - while `share-archive seal` stores solvers, each batch holds row locks
    on up to 128 blocks for one statement. A frontend's confirmation pass
    that needs one of those rows waits for it, up to its `lock_timeout` (5 s
    by default), and then runs again; share appends wait behind that pass meanwhile. It
    takes an immature block without a stored solver in the batch and a slow
    statement, and it is read from the code, not measured. The batches'
    lock order and retry have no test under concurrency. Run `seal` at a
    quiet time;
  - in a dual-writer pair, a peer's block row that reaches a node after the
    partition holding its solving share was retired there keeps no solver.
    It needs the pair's block sync stalled for longer than the retention
    window while its share sync runs;
  - a candidate finished after its deferred share's row was archived fails
    on every retry. The new rule keeps the partition until that cannot
    happen; the credit path itself is unchanged, as in 3.1.1.
- **#933's open items:** no alert rule watches the new
  `payout_validation_busy` refusals, and the four validations and the 5 s
  wait are not settings; a failed `accept()` that never clears is logged
  only, with no metric, readiness change or alert; and a dual-writer
  listener's re-bind after a withdrawal can still stop the frontend on
  `EMFILE` (#916).
- **#909:** #907 keeps `PrismShareAppendAdmissionWaitHigh`'s dwell through
  a failed scrape. 22 other rules, five of which page
  (`PrismSemanticWorkCoverageLossCritical`,
  `PrismWorkRefreshStalledCritical`,
  `PrismBlockCandidateOldestPendingCritical`,
  `PrismBlockCandidateLandingFailedCritical`,
  `PrismDatabaseAdvisoryLockFailuresCritical`), still start their dwell over
  when a scrape fails on the rule's only series, as with a single frontend:
  the alert comes up to one dwell late, at most 5 minutes.
- **#934's second item, reported by the release review and not yet
  confirmed by a test:** with CTV settlement, a 0-bps fee and canonical
  output ordering, a small share paid to the fee program may still fail
  every work build, with `fanout fee would push a recipient below the payout
  floor`, while it is in the window. A deployment with a non-zero fee and
  `pool-fee-first` ordering is not affected.
- **#829:** what slows the `ORDER_LOCK` section in the load runs that queue
  share acknowledgements is not yet attributed. 3.1.2 adds the measurements
  and the warning above.
- **#859's other routes:** `/owed` and `/miners/{id}/status` still read the
  share writer's pool on every call. `/audit/latest` does not reuse a
  failed run, a statement it abandons at its 60 s bound keeps its writer
  connection until the statement ends or reaches its `statement_timeout`,
  and the run's deadline is not carried into its statements (#873).
- **#816's item 2:** a payout-revision wake that reaches a frontend whose
  node still lags the tip logs a spurious `template refresh deferred` WARN
  until the node catches up.
- **#825's items 4 and 5:** the spare `submitblock` connection is never
  reused over TLS 1.3, which costs only a fresh connect, and parking it
  scans the process's file descriptors on a runtime thread.
- **#695:** the 20x growth shape still misses its capacity budgets; the
  weekly reduced L3 now measures it report-only (#847).
- **#878:** `chrono` is unmaintained (RUSTSEC-2026-0543), accepted until it
  is replaced.
- #779, #712, #741, the dual writer's known limits, and #602, #622, #670,
  #689 and #704, as the 3.1.1 notes describe them.
