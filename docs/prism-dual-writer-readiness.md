# Dual-writer readiness and Stratum gating (3.1)

PRISM 3.1 runs two nodes, A and B, each with its own writable PostgreSQL
([configuration](prism-configuration.md#dual-writer-31)). Miners reach them
through a balancer that prefers A and keeps B as a hot backup, and that routes
by readiness: a node's death is a reroute, with no promotion and no fence.
This page is what a frontend tells that balancer, and how its Stratum
listeners follow it.

With `PRISM_DUAL_WRITER` off and `PRISM_READINESS_PORT` unset, the defaults,
`/healthz` and the Stratum listeners behave as in 3.0 and no readiness
statement runs; the metric families below show only their HELP and TYPE lines.
`PRISM_READINESS_GRACE_SECONDS` is still validated at startup.

## When a dual-writer frontend is ready

`/healthz` keeps every 3.0 readiness rule (prepared work on the observed tip
and the database payout revision, a fresh tip poll, the CTV fee floor, job
delivery). In dual mode `ok` and `ready` are also false unless both hold:

- **The own log is caught up.** The peer sync's startup lineage latch:
  false at start, and again on a detected local rollback, until the node has
  verified that it holds every row it originated that the peer holds,
  pulling back any it lacks. Losing the peer later never clears it, so a
  broken link never withdraws a serving node. A node that starts with the
  peer unreachable latches true unless its database shows evidence of a
  rollback: a new system identifier or WAL timeline since the last
  verification, or no verification recorded. Nor does a running frontend
  latch once its own-log recovery has noted that its own log differs from
  the peer's copy and has not completed since, whatever fails after the
  note. Recovery notes an own share missing here or held with other content,
  a landed block or prepared job missing here, and an own share the peer
  does not hold, before it puts back or records any of them. It notes
  missing journal rows only once they are back, and a landed block, prepared
  job or journal row held with other content only when its conflict is
  recorded, so a recovery that fails before that leaves the latch to the
  recorded verification. The note is the process's memory, not a record: a
  restart goes by the recorded verification, which recovery forgets right
  after the note, so a restart without the peer can latch on it only when
  that statement failed or the process stopped before it ran.
  Where it does not latch, the node waits for the peer: on the first pass
  that does not reach the peer, fails on it or refuses it, it logs
  `ALERT: rollback evidence` once, and
  `qbit_prism_peer_sync_rollback_evidence` reads 1 until the latch is set.
  A node whose recovery ended a pass on a conflict recorded among its own
  rows waits for an operator instead, and the later passes of that process
  leave the gauge as it was. The alert and the gauge do not tell the two
  waits apart in every case: a pass that fails after a conflict was recorded
  or met again and before recovery has noted it, and a start that cannot
  read the peer while one stands, raise them too. So check the
  `qbit_prism_peer_sync_conflicts` table beside them.
- **The writer is local.** The database this frontend writes to is this
  node's own writable primary: its `qbit_prism_node_identity` row, which the
  peer sync never copies (set by `qbit-prism-server node-identity set`),
  names `PRISM_NODE_INDEX`, it is not in recovery, and its sessions are not
  read-only.

`status` is `runtime-stalled` or `job-delivery-stalled` when those 3.0 checks
fail; otherwise it names the first dual-writer check that fails,
`own-log-behind` then `writer-not-local`, and otherwise `unavailable` as in
3.0.

`/healthz` gains a `dual_writer` object:

```json
"dual_writer": {
  "node_index": 1,
  "carry_owner": false,
  "own_log_caught_up": true,
  "peer_sync": {"peer_reachable": true, "own_log_caught_up": true, "per_table": {}},
  "writer_path": "local"
}
```

`peer_sync` is the sync's status as it publishes it; `peer_reachable` and the
per-table lags are reported, never decided on. `writer_path` is the last probe
of the frontend's own pool:

| `writer_path` | Meaning | Effect |
| --- | --- | --- |
| `local` | this node's identity, writable | serves |
| `remote` | the identity row names the peer: a DSN left pointing at the other node | withdraws at once |
| `unidentified` | no identity row: the database was never personalised | withdraws at once |
| `read_only` | in recovery, or `default_transaction_read_only` on | withdraws at once |
| `unanswered` | the probe failed or took over 2 s | withdraws once the database's last answer is 4 s old |

The probe is one statement, `pg_is_in_recovery()`,
`transaction_read_only` and the identity row; it never reads the peer. It and
the health reads form one refresh, and however many health reads ask,
Stratum `mining.get_health` included, at most one refresh runs at a time and
at most one a second; the others wait for it or reuse it. The first health read
probes, so `/healthz` never reports a `writer_path` of `null`. The probe and
the health reads run on the frontend's own pool of at most two connections,
beside the ledger's `PRISM_DATABASE_MAX_CONNECTIONS`, so share traffic that
keeps every ledger connection busy never delays them: a busy but healthy
database is not read as `unanswered`. That pool pings no connection on
checkout, so a statement that fails is retried once on a fresh connection
within the 2 s: an idle connection that died with a restarted PostgreSQL does
not read as `unanswered` either. A database that stops answering, dead
or hung, withdraws the frontend about 4 s after its last answer, plus at most
one 2 s probe: each publication reads the database beside the probe and waits
for neither longer than the probe's 2 s, and its
heartbeat to the cluster table runs as a task of its own, one at a time, so
the publications keep coming while the database is gone and a slow heartbeat
still lands. One still running after 10 s logs a warning, at most once a
minute, and at shutdown the frontend waits at most 5 s for it. A heartbeat
abandoned then may still be applied after the frontend's stopped marker, or
after a replacement registered, but it never replaces the frontend's own
stopped marker, nor a row a replacement keeps fresh. A row another process
with the same instance id wrote is taken over only once it has gone half the
freshness budget without a heartbeat, so a frontend a duplicate wrote over is
heard again before it reads as stale. Its stopped marker, too, goes only over
its own row: a replacement that registered while it shut down keeps its row.

## The peer's database and the sync's lag

The peer sync reads the peer's database over two settings
([configuration](prism-configuration.md#dual-writer-31)):

| Setting | Must name |
| --- | --- |
| `PRISM_PEER_DATABASE_URL` | the peer's writable primary, as its read-only sync role |
| `PRISM_PEER_DATABASE_URL_FALLBACK` | the same writable primary over a second network path; unset when there is none |

Neither may name a standby or a read replica of the peer, and the fallback is
not a place for one. Every pass asks the server that answered, on whichever
path, `pg_is_in_recovery()`, before it reads anything else. A server in
recovery is refused: the pass pulls nothing and moves no cursor, an `ALERT`
log line says `the peer sync refuses this peer` with the path that answered
and that the URL must name the peer's writable primary, and
`qbit_prism_peer_sync_refused{reason="peer_identity"}` is 1 (the reason a
peer that is not the other node also gets). It is refused again on every pass
until the URL names the primary or that server is promoted. The reason is the
sync barrier: a pull of landed blocks and prepared jobs stops at a mark read
under an advisory lock the peer's writers hold on their primary. A standby
holds no such lock, and its copy of the sequence can read ahead of what the
primary has handed out, so a mark read there could pass rows that commit
later. Like an unreachable peer, a refused one never clears the own-log latch
of a node that is serving.

The sync's own signals say how far behind it is and whether that reading is
current:

- `qbit_prism_peer_sync_lag_seconds{stream}` (and `lag_seconds` under
  `peer_sync.per_table` in `/healthz`) is the time since the stream was last
  fully caught up with the peer, or since the frontend started before it
  first was. It is 0 only when the latest pass reached the peer, read that
  stream on it without an error and found nothing of it left to pull. It
  keeps growing, pass after pass, while the peer is unreachable on both
  paths, while passes fail, while the sync refuses the peer, and while the
  stream is behind or its rows fail to apply, whatever the stream's last
  `lag_rows` was. Landed blocks and prepared jobs (`stream="blocks"`,
  `"prepared"`) are read only up to a mark taken at the peer's sync barrier,
  and only a pass that takes the barrier itself has read all the peer holds
  of them, so only such a pass reports them at 0. A pass that finds the
  barrier held by a peer writer reads them up to the mark of an earlier
  pass, pulls what lies at or below it, and reports the time since the last
  pass that took the barrier and found nothing left: the peer may have
  committed rows above that mark since. With no mark it reads neither. A
  mark belongs to the session on the peer's server that read it, so there is
  none on the first pass after a start, after a change of path, and whenever
  another session answers, as on a connection the sync's pool opens by
  itself after the last one died. In all these cases the two streams' lag
  keeps growing and is not reset, beside `peer_reachable` 1 and a shares lag
  that may be 0, until a pass takes the barrier. Under steady writes on the
  peer they therefore read small values above 0 on some passes. What a value
  that keeps growing means, with the peer reachable and not refused, depends
  on the `lag_rows` beside it. Beside `lag_rows` 0, no pass since has both
  taken the barrier and found nothing left, and the latest found it held, as
  by a transaction left open on the peer. Beside `lag_rows` above 0, the
  stream is behind (a landed block waits until the share mark covers its
  window) or its rows fail to apply on this node, which its log says: `peer
  sync could not apply a stream's next peer rows` at the first failure, and
  an `ALERT` after 20 failed passes in a row. A pass that takes the barrier
  on a peer that has written no row of either stream yet has nothing to
  pull, and reads 0.
- `qbit_prism_peer_sync_lag_rows{stream}` (and `lag_rows`) is what the last
  pass that read the stream saw on the peer and this node did not hold yet.
  While `qbit_prism_peer_sync_peer_reachable` is 0, while
  `qbit_prism_peer_sync_refused` is 1 for a reason, and for landed blocks and
  prepared jobs on a pass that met the sync barrier held, it is that last
  reading, or a count of the rows at or below an earlier mark, not the
  peer's rows now: a stream that was caught up when the peer went away shows
  0 rows for the whole outage, and its `lag_seconds` beside it shows how old
  that reading is.
- `qbit_prism_peer_sync_peer_reachable` is 1 when the latest pass reached
  the peer and read it without an error. It is 0 when the one path that pass
  tried did not answer, when the pass ended with an error, on the peer or on
  a statement against this node's own database, and when the pass stopped at
  this database's own identity check before it tried the peer. Rows of one
  stream that fail to apply here do not end the pass. A pass tries one path:
  with a fallback configured, the pass after one that failed tries the other
  path, and a sync on the fallback goes back to the first path every 30
  seconds. So with the first path down and the fallback working, the gauge
  reads 0 for one pass about every 30 seconds, and
  `qbit_prism_peer_sync_failures_total{path="primary"}` counts each of them.

## Admission

A frontend admits miners when its readiness says so, and keeps admitting
through an ordinary dip: every new tip and payout revision clears `ready`
until its replacement work is published. The `admission` object in
`/healthz`, present in dual mode or with the readiness endpoint on, reports
the decision:

```json
"admission": {"admitting": true, "state": "grace", "reason": null, "grace_seconds": 10}
```

| State | Admits | Meaning |
| --- | --- | --- |
| `starting` | no | never ready since the process started |
| `admitting` | yes | ready |
| `grace` | yes | readiness false, less than `PRISM_READINESS_GRACE_SECONDS` after the last publication that found it ready |
| `withdrawn` | no | admitted once, then withdrawn; `reason` says what blocks it now |

Withdrawal reasons: `own-log-behind` and `writer-not-local` without waiting
for the grace (`writer-not-local` at once for a database that answered that
it is not this node's, and for one that stopped answering once its last
answer is 4 s old); `not-ready` once readiness has stayed false for the whole
grace,
which runs from the last publication that found the frontend ready (default
10 s, 0 to 120, the operator readiness contract's ten seconds in
[the HA reference](prism-ha-reference-architecture.md#operator-tcp-load-balancer-readiness-contract)).
The health publisher decides at each publication. A decision older than the
health freshness budget, `max(15, 3 * PRISM_HEALTH_REFRESH_SECONDS)` seconds,
admits nothing, so a publisher that stalls withdraws the frontend at its next
publication or when its decision goes stale, whichever comes first. A
dual-writer publication does not stall on its database (above); a single
writer's waits on it as in 3.0.

## Stratum gating (dual mode)

A dual-writer frontend binds its Stratum addresses at startup, before the
coordinator starts, as 3.0 does: a restart that loses the bind race to a
listening predecessor still exits without writing cluster state. It listens
only while it admits miners:

- before its first admission, after a withdrawal, and while its decision is
  stale, the kernel refuses every connection with a reset: no TCP handshake
  completes, so no check, balancer or miner sees a frontend that cannot
  serve as up. A connection whose handshake completes in the moment before
  the listener closes is closed unserved: a session starts only on a
  decision that admits at that instant;
- withdrawing resets connections still queued unaccepted, so their miners
  reconnect elsewhere at once;
- after a `not-ready` withdrawal, sessions already accepted carry on until
  the balancer closes them when it marks the node down
  (`on-marked-down shutdown-sessions`);
- a withdrawal on a definite fault, the own log behind or a database that
  answered that it is not this node's writable primary (`remote`,
  `unidentified`, `read_only`), closes them too, also when it comes after a
  `not-ready` one: each session stops after the request in hand, and what is
  left after 3 s is aborted. No session reads another request, so at most the
  one each session was handling, such as a share being written, can still
  land in that database;
- a database that only stopped answering withdraws the node once its last
  answer is 4 s old (`writer-not-local`) but leaves its sessions to the
  balancer, since it may be a stall that a checkpoint or an fsync ends.

A single writer's listeners are 3.0's: listening from startup, whatever
readiness says. Linux lets a second socket bind an address that a reserved one
holds while neither listens, so two frontends configured with one address
both start, and the second to be admitted fails to listen and exits.

## The readiness endpoint

A readiness-only HTTP listener for the Hashbalancer's checks, meant for a
node's public address. It is off unless `PRISM_READINESS_PORT` is set.

| Setting | Default | Meaning |
| --- | --- | --- |
| `PRISM_READINESS_PORT` | `0` (off) | its TCP port; 9084 on the pair |
| `PRISM_READINESS_BIND` | `127.0.0.1` | its bind address; `0.0.0.0` inside a container |
| `PRISM_READINESS_TOKEN` or `PRISM_READINESS_TOKEN_FILE` | required with the port | the token, at least 16 printable ASCII characters without spaces; the file form reads a mounted file (a group-readable `0440` file is fine) |
| `PRISM_READINESS_GRACE_SECONDS` | `10` | the admission grace above, 0 to 120 |

`GET /readyz` (or `HEAD`) with the header `X-Qbit-Healthcheck-Token: <token>`
answers:

| Status | Body | When |
| --- | --- | --- |
| `200` | `ready` | the frontend admits miners and the decision is fresh |
| `503` | `not ready` | otherwise |
| `401` | `unauthorized` | a missing, repeated or wrong token, checked before anything else |
| `404` | `not found` | any other path or method, with the token |

Every answer is plain text with `Cache-Control: no-store` and
`Connection: close`, and says nothing else: no health payload, no metrics,
no operator route. Each connection carries one request and has a two-second
deadline, twice the balancer's check timeout. At most 256 connections are
served at once, and at most 8 from one source address (an IPv6 source counts by
its /64), so a client holding connections open cannot take the slots the
balancer's checks need; a connection past either cap is closed at once,
unanswered, which a checker reads as a failed probe. A malformed or oversized
request gets hyper's bare `400`, `414` or `431`, with no body, and is not
counted. The operator listener (`PRISM_AUDIT_PORT`) stays private.

On the pair, the endpoint is published on each node's public address under the
same condition as public Stratum, with the Hashbalancer's health token; both
nodes serve it before the Hashbalancer's PRISM routes switch to HTTP checks.

## The container healthcheck (dual mode)

Routing reads readiness from `/readyz`. The container healthcheck,
`qbit-prism-server healthcheck`, is about liveness in dual mode, so a
converge that waits for a healthy container does not time out while a node
catches up on its own log after a restart, restore or rebuild. Given a
`/healthz` body that carries `dual_writer`, it passes while the frontend is
ready, while its own log is behind (the own-log catch-up), or while its
admission is inside the grace. It fails on a fault:

- no answer within 3 s, as when the process has exited (a cluster halted
  before the start refuses the frontend's start);
- a stale snapshot or a stalled runtime (the body's `error`), or
  `job-delivery-stalled`;
- a `writer_path` of `remote`, `unidentified` or `read_only`: a database that
  is the peer's, never personalised or read-only, at once;
- a `writer_path` of `unanswered` once admission has withdrawn the frontend:
  a slow probe that the frontend rides out does not fail it;
- readiness lost for longer than the grace, or not yet gained after the
  catch-up. A cluster halted at runtime shows this way: its payout revision
  is no longer served, so the frontend withdraws once the grace has run out.

It reads `/healthz` on the operator listener. With `PRISM_AUDIT_PORT=0` in
dual mode it fails instead of probing Stratum, whose gated listeners refuse
connections while the frontend does not admit miners. A single writer's
healthcheck, and `self-check` in either mode, keep 3.0's readiness rule.

## The balancer

The Hashbalancer's `readiness` route policy (SwapLabsInc/qbit-tools,
`services/hashbalancer`), with A the primary and B the backup. Each origin's
check is `GET /readyz` with the token on 9084, then a TCP connect to the
origin's own Stratum port, so an endpoint that says ready while Stratum
refuses reads DOWN instead of flapping. Checks run every 2 s, and every 1 s
while a server's state is changing in either direction; a server is DOWN
after 3 failed checks and UP after 2 passed.
`observe layer4 error-limit 2 on-error sudden-death`: after two failed
connects of live traffic, one more failed check marks the server DOWN.
`retries 3` with `option redispatch 1`; `on-marked-down shutdown-sessions` and
the primary's `on-marked-up shutdown-backup-sessions`;
`rate-limit sessions 25` on each HAProxy task, which paces failover and
failback waves. A withdrawn frontend's refused connects plus one failed check
mark it down. A rebuild shorter than the grace keeps `/readyz` at `200`, so an
ordinary rebuild never ejects a frontend, whatever the check interval.

## Metrics

| Family | Labels | Meaning |
| --- | --- | --- |
| `qbit_prism_admission_admitting` | none | 1 while the frontend admits miners; 0 in a stale snapshot |
| `qbit_prism_admission_state` | `state` | one-hot admission state: the last decision, also in a stale snapshot, where `qbit_prism_admission_admitting` reads 0 |
| `qbit_prism_admission_withdrawals_total` | `reason` | withdrawals since start |
| `qbit_prism_stratum_listener_accepting` | `listener=default,highdiff` | dual mode: whether a listener accepts; 0 in a stale snapshot |
| `qbit_prism_peer_sync_own_log_caught_up` | none | the own-log latch, published by the peer sync |
| `qbit_prism_peer_sync_rollback_evidence` | none | 1 while the latch is unset and the node waits for the peer on rollback evidence, a recovery that found own rows differing and was cut short included (above); 0 once the latch is set |
| `qbit_prism_peer_sync_peer_reachable` | none | whether the peer sync's latest pass reached and read the peer |
| `qbit_prism_peer_sync_refused` | `reason` | 1 for the reason the latest pass refused to sync; `peer_identity` also for a peer in recovery |
| `qbit_prism_peer_sync_lag_seconds` | `stream` | seconds since the stream was last fully caught up; 0 only on a pass that read it so (above) |
| `qbit_prism_peer_sync_lag_rows` | `stream` | peer rows the last pass that read the stream left to pull; the last reading while the peer is unreachable or refused |
| `qbit_prism_dual_writer_writer_path` | `path` | one-hot writer path |
| `qbit_prism_dual_writer_node_index` | none | `PRISM_NODE_INDEX` |
| `qbit_prism_dual_writer_carry_owner` | none | `PRISM_CARRY_OWNER` as configured |
| `qbit_prism_readiness_requests_total` | `result` | readiness endpoint answers |

The [metrics inventory](prism-native-metrics.md) has their full meanings. "The
non-owner serving miners" reads `qbit_prism_dual_writer_carry_owner == 0` with
`qbit_prism_connections > 0`.

## Tests

- Unit: the admission state machine (the grace runs from the last ready
  publication), the signal's freshness, the endpoint's token, answers and
  per-source and global connection caps, the reserved address, the
  writer-path classification, the metrics and a stale snapshot's admission
  samples, and the healthcheck's liveness rule.
- `tests/healthcheck_cli.rs`: the healthcheck binary against canned
  `/healthz` answers: a dual-writer body catching up passes and one with a
  remote writer fails, a single writer keeps 3.0's rule, and dual mode
  without the operator listener refuses to probe Stratum.
- `tests/stratum_admission_gate.rs`: a gated listener refuses at the socket
  until admitted, refuses again after a `not-ready` withdrawal while an
  established session is still served, closes established sessions too on a
  withdrawal for a definite fault (also one that follows a `not-ready`
  withdrawal) after answering the request in hand, keeps them on a withdrawal
  for a database that stopped answering, closes when its decision goes
  stale, and closes a connection it accepts on a decision gone stale without
  serving it.
- Gated, `tests/dual_writer_readiness.rs`: the latch and the identity at the
  coordinator, a database turning read-only and back, the peer lost after
  the latch, a database personalised as the peer (`remote`), a ledger pool
  whose every connection is busy (the writer stays `local` and health
  answers within 3 s), and a single writer's unchanged health.
- Gated, `tests/dual_writer_sync.rs`: a stream caught up when the peer went
  away reports a lag that grows through the outage, beside `lag_rows` 0 and
  `peer_reachable` 0, and 0 again once the peer answers; a stream read caught
  up reports exactly 0, pass after pass; the lag grows through a refusal too;
  with a peer writer holding the sync barrier, after an outage (no mark) and
  without one (an earlier pass's mark), the lag of landed blocks and
  prepared jobs keeps growing unreset while shares read 0, and returns to 0
  once the barrier is free and both are pulled; a mark is dropped when
  another session on the peer answers, as after the pool replaces a dead
  connection by itself; a frontend restored on the timeline it was verified
  on, whose recovery finds own rows missing and then loses the peer, reads
  `qbit_prism_peer_sync_rollback_evidence` 1 on that pass and through the
  outage with the latch unset, alerts once, and reads 0 with the latch set
  when the peer confirms its own log, and the same after the documented
  restore that clears the verification by hand; a first start and a restart
  that reach the peer log no rollback alert and read 0 on every pass.
- Gated, `tests/dual_writer_peer_in_recovery.rs`: a fallback URL that names a
  hot standby of the peer's server is refused on every pass with no row
  pulled and no cursor moved; the peer's primary is accepted, and so is the
  standby once promoted.
- Gated, `tests/readiness_frontend.rs`: the server binary in dual mode, not
  yet admitted, refuses Stratum and answers `503` and `401`; a single writer
  listens from startup and answers `200`; five payout revision bumps under
  readiness polling never turn the endpoint from `200`, and a rebuild held
  open dips readiness into the grace, keeps `200` for the whole default
  grace, turns `503` only after it, and is readmitted once rebuilt. The
  healthcheck passes for the dual-mode frontend catching up and fails for one
  on the other node's database; a single writer's passes once ready and fails
  inside the grace, as in 3.0. An admitted dual-mode frontend (its own log
  verified on this server, the peer unreachable) answers `200` and accepts
  Stratum; with its database frozen behind a proxy it answers `503` within
  10 s and refuses Stratum, and once the database answers again it is
  readmitted.
