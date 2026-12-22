# `qbit-prism-load`

A Stratum-to-PostgreSQL load harness for PRISM, and the only thing that
produces a `qbit-prism-capacity-evidence/v3` artifact (#303).

It launches real `qbit-prism-server run` child processes, drives them over real
Stratum sockets with real proof of work, and reports what the cluster did:
client ACK latency, PRISM advisory-lock waits, per-frontend CPU and RSS, reconnect
behaviour, time to usable work after a new tip, and rejections by reason.

Nothing in the harness changes production code, adds a metric, or bypasses a
validation. The server verifies every share for real.

In [external-target mode](#external-target-mode-291) the same client drives
frontends it did not launch, a deployed pair behind its load balancer, and
writes stats several client machines merge.

## What it measures, and why

Decision D1 (#260) sets the targets: 2,000 shares/s for a minute, 500 shares/s
for five minutes, 2,000 sessions, a 400,000-share payout window and a 500,000
headroom run. Decision D3 sets the topology: one primary and one asynchronous
standby, with synchronous mode a primary-side flip the harness can make and
measure.

## Prerequisites

- **Release builds.** A debug-profile server is not a capacity measurement; the
  harness refuses one unless `--allow-debug-server` is given, and records the
  build profile of both binaries either way. The profile is read from the
  Cargo directory the binary sits in, after following symlinks, so a copied
  or installed binary has an unknown profile, and an unknown profile needs
  the same override: it cannot be shown to be a release build. The override
  admits the run and nothing more: like `--allow-dirty-tree` and
  `--allow-unverified-server-revision` it forces `artifact_kind: "example"`,
  because only a server shown to be a release build can produce
  qualification evidence.

  ```sh
  cargo build --locked --release -p qbit-prism-server -p qbit-prism-load
  ```

- **PostgreSQL 16 server binaries** (`initdb`, `pg_ctl`, `pg_basebackup`) in
  `--pg-bin-dir`, or `QBIT_PRISM_LOAD_PG_BIN_DIR`, or `pg_config --bindir`. On
  Debian and Ubuntu that is `/usr/lib/postgresql/16/bin`. No container runtime
  is needed. The directory is resolved and checked before the run creates
  anything, so a wrong path names the flag and the missing binary instead of
  failing later inside `initdb`. A `--database-url` run is not asked for
  them.

- **A clean tree.** `subject.coordinator_revision` names the commit that was
  built. With modified tracked files the harness refuses to run unless
  `--allow-dirty-tree` is given, and that flag forces `artifact_kind:
  "example"` and marks the side report `dirty: true`.

- **A server binary built from that tree.** The revision comes from the
  harness's checkout, so the binary has to be shown to be what that checkout
  builds. The server embeds no revision; the harness reads the Cargo dep-info
  file beside the binary (`qbit-prism-server.d`), which lists every workspace
  source it was compiled from, and requires that every listed source -- plus
  the manifests Cargo's list omits: `Cargo.lock`, the workspace `Cargo.toml`,
  `crates/qbit-prism-server/Cargo.toml` and the `Cargo.toml` of every crate
  a listed source belongs to, which is the server's path dependencies derived
  from Cargo's own record -- belongs to this checkout and is no newer than
  the binary. That is the test Cargo itself applies before it decides not to
  rebuild, and the manifests are in it because a package manifest can change
  what is built (a dependency feature, say) without touching a source or the
  lock file. A binary with no dep-info beside it (copied, installed) or with
  a newer source or manifest is refused with the reason, unless
  `--allow-unverified-server-revision` is given, and that flag forces
  `artifact_kind: "example"`. The side report records the outcome under
  `versions.server_revision_evidence`.

- **File descriptors.** The harness raises its own soft `RLIMIT_NOFILE` to what
  the session count needs and the child frontends inherit it.

- **Linux for measurements; macOS for smoke runs.** Qualification evidence is
  taken on Linux. macOS (with Homebrew's PostgreSQL 16) runs the harness for
  a smoke run, with these differences:
  - There is no `/proc/meminfo`, so the memory floor cannot operate, and a run
    that asks for one is refused at entry rather than run unguarded. Pass
    `--min-mem-available-mib 0` to run without it.
  - Per-frontend peak RSS is a sampled maximum rather than the kernel peak
    Linux's `VmHWM` gives (see [Honest values](#honest-values)).
  - `pg_stat_statements` is found as Homebrew's `pg_stat_statements.dylib` as
    well as `pg_stat_statements.so`, and preloaded when either is in
    `pg_config --pkglibdir`.
  - The managed cluster's root is `$TMPDIR/prism-load-<12 hex>`, and
    PostgreSQL's Unix socket goes in it. PostgreSQL refuses a socket path
    over 103 bytes on macOS (107 on Linux). The default macOS `TMPDIR`
    (`/var/folders/<2>/<28>/T/`) fits; a deeper `TMPDIR` is refused before
    the cluster is created, naming the limit, and `TMPDIR=/tmp` is the
    workaround. A cluster that still fails to start reports the last lines
    of PostgreSQL's own log beside `pg_ctl`'s output, since the log goes with
    the cluster root unless `--keep-artifacts` is given.

## Running

```sh
target/release/qbit-prism-load \
  --server-bin target/release/qbit-prism-server \
  --pg-bin-dir /usr/lib/postgresql/16/bin \
  --frontends 2 --sessions 200 --window-shares 20000 \
  --replication async --plan short --rate 50 \
  --out load-out
```

The D1 plan is `--plan d1`. Every phase length and rate is overridable.

### Flags

| Flag | Default | Meaning |
|---|---|---|
| `--server-bin` | the `qbit-prism-server` beside this binary | Frontend executable |
| `--allow-debug-server` | off | Run a server whose build profile is debug, or cannot be determined from its location, anyway; forces `artifact_kind: example` |
| `--allow-dirty-tree` | off | Run with modified tracked files; forces `artifact_kind: example` |
| `--allow-unverified-server-revision` | off | Run a server binary that cannot be tied to this checkout's HEAD (no Cargo dep-info beside it, or a source or manifest newer than it); forces `artifact_kind: example` |
| `--example-artifact` | off | Emit `artifact_kind: example` from a clean tree |
| `--pg-bin-dir` | `QBIT_PRISM_LOAD_PG_BIN_DIR`, then `pg_config --bindir` | PostgreSQL server binaries. The harness keeps its own variable rather than reading one of the shared test-gate variables, which belong to the gate crate (#322) |
| `--database-url` | none | Use an existing database; no standby is managed, and the replication mode is detected, never assumed: it must be the one `--replication` declares, at entry and again after the load, or the run exits 8. The host may be a name: the delay proxy resolves it once at entry and records the addresses in the side report's `delay_proxy` block. The libpq-style `host`, `hostaddr` and `port` parameters are honoured for the proxy's upstream and dropped from the URL the frontends receive, because SQLx applies them over the authority and they would otherwise route every frontend around the proxy; every other option is kept, `sslmode` included. The frontends dial the proxy as `127.0.0.1`, so `sslmode=verify-full` refuses the database's certificate for its name there; `verify-ca` checks the certificate's chain and not its name, so it passes through the proxy (#713). As with libpq, `verify-ca` trusts only the root certificates in `sslrootcert` (or `PGSSLROOTCERT`), never the public roots, and refuses to connect without one, so a `verify-ca` URL needs `sslrootcert` set to the database's CA, at a path the frontends can read |
| `--replication` | `async` | `async`, `sync` or `none`: the replication mode the run declares. A managed cluster is built to it; an external database is checked against it |
| `--frontends` | 1 | 1, 2 or 4 |
| `--sessions` | 100 | Stratum sessions, round-robin across the frontends |
| `--window-shares` | 20000 | Shares pre-seeded into the payout window |
| `--seed-share-bytes` | 581 | Serialized size of one seeded share |
| `--plan` | `short` | `d1`, `short`, or `tips`: warm-up only, where the external tips are minted, with no artifact phase and so no artifact (the per-PR smoke run's plan; see [Presets and the nightly run](#presets-and-the-nightly-run)); or `soak`, a soak preset's looped workloads over one server lifetime (see [Long soak](#long-soak-575)) |
| `--rate` | 50 | Offered shares per second for the `short` plan |
| `--max-outstanding-per-session` | 1 | The server answers one request per session at a time |
| `--warmup-seconds` | 30 | Warm-up before the first artifact phase; not in the artifact |
| `--steady-state-seconds`, `--steady-state-rate` | plan | Override the `steady_state` phase |
| `--burst-seconds`, `--burst-rate` | plan | Override the burst phase (side report only) |
| `--reconnect-seconds` | 60 | `reconnect` phase length |
| `--slow-database-seconds` | 60 | `slow_database` phase length |
| `--reconnect-target` | 12 | Completed reconnects to drive; the artifact needs at least 10 |
| `--slow-db-delay-ms` | 10 | One-way per-chunk proxy delay; the artifact phase needs at least 10 |
| `--mid-flight-kill` | off | SIGKILL a frontend with submits outstanding, in a side phase. That phase runs under the same proxy delay as `slow_database` and the kill waits for the target frontend to actually hold work, because with no delay an acknowledgement takes a few milliseconds and the scenario would quietly not happen. The report carries `submits_outstanding_at_kill`, and zero there means it did not exercise. Only the shares the kill made indeterminate are exempt from reconciliation; an acknowledged share this phase loses is a durability finding (exit 4) as in every other phase. The kill, the relaunch, the readiness wait and the re-offers are driven from the scheduler loop without stalling it, as the `reconnect` phase's restart is, so the other frontends keep receiving their scheduled load throughout; a relaunch that exits or never answers `/healthz` within `--work-timeout` aborts the run (exit 6) |
| `--scheduled-blocks` | 0 | Own blocks to find and submit during `steady_state`, or during warm-up under `--plan tips`, whose only phase it is. There the blocks are ordered against the warm-up's tips rather than raced (#638): a block is sent once its session holds work on the node's settled tip, and no tip, including a real node's keepalive, is minted from the moment a block is due until the node has answered its `submitblock` (or the session could not send it: the server's answer is not the block's verdict, since a refused block can still be offered). A block still outstanding at the phase's end is seen through within the drain limit. The phase reports each one under `scheduled_blocks_ordered_against_tips`, and `external_tips_unminted` counts the tips a landing that never settled held past the phase's end. Each one bumps the payout revision, so expect a burst of rebuild-pending rejections on every frontend afterwards. With `--cadence dense` this is instead the dense phase's landing budget, and `steady_state` schedules none |
| `--cadence` | `none` | `none`, or `dense` for the dense-cadence side phase (#271 criterion 6) |
| `--cadence-seconds` | 240 | Length of the `dense_cadence` phase |
| `--cadence-rate` | the steady-state rate | Offered shares per second during `dense_cadence` |
| `--cadence-gaps` | `9,19,9,18,20` | Seconds between own-block landings, repeated cyclically. Every gap must be finite and at least 5 s, and the pattern must place at least 10 landings in the phase, or the run is refused at entry |
| `--external-tips` | 3 | Tips minted during warm-up, for time to usable work. They need a warm-up phase: with `--warmup-seconds 0` none is minted and the time-to-usable-work section is empty rather than zero |
| `--retarget-bits` | off | Serve different template bits on every tip, as a per-block retarget does: a deterministic walk of about 0.8 percent per block around the stock `1e7fffff`, up for eight blocks and down for eight, so no two consecutive tips share a network difficulty and every tip's refresh has to re-derive its payout window for a changed target. The side report records `node.retarget_bits` and each tip change's `next_template_bits`. A retargeting run also seeds a tenth more history below the window (`window.seeded_history_rows_below_window`), so a harder target has older rows to reach into as it always has in production; the window at the stock bits is still `--window-shares` long. Off, every tip serves the same bits over exactly one window of history, which is what every comparison before this flag measured |
| `--template-changes-per-minute` | 0 | Template changes per minute on an unchanged tip, as a node with a busy mempool makes them: the fake node adds 1,000 sats of fees to `coinbasevalue` at this rate, on its own monotonic clock from the instant the tip was set, and changes nothing else in the template. The server fingerprints the template, so each change a frontend's poll sees makes it republish on the same tip; a frontend sees at most one change per `--blockpoll-seconds`. A new tip starts again from 5,000,000,000. Finite and 0 to 600 (ten a second); `--node qbitd` refuses it above 0. 0 serves one template per tip, byte for byte what every earlier run served. Each phase's `template_churn` block reports what the changes cost: [Template churn](#template-churn-980) |
| `--background-shares-per-second` | the steady-state rate | Offered shares per second during warm-up, the phase the external tips are minted in, so each tip's refresh runs over a ledger still receiving shares and its window has a delta to acquire. About 133 shares per second is the production rate the #275 refresh study uses. Only warm-up changes; the artifact phases keep `--rate` |
| `--work-timeout` | 120 | Seconds to wait for frontends to serve work |
| `--forecast-peak-shares-per-second` | 2000 | D1's forecast; the validator's gate is twice this |
| `--ack-p99-limit-ms` | 1000 | Must be at most `PRISM_SHARE_COMMIT_TIMEOUT_SECONDS` × 1000 |
| `--db-max-connections` | 16 | `PRISM_DATABASE_MAX_CONNECTIONS` per frontend |
| `--runtime-workers` | 2 | `PRISM_RUNTIME_WORKERS` per frontend |
| `--stratum-max-pending-initial-jobs` | 128 | `PRISM_STRATUM_MAX_PENDING_INITIAL_JOBS` per frontend: how many authorized sessions build their first job at once, the rest queueing in the server behind its 30 s initial-job timeout. The default is the server's own default, so a measurement runs the admission production runs. Must be positive and at most the connection cap the harness derives (`PRISM_STRATUM_MAX_CONNECTIONS` = `2 × sessions_per_frontend + 64`, at least 384), because the server refuses to start otherwise. Before this flag existed every run used `sessions_per_frontend + 16` (at least 128), which lets every session build at once and is a deliberate overload of the build path rather than production's shape: pass that value to reproduce such a run, and read `frontend_environment[].stratum_admission` in a side report to see which admission it ran |
| `--blockpoll-seconds` | 2 | `PRISM_BLOCKPOLL_SECONDS` per frontend |
| `--share-commit-timeout-seconds` | 15 | `PRISM_SHARE_COMMIT_TIMEOUT_SECONDS` per frontend |
| `--lock-sample-interval-ms` | 10 | PRISM advisory-lock sampling cadence, 1..1000 ms. One poll covers both sampled locks |
| `--process-sample-interval-ms` | 1000 | CPU and RSS sampling cadence, 50..60000 ms |
| `--min-mem-available-mib` | 4096 | Stop the run if `MemAvailable` falls below this. A floor the host cannot measure (no readable `MemAvailable` in `/proc/meminfo`, as on macOS) is refused at entry; `0` asks for no floor |
| `--seed` | 1 | Seed for every random draw the realism flags below make. The same seed and flags generate the same population, window and schedule |
| `--recipients` | none | Distinct payout addresses across the live sessions and the seeded window. Omitted, every live session uses one address and the window keeps its five round-robin recipients, as every earlier run did. See [Population realism](#population-realism-521) |
| `--recipient-weights` | `uniform` | How work is spread over the addresses: `uniform`, `zipf:<s>`, `pareto:<alpha>`, or `whale:<fraction>+<one of those>`. Needs `--recipients` unless `uniform` |
| `--session-hashrate-sigma` | 0 | Lognormal spread of hashrate between sessions (sigma of the log) |
| `--session-difficulty` | `fixed` | `fixed`, or `vardiff:<max ratio>`: each session's share difficulty in proportion to its hashrate, asked for with `d=` in its Stratum password |
| `--pool-fee-bps` | 0 | Launch every frontend with the pool fee on at this many basis points and a fee address of the run's own, as mainnet runs; dust below the payout floor is then swept to the fee rather than refusing the template (#525). Every server requires a fee (#535), so 0 still enables one: it pays nothing and adds no output until dust must be swept, where a fee-off run would have stalled, so runs measured fee-off before #535 reproduce at 0 |
| `--ctv-settlement` | off | Settle payouts through CTV fanout, as mainnet does (#548): every frontend is launched with `PRISM_CTV_SETTLEMENT_ENABLED=1`, `PRISM_CTV_FANOUT_FEE_MARKET_RATE_BITS_PER_1000_WEIGHT=1000` and `PRISM_CTV_FANOUT_FEE_PREMIUM_BPS=12000`, the values `tests/fixtures/mainnet-compose.env` pins, with `PRISM_CTV_BROADCASTER_ENABLED=0` and the settlement shape (`PRISM_MAX_DIRECT_COINBASE_OUTPUTS` and the rest) left at the server's defaults. A block with more payable recipients than the direct-output cap then builds fanout chunks. Off, every frontend settles directly in the coinbase, as every earlier run did. See [CTV settlement](#ctv-settlement-548) |
| `--arrival` | `smooth` | `smooth`, or `bursty:cv1=<x>,cv60=<y>,max=<m>`: the offered rate varies per second and per minute around each phase's rate |
| `--churn-seconds` | 0 | Length of the `churn` side phase; 0 runs none. See [Connection churn](#connection-churn-521) |
| `--churn-rate` | the steady-state rate | Offered shares per second during `churn` |
| `--churn-tips` | 0 | External tips minted evenly through `churn` |
| `--rental-bursts` | `none` | Rental burst sizes in order (`100,500,2000`), or `pareto:xm=<x>,alpha=<a>,max=<m>;count=<n>` seeded draws |
| `--rental-burst-window-seconds` | 10 | Seconds over which one burst's sessions connect |
| `--rental-burst-interval-seconds` | 60 | Seconds between burst starts; the first starts 5 s into the phase |
| `--rental-lifetime` | `pareto:xm=30,alpha=1.5,max=3600` | A rental session's lifetime, `pareto:` or `lognormal:median=<s>,sigma=<x>,max=<s>`; it then leaves abruptly |
| `--rental-hashrate` | 20 | A rental session's hashrate over a mean base session's |
| `--reconnect-storms` | `none` | Storm fractions in order (`0.1,0.25,0.5`): each drops that share of the connected sessions abruptly |
| `--storm-interval-seconds` | 60 | Seconds between storms |
| `--storm-reconnect-seconds` | 5 | A stormed session reconnects after a uniform delay up to this |
| `--node` | `fake` | `fake`, the in-process node, or `qbitd`: a managed real regtest pool node and peer. See [Real-node mode](#real-node-mode-547) |
| `--qbitd-bin` | `QBITD_BIN` | The `qbitd` executable for `--node qbitd` |
| `--preset` | none | A checked-in preset whose flags join the command line; a flag it sets cannot be given again |
| `--out` | `load-out` | Output directory |
| `--keep-artifacts` | off | Keep cluster data directories and logs |

### The D1 plan

1. **warm-up**, not in the artifact. External tips are minted here.
2. **`steady_state`**, 500 shares/s for 300 s.
3. **`burst`**, 2,000 shares/s for 60 s. Side report only.
4. **`reconnect`**, at least 60 s with at least 10 completed reconnects. With
   two or more frontends, one of them is restarted a third of the way in:
   its sessions are paused, their outstanding submits are allowed to settle
   for up to the share-commit timeout plus the 10 s drain margin, the
   process is killed and relaunched, and the sessions are pointed back at it
   once `/healthz`
   answers. The restart is driven from the scheduler loop without stalling
   it, so the other frontends keep receiving their scheduled load during the
   outage, which is what the phase measures. A paused session is ineligible
   for offers until it is retargeted: the scheduler's tokens go to the
   frontends that are up, nothing queues behind the pause to count as
   outstanding or to go out as a burst on resume, and a client-initiated
   reconnect that lands on a paused session does not lift the pause. If the
   submits never settle the frontend is not killed and the run aborts
   (exit 6) rather than turning the harness's own in-flight submits into
   lost acknowledgements. A restart still in flight when the phase's
   deadline arrives is completed after it, with nothing scheduled
   meanwhile: the phase's `duration_seconds`, its `ended_at`, its lock and
   process windows and the denominator of its achieved and offered rates
   cover exactly the scheduling window, and the wait for the relaunch is
   boundary time, like the settle before the next phase's delay is applied.
   The restart itself is still this phase's, under `drained_restarts` and
   `frontend_restarts`. A client-initiated reconnect quiesces the same
   way before it closes its socket: the session waits for its outstanding
   submits to settle for up to the share-commit timeout plus that same 10 s
   margin, so a planned close never turns a submit the server is still
   allowed to be working on into a `no-response` record that a later commit
   would make read as a durability loss. A submit still unanswered after
   that is recorded as `no-response` with the wait it was given. A
   reconnect is attributed to the phase that asked
   for it: one started near the end of this phase and completed after the
   next began is still counted in `reconnect_events`, not under the phase it
   happened to finish in, the same way a submit belongs to the phase that
   offered it.
5. **`slow_database`**, at least 60 s at a delay of at least 10 ms.
6. **`dense_cadence`**, only with `--cadence dense`. Side report only.
7. **`mid_flight_kill`**, only with `--mid-flight-kill`. Side report only.
   A third of the way in, one frontend is killed while its sessions hold
   work. Its sessions are paused before the kill so new offers cannot hide
   the old pending work, and the kill bumps a run-wide fence in the instant
   before the SIGKILL. Every submit record carries the fence its session read
   as it built the record, so what the kill owns is decided by the record's
   own identity rather than by where it landed in the submit log. After
   relaunch and `/healthz`, the harness waits for their outstanding counts to
   reach zero and for the collector to acknowledge each session's queued
   records. Only then are the sessions resumed and every share whose answer
   the kill destroyed re-offered with exactly the header it carried. The census has one shared deadline of the
   share-commit timeout plus the 10 s drain margin; incomplete accounting
   aborts the run (exit 6) and withholds the artifact. Like the restart above,
   it is polled from the scheduler loop and never awaited, so the healthy
   frontends' traffic is unaffected by the outage.

The artifact's phases are exactly `steady_state`, `reconnect` and
`slow_database`. Adding `--cadence dense` does not change any of them.

## The dense-cadence scenario

`--cadence dense` adds a side phase, `dense_cadence`, that lands own blocks on
the shape #224 recorded — an accepted-candidate minimum interarrival of about
9.14 s, 35 accepted blocks in the trailing hour, and repeated pairs about
18–20 s apart — and reports, for every landing, how long each frontend rejects
shares on work the landing retired and how many shares it rejects before it
serves work at the new revision. That number is the budget #291's soak should
hold itself to.

It runs after `slow_database`, with **no proxy delay**: the measurement is the
frontends' rebuild latency, and a delayed database would drown it out. It is
not part of the capacity-evidence artifact.

### The schedule

Landings follow `--cadence-gaps`, repeated cyclically. The first is at 5 s into
the phase, and a landing is only placed if 15 s still fit after it, so the last
landing's windows are measured inside the phase rather than truncated by its
end. At the default gaps a 240 s phase holds 15 landings; a phase shorter than
150 s cannot hold ten and is refused at entry, and the refusal says which
length would do.

Each landing uses the same `Control::ScheduledBlock` path a
`--scheduled-blocks` run uses: the harness asks one session to search its
current job for a network-target solution (about 131,000 hashes) and submit it,
the frontend appends the share together with a candidate, and the candidate
worker calls `submitblock`. Landings rotate across sessions, so no single
frontend has an early view of its own block. A landing the session could not
produce, one the frontend rejected, and one the node rejected each get their own
entry and are counted; none is dropped.

### Where the bumps come from

`payout_revision` lives in the singleton `qbit_prism_cluster` row, which is
what `Ledger::payout_revision()` reads. The harness samples

```sql
SELECT payout_revision, clock_timestamp() FROM qbit_prism_cluster WHERE singleton
```

every 25 ms on its side pool — outside the frontends' path and outside the
delay proxy — and records every change with the server's `clock_timestamp()`
and its own monotonic clock. That is the authoritative list of bumps; nothing
is inferred from a rejection.

One landing can cause more than one bump, and the report says how many rather
than assuming. Two bumps inside one 25 ms interval appear as a single change
with `revision_delta` above 1, which is reported as such.

A bump is attributed to the landing whose pool tip change it follows and which
the next landing has not yet replaced. Anything else is `unattributed`, with
its cause recorded as unknown.

The top-level `bumps` key is every observed change — the same number as
`revision_sampler.changes_observed`, which is what the section's own
`definitions.bump` defines a bump to be. `bump_attribution` carries the split
(`observed`, `attributed`, `unattributed`), and the per-landing `bumps` field
counts only that landing's. So a run in which nothing landed but the revision
moved anyway reports the changes it saw rather than a zero.

### Which rejections a landing owns

A landing owns the rejections of retired work answered inside its span: a
share proven on a job whose parent or payout revision had been replaced, or
whose job ID the session no longer held. Attribution is by time, not lineage.
A share on work an earlier landing retired, answered after this landing's tip
change, is this landing's. An `unknown-job` means the ID has left both the
session's live list and its retained graveyard (`stratum/retained_jobs.rs`,
which has a cap and a TTL), and any job churn can cause that. The
harness recognises them by `reason_id` together with the message
`crates/qbit-prism-server` sends on the submit path, and publishes the list in
the section as `rejection_attribution.counted_classes`
(`definitions.counted_classes`, `cadence::COUNTED_CLASSES`):

| `reason_id` | message | the landing's? |
|---|---|---|
| `stale-job` | `stale job` | **yes.** The current server's single answer for a share on a retired parent or payout revision (`Coordinator::stale_job` in `coordinator/miner_submit.rs`, the lease checks there and in `coordinator/tip_observation.rs`, the resume expiry in `stratum.rs`). Which of the two it was goes only to `qbit_prism_stale_job_rejections_total{cause}`, not on the wire. |
| `unknown-job` | `stale job` | **yes.** The job ID has left the session's job list (`stratum.rs`), which the rebuild's `clean_jobs` notify retires. |
| `stale-job` | `new tip work is pending`, `new payout work is pending` | **yes**, from older producers. The current server sends neither: `new tip work is pending` survives only as an internal issuance error (`coordinator/tip_observation.rs`), which a submit that resumes a job answers as `backend-rpc-unavailable` / `job resume unavailable`. |
| `stale-job` | `job CTV fee is below the current relay floor` | no: a fee change retired the job, not a landing. |
| `backend-rpc-unavailable` | on the submit path `current chain state is unavailable`, `current payout state is unavailable`, `current tip parent is unavailable`, `job resume unavailable`, `job resume timed out`; any message counts the same | no. |
| `backend-database-unavailable` | on the submit path `current chain state is unavailable`, `current payout state is unavailable`, `job resume unavailable`, `job resume timed out`, when the ledger database rather than the node failed (#581) or was what the refused work was still waiting on (#655); any message counts the same | no. |
| `ledger-confirmation-failed` | `share was not committed because its commit gate closed`, `share was not confirmed by the database`; any message counts the same | no. |
| `ledger-outcome-unknown`, `internal-error`, `pool-closed`, harness-bug classes | any | no. |
| none (code 20) | `too many unknown job submissions` | no: the session spent its unknown-job budget (`stratum.rs`), a rate limit on job lookups rather than a verdict on the work. Tallied under `(no reason_id)`. |
| `stale-job` or `unknown-job` | anything else; or a `reason_id` the classifier does not know | **unknown** — see below. |

The backend refusals in a span are not the landing's cost. Their `reason_id`
says the backend could not classify or record the share — readiness was
revoked by a failed node poll, the COMMIT gate closed on a deadline, a lock or
readiness rather than a proven stale cause — not that the work was retired, and
the harness cannot tell a refusal the landing's rebuild provoked from one it
did not. They are reported beside the cost, by `reason_id`, as
`not_owned_rejections_in_span` in each per-landing, per-frontend table and
`rejection_attribution.not_owned_in_phase` for the phase, so a reader can see
how many there were without their being counted as lost work or budgeted.

A rejection whose message the harness does not recognise may or may not be the
landing's, so it is **unrecognised**, and the cost of the span it falls in is
unknown: that table's `combined_rebuild_pending_window` count, times and
duration, `lost_valid_shares` and `rejected_before_new_revision_work` are
`null`, each with a reason, and `owned_count_lower_bound` carries the
recognised subset as the lower bound it is. `unrecognised_sample` names up to
five distinct `(reason_id, message)` pairs. The #291 budget is then `null` with
the reason too: a percentile over only the other tables would understate
exactly the landings in doubt. This is the failure #480 fixed: on `a1937054`
the harness keyed on the two older messages, attributed none of the
16,461–21,504 `stale-job` and 1,512–2,997 `unknown-job` rejections of each of
#447's dense runs, and proposed a p99 of `0.0` rejections per landing.

### The windows

The report carries, per landing and frontend:

- the **stale-job window**: first and last `stale-job` with `stale job`, the
  count, and last minus first;
- the **unknown-job window**: the same for `unknown-job` with `stale job`;
- the **tip-pending** and **payout-pending windows**: the same for the two
  older messages, which stay empty on the current server;
- the **combined rebuild-pending window**: first to last of every rejection the
  landing owns, with the count. This is the one #291 should budget against.

A rejection is stamped when the client read the response line, which is the
only instant the harness observed directly. The per-message windows are exact
counts of their message whatever else the span held; only the combined window
becomes unknown when the span held an unrecognised rejection.

### Time to new-tip work and time to new-revision work

**Time to new-tip work** is the run's usual definition, restricted to one
frontend's sessions: the first `mining.notify` whose prevhash resolves to the
landing's tip, measured from the fake node's tip stamp. The search stops at
the span's end, as the new-revision search below does. A notify for the tip
that arrives after the next landing's tip change is a late job for a tip
that has already been replaced; counting it reported new-tip work inside a
span that had none, at a time that was really the next landing's. A frontend
with no such job inside the span reports `sessions_with_new_tip_work: 0`,
the time `null`, and `new_tip_work_unavailable_reason` saying so. The
whole-phase view over every session is in the same section, through the
harness's own `time_to_usable_work`.

**Time to new-revision work is an approximation, and is labelled as one.**
`mining.notify` carries no payout revision, so the first notify with
`clean_jobs=true` at or after the bump *and before the end of the landing's
span* stands in for the first job built at the new revision. `clean_jobs` is
set when the parent *or* the payout revision differs from the session's last
job (`stratum.rs`, `deliver_job`), so inside a landing's window — after the new
tip has already been served — it is the rebuild at the new revision. The bump
it is measured from is the last bump attributed to the landing: the revision a
frontend has to reach before its refusals of shares on the old revision stop.

The search stops at the span's end. The next landing's own `clean_jobs` notify
is that landing's work, and a frontend that had not served the new revision by
then is reported as such: `sessions_with_new_revision_work` is 0, the time is
`null`, and `new_revision_work_unavailable_reason` says no job at the new
revision was seen inside the span. Borrowing the later job would have
understated the time and stopped the count below at the wrong event.

`rejected_before_new_revision_work` counts the rejections the landing owns
that a frontend returned between the landing and the earliest new-revision work
on any of its sessions inside the span. It is `null`, with the same reason, when
there was no bump or no such job inside the span, and with the unrecognised
reason when the span held an unrecognised rejection.

**The same edge as #458.** The server's
`qbit_prism_accepted_block_to_revision_work_seconds` takes one sample per
block and frontend. Each sample ends at the earliest successful
`mining.notify` write at the post-landing revision on any of that frontend's
sessions (`Landing::resolve`, `min_by_key`). A landing's span starts at the
fake node's tip change, which the node stamps as it accepts `submitblock`.

The harness reads that edge like this:

- `rejected_before_new_revision_work` counts up to the earliest session's
  new-revision work, so it covers the same interval.
- `acceptance_to_new_revision_work_millis` is the same first `clean_jobs`
  notify, per session, measured from the acceptance instead of the bump. Its
  per-table **min** (the earliest session) is the #458-comparable figure. Its
  **max** (the latest session) adds the notify fan-out across the frontend's
  sessions, which the server does not include, and is published beside it
  under its own name.

`proposed_budget_for_issue_291.same_edge_as_issue_458` carries the p99 of
each:

- `rejected_before_new_revision_work_per_landing_per_frontend_p99`;
- `acceptance_to_new_revision_work_p99_millis` (min);
- `acceptance_to_new_revision_work_with_fanout_p99_millis` (max).

The two timings are notify timings. An unrecognised rejection does not null
them: only a run with no landing does.

The harness's numbers are on its monotonic clock, from the node's stamp to
the client's read of the notify. The server's interval is shorter, and not
by a transit:

- On the submitting frontend, `accepted_block` is called at the end of
  `observe_candidate`. That is after `ready_chain_info`,
  `observe_chain_view`, `getblockhash`, `getbestblockhash` and `ready_tip`:
  several RPCs and a ledger round trip after the node's stamp.
- On every other frontend it is called from `reconcile` when that frontend
  discovers the tip, so it trails the stamp by tip-discovery latency.
- The server stops at the notify's socket write, one transit before the
  client's read.

The harness's end is also bounded below by the revision sampler. A
new-revision notify written before the 25 ms sampler saw the bump is not
counted. `clock_note` in the block says the same.

The label travels with the numbers: every object that carries a new-revision
figure carries `new_revision_work_approximation` beside it — the per-landing,
per-frontend tables, `summaries.overall` and each `summaries.per_frontend[]`.
The summaries are the numbers people quote, and their keys
(`time_to_new_revision_work_max_millis`,
`rejected_before_new_revision_work_per_landing`) are not the keys `definitions`
is indexed on, so a reader looking either one up there would find nothing.

### Lost valid work

Every rejection a landing owns is a share the client had already proven
against the share target, so each one is miner work the pool discarded. None of
them is persisted, so none is a durability finding — and the report checks that
against this run's committed share identifiers rather than asserting it
(`shares_found_in_postgres`, which must be 0).

The census covers **every** owned rejection in the phase, not only the ones a
landing's span holds. `lost_valid_work` publishes the split —
`shares`, `shares_attributed`, `shares_unattributed` — and
`shares_found_in_postgres` is checked over all of them. A landing whose pool tip
change is missing leaves its rejections unattributed, and that is exactly the
case the cross-check exists for: counting only the attributed subset would read
as a clean pass in the one situation that would make it fail. The per-landing,
per-frontend `lost_valid_shares` tables are unchanged and still count a span's
rejections, so they sum to `shares_attributed`. When any rejection in the phase
is unrecognised, `shares` is `null` with `shares_unavailable_reason`, and
`shares_recognised` carries the recognised count as a lower bound. So does
`shares_found_in_postgres`, which is `null` with its own reason beside a null
`shares`. The checks that were made are published apart:

- `shares_recognised_found_in_postgres`, over the recognised shares;
- `unrecognised_shares_found_in_postgres`, with a sample, over the
  unrecognised rejections' shares, which are looked up too.

A table's `lost_valid_shares_found_in_postgres` is likewise `null` when its
`lost_valid_shares` is.

### Where the rebuild queues

The rebuild a landing triggers takes `SETTLEMENT_LOCK` first and `ORDER_LOCK`
second, so the database-side queueing this phase is read for is split across
two locks. Both are sampled and both are reported, in the phase's own
`phases[]` entry, as `order_lock` and `settlement_lock`. The dense section's
`definitions.advisory_locks_sampled` says which locks are sampled, which server
path takes each and which are not sampled, so the two blocks are not left to be
found by name.

### Honest output

- No landing — `--scheduled-blocks 0`, a pattern that places none, or every
  scheduled block failing — reports `landings: 0` with the reason and no
  windows. No percentile is invented; the budget proposal is `null`. `bumps` is
  whatever the sampler actually observed, all of it `unattributed`: if the
  revision moved with nothing landing, the report says so.
- A sampler that could not read the revision reports its error count and its
  first error, and marks itself `blind`, so an empty bump list is never read as
  "no bumps happened". `blind` covers partial blindness too: a sampler whose
  first read succeeded and whose every later read failed observed no change
  *and* observed almost nothing, so it is blind and says which of the two cases
  it is in `blind_reason`. Beside `samples` and `errors` it reports `coverage`
  — `samples / (samples + errors)`, `null` rather than 0 when it never ticked —
  so a sampler that watched 3 % of the phase is visible as such whatever
  `blind` says. Errors beside observed changes are not blindness: the sampler
  did see the revision move.
- A frontend that restarted or died during the phase is reported, and its
  windows are marked `incomplete` with the reason. The last landing's window is
  marked `span_truncated_at_phase_end`.
- Every rejection a landing owns and every bump belongs to exactly one landing
  or to `unattributed`; the counts are reconciled in
  `rejection_attribution` and `bump_attribution`. `rejection_attribution` also
  splits the owned count `by_class` and tallies the not-owned and unrecognised
  rejections apart.
- Every number in `proposed_budget_for_issue_291` is `null` with its own
  `*_unavailable_reason` when it could not be measured — no landing, an
  unrecognised rejection in a span, or no window to take a percentile of —
  never a `0.0` that reads as "no rejected work". A `0` count from landings
  whose spans held no owned rejection is a measured zero, and is reported as
  one.
- `landings` and `windows_available` count the landings that were granted an
  attribution span, which is exactly the ones that have a window: a span is
  granted on the landing's own pool tip change, whatever its outcome. That is
  usually the same as `landing_outcomes.landed` and differs when a landing's
  tip moved but the node kept no submission record
  (`accepted_without_node_submission`). The outcome tally is reported beside
  them, so "a window exists" and "a window is reported as existing" cannot
  disagree.

### Running it

```sh
target/release/qbit-prism-load \
  --server-bin target/release/qbit-prism-server \
  --pg-bin-dir /usr/lib/postgresql/16/bin \
  --frontends 2 --sessions 100 --window-shares 20000 \
  --replication async --plan short --rate 50 \
  --cadence dense --scheduled-blocks 12 \
  --out load-out
```

## Population realism (#521)

By default every live session mines for one payout address, the seeded window
holds five round-robin recipients that are not that address, every session
mines one share difficulty, the scheduler places offers round-robin, and the
offered rate is a smooth token bucket. Production is none of those: on mainnet
2.x.x between 2026-07-15 and 2026-09-28, 11-126 payout identities a day
mined, one whale often held 82-98% of the work, worker difficulty spanned about
three orders of magnitude, and the pool's share rate had a coefficient of
variation of 0.65-1.24. The realism flags model that, and every one of them
defaults to the old shape: a run that names none takes the old code paths,
so its usernames, passwords, window rows and schedule are byte-for-byte what
they were.

- **Addresses.** `--recipients N` gives the run N addresses,
  `<run address>rNNNNN`, each valid at the fake node, weighted by
  `--recipient-weights`. Sessions are apportioned by weight (largest
  remainder, one each first when there are at least as many sessions as
  addresses), so the whale holds most sessions.
- **The window is the live sessions' recipients.** Each seeded share's
  recipient is drawn by weight from the seed's own stream, its miner and order
  key are the address, and its program is the one the server derives from the
  address, so a payout merges window and live shares per recipient as
  production does. Shares stay the production size (`--seed-share-bytes`),
  padded in the share id.
- **Hashrate and difficulty.** A session's hashrate is its address's weight
  over its session count, times the `--session-hashrate-sigma` jitter,
  normalised to a mean of 1. Under `--session-difficulty vardiff:<ratio>` its
  difficulty is its hashrate over the slowest session's, capped at the ratio,
  and the session asks for it with `d=<difficulty>` in its password, which the
  server honours with vardiff off; the client mines against it and checks
  `mining.set_difficulty` against it, so a server that ignored the request
  contradicts the premise (exit 8). The configured difficulty is the
  window's solved difficulty over the average offered share's multiplier, so
  the average live share weighs what a seeded share does and the window stays
  `--window-shares` long; without that a whale's shares, up to the ratio
  times heavier, displace the seeded window within a minute. A ratio the run
  cannot serve is refused at entry: one above the frontends' `PRISM_STRATUM_VARDIFF_MAX_DIFF` (1024), or
  one whose hardest share would weigh over an eighth of a block, which would
  make the client discard a block solution every few shares.
- **Offer placement.** Offers are placed by each session's share rate,
  hashrate over difficulty, from a seeded stream, and fall back to the
  round-robin scan when the drawn session is at its outstanding limit, so an
  offer is a shortfall only when every session is busy, as before. A converged
  vardiff gives every unclamped session the same share rate, so under vardiff
  the placement stays round-robin and the skew is in the work each share
  carries; `fixed` difficulty with skewed hashrates places by hashrate.
- **Bursty arrival.** `--arrival bursty:cv1=<x>,cv60=<y>,max=<m>` multiplies
  each phase's rate by a mean-1 factor that changes every second: a per-minute
  lognormal factor with coefficient of variation `cv60` times a per-second one
  with `cv1`, capped at `m` times the rate (the preset's peak). The cap lowers
  the realised mean a little; the report states what was realised.

The side report's `population` block records the seed, the distributions
asked for, and what was generated and driven: per-address concentration
(top-1 and top-10 shares and the Gini coefficient) of the generated weights,
the sessions, the seeded window shares, and the accepted live shares and work;
the ten heaviest addresses; and the session hashrate, difficulty multiplier and
offer weight, with the difficulty spread in orders of magnitude. Each phase's
`arrival` block records the offers minted and placed per second, their
coefficient of variation over 1 s and 60 s windows (`null` when fewer than two
windows fit), and the peak second.

## Connection churn (#521)

Production does not hold a fixed set of sessions. Hash rental arrives as a
burst of sessions connecting within seconds, mines for a heavy-tailed
lifetime and leaves by dropping its sockets; a rental failing over between
pools drops and reconnects many sessions at once. Mainnet records no
connection velocity, so the churn flags are a parameter sweep, every one off
by default and pinned by a preset.

`--churn-seconds` adds a side phase, `churn`, after `slow_database` (after
warm-up under `--plan tips`), with no proxy delay and outside the artifact.
Inside it, from a plan generated once from `--seed`:

- **Rental bursts.** Each burst connects its sessions at seeded offsets
  within the burst window. Rentals mine for the heaviest address at
  `--rental-hashrate` times a mean session (under vardiff, at that multiple
  of the slowest session's difficulty, capped at the ratio).
- **Abrupt departures.** Each rental leaves after a seeded lifetime by
  closing its socket with no quiesce; its outstanding submits are recorded
  as abandoned (`churn close`). A share the server committed anyway is
  reported under `no_response_commits` with `churn_closed: true`, never as an
  ACK/commit divergence. A lifetime past the phase is cut by its end, which
  quiesces as every phase end does.
- **Reconnect storms.** Each storm drops a seeded fraction of the sessions
  then connected, base and rental, abruptly, and each reconnects after a
  seeded delay.
- **Tips.** `--churn-tips` tips are minted through the phase.

The frontends' connection cap and the file-descriptor limit are sized for
`--sessions` plus every rental the bursts could connect.

The side report's `churn` block records the parameters, the plan, and what
was realised: rentals spawned and departed, abrupt closes, each storm's
connected and dropped counts, completed reconnects, connects per second and
concurrent sessions per second with their extremes, and:

- `time_to_first_job`: connection attempt to first job for the phase's new
  connections (rental arrivals and storm reconnects), p50/p99/max; a storm's
  deliberate reconnect delay is not in it.
- `tip_delivery`: per churn tip, the sessions with a connection open at the
  tip, how many got work on it while it was the tip, how many left first
  (excluded), and how many stayed and never got it; the slowest served
  session, `null` while any stayed unserved.

The run-wide `time_to_usable_work` stays over the run's own `--sessions`.

## Template churn (#980)

A node with a busy mempool changes its block template between polls without
a new tip: fees arrive, so `coinbasevalue` and the transaction list move. The
server fingerprints the whole `getblocktemplate` reply apart from `curtime`,
`mintime`, `longpollid`, `noncerange` and `mutable`, and work whose
fingerprint changed is published again: the generation advances, every
session of that frontend is sent a new job, and each job is saved. The fake
node used to serve one template for the whole life of a tip, so no run showed
what that costs.

`--template-changes-per-minute <rate>` makes the fake node change its
template at that rate on an unchanged tip. Each change adds 1,000 sats to
`coinbasevalue` and touches nothing else: `previousblockhash`, `height` and
`bits` stay the tip's, no tip change is recorded, the node still accepts a
block on its tip, and a new tip starts again from 5,000,000,000. The field is
`coinbasevalue` because it is what arriving fees change in every template, it
is inside the fingerprint, and the server builds a job from any value; the
template still carries no transactions, so a run does not measure the cost of
serialising them (#861). The schedule is the node's own: the `n`-th change on
a tip happens `n` periods after the instant the tip was set, on the node's
monotonic clock, whoever polls. 0, the default, is off.

Every phase of the side report carries a `template_churn` block, with or
without churn. Its counts and rates are over one window, on the harness's
monotonic clock: from just before the frontends' `/metrics` are scraped ahead
of the phase to just after they are scraped at its end (`window.seconds`, a
little longer than the phase's `duration_seconds`). The frontends' counters
rise between those scrapes and nowhere else, so the node's changes are
counted over the same interval and every `per_minute` is divided by it. The
job table is read outside the window, before it opens and after it closes;
`job_table.between_reads.seconds` is that wider interval, and only the
table's growth is over it. A scan that takes long makes the second interval
longer and changes no count and no rate.

- `node`: `configured_changes_per_minute`, the rate the node was opened with;
  `template_changes`, the changes its schedule placed in the window, and the
  same per minute. A real node's changes are its mempool's and are not
  counted: `null`, with the reason.
- `server_republications`: the increase of
  `qbit_prism_refresh_seconds_count{trigger="template"}`, summed over
  `acquisition`, per frontend and in total, as a count and per minute. That
  is the count the server labels `template`, which is not exactly the
  republications the node's changes caused, in either direction. It can miss
  some: the server names a writer timeline change, a new tip, a payout
  revision, changed balances, a reanchor, new shares and a fee change ahead
  of `template` when several
  inputs changed on one poll, so a changed template that coincided with one
  of them is counted under that trigger, and `refreshes_by_trigger` gives the
  same family's increase under every trigger beside it. It can hold others:
  the server gives the same label to a refresh for a template that aged past
  its maximum age and to one whose cached window no longer matched the
  published reference, which happen without any change by the node. The same
  run at `--template-changes-per-minute 0` is the control to subtract, which
  is what the preset pair below is for.
- `job_deliveries`: the increase of
  `qbit_prism_job_delivery_successes_total`, per frontend and in total. These
  are deliveries for any reason (a first job, a new tip, a difficulty change,
  a republication).
- `job_table`: `count(*)` of `qbit_prism_jobs` and
  `pg_total_relation_size('qbit_prism_jobs')` before the window opens and
  after it closes, with the database's `clock_timestamp()`, the growth
  between them, and `between_reads.seconds`, the interval that growth is
  over. See below
  for what these two reads do to a phase's `database_counters`.
- `tip_to_notify`: every tip minted in the phase, each with the figure the
  run already reports for it, unchanged, and `reported_in` saying where. A
  warm-up tip carries the `all_sessions_milliseconds` of
  `time_to_usable_work.tips`, over the run's own sessions. A churn phase's
  own tip carries the `last_served_milliseconds`, `connected_at_tip`,
  `served`, `left_before_served` and `unserved` of that phase's
  `tip_delivery.tips`, over the sessions connected at the tip. The two are
  over different sessions and are not one series.

Each read of the job table is a scan, and a scan can prune expired rows and
write WAL, also when it fails half way. It is in every phase of every
preset, so it is placed and bounded so that it does not change what the
presets already measure:

- The read runs before a phase's `database_counters` are first read and
  after they are last read. The run can reach it only through the two
  functions that fix that order (`measure::phase_database_start` and
  `phase_database_end`).
- Whatever the scan did, the read ends its own transaction and then
  publishes its backend's statistics before it returns
  (`pg_stat_force_next_flush()`, PostgreSQL 15 and later). PostgreSQL would
  otherwise publish them up to ten seconds later, inside the phase that
  follows. Its connection goes back to the pool only after that; on every
  other exit, the 15 s limit included, the connection is closed, so no later
  statement of the pool runs inside the read's transaction.
- So a phase's `database_counters.wal.records`, `.bytes` and
  `.full_page_images` hold none of the scans' WAL.
- **Not kept clean:** `wal.writes`, `wal.syncs` and their times, because the
  WAL writer or a committing backend can write and sync a scan's WAL after
  the phase began; and the checkpoints' write and sync times, because a
  checkpoint during the phase writes the pages a scan dirtied.
- **A read that fails is not silent.** A scan the server cancelled (its
  `statement_timeout` is 10 s) or a read that could not publish its
  statistics (a server before PostgreSQL 15, a lost connection, or the
  harness's own 15 s limit for the whole read, after which the server may
  still be running the statement for what is left of its 10 s) is logged,
  and the block says so: `job_table.reads.start` and `.end` carry `read`,
  `statistics_published` and the reasons, and
  `job_table.phase_database_counters.clean_of_job_table_reads` is `false`,
  with the reason, for the phase whose WAL records, bytes and full-page
  images may then include a scan: the phase that follows the read.

**Comparing against an older baseline.** Between phases the scan prunes
expired job rows that, without it, the server or autovacuum would prune
inside the next phase. A later phase can therefore show fewer WAL records
and full-page images than the same phase did on a harness from before these
reads, for the same server. The size of this has not been measured:
`pr-smoke` expires few rows and writes no full-page images, so it cannot show
it. Read a difference in those two figures against a baseline older than
this block with that in mind.

How the numbers relate: a frontend fetches one template per poll, so it
republishes at most once per `--blockpoll-seconds` however fast the node
changes, and at most once per change when the node changes more slowly than
that. A refresh that outlasts the poll interval skips the polls it overlaps.

The server exports no count of job rows inserted, so nothing here is "rows
written": deliveries are deliveries, and the table's growth is rows inserted
less rows expired between two instants. A frontend whose scrape failed, a
restart no scrape bracketed, or a server without the series reads `null`
with `unavailable_reason`, and so does a total that would need it; a run
without churn reads a real 0. No gate reads the block.

`tip-delivery-2000-miners-400k-2fe-retarget-template-churn` is
`tip-delivery-2000-miners-400k-2fe-retarget` at 12 changes a minute with no
other flag changed. 12 a minute is an assumed operating point, as the real
mempool's rate on this chain is not known: it is one new template every 5 s,
the interval Bitcoin Core's `getblocktemplate` keeps a template for on an
unchanged tip; that qbitd keeps that interval is assumed, not measured. The
preset runs on dispatch only and judges nothing. The
comparison tool treats the rate as part of the workload
(`phases[0].template_churn.node.configured_changes_per_minute`), so a
churning run is never compared with one that did not churn.

## CTV settlement (#548)

`--ctv-settlement` turns CTV fanout settlement on in every frontend, so a
block whose payable recipients overflow the direct-output cap (12 by default)
is settled as mainnet settles it: the largest liabilities in direct coinbase
outputs, the rest through CTV fanout chunks of up to 1,000 recipients, each a
covenant output in the coinbase. The fanouts are built and recorded but never
broadcast. The fee policy is an explicit market rate, as mainnet's, so no
frontend asks the node for `estimatesmartfee`; the fake node's
`getmempoolinfo` relay floor is the same 1,000 bits per 1,000 weight, and
the server's live regtest suite runs CTV against a real `qbitd` at this rate
(`crates/qbit-prism-server/tests/live_regtest.rs`). A node whose floor is
higher makes every frontend refuse to build work, logging that the fanout
fee rate is below the connected node relay floor. Every checked-in preset
pins the flag.

The side report's `settlement` block says how each of the run's own blocks
settled, flag on or off, from the rows the server's landing wrote in the
same transaction as the block: `qbit_payout_carry_forward` (miner accounts,
`onchain` or `accrued`) and the outputs of `qbit_ctv_fanout_artifacts`'
manifests. For every block the node accepted and the server landed,
`blocks[]` carries its `settlement_mode` and the miner recipients it paid
directly (`direct_recipients`), through fanout (`fanout_recipients`) and
carried forward (`carried_recipients`), with `fanout_chunks` and
`fanout_outputs` (the pool fee is not a recipient; `fanout_outputs` exceeds
`fanout_recipients` only when the fee itself went through a chunk); `totals`
sums them, with `blocks_by_chain_state` (a block landed and later reorged
still settled, so it is counted). A landed block with no fanout is a
measured 0. A block the node accepted and the server never landed, or with
any fanout chunk whose manifest lists no output the harness can read, is
listed in `unmeasured_blocks` and counted nowhere; a run with no landed block has `totals: null` with
`totals_unavailable_reason`, and a failed read leaves every count `null` with
the error. Only a run that lands blocks of its own (`--scheduled-blocks`, or
the dense cadence's landings) settles any payout.

## Real-node mode (#547)

`--node qbitd` drives a real regtest `qbitd` instead of the in-process fake
node, with the same phases, the same reconciliation and the same exit codes.
It is an extension of this harness, not a second load generator (#474).

**Topology.** The harness starts two nodes from `--qbitd-bin` (or
`QBITD_BIN`) with the `live_regtest` fixtures' arguments plus
`-legacyretarget` and a very large `-peertimeout` (qbit's peer timeouts
compare the wall clock with message stamps, some taken under the ramp's mock
clock): pool node A (`-listen=0`), which the frontends reach
through a recording JSON-RPC relay, and peer B (`-listen=1`), which A
connects to as #530's `PeerNode` does and which stands for the rest of the
network. `PRISM_MIN_PEERS=1` is met by a real peer. The frontends run with
`QBIT_CHAIN=regtest`; every other key is the fake-node run's. The data
directories live under `$TMPDIR` and go with the run unless
`--keep-artifacts`; both nodes' `debug.log` are kept under `logs/`, with
peer-to-peer logging switched on after the ramp.

**The ramp.** Regtest's proof-of-work limit makes every share a block, so the
chain is ramped first, as #524 does: B mines under a mock clock shared with A
until eight 1,440-block epochs, each clamped to 4x, have lowered the target to
`1e7fffc0` at height 12,960. That is the fake node's `1e7fffff` to 0.0008%, so
the window, the share difficulty and the hashes per share are the fake run's,
and a real-node run compares directly with its fake twin. It takes 25-40 s on
a loaded 2-vCPU-class host (13,000 block connections; the hashing is 63M
double-SHA-256). Two node rules shape the clock. qbit refuses a block more
than about ten minutes ahead of its own clock, so the ramp's clock starts in
the past and ends at wall time rather than running ahead of the peer. And a
regtest template more than 150 s after its tip is served at the regtest
limit, so after the ramp the clocks are cleared and B mints a keepalive tip
once the tip's own timestamp is 120 s old. The tip's timestamp, not when it
was seen: a pool block carries its job's template time. A mint that would
still land past the gap is timestamped 120 s after its parent. The 1,439
blocks before the next retarget are headroom, and a run whose tips, own
blocks and keepalives could exceed it is refused at entry. `--template-bits`
must be the default, and `--retarget-bits`, `--template-changes-per-minute`
above 0 and `--recipients` are refused (the walk and the template changes are
the fake node's; recipients need node-issued addresses and a share filter
over them, #553).
The run pays derived regtest P2MR addresses that nobody holds a key for,
checked with the node's `validateaddress` before anything runs.

**The cadence band.** The window weighs 8 network difficulties, so a share is
a block with probability 8 / `--window-shares` whatever the ramp, and a phase
offering R shares/s implies an own block every W / (8R) seconds. Real-node
mode refuses any phase outside 9-600 s (9 s is #224's minimum
accepted-candidate interarrival), which for a 20k window is 4.2-278 shares/s:
D1's 500 shares/s over 20k would land a block every 5 s, which is why there is
no real-node D1 lane (#487 decision 1). `--plan short` at its defaults (20k,
50 shares/s) implies one every 50 s, at 52.4 hashes a share and 131,080 a
block. Own blocks stay scheduled, as in fake-node runs. The side report's
`node.cadence_band` states the band, each phase's implied interval, the
network tips' maximum gap, and the block solutions the clients stepped over
against the number the band rule expects: the node's target seen from the
miners' side.

**What the node did.** Tips are taken from the node, not assumed. External
tips (`--external-tips`, `--churn-tips` and keepalives) are B's
`generatetoaddress`, and B first waits (10 s at most) to hold A's tip, so a
mint never forks a pool block that is still on its way; a B that never
catches up fails the mint and names the nodes' connection counts. A watcher
on A stamps every tip change on both clocks
with a `waitfornewblock` long-poll given the tip it last saw, then a walk over
the heights so no block is skipped, and classifies each block as the pool's
(an accepted relay submission), external (one of B's mints) or unattributed.
Time to usable work is measured from the tip's own moment when that is
earlier than the watcher's wake-up: when B's `generatetoaddress` returned for
a mint, as the fake node stamps its own mints, and when A answered the
relay's `submitblock` for a pool block. The relay forwards in a task of its
own, so a frontend that gives up on a request cannot lose the record of a
block A already took.
The relay forwards every request byte for byte and records each `submitblock`
with the node's verdict verbatim, in the fake node's submission shape, so the
dense-cadence and landing reports read it unchanged. It also records
per-method latency and the bits of every template it passed. After the
frontends stop, the chain is reconciled against those records
(`node.chain_reconciliation`): every block above the ramp is exactly one of
B's mints or one accepted submission; every accepted submission and every mint
is on A's active chain; every tip asked of B was minted; no submission drew a
verdict other than acceptance, `duplicate` or `inconclusive`, and none was
unreadable; A and B end on one tip; and every block and every template kept
`1e7fffc0`. Any disagreement is a contradicted premise (exit 8), never a
share finding, and the block then carries a `diagnosis` (both nodes' peers
and chain tips, and what A knows of each missing mint). A node that exits,
or that the watcher can no longer reach, aborts the run instead (exit 6).
The share reconciliation against PostgreSQL is unchanged.

**What stays the same.** Provenance checks and their overrides, the phases,
the share reconciliation, the gates and the exit codes. The artifact is still
built and validated, but `artifact_kind` is always `example`, because
real-node rates are not D1 evidence (#487 decision 1). The side report gains
`versions.qbitd_binary_sha256` and `versions.qbitd_subversion`,
`premise.node_reconciled` and `premise.node_failure`, and the real node's keys
in `node` (`mode`, `qbitd`, `ramp`, `mints`, `relay`, `cadence_band`,
`chain_reconciliation`), and only in a real-node run: a fake-node run writes
exactly the keys it always wrote.

**Per PR and nightly.** `tests/real_node.rs` runs the `real-node-smoke`
preset on every PR in the `prism-native-postgres` shards: one debug
frontend, 50 sessions, a 20k window at 20 shares/s, 3 external tips and 1
scheduled own block in a tips-only plan. About 70 s of run (half of it the
ramp) plus the debug server build `load_smoke` also pays for. A failed run
prints the gate table, the nodes' logs, a per-tip timeline (mint, the pool
node's sighting, first/median/slowest session's first usable job per
frontend, replacement) and each frontend's warnings and log tail (#790),
since CI keeps no run directory. The bridging
pair `short-plan-real-node` and `short-plan-fake-node` is the short plan on
either node with nothing else different, run nightly beside each other on
the same runner class (#552).

**Built to extend.** S15 (#553) and S16 (#554) add to this rather than
beside it: the node handle mints on the peer at any moment and owns both
processes, so partitioning the peer (`setnetworkactive`) and stopping,
pausing or killing the pool node are calls on the same handle; the relay is
the single path between the frontends and A, and so the place to delay, hold
or refuse a call or drop a reply after forwarding it (#522, #523, #474 C);
and a second pool node for two frontends on two nodes is a second relay and
watcher. The epoch's headroom covers a two-hour soak (#556): about 60
keepalives plus its tips and own blocks.

## Faults under load (#554)

`--faults <fault>[,<fault>...][;<key>=<value>...]` adds a `faults` side
phase after every other phase, in which each named fault is injected while
the sessions keep mining (`src/fault/`). Each fault gets a baseline window,
its injection, its removal and a recovery window; the phase ends when the
last fault has recovered. The faults:

| Fault | What is done | Pass criteria (besides the run's own reconciliation) |
|---|---|---|
| `slow-database` | the delay proxy holds every chunk for `--slow-db-delay-ms` for `hold` s | the delay is seen on the frontends' URL; no frontend exits; full rate and normal ACK p99 in the second half of the recovery window |
| `pool-exhaustion` | every free PostgreSQL slot is taken and the frontends' idle backends are terminated into the full server (managed cluster only) | PostgreSQL refused a connection (53300) and a frontend backend was terminated; recovery as above; pool-acquire outcomes recorded |
| `settlement-lock` | once every frontend serves work at the cluster's payout revision with no settlement under way (waiting up to 60 s, then going ahead on current work, so a block an earlier fault landed is settled and republished first, #692), an outside transaction holds `SETTLEMENT_LOCK`; a tip is minted halfway | read under the lock, every frontend served work at the revision the lock kept; no share waits on the holder, over the whole hold; at least 90% of shares accepted until the stall reaches `PRISM_SUBMIT_TIP_MAX_AGE_SECONDS` (the server then refuses what it cannot prove current, and the refusals are counted); no session has work on the tip before the release, every session within 10 s of it; ACK p50/p99/max over the hold recorded |
| `frontend-sigkill` | a scheduled block's `submitblock` is forwarded and its reply withheld, then the offering frontend is SIGKILLed and relaunched (the mid-flight kill's census and re-offers) | the node accepted the block and the frontend was killed inside its 1 s `submitblock` deadline; the block reaches the node exactly once and lands without a second offer; the kill's census is in the evidence; the time to land is reported, not gated: it is the 120 s candidate lease, #529's option-A gap |
| `sigterm-drain` | a scheduled block's `submitblock` is held 500 ms and the offering frontend gets SIGTERM as it arrives | the shutdown logs that it waits for the offer and no budget ALERT, exits 0 within 35 s, the block reaches the node once, and `accepted` is recorded before the exit (#578, #585); within 60 s of serving again the relaunch lands the block and every frontend serves work at the payout revision the landing committed, and the next fault waits for that (#686) |
| `rolling-restart` | each frontend in turn gets SIGTERM, its sessions move to the other, it is relaunched; then the sessions are rebalanced | every exit is 0 within 35 s; every moved session has work within 30 s |
| `reconnect-storm` | `storm` of the sessions drop abruptly and return within 5 s | every stormed session has work within 10 s of its return |
| `primary-kill` | a barrier shows the standby flushed the primary's position; replication is cut for `cut` s while the primary keeps acknowledging; the primary is stopped immediately, the standby promoted and the writer endpoint moved to it; a new standby is built | the cut left WAL the standby never received; every acknowledged share the new primary lacks is listed, none was acknowledged before the barrier, each is absent from what the standby had (promotion kept all of that); every frontend accepts a share on the new primary within 30 s, without a restart; the new standby streams |
| `primary-switch` | the writer endpoint is fenced, the standby replays through the old primary's flush position, then the primary is stopped and the standby promoted | nothing acknowledged is lost; frontends and standby as above |
| `block-failover` | the relay holds a found block's `submitblock`; as it arrives a barrier shows the standby holds the primary's flushed WAL, replication is cut and the primary stopped; the call goes to the node within 800 ms of its arrival; the standby is promoted | the block's reservation is on the promoted primary (#529's standby wait is on in these runs); it reaches the node once and lands within 30 s of the promotion, outcome `unknown` or `accepted` (#585); losses as for `primary-kill` |
| `wal-disk-full` | the primary's `pg_wal`, on a fuse2fs volume for the whole run (#575's injector), is filled until PostgreSQL PANICs; for `hold` s it is filled again whenever PostgreSQL's crash recovery finds room (it deletes the segments it no longer needs) and accepts connections; then the volume is freed and PostgreSQL started again if it exited | nothing acknowledged is lost, and nothing absent from PostgreSQL is acknowledged inside the intervals its own log shows it down (each PANIC to the next "ready to accept connections", 250 ms grace); every frontend accepts again within 30 s without a restart; every `/metrics` shows `qbit_prism_collector_available{collector="database"} == 0` (#575's paging condition); a PostgreSQL that cannot be brought back ends the run with its log |
| `candidate-backlog` | the relay answers every `submitblock` with qbitd's warmup error (#526) while `backlog` found blocks pile up; every frontend is stopped and relaunched; the relay heals | every exit 0 within 35 s; every backlog row terminal after the heal (a lost race orphaned after the fault mints six blocks), none sent to the node twice, none missing, and one landed through a single offer |

Throughout the phase (`read-tier=on`, the default) a separate `public-api`
process on the standby (the primary without one) is polled at 5 requests a
second and every frontend's `/metrics` every 5 s: at least 99% 2xx and a p99
within 1 s for the public API, every live frontend's `/metrics` within 1 s.
A `pool-exhaustion` window is left out of the public API's figures only when
it reads the primary, whose slots that fault takes. A replica-mode public API
refuses, by design, while its standby cannot show it is current, so the
`wal-disk-full` and failover windows are left out until it answers again,
which each of those faults requires within 30 s of its removal.

The database faults need the managed cluster. A plan with a failover asks it
for an async standby that streams through a replication link the harness can
cut, puts every writer (the frontends, through the delay proxy, and the
harness's own side pool) behind a writer endpoint and the public reader behind
a read endpoint, and gives the frontends `PRISM_OFFER_STANDBY_APPLICATION_NAME`
(#529) for the whole run, as a pool with a failover standby runs, so every
found block's offer in such a run first waits (at most 250 ms) for the
standby's flush. A promotion moves the endpoints; nothing is restarted. The
acknowledged shares a failover's verdict proves lie in the replication gap
(D3's loss policy) are excused from the run's durability finding and listed in
its row, as are commits answered `ledger-outcome-unknown` while the primary
was going; any other loss is still exit 4. `wal-disk-full` must run before
every failover, since a promotion replaces the primary whose WAL is on the
volume.

Keys: `order=listed|random`, `seed`, `count` (random draws), `baseline`,
`hold`, `recovery`, `gap=<s>|<min>..<max>`, `read-tier=on|off`,
`storm=<fraction>`, `lease-wait=<s>`, `cut=<s>` (default 3), `backlog=<n>`
(default 4). A random order is seeded and the drawn
sequence is in the report, so #556's soak can fire one fault every few
minutes and replay a failure. Only a run with a fault phase puts the fault
relay (one port per frontend) between the frontends and the node.
`--faults` is refused under `--plan soak` and in a soak's looped presets until
#556 drives it there.

The verdict is the side report's `faults` block: one row per fault with its
windows, the shares offered in each, its evidence and its checks. A fault
that misses a criterion exits 9, and the gate shows one row per fault.
`faults-pr-smoke` (per PR, `tests/faults.rs`: `sigterm-drain` and
`settlement-lock` on the fake node), `faults-short-real-node` (nightly, every
fault but `wal-disk-full` on the real node with 500 sessions),
`faults-long-real-node` (weekly on #588's Saturday selection: every fault with
2,000 sessions, about 60 minutes) and `faults-failover-fake-node` (dispatch:
the five database and landing faults on the fake node) are the checked-in
plans; `test/e2e-scenarios.toml` names each fault with its criteria.

## Presets and the nightly run

[docs/prism-e2e-load-ci.md](../../docs/prism-e2e-load-ci.md) says what each CI
lane that runs these presets proves and does not, and how to dispatch, read
and reproduce a run.

`crates/qbit-prism-load/presets/*.json` pins runs by name. A preset states
every flag a result depends on, `null` only where omitting the flag is itself
the choice (`--database-url`, the short and tips plans' `--burst-seconds` and
`--burst-rate`, and `--recipients`); the operational flags (`--server-bin`,
`--pg-bin-dir`, `--out`, `--keep-artifacts` and the `--allow-*` overrides)
stay on the command line, and only they: the harness refuses any flag the
preset pins, whether it sets it, pins it off or leaves it null. The harness refuses a preset that omits a flag or
leaves one to a default, and a test holds every checked-in preset to the same
rule against the harness's own flag list, so a new flag cannot be added
without every preset stating it. `--preset <file>` adds the preset's flags to
the command line, where clap refuses any of them given again, and the side
report's `preset` block records its name, path, SHA-256 and gates.

A preset also names the runner it needs, its timeout, when it runs, and its
`gates`, every key stated (`null` where it does not gate) except the two
optional median keys, `tip_last_notify_median_budget_ms` and
`churn_tip_last_notify_median_budget_ms`, which are absent where they do not
gate:

| Gate | Meaning |
|---|---|
| (always) | the harness exited 0 (completed and reconciled exactly), no durability finding, no acknowledged share missing from PostgreSQL. A committed share without an acknowledgement is reported beside its explanation (a no-response the drain cut off, a divergence, an unknown outcome); an unexplained one is a durability finding and a divergence inside the run exits 5 |
| `phases` | the phases the per-phase checks gate; `null` is every phase driven. The rest are reported, not gated |
| `max_shortfall` | offers no session could take, per gated phase |
| `max_rejected_valid_shares`, `max_unanswered_submits` | #473's D1 rule, per gated phase |
| `tip_last_notify_p99_budget_ms` | per external tip, the slowest session's time to usable work (`time_to_usable_work.tips[].all_sessions_milliseconds`); the p99 over the tips, nearest rank. A tip some session never got work on fails |
| `tip_last_notify_median_budget_ms` | optional (#790): the same per-tip figure, its median over the tips, nearest rank. The p99 of a few tips is their slowest, so one slow tip on a busy runner fails it; the median holds most tips to the budget while the p99 key, given headroom, still fails a stalled tip. A regression confined to one tip that lands between the median budget and the p99 budget passes; one that slows more than half the tips fails the median. The median is measured only over every tip the run planned (#854): when fewer tips are in the report than its phases' `external_tips_planned` (one held unminted behind a landing, counted in `external_tips_unminted`, or a real node's mint that failed or never reached the watcher), or the report does not record the plan, the row is unmeasured and fails, since 2 tips of 8 have the faster as their median. `real-node-smoke` gates median <= 5000 ms and p99 <= 10000 ms over its 3 tips. A nearest-rank median of n tips is the ceil(n/2)-th fastest, so up to half the tips (the slower of 2, 3 of 6, 4 of 8) can sit between the two budgets and pass. After three single-tip stalls on contended runners failed PR runs (#842), the tip-delivery and mainnet-shape presets keep their old budget as the median and give the slowest tip twice it: `tip-delivery-2000-miners-400k-2fe-retarget` (nightly) and its manual 500-address variant 2500 / 5000 ms over 8 tips, `mainnet-shape-130-addresses` and `mainnet-shape-650-addresses` 3000 / 6000 ms over 6 |
| `d1_verdict_table` | print #473's D1 verdict table, in its columns, for `steady_state` and `burst` |
| `churn_tip_last_notify_p99_budget_ms` | per churn tip, the slowest served session of those connected at the tip; the p99 over the tips. A tip with a connected session never served fails |
| `churn_tip_last_notify_median_budget_ms` | optional (#842): the same churn figure, its median over the churn tips, nearest rank, with the same trade-off as `tip_last_notify_median_budget_ms`, and the same premise over the churn section's planned tips (`plan.tips_at_seconds`). `rental-churn-bursts-and-storms` gates median <= 3000 ms and p99 <= 6000 ms over its 8 churn tips; its 2 warm-up tips keep `tip_last_notify_p99_budget_ms` 3000 ms and no median, since the median of 2 is the faster |
| `new_session_first_job_p99_budget_ms` | the churn phase's new connections' time to first job, p99 |

| Preset | Runs | Runner | What it is |
|---|---|---|---|
| `throughput-20k-window-1fe`, `throughput-20k-window-1fe-500-addresses` | nightly | 8 vCPU | #271's D1 20k fixture (`w11-20k-fe1-async`, its pre-#497 admission 2,016), and the same with 500 addresses under Zipf(1.1) |
| `tip-delivery-2000-miners-400k-2fe-retarget` | nightly | 8 vCPU | #275's tip-delivery benchmark in realistic mode (2 frontends, 2,000 sessions, 400k window, 8 retargeting tips 45 s apart over 133 shares/s) |
| `tip-delivery-2000-miners-400k-2fe-retarget-500-addresses` | manual | 8 vCPU | the same with 500 Zipf(1.1) addresses |
| `tip-delivery-2000-miners-400k-2fe-retarget-template-churn` | manual | 8 vCPU | `tip-delivery-2000-miners-400k-2fe-retarget` with `--template-changes-per-minute 12` and no other flag changed, so the pair's difference is what same-tip republication costs. Report only: every budget is `null` and `max_shortfall` is above every offer the run makes; read each phase's `template_churn` block beside the base preset's ([Template churn](#template-churn-980)) |
| `throughput-400k-window-1fe-async` | nightly | 8 vCPU | PR #473's production-window D1 baseline cell, exactly as it ran it on `a1937054` (admission `sessions_per_frontend + 16`, from before #497) |
| `throughput-400k-window-{2,4}fe-async`, `throughput-400k-window-2fe-sync`, `throughput-200k-window-1fe-async`, `throughput-500k-window-{1,2,4}fe-async` | manual | 16 vCPU | #473's other cells, likewise |
| `session-point-{5000,10000}-sessions-400k-2fe-async` | manual | 32 vCPU | #555's capacity-envelope session points: `throughput-400k-window-2fe-async` at 5,000 and 10,000 sessions (admission sessions per frontend + 16). The 10,000 point's D1-plan burst (2,000 shares/s for 60 s) is #555's burst variant; the 5,000 point's is reported beside it; gated on reconciliation and on `steady_state` placing every offer, with no D1 verdict (decision 5) |
| `throughput-400k-window-2fe-async-3-blocks`, `dense-cadence-400k-window-{1,2}fe-async` | manual | 16 vCPU | #473's found-block run (`--scheduled-blocks 3`) and its dense-cadence runs (`--cadence dense --scheduled-blocks 15`) at 400k, likewise (#550). The 20k dense attempt, which exited 6, is not a preset |
| `mainnet-shape-130-addresses` | nightly | 8 vCPU | the mainnet 2.x.x shape as a floor: 130 addresses, an 85% whale over a Zipf(1.1) tail, difficulty over three orders of magnitude, bursty arrivals peaking at 400 shares/s around a 50/s mean, a 400k window, 6 retargeting tips, and mainnet's 200 bps pool fee |
| `mainnet-shape-650-addresses` | nightly | 8 vCPU | mainnet-shape-130-addresses with 650 addresses, 2,000 sessions and a 250/s mean peaking at 2,000/s |
| `mainnet-shape-2600-addresses` | manual | 16 vCPU | 2,600 addresses, 8,000 sessions on four frontends, a 1,000/s mean peaking at 8,000/s |
| `rental-churn-bursts-and-storms` | nightly | 8 vCPU | mainnet-shape-130-addresses's population in a tips plan, then 300 s of churn: rental bursts of 100, 500 and 2,000 sessions within 10 s leaving after a Pareto(1.2) lifetime from 30 s, and storms of 10%, 25% and 50% of the connected sessions, with 8 tips; gated on reconciliation, warm-up tip delivery p99 3 s, connected-at-tip churn delivery (median 3 s, slowest tip 6 s) and new-session first-job p99 10 s |
| `short-plan-20k-window-1fe` | manual | 8 vCPU | the short plan over `throughput-20k-window-1fe`'s fixture (2,000 sessions, one frontend, async standby, 20k window) at 50 shares/s with no burst; with `throughput-20k-window-1fe`, what the runner probe below runs on each class |
| `pr-smoke` | every PR | 2 vCPU | the per-PR smoke run below |
| `real-node-smoke` | every PR | 2 vCPU | the per-PR real-node smoke run: [Real-node mode](#real-node-mode-547) |
| `short-plan-real-node`, `short-plan-fake-node` | nightly | 8 vCPU | the bridging pair (#552): the same short plan on the real and the fake node, differing only in `--node`. Beside their own matrix jobs, the nightly's `bridging` job runs both on one runner and reports real minus fake (`scripts/prism_load_bridge.py`; [the lanes doc](../../docs/prism-e2e-load-ci.md#bridging-lane-552)) |
| `soak-weekly` | weekly | 8 vCPU | the 5.5 h long soak; see [Long soak](#long-soak-575) |
| `soak-short` | manual | 8 vCPU | a 19 min soak of the same cluster without block landings; the run the leak mutant must fail |
| `soak-smoke` | manual | 2 vCPU | the soak smoke, run nightly by the opt-in gated test `tests/soak_smoke.rs` |

The names say what a preset measures. The names they replaced (`d1-20k`,
`d1-20k-realistic`, `tip-275`, `tip-275-realistic`, `d1-473-*`,
`mainnet-floor`, `growth-5x`, `growth-20x`, `rental-churn`, `smoke`) still
select their presets for one release, through `presets/aliases.txt`, in the
workflow's `preset` input and in `prism-load-run.sh`, with a deprecation
warning.

The realism presets (`mainnet-shape-130-addresses`, `mainnet-shape-650-addresses`, `mainnet-shape-2600-addresses`) run
mainnet's 200 bps pool fee; every legacy preset runs a 0-bps fee, which
reproduces its fee-off measurement (#535). The nightly schedule runs on 8 vCPU
runners only.

Every preset is also named by a scenario in `test/e2e-scenarios.toml`, the
checked list of end-to-end and load scenarios; CI's
`scripts/check_e2e_scenarios.py` fails on a preset no scenario names (#543).

The D1 presets hold the 500 shares/s phase to #473's rule and report the
2,000 shares/s burst in the verdict table without gating it: #473 found no
configuration that meets it. Their tip times are reported, not gated, as in
#473. The other presets gate warm-up, `steady_state` and `reconnect`;
`slow_database` is the deliberately degraded database, whose backlog is its
measurement, and is reported.

`.github/workflows/prism-load-nightly.yml` runs the nightly presets every
night and any selection on demand (`preset`: names, `nightly` or `all`;
`ref`; and overrides of the tip budget and the shortfall budget). Each preset
runs on its own runner, all of them on one commit pinned by the plan job and
on release binaries a single build job makes and shares with them (with
their Cargo dep-info, so the harness still ties the server to the
checkout), through `.github/scripts/prism-load-run.sh`, which
records `pg_test_fsync` on the filesystem the harness builds its cluster on,
runs the preset, and gates it with `qbit-prism-load-gate`; the verdict table
goes to the job summary and the reports to an artifact. The same script
reproduces a nightly run anywhere:

```sh
cargo build --locked --release -p qbit-prism-server -p qbit-prism-load
.github/scripts/prism-load-run.sh mainnet-shape-130-addresses load-out
```

Each preset's artifact also carries `host.json`
(`scripts/prism_load_probe.py host`): the runner label, CPU, memory, kernel,
and the filesystem and block device the cluster sits on (mount options,
write cache, FUA). The artifacts are kept for 90 days (#549).

A maintainer can run the nightly set against a PR by applying the `run-load`
label: the workflow runs on `pull_request` (`labeled`, never
`pull_request_target`) against the PR's merge result, in a concurrency group
of its own so it never cancels a queued nightly. A later push needs the label
applied again.

The nightly schedule skips a night when `3.x.x`'s head is the commit the last
scheduled nightly tested (recorded in its `prism-load-tested-commit`
artifact once every preset reached its gate); the skipped run is cancelled so
it never shows as a pass. Both weekly schedules (Sunday's live scenarios,
Saturday's soak) and dispatches always run. A failed scheduled run, nightly,
weekly or the soak, opens the `prism-load-nightly-failure` issue, or comments
on it while it is open.

### The production-window matrix, L3 (#550)

`presets/suites.toml` names preset suites apart from each preset's own
`schedule`, so a preset can run nightly and in a suite. A suite lists its
presets, how many times each runs (`repeats`, one job each) and, optionally,
one `runner` for all of them; `scripts/prism_load_matrix.py suite:<name>`
plans it, and `scripts/check_e2e_scenarios.py` holds the scenario manifest to
it.

| Suite | Presets | Repeats | Runner |
|---|---|---|---|
| `l3-full` | #447's matrix as #473 ran it: 200k fe1, 400k fe1/2/4 async, 400k fe2 sync, the 3-block run, dense cadence at fe1 and fe2, 500k fe1/2/4 | 3 | 32 vCPU |
| `l3-reduced` | 400k at 1, 2 and 4 frontends, async; the 5,000 and 10,000 session points (#555); `mainnet-shape-{130,650,2600}-addresses` and `rental-churn-bursts-and-storms` (#521); `mainnet-shape-2600-addresses` report-only (#695) | 1 | 32 vCPU |

The runner is the 32 vCPU class until #542 picks one per lane.
`.github/workflows/prism-load-l3.yml` runs `l3-full` on a pull request into
`3.x.x` or `main` that changes `VERSION` (from this repository), when a
maintainer applies the `release-candidate` label, on a `v*` tag and on
dispatch (`suite`, `ref`), and `l3-reduced` weekly on `3.x.x`. It follows the
nightly's pattern (one pinned commit, one release build, one job per preset
repeat through `prism-load-run.sh`, gated by its preset), then collates every
run with `qbit-prism-load-compare --collate` into #473's document tables: per
D1 phase a row per preset with its sessions, window, frontends, replication
and plan, and #511's cells. A planned run whose job left no artifact, or
whose report names another commit or another preset file, is listed and
fails the suite; it is never dropped. The collate job writes a verdict,
`complete` when every planned run reached its gate and `passed` when every
gated run passed it and every report-only run held every check but its
capacity budgets, as the artifact `prism-l3-verdict-<tree>`.

A suite may name some of its presets in `report_only` (#695): their matrix
entries carry `gated: false`, their run step is gated by their preset but is
`continue-on-error` (the job's other steps are not, and a harness failure or
a gate with no verdict still fails the job), and the collation shows their
numbers and failed checks labelled `report-only, not gated`. Only their
capacity budgets (shortfall and the latency budgets) are exempt, and refused
valid shares answered as a commit deadline in a phase short of its rate are
set aside: the collation re-evaluates such a run that way and fails the
suite on any other check, so it must reach its gate with harness exit 0
(completed, reconciled exactly), no durability finding, every gated phase
run, every tip measured, unanswered submits within budget, and refused valid
shares within budget once those answered `share was not confirmed by the
database` in a phase short of its rate (a commit deadline passing under
overload) are set aside (#847), and it shows and records how many were. A
report-only preset must budget both refused valid shares and unanswered
submits; the matrix and the collation refuse one that does not. A tag never
promotes a verdict with a report-only run.
`l3-reduced` runs the 20x growth shape, `mainnet-shape-2600-addresses`, this
way: it runs past the share append's `ORDER_LOCK` ceiling (#695), a
capacity-envelope point, not a verdict (#555 decision 5). Outside a suite no
entry carries `gated`, so a preset run on its own is always held to its
gates. A plan entry without `gated` is gated.

A tag promotes instead of rerunning when the newest finished pull request
run of `l3-full` from this repository recorded a complete verdict for the
tagged commit's tree (`git rev-parse HEAD^{tree}`): the tag run carries that
run's tables and verdict, linked to it, and fails if it failed. Anything
else, including a failed lookup, reruns the suite. Dispatch with
`tag_dry_run` does the same on `ref` without a tag. The workflow is never a
required check.

The session points and the mainnet shapes in `l3-reduced` are
capacity-envelope evidence beyond D1 (#555 decisions 7 and 11), never D1
verdicts (decision 5): their rows carry no D1 verdict, and only their own
gates hold them. #555's 10,000-recipient point (ten fanout chunks per block,
under the 20/80 stress shape, with seeded and submitted recipient counts
reported apart) has no preset yet. The harness has settled through CTV
fanout since #548 (`--ctv-settlement`, #644), so it can now be written with
the flag on. Its 50,000-recipient follow-up runs only on this trigger,
written down before the 10,000 point has run:

> The 10,000-recipient point costs more than 25% more **per recipient** than
> the same preset at 1,000 recipients (one fanout chunk), run on the same
> runner class the same week, in either
> - **window rebuild**: the tip-to-last-notify p99 over its tips
>   (`time_to_usable_work.tips[].all_sessions_milliseconds`), or
> - **payout revision**: from an own-block landing until every session holds
>   work for the new payout revision, the median over landings.

A fixed cost only lowers the per-recipient figure at the larger size, so a
linear cost never fires the trigger. It is evaluated once the 10,000 point's
preset exists and both presets run weekly.

`.github/workflows/prism-load-runner-probe.yml` (#541, dispatch only, no
schedule) measures the Blacksmith runner classes themselves before a lane
depends on them. On each chosen class (8, 16 and 32 vCPU by default) it builds
and runs `short-plan-20k-window-1fe` and `throughput-20k-window-1fe` in one job and checkout, with no `--allow-*`
override, and records `pg_test_fsync` where the clusters live, the kernel's
view of that block device, the build, seeding and run wall times, peak host
memory over each, shortfall per phase, the tip-to-last-notify p99 and whether
every provenance check passed. One job per class keeps the Cargo target
directory on a sticky disk and another in the Actions cache; dispatch twice
to compare warm restores with cold builds. `pg_test_fsync`-only jobs on
several VMs per class give the VM-to-VM disk spread, and an optional job holds
a 2 vCPU runner for a given time to find the maximum job duration. A collate
job writes the per-class table (`scripts/prism_load_probe.py table`) to its
summary and to the `prism-probe-table` artifact.

For #542 the same workflow repeats one commit to measure the harness's noise:
`presets` picks any checked-in fake-node presets, `repeats` runs that many
separate probe jobs per class (the VM-to-VM spread) and `in_job_repeats` runs
each preset that many times in one job (the run-to-run spread). The plan job
refuses an unknown class or preset, a real-node preset, an out-of-range count
or a job over 360 minutes before any probe runner starts, and writes the
dispatch's spend ceiling to its summary; each run ends at its preset's
`timeout_minutes`. The collate job adds `variance.json`
(`scripts/prism_load_probe.py variance`, schema
`qbit.prism.runner-probe-variance.v1`) to the artifact: per class, preset and
fsync-cost band, the median, MAD and CV of each headline metric over every
run, over the per-VM medians and within each VM, with n and the unknown count
(a failed, timed-out or missing run is unknown, never zero), and whether the
class holds each preset (every run measured, zero gated shortfall, at least a
quarter of MemTotal and the preset's memory floor left at peak). The run plan
and the per-lane pick rule are in the workflow's header comment.

The same workflow's `live-nightly` job runs the opt-in `#[ignore]`
`live_regtest` variants listed in `test/prism-nightly-gated-tests.txt`
(#523's qbitd `-reindex` crash variant, #524's 130-payee weighted
recipients, and scenario 5's dense-cadence soak) with `--ignored --exact`
against a real qbitd and PostgreSQL 16, and proves each executed with
`scripts/check_gate_manifest.py`, as the PR suite proves its own list.
Once a week (Sunday) its `live-weekly` job does the same for the longer
scenarios listed in `test/prism-weekly-gated-tests.txt`: #545's 2.x.x
migration lifecycle, #575's measured cutover and #553's long set of chain
events under 2,000 sessions today. Dispatch sets `weekly` to run them on
demand. `scripts/check_e2e_scenarios.py` fails on an id in either list that
no scenario names.

The per-PR smoke run is the gated test `tests/load_smoke.rs`: the `pr-smoke`
preset (a debug frontend, 100 sessions over 20 addresses under a 60% whale
and a Zipf tail with a two-order difficulty spread, a 20k window, 3
retargeting tips 4.8 s apart in the tips plan, then 30 s of churn: rental
bursts of 20 and 40, abrupt departures, a 30% storm and 2 tips) held to its
gates, every session served on every tip within 5 s. It builds the debug
server itself and adds about a minute and a half to its CI shard (22 s to
build the server beside the test's own build, 71 s to run).

### A/B release comparison (#511)

`scripts/prism_load_ab.py --base <ref> --candidate <ref> --preset <name> --out <dir>`
runs one preset as interleaved repeats of two builds on one host. Each build
is compiled in its own worktree and run with its own harness and server. The
driver holds a benchmark lock, gates each run on the load average, samples
the host and records `pg_test_fsync`. It then prints
`qbit-prism-load-compare`'s table, one row per build and D1 phase, held to
#473's rule over every repeat. A build whose harness predates a flag the
preset pins runs without that flag only when `legacy-flags.json` shows it ran
that value anyway; otherwise the pair is refused before anything runs. The
release preset pair, the reference host and its flush cost are in
[`docs/prism-release-benchmark.md`](../../docs/prism-release-benchmark.md).

## Long soak (#575)

`--plan soak` runs a soak preset: one server lifetime, looping the workloads
of the presets its `soak` block names over its own cluster and population,
with no frontend restarted, the share ledger rolled into new partitions and
the operator's `share-archive` retention run under the load, a sample of
every frontend's resident memory and descriptors and of the database's
connections, WAL, partitions and relation sizes every `sample_seconds`, and
the dropped partitions restored from their archives for the final
reconciliation. `qbit-prism-load-gate` holds the samples to the preset's
soak gates beside its usual ones, and `qbit-prism-soak-report` holds a live
deployment's hourly samples to the same gates. [docs/prism-soak.md](../../docs/prism-soak.md)
has the gates, the presets, the weekly job and the testnet4 procedure.

## External-target mode (#291)

`qbit-prism-load external` drives the same Stratum sessions at frontends it
did not launch: one frontend's listener, or the operator's TCP load balancer
in front of the deployed pair, which is where #291's failover drill,
load-balancer exercise and soak have to put their load. It is this harness's
client, not a second load generator (#474): the session task connects,
subscribes, authorizes, mines real proof of work on the jobs the target
sends and reconnects when its connection goes, and the open-loop token
bucket the phases use places the offers. Nothing is launched, seeded or read
from a database, so there is no artifact and no reconciliation of its own:
the stats are what the client saw, and `--share-log` keeps every share id for
reconciling against the target's ledger.

```sh
target/release/qbit-prism-load external \
  --target lb.rehearsal.example:3333 \
  --i-understand-external-target \
  --address <a payout address valid on the target's chain> \
  --label vm1 --worker-prefix vm1 \
  --sessions 500 --rate 250 --duration-seconds 7200 \
  --out vm1.json --share-log vm1-shares.jsonl
```

### The guard

Without `--i-understand-external-target` the mode refuses before it
resolves the target or opens a connection, and says why: every session
authorizes as `<address>.<worker>` and submits real proof-of-work shares that
the target credits to `<address>`. Point it only at a rehearsal or test
deployment configured for low-difficulty load, never at a pool serving
miners.

The client's difficulty ceiling is a second guard. It never mines a job
advertised above `--max-difficulty` (default 2^-16, about 65,536 hashes a
share; at most 2^-14, the most a share search of 2^22 nonces reliably
covers): each offer on such a job is counted under
`offers.above_difficulty_ceiling` and nothing is sent. A mainnet frontend's
share difficulty and vardiff floor are at least 1,024
(`tests/fixtures/mainnet-compose.env`), so pointed at mainnet, flag or no
flag, it would send no share at all.

### What the target needs

A share at difficulty `d` costs about `2^32 x d` hashes; a release build does
a few million a second on one core. The target's frontends have to serve a
difficulty the clients can afford, and admit the sessions:

| Setting | For low-difficulty load |
|---|---|
| `PRISM_STRATUM_SHARE_DIFF` | The share difficulty: at most the clients' `--max-difficulty`. 2^-20 (`0.00000095367431640625`) is about 4,096 hashes a share |
| `PRISM_STRATUM_VARDIFF_MIN_DIFF` | The vardiff floor. It is also the floor of a difficulty a client asks for with `--difficulty` (`d=` in the Stratum password), vardiff on or off: a request below it is raised to it. At or below the share difficulty |
| `PRISM_STRATUM_VARDIFF` | `0` for a constant difficulty: the frontend serves `PRISM_STRATUM_SHARE_DIFF`, or what a client asks for within the floor and `PRISM_STRATUM_VARDIFF_MAX_DIFF`. With vardiff on, a session that offers more than one share per `PRISM_STRATUM_VARDIFF_TARGET_SECONDS` (15 s) is raised up to 4x every `PRISM_STRATUM_VARDIFF_RETARGET_SECONDS` (90 s, and up to 64x once at the start) until `PRISM_STRATUM_VARDIFF_MAX_DIFF`; a load at a fixed rate outruns any target, so set `PRISM_STRATUM_VARDIFF_MAX_DIFF` at or below the clients' `--max-difficulty` and the sessions settle there. Every retarget is a new job, which is production's rebuild traffic too |
| `PRISM_STRATUM_VARDIFF_START_DIFF` | With vardiff on, where a session starts: between the floor and the maximum |
| `PRISM_STRATUM_MAX_CONNECTIONS` | Per frontend, 384 by default. When a frontend fails, its sessions land on the others, so size each for every client session at once, with room for reconnects |
| `PRISM_STRATUM_MAX_CONNECTIONS_PER_IP` | 0 (off), or at least the sessions of one client machine. Behind a balancer that does not pass the client's address the frontends see the balancer's |
| `PRISM_STRATUM_MAX_CONNECTIONS_PER_USERNAME` | Every session has its own worker name, so a per-username limit sees one connection each |
| `PRISM_STRATUM_MAX_PENDING_INITIAL_JOBS` | How many sessions build their first job at once (128). A failover moves sessions in a burst, and their first jobs queue behind this, inside the 30 s initial-job timeout |

The `--address` has to be a payout address the target's node validates
(a P2MR address on its chain).

### What a run does

1. Connects `--sessions` sessions to `--target`, which every connection
   resolves again, so a name the operator moves is followed. Session `i`
   authorizes as `<address>.<prefix>-s<i>`, with `--worker-prefix` (default
   `pload-<run tag>`); give each client machine its own.
2. Waits up to `--work-timeout-seconds` for them all to hold work, and starts
   with those that do. If none does, the run is blocked (exit 3).
3. Offers `--rate` shares a second for `--duration-seconds`: the open-loop
   token bucket, round-robin over the sessions that hold work and have
   nothing outstanding, and an offer no such session can take is shortfall,
   never a backlog. A session without a connection is offered nothing, so an
   outage reads as shortfall rather than as offers held until it reconnects
   and then sent in a burst; an offer that reaches a session in the instant
   its connection goes is dropped when it reconnects, and counted as
   discarded. A session has one submit outstanding at a time, as the server
   answers it. The bucket ticks every millisecond and offers each session at
   most once a tick, so a late tick (a process suspended and resumed, say)
   counts what it owes as shortfall rather than sending it as a burst. A
   process's ceiling is therefore 1,000 offers a second per session.
4. Mines each job at the difficulty the last `mining.set_difficulty` before
   its `mining.notify` advertised, as the server binds them (Stratum's 1
   before any), with `--difficulty` asked for in the password when given. The
   search runs off the async runtime, so a slow search cannot delay another
   session's reads, and it stops as soon as its own connection has something
   waiting (a new job, a new difficulty, the socket ending). The session
   reads that at once and mines the same offer again on the newest job, so a
   share is not sent on work a job already waiting has retired, and a job's
   arrival or an outage is timed when it happened. A job that arrives in the
   moment between the search's last look and the submit's write still finds
   a share sent on the old one: the race every miner's share in flight runs
   with the server's next job, which the network widens to a round trip
   anyway. A share that also meets
   the network target is stepped over and counted
   (`jobs.discarded_block_solutions`): the mode lands no blocks.
5. Reconnects a session whose connection goes, at once and then every
   250 ms until it holds work again.
6. Waits up to `--drain-seconds` for answers still outstanding on sessions
   that hold work, records what is still unanswered as no-response
   `run ended`, and stops the sessions. A session that has not stopped 10 s
   later (one in the middle of a handshake) is aborted, and what it held is
   counted as `offers.unknown_at_abort`: sent or not, it has no share-log
   line.

SIGINT or SIGTERM ends the load early, drains and writes the stats (exit 6);
a second one skips the rest of the drain. A stop also ends any search in
progress at once. A progress line goes to stderr every `--progress-seconds`.
`--rate` is at most 100,000 a process: a share costs thousands of hashes, so a
faster load needs more client machines.

### The stats

`--out` (default `external-load.json`) is a `qbit.prism.external-load.v1`
document with four parts. Its directory is checked at entry with a probe
file beside it, so a path that cannot be written refuses the run before any
load; a file already there is replaced only when the new document is
written, and a `--share-log` that reaches the same file, through any path or
symlink, is refused.

- `processes`: per client process, its configuration, its load window, how
  it `ended`, its exit code, its own counts, what was still outstanding when
  the drain ended, its CPU seconds and cores (so a busy client can be told
  from a slow target), its share log, and `events_cut_off`, set only if the
  stats had to stop taking events before the last one arrived.
- `totals`: the additive record. Counts, latency histograms and a timeline
  with one entry per wall-clock second (offered, dispatched, shortfall,
  accepted, rejected, no-response, disconnects, reconnects, and the sessions
  holding work).
- `summary`, derived from those two: `shares` (accepted, rejected and
  no-response, split into the connections that went mid-run and the
  submits the drain gave up on), `rates` (offered and accepted per second
  over the load window, an answer read in the drain counting for the window
  its offer was made in, as a phase's submits count for the phase; and
  accepted per wall-clock second inside every window), `ack_latency`
  (p50, p90, p99, p99.9, max, from the submit's write to the read of its
  answer), `rejections` by class and by `(code, reason_id, message)`,
  `reconnects` (disconnects and their causes, completed reconnects, failed
  attempts, and the outage from losing a connection to holding work again),
  `connections` (time to first job), `difficulty` (what the target
  advertised, and the offers above the ceiling), `tips` (per tip, from the
  first session to the last to hold work on it, each session counted once;
  a process keeps its newest 1,024 tips, and past that the distinct count is
  `null` with the reason), `client_failures`, and `offers`, whose
  `unaccounted` is 0 for a complete run.
- `definitions`: what each figure means and which clock it is on.

The latency percentiles come from log-linear histograms with buckets 0.2%
wide, reported as the bucket's upper bound, so never below the sample; min
and max are exact. Nothing absent is reported as zero: an empty histogram's
percentiles are `null` with a reason.

### Several client machines

One process per machine, each with its own `--label` and `--worker-prefix`,
then:

```sh
qbit-prism-load external-merge vm1.json vm2.json vm3.json --out merged.json
```

The merge adds every count and histogram exactly, adds the timelines second
by second, and recomputes the summary: the rates are the per-process rates
added, and the per-wall-clock-second figures need the machines' clocks to
agree (NTP). A process that appears twice is refused rather than counted
twice. The merged document has the same schema (`kind: merged`) and merges
again.

### Reconciling against the ledger

`--share-log` writes one JSON line per submit: `share_id`, `outcome`
(`accepted`, `rejected` or `no-response`), `session`, `job_id`,
`sent_unix_ms`, `answered_unix_ms`, `latency_ms`, the rejection's `code`,
`reason_id` and `message`, and the `no_response_reason`. A thread of its own
writes the file, so a slow disk never stalls a session. If it falls 65,536
lines behind, later lines are dropped rather than held, and
`processes[].share_log.dropped` says how many. A `share_id` is the
ledger's own `qbit_share_ledger.share_id`, so the failover drill can hold the
clients to the promoted primary: every accepted id must be there, or it is an
acknowledged-share loss to count under D3, and every committed id under the
run's worker names must be accepted or a no-response whose answer went with
the frontend.

```sql
SELECT share_id FROM qbit_share_ledger WHERE accepted AND share_id LIKE '<address>.vm1-%';
```

`tests/external_frontend.rs` does exactly that against the in-repo frontends.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | The load window ran its length; the stats say what happened |
| 2 | An error, or a refusal at entry, the guard included; no stats are written |
| 3 | No session held work within `--work-timeout-seconds`; the stats are written, with no window |
| 6 | Interrupted: by SIGINT or SIGTERM, or by the run itself when its stats fell 250,000 events behind its sessions (a machine driving more than it can count). The stats are written up to that point, and `ended` says which |

## Exit codes

| Code | Meaning |
|---|---|
| 0 | The run completed and reconciled exactly |
| 2 | The harness failed with an error: before it could measure anything, or, rarely, while reconciling or writing its outputs after the load. The error is printed on stderr, redacted. Once the invocation has taken `--out`, the side report is written with `failed.error` naming the failure and nothing that could be read as a measurement; a failure after the phases does not recover their numbers. No artifact is written |
| 3 | Blocked: no frontend served work, or a frontend log showed a hard refusal of the size -- at startup, or at any later point in the run. A refusal logged after the startup check (a scheduled-block rebuild hitting the JSONB ceiling, say, while ordinary shares kept flowing) is re-checked once the load has stopped and every frontend has been stopped and reaped, so a rebuild still running when the sessions drained cannot log a refusal after the check has read the log: the artifact is withheld, `blocked.blocked` is `true` with the line under `blocked.error`, and the side report carries every number the run produced. A run blocked at startup writes only the side report. Either way an earlier run's artifact and profile were already removed when the invocation took `--out` |
| 4 | A durability loss: an acknowledged share is missing from PostgreSQL, a committed share was never acknowledged and nothing explains it, or PostgreSQL holds a run-prefixed row that no phase offered |
| 5 | An ACK/commit divergence: PostgreSQL holds a share whose acknowledgement never reached the client, for a reason inside the run. The server refused it with `ledger-confirmation-failed` or with `ledger-outcome-unknown` (#324), or the socket closed mid-run before its answer was read. Nothing was lost in any of the three. A submit still outstanding when the drain expires does **not** exit 5: see below |
| 6 | The run was aborted: the memory floor was crossed, a frontend exited, the `reconnect` phase's drained restart could not be performed because the frontend's sessions still had submits outstanding after the share-commit timeout plus the 10 s drain margin, the `mid_flight_kill` phase's relaunched frontend exited or did not answer `/healthz` within `--work-timeout`, its session accounting or collector barriers did not finish within the share-commit timeout plus the 10 s drain margin, a phase boundary could not change the proxy delay because the previous phase's submits were still outstanding after that same limit, a delayed phase's round trip through the proxied URL did not pay the delay, or, under `--node qbitd`, a node exited or its tip watcher lost it (seen at the next phase boundary). No `capacity-evidence.json` is written (and an earlier run's was already removed when the invocation took `--out`), so an aborted run can never leave a self-validating artifact behind; the side report is still written, with `aborted` set, the cut-short phase marked `completed: false`, and `validator.artifact_written: false` with the reason |
| 7 | Rejections classified as harness bugs |
| 8 | A premise of the measurement was contradicted. Either a frontend advertised, in `mining.set_difficulty`, a share difficulty other than the one the harness configured in `PRISM_STRATUM_SHARE_DIFF` -- the client mines the configured target either way, so with a lower advertised value its shares are still accepted and an artifact would validate while measuring a different amount of work per share than the configuration names; checked once every session holds work, before any phase, and again after the load stops -- or the replication mode observed in `pg_stat_replication` is not the one `--replication` declares, or could not be observed at all; checked at entry, before a frontend is launched, and again after the load stops; or, under `--node qbitd`, the node's chain does not reconcile with what the harness recorded (see [Real-node mode](#real-node-mode-547)). The artifact is withheld and the side report's `premise` block carries every difficulty mismatch with its session, advertised and configured values, and the declared and observed replication modes with the reason when one could not be observed |
| 9 | A fault the `--faults` phase injected missed one of its pass criteria, in a run that otherwise reconciled; the side report's `faults` block names the fault and the check (#554) |

## Outputs

`--out` receives four things. Each invocation takes the directory for itself
first: any `capacity-evidence.json`, `database-profile.json` or
`load-harness-report.json` an earlier run left there is removed before
anything else happens, and the side report lists what was removed under
`stale_outputs_removed`. So however this invocation ends -- blocked before a
frontend served work, aborted mid-run, failed with an error, or complete --
the directory holds only this invocation's outputs, and never an earlier
run's self-validating artifact beside this run's blocked or aborted report.
A run that fails with an error after taking the directory leaves a side
report naming the failure under `failed.error` rather than an empty
directory.

### 1. `capacity-evidence.json`

Schema `qbit-prism-capacity-evidence/v3`, exactly the shape
`crates/qbit-prism-server/src/capacity.rs` validates: `TOP_KEYS`,
`SUBJECT_KEYS`, `durability`, the `CONFIGURATION_KEYS` read out of the exact
environment the frontends were launched with, and each phase's extra keys. The
key list is taken from that module rather than copied, so a server that adds or
retires one moves this artifact with it.

`durability` is read back from PostgreSQL on a connection carrying the ledger's
own session settings. If any of `fsync`, `full_page_writes` or
`synchronous_commit` is not `on`, the harness aborts before the load.

### 2. `database-profile.json`

Schema `qbit.prism.database-profile.v1`: canonical JSON with sorted keys,
carrying `pg_settings`, the replication mode and rows, the proxy configuration,
host facts and any cgroup limits. Its SHA-256 is the artifact's
`subject.database_profile_sha256`, over the file's exact bytes: the document is
written with no trailing newline, so `sha256sum database-profile.json` is the
value the artifact names and a third party can verify the bundle with one
command. The repository defines no schema for this document; the harness writes
one and ships it beside the artifact.

### 3. `load-harness-report.json`

Schema `qbit.prism.load-harness.v1`. Everything the artifact cannot carry: the
host, versions and build profiles, the redacted frontend environment, window
sizes requested, computed and read back, per-phase measurements (a submit
belongs to the phase whose scheduler offered it, even when the session sent
it after that phase's boundary), the
reconciliation definition and results, rejections by `(code, reason_id,
message)` per phase and frontend, reconnect statistics, time to usable work,
the mid-flight-kill census, blocked-run records, the honest-value notes, the
validator verdict and the exact `capacity-evidence` command line.

The `settlement` block counts how each of the run's own landed blocks paid
its recipients: directly, through CTV fanout or carried forward (see
[CTV settlement](#ctv-settlement-548)).

The `dense_cadence` key is added by `--cadence dense` and holds the gap
pattern, the landing list, the bump list on both clocks, the per-landing and
per-frontend window tables, the run summaries and a `definitions` block stating
exactly how each window and time is measured and on which clock. It is
additive: every other key keeps its shape, and the artifact is untouched.

Each phase's `template_churn` block says what a template that changed on an
unchanged tip cost over the phase: the fake node's changes, each frontend's
`template` refreshes and job deliveries, and the job table at both ends. It
is there with `--template-changes-per-minute 0` too, reading zero changes
([Template churn](#template-churn-980)).

Each phase's `server_share_ack_seconds` is the frontend's own
`qbit_prism_share_ack_seconds` histogram over the phase, one entry per
frontend. A frontend restarted during the phase resets its counters, so the
entry says how: `counter_resets` is the number of times its process was
replaced, `segments` the number of per-process segments summed into `counts`,
and `drained_restarts` on the phase carries the timings and whether each side
of the restart was scraped. A reset no scrape bracketed (a mid-flight kill)
leaves `counts` empty with `unavailable_reason` set: unknown, which is not
zero. A counter that went backwards between two scrapes with no recorded
restart is reported the same way rather than as a negative number.

Each phase's `share_ack_accounting` (#829) says where the accepted
acknowledgements' summed seconds went, split at ORDER_LOCK, from the server's
histograms and `pg_stat_statements`:

- **Measured:**
  - `accepted_acks`: the sum above, frontend clock.
  - `order_lock_wait`: granted ORDER_LOCK waits, on PostgreSQL's clock for share
    appends; the rebuild paths' few are included.
  - `order_lock_hold_append`: the append's hold from the grant the call reports
    to its COMMIT or ROLLBACK, frontend clock. An append abandoned by an error
    ends its hold as it unwinds, before its queued ROLLBACK runs.
  - `append_call`: the one-call append's `pg_stat_statements` time, including its
    lock wait.
  - `pool_acquire`: every ledger checkout; context only.
- **Derived**, each with its `formula`:
  - `in_call_after_grant` = call − wait;
  - `after_call` = hold − in-call: COMMIT with its WAL flush and the runtime's
    wake to its reply, plus the holds the call's `pg_stat_statements` row does
    not time (block-bearing appends on the statement path, refused calls,
    rolled-back gates);
  - `before_lock_and_response` = acks − wait − hold: the append-admission queue,
    the submit checks, the pool checkouts, BEGIN, the call's trip to its lock,
    its reply's trip back and the runtime's wake to it, and the response write.
    The hold starts at the grant the call reports, counted back from when the
    frontend processes the reply. PostgreSQL still holds the lock while the
    reply travels and the runtime wakes to it, but that time is here, not in
    the hold.
- **The server's own stages** (`qbit_prism_share_append_stage_seconds`, #829),
  unknown against a server from before them:
  - measured: `submit_checks` (the coordinator's checks, for every submission
    that passed them, block-only work included),
    `admission` (the wait for one of the frontend's `max_connections - 1`
    append permits), `locked_call` (the call's own hold, on PostgreSQL's clock)
    and `commit` (the COMMIT round trip), all but `locked_call` on the frontend
    clock;
  - derived: `hold_unattributed` = hold − `locked_call` − `commit`. For a
    committed one-call append it is only microseconds: nothing awaits between
    the reply and COMMIT, and the runtime's wake to COMMIT's reply is inside
    `commit`. Anything more is appends without both a `locked_call` and a
    committed `commit`: block-bearing ones (less any COMMIT), and refused,
    rolled back or failed ones.
  - derived: `before_lock_unattributed` =
    `before_lock_and_response` − `submit_checks` − `admission`: the Stratum
    handling, the append task's start, the block-only and candidate work after
    the checks, the append's pool checkout and BEGIN, the call's trip to its
    lock, its reply's trip back and the runtime's wake to it, and the response
    write.

A derived part is unknown when an input is, and also when its inputs disagree
(a negative difference: the holds and waits include refused appends and the
rebuild paths' waits, and the submit checks and admissions include refused and
block-only submissions, which `accepted_acks` does not). The windows differ
slightly as well. The frontend serves its histograms (pool acquire excepted)
from a metrics snapshot published every couple of seconds, while
`pg_stat_statements` is read live, so the call's figures can cover up to a
snapshot's age more of the phase's tail. COMMIT is not read from
`pg_stat_statements` at all: PostgreSQL commits and flushes after the extension
stops timing the statement.

Each phase's `database_counters` has the primary's `pg_stat_wal` deltas (syncs,
sync time and mean, full-page images, bytes) and its checkpoint counters.
- The times are reported only when `track_wal_io_timing` was on at both reads;
  the harness turns it on for its managed primary and standby, which
  `database.track_wal_io_timing` records.
- A primary that restarted or was replaced during the phase leaves the block
  unknown.
- `database.checkpoint_log` carries each managed server log's checkpoint and
  restartpoint lines, with their own timestamps, to place a stall against them.
- A gated phase that fails gets one informational gate row built from both
  blocks.

`host_contention` (#842) says what the machine was doing, so a slow tip can be
told from a contended host. The harness reads `/proc/stat` and
`/proc/pressure/{cpu,io,memory}` every `--process-sample-interval-ms`.
- **The run-level block** names its sources as the first read found them,
  the interval, and the steal counter at start. A counter still at 0 since boot cannot tell a host the
  hypervisor never took CPU from one whose hypervisor does not report steal.
- **Each phase's and each tip's block:**
  - `steal` and `iowait` are shares of the CPU time the kernel accounted over
    every CPU.
  - `cpu_some`, `io_some`, `io_full`, `memory_some` and `memory_full` are PSI
    stall time as a share of the harness's monotonic time from before one read
    of the file to after the next. That is the most the two totals can cover,
    so time the sampler lost around a read lowers a share and never raises it.
  - Each figure gives its share over the window and its largest single
    interval.
  - Reads that overlap the window count, and `covered_from_milliseconds` and
    `covered_to_milliseconds` say how far they reach past it. Each figure
    places its intervals by its own source's reads, so a pressure file read
    late after a preempted `/proc/stat` read keeps its own interval.
  - A tip's window runs from the node's tip stamp to its slowest session's
    first usable job. When some session never got the tip, it runs to the
    tip's replacement instead (a churn tip's phase end when no tip came), so
    the window covers the time those sessions were starved. A tip never
    replaced runs to its slowest served session, and one with no figure at
    all gets the interval holding its stamp. Each block's `window` says
    which. It is set in `time_to_usable_work.tips[]` and in each churn
    section's `tip_delivery.tips[]`, beside the name of the phase it fell
    in.
- **Unknown, never 0:** a host without PSI, or a kernel whose `/proc/stat` has
  no steal field, leaves that figure null with `unavailable_reason`. CPU
  `full` is not read, because the kernel reports it as zero at the system
  level.
- **The lock sampler** adds `longest_sample_gap_milliseconds` to each phase's
  lock blocks. It is the harness's time between two consecutive polls whose
  interval overlaps the phase, with the server's `clock_timestamp()` of the
  poll that ended it. A stall that began before the phase counts; a poll
  still blocked when the phase is summarised does not.
- **The gate:** a failed tip row gets one informational row with the host
  over the slowest tip's delivery, over its phase, and that phase's longest
  sampler gap. `gate::tip_timeline` prints each tip's line. Both add a
  caveat when the steal counter was 0 since boot.

The frontend environment is printed redacted, here and in
`database-profile.json`: the RPC password and the signing seeds are replaced
outright, and any URL-valued variable loses the password in its userinfo and
the value of any `password` query parameter, the parameter's key compared
percent-decoded as SQLx reads it. So a `--database-url` of
`postgresql://user:secret@host/db` is recorded as
`postgresql://user:<redacted>@host/db`, and the same rule covers every other
URL the harness records. The free-text sinks redact as well, whatever their
sources did: a failure report's `failed.error` and the error the harness
prints on stderr have every URL-shaped token and every libpq `password=`
value redacted, and so does every `pg_settings` value in
`database-profile.json`, because `primary_conninfo` on a promoted standby
carries a password and a superuser sees it unmasked.

### 4. Logs

`logs/load-fe-<i>.stdout.log` and `logs/load-fe-<i>.stderr.log` per frontend,
plus the fake node's submission log inside the side report. Each invocation
starts these files empty: reusing an `--out` directory does not carry an
earlier run's refusal into this run's blocked-log classification. A frontend
restarted within the run appends, so what the killed process logged stays.

## Validating the artifact

The harness validates its own artifact in process, with
`ValidationOptions` carrying the exact configuration, subject, forecast and
limit the run used, and records the verdict. It also prints the equivalent CLI:

```
qbit-prism-server capacity-evidence load-out/capacity-evidence.json \
  --expect PRISM_STRATUM_SHARE_DIFF=… \
  …one --expect per configuration key, 16 in all… \
  --expect-coordinator-revision … \
  --expect-coordinator-image-digest … \
  --expect-postgres-server-version … \
  --expect-database-profile-sha256 … \
  --forecast-peak-shares-per-second … \
  --ack-p99-limit-milliseconds …
```

### Expect the 2× gate to fail at a realistic forecast

Every accepted share runs about eight statements while holding the global
`ORDER_LOCK` advisory lock, so shares are serialized cluster-wide at the
database. Under a 10 ms one-way delay each of those round trips pays the delay
twice, and the `slow_database` phase sustains only a low rate. The validator
requires every phase to sustain at least twice the forecast peak, so at D1's
forecast of 2,000 shares/s that phase's gate fails.

**That is a result, not a harness bug.** The artifact is emitted anyway, the
run exits 0 if it completed and reconciled, and the verdict is reported. To
demonstrate a validating artifact, run again with a forecast no higher than
half the slowest phase's rate; the side report prints that number as
`validator.suggested_forecast_for_a_valid_artifact`.

Two other gates bind in the same phase, and the side report prints what each
of them would need:

- **The ACK p99 limit.** Under delay the phase's client ACK p99 runs into
  seconds, well past the 1,000 ms default. `--ack-p99-limit-ms` can be raised
  as far as `PRISM_SHARE_COMMIT_TIMEOUT_SECONDS` × 1000 and no further, because
  the consumer refuses anything above it;
  `validator.suggested_ack_p99_limit_milliseconds` is the rounded-up value the
  run would need, capped at that ceiling. When the observed p99 is above the
  ceiling, no limit admits the phase, and that too is a result.
- **`offered == acknowledged`.** Under delay the frontends' readiness poll goes
  stale behind the blocked refresh loop and submits are refused with `current
  chain state is unavailable`. Those refusals are counted, so the phase reports
  more offered than acknowledged.

Because the forecast and the limit are recorded in the artifact and checked
against the expectations, changing either means running again, not
re-validating the same file.

## Honest values

The side report repeats all of this under `honest_value_notes`.

- **`subject.coordinator_image_digest` is a binary digest.** There is no OCI
  image: it is `sha256:` followed by the SHA-256 of the `qbit-prism-server`
  executable's bytes. A validator run with `--expect-coordinator-image-digest`
  set to a real image digest will correctly reject it. Never fabricate a value
  that looks like an image digest.
- **Retired configuration keys are left out, not explained** (#361). Three keys
  are retired: <!-- retired-setting: PRISM_SHARE_COMMIT_BATCH_SIZE -->
  <!-- retired-setting: PRISM_SHARE_COMMIT_LINGER_MILLISECONDS -->
  <!-- retired-setting: PRISM_STRATUM_VARDIFF_IDLE_SWEEP_SECONDS -->
  the batch size, the commit linger and the vardiff idle sweep. The native
  server does not read them, and the `v3` validator refuses evidence that names
  one as not having measured the native binary. So the harness neither sets them
  on a frontend nor records them, and lists them under
  `retired_configuration_keys` in the side report. Under `v2` it carried them with the values the frontends
  really used and annotated them as unread (#288); the server has since answered
  that question, so leaving them out is now the honest answer rather than the
  lossy one.
- **The initial-job admission is production's unless the run says
  otherwise.** Every frontend is launched with
  `PRISM_STRATUM_MAX_PENDING_INITIAL_JOBS=128`, the server's default, unless
  `--stratum-max-pending-initial-jobs` names another value; the side report's
  `frontend_environment[].stratum_admission` records the value each process
  was launched with, whether it was the default or the flag, and what a run of
  the same shape used before the flag existed (`sessions_per_frontend + 16`,
  at least 128: 2,016 for 2,000 sessions on one frontend). That older sizing
  let every session build its first job at once, and on the real process it
  inflated the post-publish delivery tail by 50–190 ms against the default
  (#275). Evidence taken under it is still what it was; it is reproduced by
  passing the old value, and compared with a default run only with that
  difference stated. With 128 permits the other 1,872 sessions of a 2,000-
  session frontend queue inside the server, not at the socket: they are all
  connected and authorized, each waits its turn behind every earlier waiter
  (the permit queue is first-in, first-out, so the last session waits for
  about fifteen rounds of 128 builds), and every wait has to fit inside the
  server's 30 s `PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS`, after which it
  drops the session to reconnect. At real-process build latencies that is
  a few seconds in total; a slow database or a far larger `--sessions` can
  make tail sessions time out, which the side report shows as reconnects
  during setup. The run still requires every session to hold work before
  the first phase. The same queue governs the `reconnect` phase's drained
  restart, where a whole frontend's sessions reconnect at once and each
  first job again waits its turn behind 128 permits rather than being
  built immediately: reconnect p50 and max in a side report taken at the
  default are not comparable with a report taken at the pre-flag sizing,
  any more than the delivery tail is, and a comparison across that
  boundary has to say which admission each side ran.
- **A tail the measurement window cut off is reported, not counted as a
  divergence.** A submit still outstanding when the teardown drain expires had
  its window end underneath it: the server is still allowed to answer, and in
  production the connection would still be there to carry the answer. Such a
  share, if PostgreSQL then holds it, is in `no_response_commits` with
  `window_ended: true`, and the run says so on stderr, but it does not by itself
  make the run exit 5. Only a no-response caused *inside* the run does.
  Measured reason: under 2000 sessions against a delayed database the
  `slow_database` ACK p99 was 25.3 s against a 25 s drain limit, so a tail is
  near-certain. Exiting 5 for it would have fired on nearly every run and left
  the code unable to distinguish a real divergence from where the run stopped.
- **An ACK/commit divergence is counted, never smoothed over.** A share
  PostgreSQL holds after the server refused it is in `ack_commit_divergence`,
  in `unexpected_committed_share_ids` and in `rejected_valid_shares`, and it
  exits 5. The server-side bug is #324. It is reported apart from a durability loss because only a loss
  means credited work disappeared.
- **An unknown outcome is kept apart from both.** #333 answers
  `ledger-outcome-unknown` when the COMMIT still has no reply after the commit
  deadline and its grace window: the server is saying it does not know whether
  the append landed. A share PostgreSQL then holds is in
  `unknown_outcome_commits` rather than in `ack_commit_divergence` or in
  `durability_findings`, and it exits 5 as well.
- **A lost response is not a lost share.** A socket that closes after
  PostgreSQL commits a submit but before the client reads the answer leaves a
  `no-response` record, and reconciliation then finds the row. The share is
  present; only its acknowledgement is missing, and whether the server ever
  sent one cannot be known from this side. That is transport-indeterminate,
  and it is in `no_response_commits` with the reason the socket gave, not in
  `durability_findings`: it used to be read as a durability loss, a false
  data-loss alarm that is a stop-and-ask for whoever reads the report. It
  exits 5, because "we do not know" is neither "it was lost" (4) nor "it was
  fine" (0). Four separate buckets, then, because they are four different
  claims: the server said no and was wrong, the server said it did not know,
  the client never heard, and nothing explains the row at all. Only the last
  is a durability bug.
- **`offered_valid_shares`** counts shares the harness believed valid when it
  offered them: every acknowledged share, plus every rejection that is not a
  race the server was entitled to lose, plus every submit that received no
  response. Only the transient rejections are excluded — `stale-job` after a
  tip change or a payout-revision bump, an unknown or retired job, a closed
  pool — and they are reported in full under `rejections`. None of those
  persists a share, so none can affect reconciliation.
- **A backend refusal is counted, not hidden.** `current chain state is
  unavailable` and `share was not confirmed by the database` are capacity
  results rather than harness defects, so they do not make the run exit
  non-zero, but they stay in `offered_valid_shares` and in
  `rejected_valid_shares`. The artifact is then honestly invalid for that
  phase. Only the harness-bug classes — `low-difficulty`, `malformed-submit`,
  `duplicate-share`, every `invalid-*` and `unauthorized-worker` — exit 7.
- **An unrecognised rejection reason is loud.** A rejection whose
  `reason_id` the classifier does not recognise is class `unknown`: it stays
  in `rejected_valid_shares`, so the artifact is already invalid, and it
  means the harness's model of the server's rejections is out of date, which
  is the reader's problem to solve. The summary the run prints names every
  such reason with its code, message and count on its own line, the
  validator's refusal reason ends with the same line when the artifact was
  written and refused, and `validator.unrecognised_rejection_reasons` in the
  side report lists them. The exit code is unchanged: an unrecognised reason
  is not a harness bug (7) and not a loss (4), and exit codes are a contract
  other tooling reads.
- **Every dispatched offer is accounted for.** A phase's `dispatched` is what
  its scheduler placed, and each placed offer ends as a submit record, a
  discarded offer (the session was paused or stopped before it sent) or an
  offer that failed before a submit line was written (no job to mine, no
  solution found). Client failures used to be collected under
  `client.failures` and read by nothing, so `dispatched` and the submits a
  phase recorded could disagree with no account of why. Each failure now
  carries its phase and what the session was doing (`offer`,
  `scheduled-block`, `reoffer` or `line`), each phase carries an
  `offer_accounting` that reconciles `dispatched` against those three
  buckets, and what none of them explains is `unaccounted`, reported rather
  than assumed away. An offer whose write failed is already a no-response
  submit record and is listed apart so it is not counted twice. The printed
  summary adds an `offer accounting` line under a phase whenever it had a
  client failure or an unaccounted offer.
- **ACK latency is client-measured, over acknowledgements only**: from
  writing the submit line to reading the response line that accepted it, on
  the client's monotonic clock, per phase and overall. A refusal is not an
  acknowledgement -- the server answers one in microseconds because it never
  reached PostgreSQL for it -- so refusals are kept out of `ack_p50_millis`
  and `ack_p99_millis`, where they once pulled a phase's p50 to 0.7 ms while
  its accepted shares were taking seconds, and are summarised apart in each
  phase's `client_rejection_latency`. A submit that got no response has no
  latency in either. The server's own
  `qbit_prism_share_ack_seconds` histogram measures a narrower, server-side
  boundary (complete frame receipt to completed response write) with 10/25/50/
  100 ms buckets; it is reported separately as per-phase bucket deltas.
- **`database_delay_milliseconds` is the one-way per-chunk proxy delay.** A
  round trip pays it twice. The configured delay and the measured added
  round-trip time are both recorded under `delay_proxy`.
- **A delay is reported only after it was seen to be paid.** Before the run,
  with the `slow_database` delay set, and again before every phase with that
  phase's delay set, a `SELECT 1` round trip is timed through the proxied URL
  exactly as the frontends received it. Each direction is held once and the
  proxy's sleep never returns early, so a proxied trip costs at least twice
  the delay; one that comes back sooner did not go through the proxy. The
  entry check refuses to start, and a phase that fails it aborts the run
  (exit 6, artifact withheld) rather than reporting a delay nothing applied.
  Every phase's observation is in its `phases[]` entry as
  `database_delay_observed_select1_median_milliseconds`, with the floor beside
  it, and the entry check's under `delay_proxy`.
- **A phase's numbers were produced under the delay it reports.** The proxy
  reads its delay per chunk, so the delay is changed at a phase boundary only
  once every submit offered under the previous delay has been answered:
  nothing is offered while that settles, the wait is recorded in the next
  phase's entry as `previous_phase_settled_before_delay_change_seconds`
  (`null` when the delay did not change). If they have not settled after
  the share-commit timeout plus the 10 s drain margin the delay is left
  alone and the run aborts (exit 6) rather than let a `reconnect` submit
  pay the slow-database
  delay or a `slow_database` submit finish without it. The same limit holds
  at teardown, where the last phase's delay stays on until its submits have
  settled: the sessions are paused and given the share-commit timeout plus
  the 10 s drain margin, the report's `drain` block records the limit, how
  long it took and what was still outstanding, and only a submit the
  server's own deadline had already passed is then recorded as
  `no-response` in its phase.
- **The drain margin is wider than the server's commit grace.** The server
  goes on waiting `share_commit_grace` (5 s, set in
  `crates/qbit-prism-server/src/config.rs` and not an environment variable)
  past the share-commit timeout for a COMMIT reply before it answers
  `ledger-outcome-unknown`, so a submit can legitimately be answered up to
  the timeout plus that grace after it was sent. Every drain the harness
  derives waits the timeout plus a 10 s margin: strictly more than the
  grace, with the difference left for the answer to cross the socket and be
  read. The margin used to equal the grace, so every drain gave up at
  exactly the moment the server was still allowed to answer. The harness
  restates the server's value as `SERVER_SHARE_COMMIT_GRACE` rather than
  importing it, because the server does not export it, and a test reads the
  server's source to keep the two the same.
- **Two advisory locks are sampled, and reported apart.** Each phase carries an
  `order_lock` block and a `settlement_lock` block, same shape, same own/foreign
  split, from the same polls. `ORDER_LOCK` (`0x505249534d000002`) is what a
  share append takes: `Window::append_checked` takes it and no other.
  `SETTLEMENT_LOCK` (`0x505249534d000003`) is what the rebuild after a landing
  queues on first — `observe_chain_view`, the job build and candidate
  confirmation or abandonment all take it *before* `ORDER_LOCK` — so in the
  dense-cadence phase a large share of the frontends' ungranted advisory-lock
  rows are on it, and a harness watching `ORDER_LOCK` alone reported part of
  the queueing with no way for a reader to tell which part. Each block names
  the path that takes its lock in `taken_by`. `MIGRATION_LOCK` and
  `CPFP_FUNDING_LOCK` are not sampled: neither is on the append or rebuild
  path. Because one poll carries both, the two blocks share a `samples` count
  and a sampler cost, and cover exactly the same instants.
- **A PRISM advisory lock is database-wide.** Anything else in the same database
  taking the same advisory lock would distort every number in that block, so each
  frontend connects with `application_name=load-fe-<i>` and the sampler
  attributes rows by it. Whether the driver really carried the name is
  verified against `pg_stat_activity` rather than assumed: when it did not, the
  summary says so and counts every waiter in the database instead. Rows that
  are not this run's frontends are reported separately, and the holder is
  reported apart from the waiter because they are different events: a foreign
  *holder* blocks every frontend, and the frontends then queue up as waiters
  that really are this run's own, so a holder-blind sampler would bill the
  whole stall to them. The fields are `foreign_waiter_samples`,
  `foreign_application_names` and `foreign_waiter_seconds_estimate` for
  waiters, `foreign_holder_samples`, `foreign_holder_application_names` and
  `foreign_holder_seconds_estimate` for holders, and one
  `foreign_contention_observed` covering both — `null` rather than `false`
  when the sampler could not attribute rows at all. A frontend holding the
  lock is the normal case and is in none of them.
- **Advisory-lock waits are sampled**, not instrumented. The metric family
  `qbit_prism_database_advisory_lock_wait_seconds` exists but has no producer,
  so the harness samples every `ORDER_LOCK` and `SETTLEMENT_LOCK` row in
  `pg_locks`, left-joined to `pg_stat_activity`, every 10 ms, tags each row with
  its `objid` and reports a waiter-count summary per lock over the ungranted
  rows belonging to this run. The two locks are summarized apart: they are
  different queues taken by different server paths, and mixing them would
  report a rebuild's queue as a share append's. The join is on the left so a lock row
  whose backend the sampler's role cannot read still appears, and such a row
  counts as foreign — it cannot be shown to be one of this run's frontends, and
  that is the safe direction. Every poll carries the server's
  `clock_timestamp()`, including a poll that finds no lock at all, so a sample
  never mixes the harness's clock with the server's. Beside the counts it
  reports an episode count as "at least N", and a
  Riemann waiter-seconds estimate that is a lower bound: waits shorter than the
  sampling interval can be missed entirely. The sampler's own query cost is
  reported beside the numbers. When `pg_stat_statements` is loaded, the
  advisory-lock statement's `calls` and `total_exec_time` are recorded too, and
  the three PRISM locks share one normalized query text.
- **Every distribution names its own unit.** A percentile summary carries
  `unit` and `clock`. The seven count distributions in the dense section —
  `tip_pending_rejections_per_landing`,
  `payout_pending_rejections_per_landing`,
  `stale_job_rejections_per_landing`,
  `unknown_job_rejections_per_landing`,
  `combined_rebuild_pending_rejections_per_landing`,
  `rejected_before_new_revision_work_per_landing` and
  `lost_valid_shares_per_landing` — carry `"unit": "count"`, because they count
  shares. A consumer generic over the summary shape reads `unit`, so labelling
  a count "milliseconds" renders 85 discarded shares as "85 ms"; a carried unit
  that is wrong is worse than none. Their `clock` says what the sample is (one
  per landing and frontend) and which clock the rejections it counts were
  stamped on.
- **Unknown is never zero.** A measurement that could not be taken is `null`
  with a reason. A peak RSS from Linux's `VmHWM` is labelled a kernel peak; on
  macOS it is a sampled maximum, and on other platforms it is `null`. A
  per-phase replication observation whose view could not be read carries
  `error` with `synchronous_standby_names: null` and no rows, rather than
  the empty name and empty row list a primary with no standby shows; a
  `pg_stat_activity` the sampler could not read at startup is named as the
  reason every waiter is counted, rather than reading as "no frontend
  carried its name"; and a re-offer or scheduled block that reached a
  session while it had no connection is a `client.failures` entry of its
  kind, rather than a silent drop that read the same as an unanswered one.
  Four places in the report once broke this rule with a plain zero (#483),
  and each now reports `null` with a reason, while the measured zero it was
  indistinguishable from keeps its `0`: a lock block whose sampling window
  had no polls carries `max_waiters`, `samples_with_waiters`,
  `episodes_at_least`, `foreign_waiter_samples` and
  `foreign_holder_samples` as `null` beside its `unavailable_reason`, and a
  window the sampler polled and found quiet carries `0`; a phase that
  acknowledged nothing has no ACK percentile to state, so the artifact is
  withheld rather than written with `0.000`, and the side report's
  `validator.worst_artifact_phase_ack_p99_milliseconds` is `null` with
  `worst_artifact_phase_ack_p99_unavailable_reason` naming the phase
  rather than a `0.0` the measured phases out-rank; a phase that was not
  reconciled reports `achieved_rate_shares_per_second: null` with
  `achieved_rate_unavailable_reason` -- a guard, since every reported
  phase is reconciled, so the old `0` there was as unreachable as the
  `null` is now -- and a reconciliation that acknowledged nothing reports
  `0`; and `all_sessions_milliseconds` is below. On the printed summary's
  phase line, the acknowledged count, the rate and the two waiter maxima
  print as `Some(value)` when measured and `None` when the report has
  `null` there, like the percentiles beside them; the all-sessions figure
  and the validator's worst p99 are not on that line.
- **Time to reconnect is the outage, not the last handshake.** The
  `reconnects` block's `time_to_reconnect_milliseconds` runs from the moment a
  session's connection went -- the socket closing, or the deliberate close
  after a client-initiated reconnect quiesced -- to the job that completes the
  reconnect, with every failed attempt and backoff in between. It used to
  restart on each attempt, so a frontend unavailable across several attempts
  reported a multi-second outage as the milliseconds its final handshake took.
  A failed attempt's `seconds` is how long the session had been without a
  connection when that attempt failed.
- **Time to usable work stops at the next tip.** `time_to_usable_work`
  credits a session with work on a tip only for a `mining.notify` that
  arrived while that tip was the node's tip; each entry records
  `replaced_after_milliseconds`. A notify for the tip after the node had
  moved on is a late job for a replaced tip, and counting it credited the
  tip with a session whose work really arrived under the next one. The
  dense section's per-frontend `time_to_new_tip_work` stops at the
  landing's span for the same reason. Each entry's
  `all_sessions_milliseconds` is the slowest session's figure only when
  every session got usable work while the tip was the tip; with any session
  unserved it is `null` with `all_sessions_unavailable_reason` saying how
  many, where it used to report the slowest *served* session under a
  definition that said it would not (#483). The slowest served session is
  `latency_milliseconds.max` either way.
- **The share difficulty is a premise, and a frontend that disagrees with it
  ends the run.** Every session checks each `mining.set_difficulty` against
  the configured share difficulty. A disagreement is not a finding to note
  beside the numbers: the window arithmetic, each share's weight and the
  artifact's rate all assume the configured target, and a frontend that
  advertised another value was measured at a different amount of work per
  share. The run refuses qualification -- the artifact is withheld, the
  `premise` block says which sessions saw what, and the exit code is 8 --
  once every session holds work, before a phase runs, and again after the
  load in case the value moved mid-run.
- **The replication mode is a premise too, and unknown is not `none`.** The
  run declares a mode in `--replication` and observes one in
  `pg_stat_replication`, at entry before a frontend is launched and again
  after the load. A run that declares an asynchronous standby and observes
  none is not measuring what it says, so a disagreement refuses
  qualification the same way: artifact withheld, `premise.replication`
  saying what was declared and what was observed when, exit 8. A view the
  role cannot read, or whose rows hide `sync_state`, is observed as
  `unknown` with the reason rather than as `none` in one direction or
  `async` in the other, and it is a contradicted premise as well: a run
  that cannot tell whether its standby exists has not established the
  conditions it claims. A standby is synchronous when `pg_stat_replication`
  reports it `sync`, as under the managed `FIRST 1 (...)`, or `quorum`, as
  under an external `synchronous_standby_names = 'ANY n (...)'`; a
  `potential` standby is not synchronous, since no commit waits on it, and
  a cluster with only `potential` and `async` rows is observed as `async`.
  `database.replication` in the side report carries the same observations.

## Reconciliation

For each phase the harness takes the offered set O, the acknowledged set A, and
the committed set C — `qbit_share_ledger` rows that are `accepted`, whose
`writer_id` is one of the run's frontends, whose `share_id` carries the run's
username prefix, and which are in O.

- **`missing`** is A minus the database.
- **`unexpected`** is every run-prefixed database row that is in no phase's A,
  attributed to the phase in which it was offered, or to "outside phases".
  A row outside every phase is one the harness never saw offered, or a
  persisted rejection it kept out of the offered set as an entitled race;
  nothing explains it either way, so beside its count under
  `reconciliation.unexpected_outside_phases` it is a durability finding of
  its own kind, `committed share that no phase offered`, with the sample.
- **The digest** is SHA-256 in lowercase hex over the de-duplicated share
  identifiers sorted by UTF-8 byte order, each followed by one `0x0a` byte. The
  top level uses the union of the artifact phases. Byte order is Rust's and
  PostgreSQL's `COLLATE "C"`; the database's default collation may disagree, so
  the harness always sorts in process.

A gap between what was acknowledged and what PostgreSQL holds is one of two
different failures, and the harness never reports them as one thing.

- **A durability loss** is an acknowledged share the database does not hold, a
  committed share that was never acknowledged and that nothing explains, or a
  run-prefixed row that no phase offered at all. The run exits 4 with the
  evidence in the side report, and it is a stop-and-ask. A committed share
  whose submit got no response is not one of these: the acknowledgement was
  lost in transit, not the share, and it is reported under
  `no_response_commits` (exit 5) rather than raise a false alarm.
- **An ACK/commit divergence** is a share the database holds that the server
  had already refused with `ledger-confirmation-failed` / `share was not
  confirmed by the database`. Nothing was lost: the share is credited in the
  payout window, but the miner was told it was not confirmed. The mechanism is
  in `crates/qbit-prism-server/src/coordinator.rs`, which wraps the append in
  `tokio::time::timeout(share_commit_timeout, save)`; when that deadline fires
  the sqlx future is dropped mid-`COMMIT`, and PostgreSQL may still commit it.
  The server-side bug is filed as
  [#324](https://github.com/Qbit-Org/qbit-mining-bootstrap/issues/324).
  Those shares appear in `ack_commit_divergence` with their phase, frontend,
  session, send-to-response time and the commit deadline they crossed; they are
  counted in `unexpected_committed_share_ids` and in `rejected_valid_shares`,
  so the artifact cannot hide them; and the run exits 5.

Only the `mid_flight_kill` phase can legitimately produce an indeterminate
share. Those are re-offered with the same header, and each carries an
`outcome` in the side report's `mid_flight_kill.shares`, from the server's
answer to the re-offer and whether PostgreSQL holds the share:
`reoffer-accepted-and-committed`, `reoffer-accepted-not-in-postgres`,
`committed-before-kill` (the re-offer was a `duplicate-share` and the row is
there: only the acknowledgement was lost), `duplicate-not-in-postgres` (the
re-offer was a `duplicate-share` and the row is not there: the server
believes it has a share the database does not), `reoffer-rejected` and
`reoffer-unanswered`. The two in which the server and the database disagree
are `possible_losses`, and the duplicate case is also reported on its own
under `duplicate_not_in_postgres` with its share ids; it used to be recorded
and ignored. The printed summary names the possible losses. An accepted
re-offer is a new acknowledgement: if its row is missing, it also appears
in `durability_findings` and the run exits 4. A duplicate or unanswered
re-offer does not create an acknowledgement and keeps its existing census
classification without changing the exit code.

That census is the whole of what the kill exempts from the classification
above. The `mid_flight_kill` phase used to be skipped by it entirely, so a
share the phase acknowledged in the ordinary way -- before the kill, on the
healthy frontend, or after the relaunch -- that PostgreSQL then lost sat in
that phase's `reconciliation.missing` and reached no finding, and the run could
exit 0. Now every gap in the phase is classified as it is in every other
phase: an acknowledged share missing from PostgreSQL, or a committed row that
nothing explains, is in `durability_findings` under `mid_flight_kill` and
exits 4; a committed row whose submit got no response that the kill did not
cause -- a socket on the healthy frontend closing for its own reasons -- is in
`no_response_commits` and can exit 5. Only a committed row whose submit is one
of the kill's indeterminate shares is left to the census, where its re-offer
and its PostgreSQL outcome already are. A kill that found nothing outstanding
has an empty census and exempts nothing.

Membership in that census is the record's fence, not its arrival order. The
boundary used to be the submit log's length at the kill, and pausing the
sessions first does not close the hole: a no-response the session had already
emitted could still be queued behind a busy collector, and the kill's own
post-kill barriers then flushed it into the log *after* the kill's own
records. It was read as kill-induced, exempted from the ordinary mid-run
no-response check, and if that share had committed the run stopped exiting 5
on an unrelated disconnect. Each record now carries the fence value that was
current when it was built, and the census is the killed frontend's own
non-re-offered no-responses whose fence is at or above the one the kill
published; delivery lag cannot move a record across it. The fence is
published immediately before the signal rather than after it, so a
no-response the SIGKILL itself caused cannot fall below the boundary: a
nanosecond of over-inclusion costs a re-offer, while under-inclusion would
report the kill's own share as a transport loss the run has to answer for.
The post-kill barriers stay: the fence decides which records are the kill's,
the barriers prove they have all been applied before the census is read.

## Measurement hygiene

- Build release. Debug builds change every number.
- Run on a quiet host. The harness records the lowest `MemAvailable` it saw and
  stops the run if it falls below `--min-mem-available-mib`. A floor the host
  cannot measure is refused at entry. A phase's `mem_available_unread_checks`
  counts the once-a-second checks at which `MemAvailable` could not be read
  mid-run: at each of them the floor did not operate, and a non-zero count
  means the phase was not guarded throughout.
- Repeat and interleave runs. Take at least three of each configuration and
  interleave the frontend counts rather than running all of one and then all of
  another, so a drifting host shows up as spread rather than as a trend.
- Never mix hosts in one table. Every row carries its host; two hosts belong in
  two tables.
- Record the whole side report, not a number out of it. The forecast, the
  window size, the delay and the session count all move the result.
- The harness's own client cost is small — about 50 double-SHA-256 attempts per
  share at a 20,000-share window — but it shares the host with the frontends
  and PostgreSQL. Record its CPU too if the host is small.

## Blocked sizes

Some sizes are refused today. A refusal is a result, never something to work
around: the harness records the run as blocked with the error text from the
log, writes the side report and exits 3. That holds whenever the refusal is
logged. At startup no phase runs. Later in the run -- a candidate refused at
landing while ordinary shares keep being accepted -- the phases complete and
their numbers go into the side report, but the artifact is withheld and the
run still exits 3: the numbers describe a size the server did not serve in
full, and nothing downstream is guaranteed to notice a refused candidate.

| Size | Refused by | Unblocked by |
|---|---|---|
| Payout windows of 200,000 shares and above | PostgreSQL's JSONB container ceiling of 268,435,455 bytes, hit when the prepared job is persisted | #273 |
| Found-block candidates at a 400,000-share window | the audit bundle written at landing | #265 |
| Operator gates for large windows | — | #236 |

The blocked-log classifier keys on the refusal text PostgreSQL produces
(`jsonb` … `exceeds the maximum of`) inside the warnings the runtime logs
(`template refresh deferred`, `job preparation deferred`, `job persistence
deferred`).

## Tests

`cargo test --locked -p qbit-prism-load` is database-free apart from the gated
tests, and covers header
building and share-identifier derivation against the server's own `codec`,
digest canonicalisation, the window arithmetic, the fake node's chainwork,
height map, `submitblock` parent check and `waitfornewblock` wake-up, that the
frontend environment carries all 17 configuration keys, that the initial-job
admission reaches a launched process as the flag or its default and is refused
at entry when it is zero or above the connection cap, that the artifact
builder's output passes `validate_capacity_evidence` and fails once one
required field or one phase is removed, the rejection classifier, the
blocked-log classifier against the real refusal message, the dense-cadence gap
generator and its entry validation, the attribution of synthetic rejections and
bumps to landings (including the unattributed ones), the no-landing
report, the entry refusal of a memory floor the host cannot measure, the
`pg_stat_statements` library under either suffix, and the refusal of a cluster
root too deep for PostgreSQL's socket, the CTV keys `--ctv-settlement` sets
against mainnet's and the server's reader, and the `settlement` block's
unmeasured, failed and zero cases. `tests/realism.rs` covers the realism
flags' parsing and refusals, the default population's byte-for-byte legacy
shape, the generated skew, windows and bursts, every checked-in preset's
completeness and validity, #473's cells and rule, and the gate and its
#473-format table. `tests/external_target.rs` covers external-target mode
against a Stratum target of its own that checks every share against the
difficulty it advertised for the share's job: the guard, the entry checks,
mining at the advertised difficulty through a mid-run raise, a dropped
connection counted and reconnected, the ceiling, the stop on a signal, the
blocked run, and that the histograms and two processes' documents merge into
their sums. `tests/compare.rs` covers the A/B summarizer: the D1 rule over
repeats, runs kept out of the medians, a report of another build refused,
unreported figures failing, and the flush-class line. `tests/legacy_flags.rs`
holds `legacy-flags.json` to the harness's own defaults.
`tests/template_churn.rs` covers `--template-changes-per-minute`: the fake
node's template changing at the configured rate with the tip, height and bits
untouched, one template per tip without it, the rate's refusals at entry and
for a real node, an unreadable republication count reading unknown rather
than 0, and a churning and a non-churning run being different workloads.

The gated tests start the managed cluster against real PostgreSQL 16 server
binaries through the shared integration gate (`PRISM_TEST_PG_BIN_DIR`), and
skip without them: the quorum-standby detection in `tests/quorum_replication.rs`,
in `tests/harness.rs` a cluster that fails to start, whose error has to
carry PostgreSQL's own reason, the per-PR smoke run in
`tests/load_smoke.rs`, the CTV settlement run in `tests/ctv_settlement.rs`
(#548), two 15 s runs of one debug frontend and 20 sessions in
`tests/template_churn.rs`, which republish on the same tip only when the node
churns (#980), external-target mode against two in-repo frontends behind a balancer,
one killed and relaunched mid-run, reconciled against the ledger, in
`tests/external_frontend.rs` (#291), and, also needing `QBITD_BIN`, the per-PR real-node
smoke run in `tests/real_node.rs`, and the per-PR fault smoke run in
`tests/faults.rs`. `tests/real_node.rs` also holds
`fake_node_mode_is_unchanged`, which needs nothing: the fake node's answers to
a fixed request corpus and a pr-smoke frontend's environment, against goldens
taken on the commit before real-node mode existed (`tests/golden/`); the
smoke run checks the fake side report's key sets against a third. Run them with
`test/prism-native-tests.sh cargo-args --locked -p qbit-prism-load --test <name>`.
