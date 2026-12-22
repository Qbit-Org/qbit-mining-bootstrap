# Native PRISM configuration

Run `qbit-prism-server check-config` before starting a frontend. The command
validates configuration without connecting to PostgreSQL or the node. It
checks the mining, public API, and background rollup settings together.
Malformed API numbers and booleans fail validation instead of selecting a
fallback value. It loads the same start-up list as `run` (#881), so it also
refuses the database session timeouts, the readiness endpoint and grace, and,
for a single writer, `PRISM_DUAL_WRITER_DOWNGRADE`. With
`PRISM_CTV_BROADCASTER_ENABLED` on, held by `PRISM_BLOCK_SUBMIT_ENABLED=0` or
not, it refuses a bad `PRISM_CTV_SPEND_SCAN_BLOCKS`,
`PRISM_CTV_BROADCASTER_LIMIT` or fee, and so does `run`; with it off only
`broadcast-ctv`, which judges them whatever the flag says, reads them. It reads `PRISM_READINESS_TOKEN_FILE` when the readiness port is
set, so run it with the frontend's mounts.

Every environment name beginning with `PRISM_` that the native process does
not support is listed in one diagnostic, including names whose values are
empty. Values are never included in this diagnostic. It is a warning in lab
mode and an error when `QBIT_PRODUCTION=1`, `QBIT_TOOLS_PRODUCTION=1`, or
`QBIT_CHAIN=mainnet` (also `main`) selects production mode. Settings belonging
to Compose or a replica bootstrap script should be passed to those tools,
not exported into the native server process.

Starting the coordinator runs the same check: `qbit-prism-server` with no
subcommand (the `run` serve path) refuses to start in production, naming each
unsupported variable, and warns in lab mode. The check runs before the
process parses its configuration or contacts the node, so a 2.x.x environment
is reported instead of a downstream startup failure. Unset the reported names
in the unit or Compose environment, or move them to the tool that reads them;
a name that belongs to no tool should be removed. `check-config` remains the
preflight, because it judges the settings it covers without starting a
frontend. It stops at the first invalid setting, so rerun it after each fix.
The public reader's own database settings are checked separately by
`check-public-database-config`.

The supported names live in
[`native-settings.txt`](../crates/qbit-prism-server/src/config/native-settings.txt).
The retired 2.x.x names live in
[`retired-settings.txt`](../crates/qbit-prism-server/src/config/retired-settings.txt).
The diagnostic also catches unknown names absent from either inventory.
Conditional settings remain recognized when their feature is disabled.

## Mounted signing seeds

Production frontends read signing seeds from files:

```sh
PRISM_MANIFEST_SIGNING_SEED_HEX_FILE=/run/secrets/qbit-prism/manifest-signing-seed-hex
PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX_FILE=/run/secrets/qbit-prism/ledger-attestation-signing-seed-hex
```

Each file contains one 32-byte hexadecimal seed. A trailing newline is
accepted. The process must be able to read the mounted files as its non-root
UID; provision ownership and permissions before starting it. Keep the
trusted public key in `PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX`; it must match the
ledger seed, and the two signing keys must differ.

Nonempty direct `PRISM_MANIFEST_SIGNING_SEED_HEX` and
`PRISM_LEDGER_ATTESTATION_SIGNING_SEED_HEX` values are rejected in production.
Outside production, either the direct value or its `_FILE` form is accepted;
setting both fails rather than choosing one silently. Empty, unreadable,
malformed, or oversized secret files also fail. Development test seeds still
require `PRISM_ALLOW_TEST_SIGNING_SEEDS=1`, which production rejects.

This implements decision D4 in #260: signing keys remain on every mining
frontend, with mounted delivery, a non-root image, and disabled core dumps.
On Linux, the server disables process dumpability before loading credentials;
this also prevents dumps piped to a host collector, for which
[Linux ignores `RLIMIT_CORE`](https://man7.org/linux/man-pages/man5/core.5.html).
The key rotation rehearsal required before cutover is tracked by #291.

## Database TLS and verify-ca

`sslmode=verify-ca` checks the database certificate's chain but not its host
name. So it trusts only the root certificates in `sslrootcert`, or
`PGSSLROOTCERT`, never the public roots, and since 3.1.1 (#818) every
connect without one is refused. Startup refuses such a URL first, naming the
setting, with the connect's message,
`sslmode=verify-ca requires sslrootcert`. That covers `PRISM_DATABASE_URL`,
`PRISM_PEER_DATABASE_URL` and `PRISM_PEER_DATABASE_URL_FALLBACK`, in
`check-config`, `check-public-database-config`, the frontend, the public
reader, and the database commands that check `PRISM_DATABASE_URL` as the
server does.

Startup resolves the mode and the certificate as the connect does: the URL's
`sslmode` and `sslrootcert` win over `PGSSLMODE` and `PGSSLROOTCERT`. An
empty `sslrootcert` names no file, so startup refuses it with the same
message (the connect would fail to read it). Startup doesn't read the file,
so a certificate file that is missing or holds no certificate is still
refused only at connect. `verify-full`, `require` and the other modes are unchanged. A
`PRISM_DATABASE_URL` the PostgreSQL client can't parse, such as one with
`sslmode=sometimes`, is refused at startup too, as a peer URL already was.

## Database-only commands and audit import

`migrate`, `import-audits`, and `backfill-ctv` load database configuration
without reading either signing seed. They still require
`PRISM_DATABASE_URL`; connection and instance budgets use the same validation
as the server. `backfill-share-hashes`, which finishes a deferred share-hash
backfill after go-live, reads `PRISM_DATABASE_URL` alone. Audit import and CTV backfill additionally require the public
trust pin `PRISM_LEDGER_WRITER_PUBLIC_KEY_HEX` to verify stored artifacts.
Commands that build or sign work continue to require signing configuration.

For audit import, `--root` overrides `PRISM_AUDIT_DIR`. Without `--root`,
`PRISM_AUDIT_DIR` selects the directory containing legacy audit bodies.
An empty value is treated as unset. When neither is set, the ledger importer
resolves stored body URIs as before.

`PRISM_AUDIT_BODY_CODEC` decides how `import-audits` and `share-archive seal`
store an audit's canonical bytes in `canonical_audit_bytes`: `raw` (the
default, unset, empty or only whitespace) stores the bytes as every earlier
release did, and
`zstd` stores a zstd envelope of them (#913), which every release from this
one reads and an earlier one refuses with a 500 for that artifact. Any other
value, one with surrounding space included, stops the command before it
connects. Set `zstd` only once every
frontend, public API and tool host that reads the database runs a release that
reads envelopes. A release before this one does not know the name, so while
it is set, to any value, `raw` included, that release's `run` and
`check-config` refuse to start in production mode (`set but unread by native
PRISM: PRISM_AUDIT_BODY_CODEC`; outside it they warn). While one still runs,
pass the setting only to the command that should write envelopes, never in an
environment file it also reads, and before a rollback below this release
remove it from every environment rather than set it to `raw`: delete the line,
since a blank value (`PRISM_AUDIT_BODY_CODEC=`) still sets the name, and an
older release refuses the name whatever its value. No server
process reads it; the existing rows are converted by `audit-bodies compress`
and back by `audit-bodies decompress`
([prism-audit-body-compression.md](prism-audit-body-compression.md)).

## Operator listener and health refresh

`PRISM_OPERATOR_BEARER_TOKEN` optionally protects the operator listener on
port 3341. Its `_FILE` form reads a mounted token instead. Tokens must contain at
least 16 visible ASCII characters with no whitespace. Use exactly one form,
and configure probes and monitoring clients with the matching bearer
token. The built-in `healthcheck` command reads that token for operator
probes; `healthcheck --public-api` probes the independent public role without
sending it. Probes refuse redirects.

`PRISM_HEALTH_REFRESH_SECONDS` controls the health publisher cadence as well
as the snapshot and `self-check` heartbeat staleness budgets, both
`max(3 * PRISM_HEALTH_REFRESH_SECONDS, 15)` seconds. It must be a whole number
from 1 through 86400 seconds (default 2).
The public API remains a separate process and does not need signing seeds.

## Public audit artifact admission

`/public/v1/artifacts/<sha256>` serves a block's audit by digesting and parsing
its sealed canonical bytes or, for an unsealed native block, by rebuilding the
share window; both hold the whole window in memory and outlive the read
connection. `PRISM_PUBLIC_AUDIT_REBUILD_CONCURRENCY` bounds how many run at
once in one process, a whole number from 1 through 64 (default 1). It is
independent of `PRISM_POSTGRES_READ_CONCURRENCY`, so a larger read pool admits
no more rebuilds. A request waits for a rebuild slot within its own
`PRISM_PUBLIC_READ_STATEMENT_TIMEOUT_SECONDS` deadline and gets 503
`read_timeout` when that runs out.

`PRISM_PUBLIC_AUDIT_ARTIFACT_MAX_IN_FLIGHT` caps the audit artifact requests
running or waiting for a slot, a whole number from 1 through 4096 (default 32).
With the response cache enabled (the default), identical concurrent requests
share one computation and one place under the cap. A request past the cap is refused at once with 503
`audit_artifact_busy` and `Retry-After: 5`, after two indexed point lookups and
before any audit read. CTV manifests served from the same route are never
counted or refused. Both settings apply to the public service and to the
operator listener's copy of the public routes; a value outside its range stops
startup with `<NAME> must be <min>..<max>`. See
[prism-ledger-ops.md](prism-ledger-ops.md#public-audit-artifact-admission) and
[prism-storage-sizing.md](prism-storage-sizing.md#native-audit-body-size).

## Published minimum payout and pool fee

The public API tells miners two things about the payout policy:
`minimum_payout_bits` on a miner's page, which also decides whether that page
says a balance is due now, and `pool_fee_bps` in
`/public/v1/mining-configuration`, which also scales a miner's estimated
next-block reward. Both are the values the coordinator's payout policy
applies, read from the coordinator's own settings by the API embedded in the
coordinator and by the independent `public-api` process alike:

- The minimum payout is `PRISM_PAYOUT_MIN_OUTPUT_BITS` (legacy name
  `PRISM_PAYOUT_MIN_OUTPUT_SATS`) when one of them is set. Otherwise it is
  derived, as the policy derives it:
  `PRISM_PAYOUT_P2MR_SPEND_INPUT_BYTES` (default 3680) x
  `PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE` (legacy name
  `PRISM_PAYOUT_TARGET_FEERATE_SATS_PER_BYTE`, default 1) x
  `PRISM_PAYOUT_SAFETY_MULTIPLIER` (default 4), which is 14720 with the
  defaults. It is never 0.
- The pool fee is `PRISM_POOL_FEE_BPS` (0 through 10000, default 0) while
  `PRISM_POOL_FEE_ENABLED` is on, and 0 while it is off.

The `public-api` process therefore needs the same values for these settings as
the coordinator; `compose.yaml` passes them to both services from one `.env`.
It does not need the fee recipient (`PRISM_POOL_FEE_ADDRESS`,
`PRISM_POOL_FEE_P2MR_PROGRAM_HEX`) and Compose does not pass it. The settings
are validated as the coordinator validates them, so `PRISM_POOL_FEE_BPS` set
while `PRISM_POOL_FEE_ENABLED` is off, or a floor of 0, stops either process.

`PRISM_PUBLIC_MINIMUM_PAYOUT_BITS` and `PRISM_PUBLIC_POOL_FEE_BPS` choose
nothing where the applied value is known: they are ignored in favour of it.
Leave them unset or empty. One that is set to something else than the applied
value does not stop start-up. The applied value is published, and the
coordinator, the `public-api` process and `check-config` each say so once per
differing setting, naming the public setting and its value, the applied
setting and its value:

```
PRISM_PUBLIC_POOL_FEE_BPS=0 is ignored: the public API publishes the pool fee the pool charges, 200 (PRISM_POOL_FEE_BPS while PRISM_POOL_FEE_ENABLED is on, 0 while it is off); remove PRISM_PUBLIC_POOL_FEE_BPS or set it to 200
```

The line is a `WARN` log line when `RUST_LOG` lets warnings through, and
otherwise a `WARNING:` line on standard error, so it is seen with no
`RUST_LOG` set and from `check-config`, which still exits 0. An `.env` written
for an earlier release that carries `PRISM_PUBLIC_POOL_FEE_BPS=0` beside a
non-zero `PRISM_POOL_FEE_BPS`, or an earlier `compose.yaml`, which passed that
0 to the coordinator by default, produces this warning: remove the line, or
take this release's `compose.yaml`. A malformed public value (not a number, or
a fee above 10000) is still refused.

### A `public-api` process that is not given the applied settings

The API embedded in the coordinator always knows the applied values: it reads
the coordinator's environment. A standalone `public-api` process knows them
only if its own environment carries them. An earlier `compose.yaml` passed
`prism-public-api` the floor (`PRISM_PAYOUT_MIN_OUTPUT_BITS` and its legacy
name) but neither the fee-rate settings nor the pool fee, and a deployment
that upgrades the image and keeps that file starts the service that way. The
service then cannot tell a pool without a fee from a pool whose fee it was not
told, so for deployments that have not yet taken this release's `compose.yaml`
it keeps the behaviour it had:

- **Pool fee.** When `PRISM_POOL_FEE_ENABLED` is not set at all (absent or
  empty) and `PRISM_PUBLIC_POOL_FEE_BPS` is set, the public value is published
  as given, and the service says so once at start-up:

  ```
  the pool fee the pool charges is not known to this process: PRISM_POOL_FEE_ENABLED is not set here, so PRISM_PUBLIC_POOL_FEE_BPS=200 is published as given; pass the coordinator's PRISM_POOL_FEE_ENABLED and PRISM_POOL_FEE_BPS to this service, as this release's compose.yaml does, and it publishes the applied fee
  ```

  The earlier file passed `PRISM_PUBLIC_POOL_FEE_BPS=0` by default, so a
  service on it that publishes 0 for a pool that charges a fee, as it did
  before, now logs this line. `PRISM_POOL_FEE_ENABLED` set to anything,
  including the `0` this release's `compose.yaml` passes by default, means the
  applied fee is known: it is published and a differing public value is
  ignored as above.
- **Minimum payout.** When neither a floor nor any fee-rate setting is set
  (`PRISM_PAYOUT_MIN_OUTPUT_BITS`, `PRISM_PAYOUT_MIN_OUTPUT_SATS`,
  `PRISM_PAYOUT_P2MR_SPEND_INPUT_BYTES`,
  `PRISM_PAYOUT_TARGET_FEERATE_BITS_PER_BYTE`,
  `PRISM_PAYOUT_TARGET_FEERATE_SATS_PER_BYTE`,
  `PRISM_PAYOUT_SAFETY_MULTIPLIER`) and `PRISM_PUBLIC_MINIMUM_PAYOUT_BITS` is
  set above 0, the public value is published as given, with a line of the same
  kind. A public value of 0 is never published: no pool pays from a floor of
  0. With no public value either, the service publishes the built-in default
  of 14720, which is the pool's floor only if the coordinator runs on the
  default fee-rate settings.

Passing the coordinator's settings to the service, as this release's
`compose.yaml` does, ends both cases: the service then publishes what the pool
applies.

## Share ledger partition maintenance

`qbit_share_ledger` is partitioned by `share_seq` and has no DEFAULT
partition, so an append whose sequence value has run past the last attached
bound is refused by PostgreSQL. Every frontend keeps the lead attached by
calling `qbit_prism_share_partition_ensure()` once at startup and then every
`PRISM_SHARE_PARTITION_ENSURE_INTERVAL_SECONDS`, a whole number from 1
through 86400 seconds (default 60). The call is serialized per schema, so
running several frontends creates each partition once, and it creates nothing
while the lead is intact; a run that creates partitions logs at info, and one
that fails logs at warning and is retried on the next tick without ending the
task.

A server whose startup call fails does not start: an instance that cannot
maintain its partitions must not accept shares until its lead runs out. The
width of a partition and how many are kept ahead of the sequence are database
settings, not environment settings; they live in the one row of
`qbit_prism_share_partitioning` (default 2^24 rows and 4 partitions, about
67 million rows of headroom). See
[prism-share-ledger-partitioning.md](prism-share-ledger-partitioning.md) for
the design record and
[prism-ledger-ops.md](prism-ledger-ops.md#share-ledger-partitions-and-retention)
for the operator procedure. `qbit_prism_share_ledger_partition_lead_rows`
in `/metrics` reports the remaining headroom; see
[prism-native-metrics.md](prism-native-metrics.md).

## Stratum per-source cap and per-session budgets

Five settings bound what one source address or one connection can cost.
`check-config` rejects an out-of-range value rather than falling back.

| Setting | Default | Accepted range | Failure when rejected |
| --- | --- | --- | --- |
| `PRISM_STRATUM_MAX_CONNECTIONS_PER_IP` | 0 (disabled) | 0 through the semaphore capacity | `PRISM_STRATUM_MAX_CONNECTIONS_PER_IP exceeds semaphore capacity` |
| `PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS` | 60 | finite, above 0, at most 3600 | `PRISM_STRATUM_SESSION_BUDGET_INTERVAL_SECONDS must be finite, positive and at most 3600` |
| `PRISM_STRATUM_MAX_MALFORMED_FRAMES_PER_INTERVAL` | 0 (disabled) | 0 through 1000000 | `PRISM_STRATUM_MAX_MALFORMED_FRAMES_PER_INTERVAL must be at most 1000000` |
| `PRISM_STRATUM_MAX_UNKNOWN_JOBS_PER_INTERVAL` | 0 (disabled) | 0 through 1000000 | `PRISM_STRATUM_MAX_UNKNOWN_JOBS_PER_INTERVAL must be at most 1000000` |
| `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL` | 32 | 0 (disabled) through 1000000 | `PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL must be at most 1000000` |

A value that is not a number fails as `invalid <name>`; an empty value selects
the default. The three budgets are rates measured over the shared interval, not
session lifetime totals: a full window's allowance is admitted as a burst and
refills whole at the next window. Valid `mining.submit` traffic is never
charged against any of them.

The authorization budget is on by default since 3.1.2 (#823): a username is not
authenticated, and an address the frontend has not seen costs a node
`validateaddress` call. An explicit value wins over the default, and
`.env.example` up to 3.1.1 set
`PRISM_STRATUM_MAX_AUTHORIZE_ATTEMPTS_PER_INTERVAL=0`, so an `.env` copied
from it keeps the budget off: delete the line, or set 32. `make doctor` warns
when a production PRISM environment sets 0. A session's 33rd
attempt in an interval is answered with error 20 `too many authorization
attempts`, and the session is closed and counted as
`qbit_prism_stratum_connection_refusals_total{reason="authorize_budget"}`. A
Stratum proxy that authorizes more than 32 downstream workers over one
upstream connection within an interval needs a higher value, or 0.

Only the address before the first `.` decides the payout, so a resolved
address is cached for an hour and a new worker suffix on it costs no call.
Sessions naming the same new address share one validation, and a frontend
runs at most four validations at once, so authorization cannot
fill the node's RPC work queue ahead of templates and block submission; a
session that has waited five seconds, behind another session's validation of
its address and then for one of the four, is refused with
`backend-rpc-unavailable` and may retry. Each such refusal counts in
`qbit_prism_stratum_connection_refusals_total{reason="payout_validation_busy"}`
and in a WARN beginning `mining.authorize refused as busy`, logged at most
once per 10 s, whose `refused` field counts the refusals since the previous
such line (#933). Neither the four slots nor the five seconds are
configurable. `getblocktemplate`, `submitblock` and
other sessions' share submission never wait on that bound. A session handles
its requests in order, so shares it sends while its own `mining.authorize`
waits are answered after it. When the cache is full, entries older than the
hour are dropped first, then the entries whose payout address is not the text
as typed (addresses the node refused, which resolved to the configured
fallback, `PRISM_USERNAME_FALLBACK_ADDRESS`), then entries older than five
minutes, and if it is still full, every entry.

A validation that does not complete is answered `backend-rpc-unavailable` as
before and counted, by reason, in
`qbit_prism_stratum_authorize_failures_total` (#933): `node_unavailable` when
the node's `validateaddress` call fails or gets no reply within
`PRISM_RPC_TIMEOUT_SECONDS`, `node_answer_invalid` when its reply cannot be
used, and `session_deadline` when `PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS`
passes first. A WARN beginning `mining.authorize failed: payout address
validation did not complete` reports them at most once per 10 s, its `failed`
field counting the failures since the previous such line and split by reason,
so a node outage that fails every authorization costs one line per 10 s.

The per-source cap keys on the address this listener observed, which is the
last hop. Leave it at 0 unless the deployment preserves miner source addresses.
This repository has no PROXY-protocol support, so behind a load balancer that
sends no PROXY header every miner arrives from the balancer's few addresses and
any cap throttles the whole pool; that is why it stays 0 by default.
See [prism-b4-stratum-admission.md](prism-b4-stratum-admission.md) for the
runbook, the recommended starting values and the topologies that make a cap
unsafe.

## Stratum listen backlog

`PRISM_STRATUM_LISTEN_BACKLOG` (default 4096) is how many connections the kernel
queues on each Stratum listener before the accept loop takes them. It accepts 1
through 2147483647, the range `listen(2)` takes. `check-config` rejects an
out-of-range value with `PRISM_STRATUM_LISTEN_BACKLOG must be between 1 and
2147483647`, and a value that is not a number with `invalid
PRISM_STRATUM_LISTEN_BACKLOG`; an empty value selects the default. It applies to the primary and
high-difficulty listeners alike. A burst of miners reconnecting together, as
when a cutover re-points every miner, a frontend restarts or a load balancer
fails over, is held in that queue. Past it, the kernel drops their SYNs
(`TcpExtListenOverflows`), the miners retry a second later, and a load balancer
that observes layer-4 errors can mark the frontend down. The kernel caps the
value at `net.core.somaxconn` in the frontend's network namespace without an
error, so raise that too if it is lower. The frontend's `PRISM listening` line
logs both `listen_backlog` and `somaxconn`, and a warning names the cap when
somaxconn is the lower.

Before this setting the native listeners used mio's fixed backlog of 128; the
2.x.x runtime read the same name with a default of 1024. The operator and
public HTTP listeners use a fixed backlog of 1024.

## Stratum listeners out of file descriptors

Every descriptor a frontend process holds counts against its `nofile` limit:
each Stratum session (at most `PRISM_STRATUM_MAX_CONNECTIONS`, shared by the
primary and high-difficulty listeners), one socket per Stratum listener,
listening or holding its address, the readiness endpoint and the operator API
with their connections (health checks, scrapes), the ledger connections
(`PRISM_DATABASE_MAX_CONNECTIONS` and a handful beside it), the node RPC
connections, and about ten for the runtime. Compose gives each frontend
`nofile` soft `PRISM_COORDINATOR_NOFILE_SOFT` (default 65536) and hard
`PRISM_COORDINATOR_NOFILE_HARD` (default 524288). `grep 'open files'
/proc/<pid>/limits` shows the running process's limit, and
`qbit_prism_process_open_fds` its use; that gauge reads -1 when it cannot
count, as it cannot with no descriptor left. `qbit_prism_process_max_fds`
(#933) exports the soft limit, read in the same 10 s collection as the use
and -1 when unknown.

Out of descriptors (`EMFILE`, `ENFILE`) or kernel memory (`ENOBUFS`,
`ENOMEM`), a Stratum listener keeps its sessions and the frontend keeps
running:

- An accept that fails is tried again after 100 ms (#901, 3.1.2): the WARN
  `Stratum listener accept failed: the listener keeps its sessions and
  accepts again`, at most once per 10 s per listener, then the INFO `Stratum
  listener accepting again after failed accepts`. Every such accept is also
  counted in `qbit_prism_stratum_accept_failures_total` (#933), under
  `kind="descriptors"` or `kind="kernel_memory"`, whether or not a line
  reports it.
- In dual-writer mode a listener that closes at a withdrawal binds its
  address again to hold it, and one that opens at an admission first binds an
  address it does not hold; each bind takes a descriptor, and listening
  registers the socket with the runtime, which takes kernel memory. Since
  3.1.3 (#916) a bind or listen that fails so leaves the address unbound,
  refusing connections as a held one does, and is tried again every 100 ms:
  the WARN `Stratum address could not be bound or listened on for want of
  descriptors or kernel memory`, at most once per 10 s per listener, whose
  `bind` field is `hold` (withdrawn) or `listen` (admitted) and whose
  `failed_binds` counts the failures since the previous line about binds,
  then the INFO `Stratum address bound again after failed binds`. Failures
  that start within 10 s of the previous line get no warning of their own;
  they are counted in the INFO `Stratum address bound; failed binds since
  the last report` at the first bind once the 10 s have passed, which can be
  the next admission or withdrawal.
  A frontend that admits miners while its address is not bound logs `Stratum
  listener cannot listen yet` once per admission, and
  `qbit_prism_stratum_listener_accepting` reads 0 while
  `qbit_prism_admission_admitting` reads 1. Before 3.1.3 such a bind stopped
  the frontend and aborted the listener's sessions without a drain.
- Any other bind error still stops the frontend, for example `EADDRINUSE`
  when another process listens on the Stratum port, or took it while it was
  unbound; the error names `hold the … Stratum address` or `listen on the …
  Stratum address`. Linux also reports a bind that ran out of kernel memory
  for the port's bookkeeping as `EADDRINUSE`, which stops the frontend as
  before.

A condition that never clears therefore no longer restarts the frontend.
When these lines name `EMFILE`, compare `qbit_prism_process_open_fds` with
the limit: raise `PRISM_COORDINATOR_NOFILE_SOFT` if steady use is near it,
and restart the frontend to clear a leak. With no descriptor left the
operator API cannot accept a scrape either, so the frontend's `/metrics`
reads as down (`PrismMetricsEndpointDown`).

## Block submission kill switch

`PRISM_BLOCK_SUBMIT_ENABLED` (boolean, default `1`) exists for rehearsals
against a real node and a restored ledger (#291). Set to `0`, a frontend sends
its node no found block and no transaction:

- the submit loop claims no candidate. A found block is still validated,
  credited and enqueued, but its outbox row stays `pending` and `submitblock`
  is never called;
- the CTV fanout broadcaster does not start, whatever
  `PRISM_CTV_BROADCASTER_ENABLED` says, and `broadcast-ctv` refuses before it
  connects. That broadcaster is PRISM's only sender of `sendrawtransaction`
  and `submitpackage`, and its only user of the CPFP wallet.

The frontend's node client also refuses, before sending, every call that would
relay a block or a transaction. Templates, readiness, share acceptance and the
database writes continue as usual. The setting is read at startup and applies
per frontend; it is not part of the cluster fingerprint. `0`, `false`, `no`
and `off` all turn it off. While it is `0`, `check-config` and `self-check`
lead with a warning. See
[the rehearsal procedure](prism-ledger-ops.md#block-submission-kill-switch-for-rehearsals)
for checking it on running frontends and for what to do with held blocks
afterwards. Never leave it at `0` on a production frontend: a block that
frontend finds is never offered, and `PrismBlockSubmissionHeld` pages a minute
after the frontend starts.

A ledger can also hold block submission for every frontend that connects to
it, whatever this setting says: `qbit-prism-server submission-hold set
--reason ...` (migration 023, #664). `check-config` never reads the database,
so it only says so; `submission-hold show` and `self-check` report the hold.
See [holding the whole cluster](prism-ledger-ops.md#holding-the-whole-cluster-023-664).

## Dual writer (3.1)

PRISM 3.1 can run two nodes, A and B, each with its own writable PostgreSQL.
Each node's frontend writes only to its local database and pulls the rows the
other node originated. `PRISM_DUAL_WRITER` (boolean, default `0`) turns this
on. While it is off, no setting below is read and a frontend behaves exactly as
3.0 does, whatever the others hold. With it on:

| Setting | Default | Meaning |
|---|---|---|
| `PRISM_NODE_INDEX` | required | `0` on node A, `1` on node B |
| `PRISM_CARRY_OWNER` | required | `1` on the one node that pays down carried balances (normally A), `0` on the other |
| `PRISM_PEER_DATABASE_URL` | required | the peer's PostgreSQL, as its read-only sync role |
| `PRISM_PEER_DATABASE_URL_FALLBACK` | unset | a second network path to the same database, tried when the first fails |
| `PRISM_PEER_SYNC_INTERVAL_MS` | `250` | wait between pulls that found nothing new, 10 to 60000 |
| `PRISM_PEER_SYNC_BATCH_ROWS` | `5000` | most rows of one stream (shares, prepared jobs) a pull reads at once, 1 to 20000: each batch is one statement on the peer, under its 8 s timeout. A share batch is inserted in one local transaction; a prepared batch in chunks of at most 1,000 jobs and 2 MiB (a job whose blobs alone are larger goes alone), each its own transaction under the cluster row's `FOR KEY SHARE` (#785) |
| `PRISM_PEER_INGEST_WAIT_MS` | `250` | before a found block's `submitblock`, the most it waits for the peer to hold what adopting the block needs, 0 (off) to 10000 |

Each error names its setting and never prints a value: the peer DSNs carry the
sync role's credentials. A peer DSN must use `postgres` or `postgresql`, name
a host, and not name this node's own database (`PRISM_DATABASE_URL`'s host,
port and database). The fallback must differ from the first DSN. In production
neither may carry the shipped `change-this` credential. Neither may use
`sslmode=verify-ca` without a root certificate
([database TLS](#database-tls-and-verify-ca)). These settings are per
node and not part of the cluster fingerprint: each node's database is its own
cluster, and the two nodes' identities differ by design. Migration 027 adds
the columns and tables the dual writer needs, and
`qbit-prism-server node-identity set --index N` personalises each database
before its first dual-writer start; see
[dual-writer node identity](prism-ledger-ops.md#dual-writer-node-identity-027).
A node rebuilt from a physical copy of its peer's database is re-personalised
instead, with `node-identity repersonalise --index N`
([rebuilding a node](prism-ledger-ops.md#rebuilding-a-node-from-its-peer)).

A dual-writer node has no failover standby, so `PRISM_OFFER_STANDBY_APPLICATION_NAME`
and `PRISM_OFFER_STANDBY_FLUSH_WAIT_MS` are left unset there. Its peer adopts a
block it found if it dies, and `PRISM_PEER_INGEST_WAIT_MS` takes the standby
wait's place: before the block leaves, the node reads the peer's cursors over
its own rows until they cover its shares through the block's window and the
prepared record the block was built on. The block is offered when the bound
passes or the peer cannot be read, as before; each outcome is counted in
`qbit_prism_peer_sync_offer_waits_total{outcome}`.

`PRISM_DUAL_WRITER_DOWNGRADE` (boolean, default `0`) belongs to the rollback
to one writer. A single-writer frontend refuses a database that has run as a
dual-writer node (its carry-owner journal `qbit_prism_node_roles` holds rows),
because it would pay carried balances beside the carry owner. Set to `1`, the
frontend starts anyway, with a warning. Only the deliberate rollback sets it.

## Readiness endpoint and admission (3.1)

A readiness-only HTTP listener for a balancer's checks, meant for a node's
public address; off unless `PRISM_READINESS_PORT` is set.

| Setting | Default | Meaning |
|---|---|---|
| `PRISM_READINESS_PORT` | `0` (off) | its TCP port; 9084 on the pair |
| `PRISM_READINESS_BIND` | `127.0.0.1` | its bind address; `0.0.0.0` inside a container |
| `PRISM_READINESS_TOKEN` or `PRISM_READINESS_TOKEN_FILE` | required with the port | the token checks must send in `X-Qbit-Healthcheck-Token`: at least 16 visible ASCII characters with no whitespace. Use exactly one form; a group-readable file is fine |
| `PRISM_READINESS_GRACE_SECONDS` | `10` | how long readiness may stay false, as through a tip or payout-revision rebuild, before the frontend stops admitting miners; 0 to 120 |

`GET /readyz` answers `200` while the frontend admits miners, `503` while it
does not, `401` to any request without exactly the right token, whatever its
path, and `404` to any other path or method that carries it. In dual-writer
mode the Stratum listeners also accept connections only while it admits. With
the port unset and `PRISM_DUAL_WRITER` off, `/healthz` and the Stratum
listeners behave as in 3.0 and no readiness statement runs; the new metric
families show only their HELP and TYPE lines, and
`PRISM_READINESS_GRACE_SECONDS` is still validated at startup. In dual-writer
mode `qbit-prism-server healthcheck` reports liveness, not readiness, and needs
the operator listener; the frontend's health path also keeps its own pool of
at most two database connections beside `PRISM_DATABASE_MAX_CONNECTIONS`. See
[dual-writer readiness](prism-dual-writer-readiness.md). In either mode the
listener that wakes the refresh when another frontend moves the payout revision
holds one more connection, so each frontend uses up to
`PRISM_DATABASE_MAX_CONNECTIONS` + 1 database connections (its payout-revision
listener, #752), + 2 more in dual-writer mode (its health pool).

## Preventing stale guidance

CI runs `python3 scripts/check_prism_settings.py`. It checks the native name
inventory against source references and rejects retired settings in
`scripts/check-env.sh`, `.env.example`, `docs/`, `doc/`, and operator READMEs.
An explicitly historical Markdown mention
can use a same-line `retired-setting` HTML annotation naming that one setting.
This exception cannot suppress a shell check or other lines of documentation.
