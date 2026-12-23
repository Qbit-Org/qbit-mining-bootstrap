# Integration test gate

Every Rust test whose execution depends on an environment input takes that
input through one gate, the `qbit-prism-test-gate` crate in
`crates/qbit-prism-test-gate`. The gate applies one decision table, records
what it decided in an execution manifest, and prints a skip line with a fixed
prefix when it lets a test return early. This page is the contract: the
switch, the manifest, the expected list, and how to add a gated test. Issue
#286 introduced it after 59 native tests were found to report `passed`
without running.

## Inputs

| variable | what it carries | tests that need it |
| --- | --- | --- |
| `PRISM_TEST_DATABASE_URL` | a disposable PostgreSQL the test may write to (each test creates and drops its own schema; `api_2x`, `ledger_postgres`, `audit_body_normalization`, `ledger_deadline_atomicity`, `candidate_window_migration`, `ledger_single_execution`, `readiness_rpc`, `window_read_oracle` and `window_reference` create and drop a whole database per fixture instead, because PostgreSQL scopes advisory locks to a database, so their role needs `CREATEDB` and the URL must name a non-template database such as `postgres`) | ledger, API, rollups, readiness, authorization, migration, JSONB ceiling, window oracle, candidate lease, the D2 payout rules, the explicit `#[ignore]` runs, and the live suite |
| `PRISM_TEST_PG_BIN_DIR` | a directory holding `initdb`, `pg_ctl` and `pg_basebackup` | the physical failover and public read replica tests, which run their own clusters |
| `QBITD_BIN` | a `qbitd` executable | the live regtest suite (`live_regtest`, with its high-difficulty, CTV/CPFP, weighted-recipient and two-node modules) |

An empty or whitespace-only value counts as unset. A value that is not valid
Unicode is an error, never "absent": treating it as unset would let a
deliberately configured run skip a test without a word.

## The decision table

| input set and non-empty | switch | result |
| --- | --- | --- |
| yes | any | run |
| no | `PRISM_TEST_REQUIRE_INTEGRATION=1` | fail, naming the missing variable and the test |
| no | `GITHUB_JOB=prism-native-postgres` | fail, same |
| no | neither | print one skip line and return |

`PRISM_TEST_REQUIRE_INTEGRATION` accepts `1` (require), `0` or unset (do not
require); any other value is an error, so a typo cannot pass silently. The
switch is consulted before the job id, so a run that sets both is reported as
demanded by the switch.

`GITHUB_JOB` is set by GitHub to the running job's id. Matching it means a
database outage in the `prism-native-postgres` job surfaces as a failure even
if the job's own environment were edited. Keying on `CI` would be wrong:
GitHub sets `CI=true` in every job, including `rust-tests`, which runs the
whole workspace with no database.

Explicit `#[ignore]` runs are always required. The native job selects ten
`#[ignore]` gated tests in three targets with `--ignored`: the 10,000-connection
admission test in `stratum_admission_postgres` (by `--exact` name), both tests
in `observability_database`, and all seven issued/prepared job dependency
contracts in `issued_job_dependency` (with `--test-threads=2`). They use the
gate's `required_*` entry points, which never skip: a missing input fails them
whatever the switch says, since a vacuous pass is exactly what selecting them
explicitly tried to avoid. All ten are in the expected list. Measurement runs,
such as the full-size ratchet and baseline sweep in `jsonb_ceiling_gate`, stay
`#[ignore]` and opt-in; CI never selects them, so they are not listed. The
130-recipient nightly case of `live_regtest`'s weighted-recipient module is
opt-in the same way until a nightly job selects it.

The nightly `live-nightly` job in `prism-load-nightly.yml` runs the
`live_regtest` `#[ignore]` variants listed in
[test/prism-nightly-gated-tests.txt](../test/prism-nightly-gated-tests.txt)
with `--ignored --exact`, and proves each executed with the same checker. Two
of them need host tools besides the gate's inputs, found on `PATH` and failing
the test when absent: the disk-exhaustion variant (#575) mounts a small ext4
image without root, so it needs `fuse2fs`, `mkfs.ext4`, `fusermount3` and
`/dev/fuse`; the clock-jump variant runs the servers and its own PostgreSQL
under libfaketime, found next to the `faketime` wrapper (the `faketime` and
`libfaketime` packages). Its private clusters use `PRISM_TEST_PG_BIN_DIR`.

The 3.1 dual-writer scenarios (`qbit-prism-dual-sim::scenarios`) are all
`#[ignore]`d and need `PRISM_TEST_PG_BIN_DIR` and `QBITD_BIN`, read through
`required_inputs`. `ci.yml`'s `prism-dual-writer` job runs the fast lane in
[test/prism-dual-writer-gated-tests.txt](../test/prism-dual-writer-gated-tests.txt),
and `prism-load-nightly.yml`'s `dual-writer-nightly` job the full matrix in
[test/prism-dual-writer-nightly-gated-tests.txt](../test/prism-dual-writer-nightly-gated-tests.txt),
each with `--ignored --exact` and the same execution proof. Neither list is in
`test/prism-gated-tests.txt`.

The table is a pure function, `qbit_prism_test_gate::decide`, over injected
values, with unit tests for every row in the crate itself.

## The skip line

A skipped test prints exactly one line on the process's real standard error,
past libtest's capture, so it is visible with or without `--nocapture`:

```text
[prism-test-gate] skipped <package>::<binary>::<test path>: PRISM_TEST_DATABASE_URL is unset or empty; set PRISM_TEST_DATABASE_URL to run it, or PRISM_TEST_REQUIRE_INTEGRATION=1 to fail instead
```

The prefix `[prism-test-gate] skipped` is fixed. `scripts/check_gate_manifest.py`
fails the native job if it appears in the job's log, and also if any of the
per-file skip messages the gate replaced reappears (`skipping ... set
PRISM_TEST_DATABASE_URL`, `PRISM_TEST_DATABASE_URL not set`, `set
PRISM_TEST_DATABASE_URL for ...`, `SKIPPED: jsonb_ceiling_gate`).

## Test identity

A gated test is identified as `<package>::<binary>::<test path>`:

- `<package>` is the Cargo package, for example `qbit-prism-server`;
- `<binary>` is the test binary, the file stem of an integration test
  (`ledger_postgres`) or the crate name for `#[cfg(test)]` modules in the
  library (`qbit_prism_server`);
- `<test path>` is the test's module path and name inside that binary, as
  `cargo test` prints it (`two_x::legacy_2x_upgrade_repairs_partial_carry_seed_and_preserves_shared_state`).

The first two come from the `gate::site!()` macro at the call site. The third
is the name libtest gives the thread it runs each test on, which is why the
gate must be called from the test's own thread: at the top of the test body,
or from a fixture helper the test body calls before spawning anything. A
call from an unnamed or runtime worker thread is an error that names the
thread.

## The manifest

When `PRISM_TEST_GATE_MANIFEST=<path>` is set, every decision appends one
line to that file:

```text
executed qbit-prism-server::ledger_postgres::candidate_renewal_requires_a_live_pending_token
skipped  qbit-prism-server::live_regtest::real_two_server_mining_failover_audit_and_reorg
failed   qbit-prism-server::postgres_failover::acknowledged_shares_survive_synchronous_primary_loss_and_pool_reconnect
```

Each line is one `O_APPEND` write, so parallel test threads and the several
test binaries of one `cargo test` run share the file safely. A test that
asks the gate more than once (a fixture opened in a loop) writes more than
one line; the checker counts it once. An unwritable manifest fails the test.

## The expected list and the proof

[test/prism-gated-tests.txt](../test/prism-gated-tests.txt) lists every gated
test the `prism-native-postgres` job must execute, one id per line, sorted.
The number of test ids in that file is the minimum count; see the file for
the current list and the `check-gate-manifest` success line from
[scripts/check_gate_manifest.py](../scripts/check_gate_manifest.py) for the
count verified in a green run.

The job has four shards, each with its own PostgreSQL service and qbitd.
[scripts/run_rust_test_shard.py](../scripts/run_rust_test_shard.py) discovers
all workspace targets from Cargo metadata and runs each of them in exactly one
shard, so a new gated test that is not yet in the list still executes here
and fails the proof, in whichever library, binary, integration test, bench or
example of the workspace it is written. Documentation tests are not among
these commands, here or in the list, so a gated doctest would run nowhere.
The script reads the list before it runs anything: a list that is missing,
unsorted or holds a line twice, or a line that names a binary no target
builds, stops every shard at once, where an unsorted or repeated line used
to fail only the proof job. The targets are
assigned longest first, each to
the shard with the least estimated time so far. The estimates are the measured
seconds in
[test/prism-rust-shard-durations.json](../test/prism-rust-shard-durations.json),
which names the runs they came from; a target the file does not hold gets the
default the file states. Each command prints a `rust-test-shard-duration:`
line into the shard log, and
`python3 scripts/run_rust_test_shard.py --refresh-durations <shard logs>`
rebuilds the file from the logs of the `prism-gate-shard-<n>` artifacts.
Each test binary stays intact, preserving its fixtures and process-wide locks.
A failing target does not stop its shard: the remaining commands run, the
failures are listed together at the end, and the shard exits non-zero unless
every test that failed passes when it is run again ("A failed test is run
once more", below).
The explicit `--ignored` selections run only on the shards owning them.
Use `--shard-index 0 --shard-count 4 --dry-run` to inspect a shard's commands,
its targets' weights and the predicted time of each shard.

`compact_runtime_scale`'s explicit run is built with `[profile.scale-test]` of
`Cargo.toml`, in CI and in `test/prism-native-tests.sh`: release's
optimisation without its thin LTO and its single codegen unit. The shipped
binaries keep `[profile.release]`.

Each shard's PostgreSQL service keeps its data directory on a tmpfs, so a
busy disk on the shared runner host cannot stall its commits; `fsync`,
`full_page_writes` and `synchronous_commit` stay on. The disposable clusters
some tests start from `PRISM_TEST_PG_BIN_DIR` stay on disk. The service logs
every statement that runs over a second and every lock wait over a second, and
the runner prints that log when the job ends. The job sets
`PRISM_DATABASE_STATEMENT_TIMEOUT_MS=60000` for the ledgers the tests open in
process: production keeps its 15 s default, but these 2 vCPU runners take 1 to
4 s for the heaviest statements and, in a slow spell, more than 15 s. The
servers and operator tools the tests spawn drop inherited `PRISM_` settings and
keep the production default. `authorization_rpc` re-runs its own test binary in
a cleared environment and forwards the setting to it. Tests of timeout
behaviour set their own values.

Each shard uploads its manifest and test log as `prism-gate-shard-<index>`.
The `prism-integration-proof` job requires every shard to succeed, downloads
and combines their manifests and logs, then runs

```sh
python3 scripts/check_gate_manifest.py \
  --manifest prism-gate-manifest.txt \
  --expected test/prism-gated-tests.txt \
  --log prism-native-tests.log
```

which fails when any expected test has no `executed` line, any `skipped` or
`failed` line appears, fewer distinct tests executed than the list holds, a
test executed that is not in the list, or the log shows a skip line. It
prints the manifest to the log and to the job summary, and the job uploads
the combined manifest as the `prism-gate-manifest` artifact. Every shard sets
`PRISM_TEST_REQUIRE_INTEGRATION=1`, so an input that goes missing fails the
tests themselves before the checker runs.

`rust-tests` runs the same workspace with no inputs, where every gated test
prints its skip line and passes; nothing there asserts execution, which is
why both the native matrix and its combined proof are in the required
`checks` list; `rust-tests` is not the proof.

A pull request run that a pass marker skips ([ci-same-tree-skip.md](ci-same-tree-skip.md))
proves nothing itself: the shards report success with every step skipped and
the proof job reports skipped. What stands in for the proof is the earlier run
the marker names: GitHub's records show it is a run of this workflow in this
pull request (the only one opened from its head branch, with no base change
in its timeline or issue events), on the same head tree, that uploaded the artifact named for this
merge tree's key and whose `Lint, compile, and test` passed. That run took its
workflow from its merge with this pull request's base branch, so a workflow
changed on that base branch could have uploaded the artifact without running
the shards; see that document's "What remains possible".

### The test binaries are built once

The shards build nothing. The `prism-native-build` job runs
`python3 scripts/run_rust_test_shard.py --build --shard-count 4`: every test
binary of every shard, one package at a time as the shards' commands select
them, then the scale test's second binary, then the server that the load
harness's tests build for themselves. It stops at the first build that fails.
It writes `target/prism-test-binaries.json` (the tree, the checkout's path,
the compiler and the system the binaries were built on, and each command's
binary) and, for each shard, the list of what it does not run: the test
binaries only other shards run, and the scale profile's directory when the
scale test is another shard's. It uploads one
`prism-native-test-binaries-<index>` artifact a shard (how long it is kept is
below): `target/` without what is on that shard's list. Both jobs build with
`CARGO_PROFILE_DEV_DEBUG=line-tables-only`: with full debug information the
test binaries held 41.6 GB, and a panic or a backtrace names its file and
line either way. Each shard downloads and unpacks its artifact and runs with
`--prebuilt --unpacked`, which

- refuses, before anything runs, a record of another tree, path, compiler or
  system, and a record one of whose binaries is missing;
- because of `--unpacked`, checks that every file in the build's profile
  directories (`target/debug`, `target/scale-test`) has the size and the
  time, to the second, that `--build` recorded, and refuses a `target/` that
  anything has written to since; then fetches the dependencies' sources and
  gives those directories, and nothing else under `target/`, one modification
  time, so that cargo finds nothing in them older than a source (a checkout
  made after the build has newer files than an unpacked `target/`, and cargo
  would otherwise build everything again);
- runs the same `cargo test` commands as a shard that builds, so cargo still
  starts each test binary in its package directory, with its own variables
  and the job's;
- sets cargo's compiler wrapper to a script that refuses to compile. A
  command that makes cargo ask for a compile stops the shard at that command,
  and the commands after it are reported as not run.

A build failure is therefore printed once, in the build job, and each shard
then fails in its first step. The binaries hold the checkout's path, so the
build job and the shards run on the same runner image. A test that starts a
build of its own (`build_server` in the load harness's tests) finds it done
only when `TEST_TIME_BUILDS` in the script lists its command: a unit test
reads the commands out of the test sources and fails when one is not listed.

`--build` and `--prebuilt` both refuse a checkout with uncommitted changes to
tracked files. The record names the tree of the commit checked out, so a
build of edited files would be recorded under a tree it was not built from,
and a `--prebuilt` shard would run binaries without the edit. CI's checkouts
are clean; locally, commit the changes or put them aside first.

`--prebuilt` without `--unpacked` gives no file a new time. In the checkout
that ran `--build`, cargo's own comparison of the sources with what it built
stays in force, and what cargo finds stale the wrapper refuses to build: a
source edited and built since, then put back, stops the shard instead of
running the edit's binary. `--unpacked` is for the build's archive, unpacked
once into a new checkout, as CI does. On a `target/` used since the build it
would make whatever was rebuilt there look built from the checkout, to that
run and to every later `cargo` run, which is why it first holds every file to
what `--build` recorded; and it leaves every other directory under `target/`
alone, so a release build of an earlier commit in `target/release` keeps its
age. For the same reason it refuses the record of a build that started with
files of earlier builds in its own directories, which the record says:
`--build` goes on beside such files, but cannot tell them from its own, so
build for unpacking where `target/debug` and `target/scale-test` do not exist
yet, as CI does. It looks at the checkout and at the files once more after
fetching the dependencies' sources, right before it gives the time. `--build`
reads the checkout again when its builds have ended, and writes no record if
it is another commit's by then or has uncommitted changes. A change made and
undone in between is seen by neither: nothing locks a checkout. All of this
looks in `target/debug` and `target/scale-test` of the checkout, so `--build`
and `--prebuilt` refuse, before they start, a cargo that builds elsewhere:
another target directory (`CARGO_TARGET_DIR`, `build.target-dir`), which
cargo's metadata names, and a build target named in `CARGO_BUILD_TARGET`,
which puts the binaries one directory deeper. A build target named in cargo's
configuration files is known to cargo alone: `--build` stops at its first
build, whose binaries are not where it builds, and records nothing; a
`--prebuilt` shard stops at the first command for which cargo starts another
binary than the recorded one, does not say which it started, or asks to
compile. The shard reads that, and a failed test run, from what cargo prints,
so its commands run with `CARGO_TERM_COLOR=never`, `CARGO_TERM_QUIET=false`
and `CARGO_TERM_VERBOSE=false` whatever the caller or cargo's configuration
says.

Re-running a failed shard alone (`gh run rerun <run> --failed`) does not run
the build job again: the shard downloads the archive the run's first attempt
uploaded. A push run on `main` keeps its archives 90 days, as long as the L3
verdict that a tag of its commit promotes, so the release runbook's re-run of
a failed job works for as long as that commit can be released. Every other run
keeps them one day: the four archives hold about 3.5 GB a run. After that the
shard fails in its "Unpack the test binaries into target/" step, with an error
that gives the command to re-run all of the run's jobs
(`gh run rerun <run>`, without `--failed`). A shard never builds for itself.

Measured on 2026-12-22 and 2026-12-23, from each job's start and end: in six runs before
(51091128657 to 51115461368) the four shards took a median of 106.8 minutes
together, and the slowest of them, which is also how long the shards kept a
pull request waiting, 29.2; cargo's builds were 31 to 39 of those minutes a
run. In seven runs of the jobs as they are now (51140067914, 51145217767,
51163161643, 51171150353, 51178475349, 51194042256 and 51206044987) the build
job and the four shards took 69.7 to 85.7 minutes together, 75.8 in the
median, and the slowest job 17.6 to 24.2, 19.4 in the median. The last shard
ended 21.6 to 29.8 minutes after the build job started, 25.2 in the median:
the two slowest runs kept a pull request waiting as long as before. Each
shard's archive is 0.8 to 1.1 GB, downloaded and unpacked in 19 to 79 seconds.

### A failed test is run once more

When a command fails and its test binary ran to its end and listed the tests
that failed, the shard runs each of them again after its last command: alone,
by its exact name, in a new process, for at most the time its whole command
took plus a minute, and no longer than the shard has left. The clock is read
between every two pieces of its output copied to the log, so a retry that
writes faster than it is copied is stopped at its time all the same; what it
had written is copied for five seconds more, and a line counts the bytes that
were not. A retry that is out of time is stopped with its process group and
with every process then found below it in another group; a daemon that has
left the tree by then, as a PostgreSQL started through `pg_ctl` has, stays
until the job ends. A test that then passes is recorded as `FLAKY` in
the log and in the job summary, with its binary and both results, and as a
warning annotation on the run's page, and the shard passes. The first run's
output stays in the log, and the command still counts as failed in the table
and in its `rust-test-shard-duration:` line. A test that fails again, or whose
retry ends without a result, fails the shard.

All of a command's output goes to the log; the script keeps the first 64 MiB
of it to read (`KEPT_BYTES`; the longest in run 51206044987 was 160 KB), so
that what it holds in memory does not grow with what a command writes. A
command that writes more has no result the script reads, and a line in the
log says so: none of its tests is run again, and as a retry it is not a pass.

Nothing is run again when

- the binary's own results are not known: a build failure, a crash, a signal,
  or any output that does not end with libtest's list of failed tests, its
  result line and cargo's `error: test failed` alone;
- more than three tests failed in the shard (`RETRY_LIMIT`), which is a
  change that broke something, not a timing-sensitive test;
- the shard is out of time (`--time-limit-minutes`, set below the job's
  timeout so the log is still uploaded);
- the shard stopped early, or runs under `--dry-run`.

Those failures stand, each with a `NOT RETRIED` line that says why. A retry
writes its gate lines to a file of its own, which is then appended to the
shard's manifest. When the retry passed, a `failed` line the first run wrote
for that test is taken out of the manifest and quoted in the `FLAKY` record,
so the proof reads the retry's lines: a test that executed twice has two
`executed` lines, which the checker counts once and notes.

A shard with a `FLAKY` pass reports success, and so does the run. The run
therefore records its tree's pass marker
([ci-same-tree-skip.md](ci-same-tree-skip.md)), and a later run of the same
tree, the signed squash among them, skips every job: the `FLAKY` record is in
the earlier run only, in that shard's log, summary and annotation. A `FLAKY`
pass can also hide a real fault. The retry runs the test alone, so a test
that fails because of what ran beside it (the order of the tests, state they
share in one process or one database, the load of the other tests) passes
its retry every time. A test that is `FLAKY` run after run is such a fault,
or a timing-sensitive test, and wants an issue either way; the annotations
are there to be seen, and nothing collects them across runs yet.

## Running locally

The public-reader credential tests require PostgreSQL to reject missing or
incorrect passwords for their temporary reader roles. A supplied
`PRISM_TEST_DATABASE_URL` must point to a disposable cluster that enforces
password authentication for those roles; an unrestricted TCP `trust` rule
invalidates these tests. The runner configures this for clusters it creates,
while allowing its bootstrap role to connect without a password for setup.

`test/prism-native-tests.sh` provisions a private PostgreSQL cluster (or uses
`PRISM_TEST_DATABASE_URL`), resolves `PRISM_TEST_PG_BIN_DIR` and `QBITD_BIN`,
and exports the switch once every input a mode needs is present, so a local
run is as non-vacuous as CI:

| invocation | what runs | required mode |
| --- | --- | --- |
| `make test-prism-postgres` (`test/prism-native-tests.sh`) | the whole workspace, the four explicit `--ignored` targets, then the manifest check | when `qbitd` and the PostgreSQL server tools are found; otherwise the manifest is printed and the run says which input is missing |
| `make test-prism-regtest` (`... live`) | `live_regtest` | always (the mode refuses to start without `qbitd`) |
| `make test-prism-public-read-replica` (`... replica`) | `postgres_failover` | always |
| `test/prism-native-tests.sh cargo-args <args>` | the `cargo test` you name | always |

Without the script, a bare `cargo test --workspace --all-targets` prints one
skip line per gated test and passes. Set `PRISM_TEST_REQUIRE_INTEGRATION=1`
to turn those skips into failures, for example to prove that a test really
depends on its input.

## Adding a gated test

1. Take the input through the gate at the top of the test body, or in the
   fixture helper the body calls first:

   ```rust
   use qbit_prism_test_gate as gate;

   #[tokio::test]
   async fn my_ledger_contract() -> anyhow::Result<()> {
       let Some(url) = gate::database_url(gate::site!())? else {
           return Ok(());
       };
       // ...
   }
   ```

   `gate::pg_bin_dir`, `gate::qbitd_and_database_url` and the general
   `gate::inputs(site, &[Input::...])` cover the other inputs;
   `gate::required_database_url` is for explicitly selected `#[ignore]` tests.
   Tests that return `()` call `.expect("integration gate")` instead of `?`.
2. Never read the variables directly. `scripts/check_gate_env_reads.py`, run
   in the lint job, fails on any Rust source line outside the gate crate that
   holds one of the variable names as a string literal.
3. Add the test's id to `test/prism-gated-tests.txt`, keeping the file
   sorted. The id is what the gate writes; the easiest way to get it is to
   run the test with `PRISM_TEST_GATE_MANIFEST` set and copy the line. A
   gated test that runs without being listed fails the native job, so the
   list cannot silently drift.
4. If the test lives under `crates/qbit-prism`, nothing else changes: the
   native job runs the whole workspace, and the crate already has the gate
   as a dev-dependency.
5. Renaming or removing a gated test means changing the list too.

## Related

- [prism-deleted-test-map.md](prism-deleted-test-map.md): every 2.x.x test
  file absent on 3.x.x, with its native replacement or the issue that closes
  the gap.
- `crates/qbit-prism-test-gate/src/lib.rs`: the gate, its decision table and
  its unit tests; `crates/qbit-prism-test-gate/tests/process.rs` drives the
  runtime path through a child process.
