# PRISM end-to-end and load CI lanes (#487)

This page covers each CI lane that runs PRISM end to end or under load. For
each lane it says what the lane proves and what it does not. It also covers
how to dispatch a run, how to read its summary, where the evidence is kept and
how to reproduce a run locally. #487 plans the lanes L0 to L6. This page is
updated as each lane lands (#546). A lane that has not landed has a short
section marked **not yet running**, which names the issue that owns it.

The checked list of scenarios is `test/e2e-scenarios.toml`. For each scenario
it gives the lane that runs it, the issue that owns it, its pass criteria and
whether it runs today. `scripts/check_e2e_scenarios.py` holds that list to
what the workflows run. The manifest names lanes by trigger (`pr`, `nightly`,
`dispatch`, `weekly`, `L6`) rather than by #487's numbers:

| #487 lane | Where it runs today | Manifest lane | Status |
|---|---|---|---|
| L0 existing CI | `ci.yml`, every PR and every push to `main`, `1.x.x`, `2.x.x`, `3.x.x` | `pr` | running, required |
| L1 E2E smoke | `ci.yml`'s `prism-native-postgres` shards | `pr` | running, required |
| L2 nightly load | `prism-load-nightly.yml`: `run`, `bridging`, `live-nightly`, `stratum-fuzz`, `evidence` | `nightly`, `dispatch` | running; trend rows and a report-only regression rule with provisional thresholds (#551); repeats not yet (#549) |
| L3 production-window matrix | `prism-load-l3.yml`: `l3-full` on the version bump, the `release-candidate` label, a `v*` tag and dispatch; `l3-reduced` weekly | `L3` (and `dispatch` for the presets) | running on pull requests and tags; dispatch and the weekly run need the file on `main` |
| L4 real-node scenarios | `live-nightly` variants and the Sunday `live-weekly` job | `nightly` (and weekly, below) | running; the 2,000-wallet case **not yet** (#604, #622) |
| L5 soak and chaos | the Saturday soak (#575) is not L5 | `weekly` | **not yet running** (#556) |
| L6 shipped images | `prism-load-nightly.yml`'s `shipped-images` job | `L6` | running |
| 3.1 dual writer | `ci.yml`'s `prism-dual-writer` job (fast lane); `prism-load-nightly.yml`'s `dual-writer-nightly` job (full matrix) | `pr`, `nightly` | running; the fast lane is required |

A GitHub schedule runs only from the default branch's copy of a workflow, and
only a workflow whose file is on that branch can be dispatched. So each change
to a lane lands on `3.x.x` first and is then mirrored to `main`. The schedules
build and test `3.x.x`. None of the lanes in `prism-load-nightly.yml` or
`prism-load-l3.yml` is a required check.

## Runners

The jobs below run on the organization's self-hosted runners
(`runs-on: [self-hosted, linux, x64, qbit-trusted-ci]`). Every other job runs
where it always has.

| Key | `ci.yml` job | Its runner when sent back |
|---|---|---|
| `ci-python-tests` | `python-tests` (4 shards) | `blacksmith-2vcpu-ubuntu-2404`; `ubuntu-24.04` under a pass-marker skip, either way |
| `ci-rust-tests` | `rust-tests` | `blacksmith-2vcpu-ubuntu-2404` |
| `ci-rust-fmt` | `rust-fmt` | `blacksmith-2vcpu-ubuntu-2404` |
| `ci-rust-clippy` | `rust-clippy` | `blacksmith-2vcpu-ubuntu-2404` |
| `ci-cargo-deny` | `cargo-deny` | `blacksmith-2vcpu-ubuntu-2404` |
| `ci-dockerfile-lint` | `dockerfile-lint` | `blacksmith-2vcpu-ubuntu-2404` |
| `ci-deleted-test-map-owner-issues` | `deleted-test-map-owner-issues` | `blacksmith-2vcpu-ubuntu-2404` |
| `ci-ckpool-rejects-observability` | `ckpool-rejects-observability` | `blacksmith-2vcpu-ubuntu-2404` |
| `ci-docker-builds` | `docker-builds` | `blacksmith-2vcpu-ubuntu-2404` |
| `ci-prism-native-postgres` | `prism-native-postgres` (4 shards) | `blacksmith-2vcpu-ubuntu-2404`; `ubuntu-24.04` under a pass-marker skip, either way |
| `ci-checks` | `checks` (the required "Lint, compile, and test") | `blacksmith-2vcpu-ubuntu-2404` |
| `ci-prism-integration-proof` | `prism-integration-proof` | `blacksmith-2vcpu-ubuntu-2404` |

| Key | Load workflow job | Its runner when sent back |
|---|---|---|
| `prism-load-l3-changes` | `prism-load-l3.yml`: `changes` | `blacksmith-2vcpu-ubuntu-2404` |
| `prism-load-nightly-changes` | `prism-load-nightly.yml`: `changes` (L6's path filter) | `blacksmith-2vcpu-ubuntu-2404` |
| `prism-load-nightly-plan` | `prism-load-nightly.yml`: `plan` | `blacksmith-2vcpu-ubuntu-2404` |
| `prism-load-nightly-evidence-preview` | `prism-load-nightly.yml`: `evidence-preview` | `blacksmith-2vcpu-ubuntu-2404` |
| `prism-load-nightly-stratum-fuzz` | `prism-load-nightly.yml`: `stratum-fuzz` | `blacksmith-8vcpu-ubuntu-2404` |

The load workflows' scheduled runs, and a dispatch without `--ref`, read the
workflow file on `main`, so those runs use the self-hosted runners only once
`3.x.x` is released to `main`.

A job may wait for a self-hosted runner. `checks` and
`prism-integration-proof` start only once the jobs they need have finished,
and each load workflow's `changes` and the nightly's `plan` decide what their
run does, so their wait adds to a run's wall-clock time. So does the
`prism-native-postgres` shards' wait: the slowest shard sets that time.

Not moved: the pass-marker jobs (they decide whether a run skips, or record
its result); `prism-dual-writer` and the nightly's live and dual-writer jobs
(they run on 8 vCPU runners, because their failover bounds measure the pair
under test and not two starved cores; `live-nightly` also mounts with
`fuse2fs`, and there is no `/dev/fuse` there; and none of them has been tried
there the way `prism-native-postgres` runs, below); `qbit-runtime-image` and
L6 (a cold `qbitd` source build at `-j"$(nproc)"`); `lint-compile-compose`
(its single-threaded PromQL check takes about twice as long there); the load
lanes, which measure their runner class; L3's `plan` (it looks the pass
marker up), and its `collate` and `promote`, which run only with the suite or
for a tag and have not been run on the self-hosted runners; and every job with
write access or a `pull_request_target` trigger.

A listed job uses the self-hosted runners only for a `push`, `schedule`,
`workflow_dispatch` or `merge_group` event, or a pull request from a branch of
this repository; a fork's pull request and every other event use the runner
in the table. A fork can edit that in its own pull request, so what keeps fork
code off the self-hosted runners is the repository setting that makes a
fork's pull request wait for approval.

**Sending jobs back.** Set the variable `CI_POOL_OFF` (for this repository, or
for the organization; a repository variable wins over an organization
variable of the same name) to `all`, or to a comma-separated list of keys with
no spaces. A key matches only whole; any other value changes nothing.

```sh
gh variable set CI_POOL_OFF --repo Qbit-Org/qbit-mining-bootstrap --body 'ci-rust-tests,ci-docker-builds'
gh variable set CI_POOL_OFF --repo Qbit-Org/qbit-mining-bootstrap --body all
gh variable delete CI_POOL_OFF --repo Qbit-Org/qbit-mining-bootstrap
```

A run reads the variable when it starts. A job already waiting for a
self-hosted runner keeps waiting: cancel that run and run it again.

**What differs there.** Each job gets a fresh Ubuntu 26.04 container with its
own Docker daemon (Compose and Buildx included) and runs its steps as root,
with no sudo or systemd. Its image is not GitHub's or Blacksmith's: Python
3.14 is `python3`, coreutils are uutils, and there is no rustup, which
`.github/actions/rust-toolchain` installs there (a pinned `rustup-init`). A
job sees every core of its machine while other jobs run beside it, so
`.github/actions/pool-runner` caps Cargo's build jobs, Rust's test threads,
Python's `os.cpu_count()` and `nproc` at 8 there, and `docker-builds` uses a
standard Buildx builder held to 8 CPUs, with no layer cache, instead of
Blacksmith's. `stratum-fuzz` builds its targets with at most 8 Cargo jobs
there, and keeps its corpus in GitHub's Actions cache rather than
Blacksmith's, so its first night there starts from the checked-in seeds. It
uses the runner actions of the `ref` it fuzzes, so a dispatch of a `ref` from
before #928 fails there: send the job back for such a run.

`prism-native-postgres` runs differently there in four ways (#948):

- Its tests run as an unprivileged user, `runner`, because `initdb`, `pg_ctl`
  and `postgres` refuse root. `.github/scripts/run-as-test-user.sh` creates
  the user and gives it the checkout, Cargo's and rustup's homes and the gate
  manifest.
- `postgresql-16` comes from PostgreSQL's own apt repository, because Ubuntu
  26.04 does not carry it. `.github/scripts/prepare-postgresql-16.sh` adds the
  repository (key `.github/apt/apt.postgresql.org.asc`) and lets in
  PostgreSQL's message catalogs, which a minimized Ubuntu leaves out and a
  test of a German server needs. Blacksmith's image takes `postgresql-16` from
  the same repository.
- `/tmp`, where the tests keep `qbitd`'s data and their disposable clusters,
  is a tmpfs of at most 8 GB, because a slower runner's disk can stall long
  enough to fail a test. The tests used at most 2.1 GB of it.
- Rust's test threads stay at 2, as on Blacksmith's 2 vCPU runners, because
  `pool-runner`'s 8 are more than `ledger_postgres`, `share_archive` and the
  lib suite take against one PostgreSQL server.

## L0: existing CI

**Runs:** `ci.yml` on every PR, as its merge result, and on pushes to the
long-lived branches (`main`, `1.x.x`, `2.x.x`, `3.x.x`); a push to a feature
branch with no PR runs nothing. The jobs are lint and compile, Python
unit tests in four shards (including `tests/test_check_e2e_scenarios.py`),
`cargo test`, and the four required `prism-native-postgres` shards against a
`postgres:16` service and the pinned regtest `qbitd`. The
`prism-integration-proof` job uses `scripts/check_gate_manifest.py` to show
that every id in `test/prism-gated-tests.txt` ran and did not skip
([prism-integration-test-gate.md](prism-integration-test-gate.md)).

**Proves:** the unit, component and contract tests, and the `live_regtest`
baseline on a real node: two frontends mining, failover, audit and a reorg;
CTV maturity; CPFP recovery. No gated test can skip silently.

**Does not prove:** anything about rate, latency or memory at scale. The
shards run their tests two at a time and the builds are debug.

## L1: end-to-end smoke

**Runs:** gated tests inside the same required shards (#487 decision 2):

- `qbit-prism-load::load_smoke` runs the `pr-smoke` preset: a debug frontend
  with 100 sessions over 20 addresses, 3 tips and 30 s of churn.
- `qbit-prism-load::real_node` runs `real-node-smoke` against a ramped real
  regtest node.
- `qbit-prism-load::ctv_settlement` runs the harness with `--ctv-settlement`
  (#548): 400 addresses overflow the direct-output cap, so the landed block
  pays 12 directly and the rest through one CTV fanout chunk, counted in the
  side report's `settlement` block.
- `live_regtest::weighted_recipients_tests::real_weighted_recipients_pay_exact_pplns_outputs_through_fanout_spend`
  is #524's wallets, mined through to spent outputs.

**Proves:** the harness still drives the server end to end on every change.
Every session gets work on every tip. The ledger reconciles exactly with what
the clients were acknowledged, against both the fake node and a real node. The
weighted payouts are paid and spent on chain.

**Does not prove:** throughput or latency budgets. The build is debug, other
tests run beside these, and the gates are about correctness, not speed.

## L2: nightly load

**Runs:** `prism-load-nightly.yml` at 02:17 UTC every night. It also runs on
dispatch, and on a PR when a maintainer applies the `run-load` label (#549);
the label runs against the PR's merge result, on `pull_request`. It has these
parts:

- `run`: every preset whose `schedule` is `nightly`
  (`scripts/prism_load_matrix.py nightly`). Each preset runs in its own job on
  the runner it names (8 vCPU today), from release binaries that one `build`
  job made at a commit pinned by the `plan` job. The presets are the D1 20k
  fixture with and without 500 addresses, #473's 400k one-frontend cell,
  #275's tip delivery, the `mainnet-shape-130/650-addresses` shapes, rental
  churn, and the bridging pair `short-plan-{fake,real}-node`.
- `bridging`: the bridging pair again, both on one runner, with the
  real-minus-fake row ([below](#bridging-lane-552)).
- `live-nightly`: the opt-in `#[ignore]` real-node variants listed in
  `test/prism-nightly-gated-tests.txt`. They are the qbitd `-reindex` crash,
  the 130-payee weighted recipients, the dense-cadence soak, a full PostgreSQL
  disk, wall-clock jumps, the soak smoke and #553's short set of chain events
  under 2,000 Stratum sessions (L4, below). The job uses the same gate
  manifest check to show each one ran.
- `stratum-fuzz`: the cargo-fuzz Stratum targets for 20 minutes, gated on no
  crash ([prism-stratum-fuzzing.md](prism-stratum-fuzzing.md)).
- `guard` and `report`: a night on which `3.x.x` has not moved is cancelled,
  never passed. A failed scheduled run opens or comments on the one
  `prism-load-nightly-failure` issue.
- `evidence` (scheduled runs only) and `evidence-preview` (a `run-load` PR or
  a dispatch, read-only): the trend rows, the regression rule and evidence
  promotion ([below](#trend-regression-rule-and-evidence-promotion-551)).

**Proves:** each preset completes, reconciles exactly, loses no acknowledged
share and has no durability finding. It has zero shortfall in each gated
phase, and meets any tip-delivery budget or #473 D1 rule the preset sets. All
of this is on one named runner class, on one commit.

**Does not prove:**

- **A regression, as a gate.** The regression rule (#551) compares each
  number with its trailing baseline and files one tracking issue, but it is
  report-only and its thresholds are provisional until #542's measured
  variance is checked in. Each preset still runs once a night; the repeats
  are #549.
- **A D1 verdict** (#487 decision 5). The rates hold only on the runner class
  they ran on, and CI runners are not the rehearsal host (#477).

### Bridging lane (#552)

**Runs:** the `bridging` job, on the nightly schedule, on the `run-load`
label, and on dispatch with `bridging: true`. It runs `short-plan-fake-node`
and `short-plan-real-node` one after the other on one 8 vCPU runner, through
`prism-load-run.sh`. The order alternates with the run number, and the row
records it. The two presets differ only in `--node`: `--plan short`, 2
frontends, 100 sessions, a 20k window at 50 shares/s and 3 external tips.
The matrix still runs each half on its own VM as well.
`scripts/prism_load_bridge.py` then writes `bridge-row.json` (schema
`qbit.prism.load-bridge.v1`) and a table in the job summary. Each row is real
minus fake:

- `client_ack_latency` p50 and p99, per phase;
- time to usable work: the slowest session's time on each external tip, p50
  and max over the tips;
- peak RSS (`VmHWM`) of each frontend and of the frontends summed;
- the pool node's `submitblock` and `getblocktemplate` latency through the
  harness's relay, and the pool qbitd's peak RSS. These exist only on the
  real node. The fake side and the difference read `unknown`, never 0.

A figure either side could not measure is `unknown`, and a footnote gives the
reason. If either side failed its harness or its gate, the row is marked
**Not trusted** and says why, and the job fails once the row and the artifact
`prism-load-bridging` are written.

**Proves:** what the real node costs on this runner class, at this commit,
for this plan, without the VM-to-VM spread that separate jobs include.

**Does not prove:** a D1 verdict or a D1 rate (#487 decisions 1 and 5).
The plan runs at 50 shares/s. Each run is one sample, so a single night's
difference carries the run-to-run noise, which #542 measures.

### Trend, regression rule and evidence promotion (#551)

**Runs:** the `evidence` job, on every scheduled run of
`prism-load-nightly.yml` (the nightly, the Sunday weekly run and the Saturday
soak). It is the only job in the workflow with `contents: write` (with
`issues: write` and `actions: read`). A `run-load` PR and a dispatch get
`evidence-preview` instead, with a read-only token. It applies the same rule
to its own rows against the recorded trend and writes only to the job
summary. Both jobs call `.github/actions/prism-load-evidence`, which the L3
tag-push job will call too once #550's tag hook lands (after #608).

**Trend rows.** Each preset job builds its row on every event with
`scripts/prism_load_trend.py row` and uploads it as the artifact
`prism-load-trend-<preset>` (7 days). Only `evidence` records rows. A row is
one JSON object, schema `qbit.prism.load-trend-row.v1`:

| Field | What |
|---|---|
| `kind` | `preset` (a preset run), `missing` (a planned preset whose job, at its latest attempt, left no row), `job` (a non-preset job's outcome: `bridging` as L2, `live-nightly` and `live-weekly` as L4, `stratum-fuzz` as `fuzz`, `shipped-images` as L6), or `promotion` (an asset promoted after its row was written) |
| `run_id`, `run_attempt`, `run_url`, `event`, `ref`, `commit`, `recorded_at` | the run, the commit its job checked out, and when the row was built (UTC) |
| `lane`, `preset`, `preset_sha256` | L2 for the nightly presets, `weekly` for the Saturday soak (#575, not L5); the preset file's hash, so a changed preset starts a new series |
| `runner_class`, `host` | the runner label and `host.json`'s CPU, memory, kernel, filesystem, write cache and FUA |
| `fsync` | `pg_test_fsync`'s fdatasync ops/s and µs/op, and its band |
| `outcome` | the harness and gate exit codes, `pass`, `fail` or `no verdict`, and the build provenance |
| `headline` | per phase: achieved rate, client ACK p50/p99 (ms, client clock), server ACK mean and bucketed p99 (ms, receipt to response write, including the share append), ORDER_LOCK max and mean waiters, peak frontend RSS (MiB), shortfall, refused valid shares, missing shares; per run: tip-to-last-notify p99 (ms) and durability findings |
| `artifact`, `promotion`, `asset_url` | the run's artifact (name, ID, URL), and its release asset once promoted |

A number the run did not measure is `null`, never 0. A row of another schema
is skipped by every reader, not guessed at.

**The branch.** `ci-evidence` is an orphan branch holding
`trend/<lane>/YYYY-MM.jsonl` (the month of `recorded_at`) and a README. It is
append-only: rows are added, never edited, and a push is never forced. The
first write creates it. `scripts/prism_load_trend.py append` refuses any row
whose event is not `schedule`, or a `push` of a `refs/tags/v*` tag. The
action refuses to write from any other event too. Each attempt fetches the
tip and skips rows already there. The identity is kind, run, attempt and
preset; for a job row it is job, attempt, outcome and commit (each job exports the attempt it ran in). It then commits on top
and pushes, and retries a rejected or unconfirmed push from a fresh fetch, up
to 5 attempts in 300 s. So the nightly and the soak writing at once lose no
row, and a re-run never duplicates one.

**Promotion.** Bundles that must outlive the 90-day artifacts become release
assets:

- the Saturday soak's (`weekly`) bundle, and any L5 run's, always;
- an L2 run's bundle when it is flagged, meaning the rule found a regressed
  number or the gate failed;
- a tag's full-suite bundles (L3), all of them, once the tag hook lands.

Monthly bundles go to the rolling `ci-evidence/YYYY-MM` pre-release, which
is created when missing and never marked latest. A tag's bundles go to that
tag's release. An asset is the run's artifact, fetched by its exact ID and
tarred as `<lane>-<preset>-run<id>-attempt<n>.tar.gz`, so `--clobber` only
ever replaces the same bundle on a retry. The row records the asset URL read
back from the release. A promotion that fails is recorded as `failed` in the
row, and the job fails. A re-run that later promotes it adds a `promotion`
row. To keep a run cited in an issue or a doc, a maintainer runs
`scripts/prism_load_trend.py cite --artifact-id N --lane L2 --preset NAME
--repository Qbit-Org/qbit-mining-bootstrap [--append]`.

**The regression rule** (`scripts/prism_load_regress.py`) is **report-only**.
Its thresholds live in `test/prism-load-regression.toml`, which is marked
`provisional`.

- **Series.** A series is one lane (L2 today), preset and preset sha256,
  runner class and fsync band (`fast` under 1,000 µs/op, `medium` under
  4,000, `slow` above). Only runs whose harness exited 0 count, each at its
  latest attempt.
- **Limit.** A number regresses when it is worse than the median of the last
  14 such runs (at least 5) by more than
  `max(k × spread, min_relative_change × |median|, min_absolute_change)`,
  with `k = 3` and per-number floors.
- **Spread.** The spread is #542's measured coefficient of variation over
  every run (`all.cv` in `scripts/prism_load_probe.py variance`'s document,
  schema `qbit.prism.runner-probe-variance.v1`). It is read from the group
  for the run's own #542 fsync band, or else the class's all-band group, when
  that document is checked in as `test/prism-load-variance.json`. Otherwise
  it is the baseline's scaled MAD, which is provisional.
- **Where #542 does not apply.** #542 measures the rate, the client ACK
  p50/p99 and the tip-to-last-notify p99, so the server ACK, lock waiters
  and RSS stay provisional. A variance document of another schema or version
  is refused by name. When #542's VM-to-VM spread is over 2× its run-to-run
  spread, the summary points at #511's same-VM A/B instead.
- **Commit range.** A regressed number is reported with the range from the
  last good run's commit to the first bad run's. Flagged runs stay out of
  later baselines, so a lasting regression keeps its range. After 14 flagged
  runs in a row, the new level is taken as accepted.
- **Unknowns.** An unmeasured number, a run with no fsync cost, a short
  series, a harness exit other than 0 and a planned preset with no row each
  read **unknown** or **not evaluated**, with the reason, never as within.
- **Where it reports.** The verdict goes to the job summary and the artifact
  `prism-load-regression-verdict` (90 days). On a regression, `evidence`
  opens or updates the one `prism-load-regression` issue. Its body is the
  latest flagged run's table, with the commit range and both runs' numbers
  side by side, and each flagged run adds a comment. It never pages and
  never blocks a merge.

**Proves:** every scheduled run since #551 has trend rows, and PR and
dispatch runs record nothing. It also shows whether a number moved beyond
the (provisional) noise allowance of its own series, and between which
commits.

**Does not prove:** a D1 verdict (decision 5), or a regression gate. The rule
never fails a job. Its thresholds stay provisional until #542's measured
document is checked in and `provisional` is set to false.

### Runner classes and noise floor (#541, #542)

`.github/workflows/prism-load-runner-probe.yml` (#541) is dispatch-only. It
measures the Blacksmith classes: `pg_test_fsync` where the clusters live, the
build, seeding and run times, peak host memory, shortfall, and the
tip-to-last-notify p99. It runs `short-plan-20k-window-1fe` and
`throughput-20k-window-1fe` on each class, and its collate job writes one
table (artifact `prism-probe-table`).

**Not yet running; owner #542:** at least 10 repeats per class for the
run-to-run and VM-to-VM spread, and the runner class chosen for each lane.

## L3: production-window matrix

**Runs:** `prism-load-l3.yml` (#550). The suites are checked in at
`crates/qbit-prism-load/presets/suites.toml`, separate from each preset's
`schedule`, so a preset can be nightly and in L3 at once:

| Suite | Presets | Repeats | Runner | When |
|---|---|---|---|---|
| `l3-full` | #447's matrix as #473 ran it: 200k fe1, 400k fe1/2/4 async, 400k fe2 sync, `throughput-400k-window-2fe-async-3-blocks`, `dense-cadence-400k-window-{1,2}fe-async`, 500k fe1/2/4 | 3 (33 jobs) | 32 vCPU | the version-bump PR, `release-candidate`, a `v*` tag, dispatch |
| `l3-reduced` | 400k at 1, 2 and 4 frontends, async; `session-point-{5000,10000}-sessions-400k-2fe-async` (#555); `mainnet-shape-{130,650,2600}-addresses` and `rental-churn-bursts-and-storms` (#521); `mainnet-shape-2600-addresses` report-only (#695) | 1 (9 jobs) | 32 vCPU | Monday 06:13 UTC on `3.x.x`, dispatch |

The runner is the 32 vCPU class until #542 picks one per lane. The triggers:

- **The version bump:** a PR into `3.x.x` or `main` that changes `VERSION`,
  from this repository, on every push. The `changes` job checks the PR's file
  list. A trigger-level `paths` filter would also swallow the label event. A
  push whose tree already passed the full suite in that PR (the maintainer's
  signed squash) skips the build, the presets and the collation when a tag
  would promote that passing run ([ci-same-tree-skip.md](ci-same-tree-skip.md)).
- **`release-candidate`:** a maintainer applying the label to a PR into
  `3.x.x` or `main`, including a fork's. As with `run-load`, only the
  `labeled` event starts it.
- **A `v*` tag**, on either line. The tag first looks for the newest finished
  same-repository PR run of `l3-full` whose verdict is complete for the tagged
  commit's tree (`git rev-parse HEAD^{tree}`, recorded by the plan job). If it
  finds one, it promotes it: it carries that run's tables and verdict, links
  the run, and fails if that run failed. Otherwise it runs the full suite
  (`scripts/prism_l3_promote.py`). A lookup that fails reruns the suite. A
  tag reads the workflow file at the tagged commit, so a tag cut before this
  file reached its line starts nothing.
- **Dispatch:** `suite` and `ref`, or `tag_dry_run`, which acts as a tag push
  on `ref` without pushing a tag. Like every dispatch, it needs the file on
  `main`.
- **Weekly:** `l3-reduced` on `3.x.x`. Like every schedule it runs from
  `main`'s copy of the file.

The workflow follows L2's pattern. The plan job pins one commit. One job
builds the release binaries once. Each preset repeat runs in its own job,
through `prism-load-run.sh` and held to its preset's gates, with at most eight
jobs at once. Then the `collate` job runs `qbit-prism-load-compare --collate`
(#511's summarizer) and writes #473's document tables to the job summary.
They have one table per D1 phase, with a row per preset: its sessions,
window, frontends, replication and plan, then #511's cells (n, target,
achieved, shortfall, refused valid shares, unanswered submits, ACK p50 and
p99 against the limit, `ORDER_LOCK` waiters, the D1 verdict). A table of each
preset's own gates follows. The job also writes a verdict:

- `complete`: every planned run reached its gate;
- `passed`: every gated run passed it, and every report-only run held every
  check but its capacity budgets and the commit deadline's refusals in a
  phase short of its rate (#847).

Every run is gated unless its suite lists the preset in `report_only` (see
below). `verdict.json` carries, per run, `gated`, `holds_suite` and
`refusals_set_aside` (#847), and `gated_runs`, the count of gated runs,
beside `planned`, `reached_gate` and `passed_gate`, which count every run. A
plan entry without `gated` is gated, so plans and verdicts written before
#695 read unchanged; a plan that gates no run, or gates some repeats of a
preset and not others, is refused. A tag promotes only a verdict whose
`gated_runs` equals `planned`. A planned run whose job left no artifact,
whose report names another commit, or which ran a preset file other than the
checked-in one is listed and fails the suite.
It is never dropped. A failed build lists every run as never run
and writes no verdict. Concurrency is per PR and label (a new push cancels
the older push's run), per tag, and one group for the weekly run. The
workflow is never a required check. Cost: `l3-full` is about 660 runner-minutes
(about $42) a release candidate, and `l3-reduced` about 200 runner-minutes
(about $13) a week.

**Proves:** on one commit and one runner class, #447's production-window
cells, including the found-block path at 400k and dense cadence, complete,
reconcile exactly, lose no acknowledged share and hold their gates, with
three repeats for each cell. Its correctness rows count toward #291. A tag
has L3 evidence for exactly its tree.

**Does not prove:**

- **A D1 verdict** (#487 decision 5). The D1 column applies #473's rule on
  the CI runner class, not on the rehearsal host.
- **A regression.** Nothing compares against a baseline. The A/B release
  benchmark on the reference host (#511, [prism-release-benchmark.md](prism-release-benchmark.md))
  and #551's trend do that.
- **#473's flush and build controls** and the 20k dense attempt (exit 6):
  they are not presets.

**Capacity-envelope points (#555).** `l3-reduced` also runs the 5,000 and
10,000 session points. They are `throughput-400k-window-2fe-async` (400k
window, 2 async frontends, the D1 plan) at 5,000 and 10,000 sessions, with
admission sessions per frontend + 16 as the 2,000-session cell ran it. The
10,000 point's D1 `burst` phase, 2,000 shares/s for 60 s, is the burst
variant. #521's mainnet shapes and rental churn run beside them (decision
11). These are capacity-envelope evidence, never D1 verdicts (decision 5):
their rows carry no D1 verdict, and they gate reconciliation and a
`steady_state` that places every offer. The 10,000-recipient point has no
preset yet; the harness has had CTV fanout settlement since #548
(`--ctv-settlement`, #644), so it can now be written. The 50,000-recipient
follow-up runs only if the 10,000-recipient point costs more than 25% more
per recipient than the same preset at 1,000 recipients (one fanout chunk),
on the same runner class in the same week. The cost is measured as window
rebuild (the tip-to-last-notify p99) or payout revision (a landing to every
session holding the new revision's work, median over landings). The trigger
is evaluated once that point runs.

**Report-only points (#695).** A suite may list some of its presets in
`report_only`; `l3-reduced` lists one, `mainnet-shape-2600-addresses`, #521's
20x growth shape. It runs past the share append's `ORDER_LOCK` ceiling on one
primary: about 420 of its 1,000 shares/s mean in `steady_state`, and a
tip-to-last-notify p99 above its 5 s budget, in every weekly run from
2026-10-26. That is a capacity limit to record (#695, #291), not a regression,
and gating the suite on it turned every weekly run red, so a new failure
could not show. As a capacity-envelope point it is measured, not a verdict
(#555 decision 5):

- It still runs every week, through `prism-load-run.sh`, held to its own
  gates. Its matrix entry carries `gated: false`, and only its "Run and gate
  the preset" step is `continue-on-error`. A gate verdict of fail (gate exit
  1) on a run the harness completed and reconciled (exit 0) leaves the step
  red, a `::warning::` and a summary line saying it is not gated, and the job
  green. Any other failure of the step (a harness exit other than 0, or a
  gate with no verdict) fails the job through the next step, and a failed
  checkout, install, download or upload, or a timeout, fails it as before.
- **What it exempts:** its capacity budgets: shortfall, and every latency
  budget the preset sets (tip-to-last-notify p99 and median, churn tip
  delivery, new sessions' first job). #695's misses are the `warm_up` and
  `steady_state` shortfall and the tip-to-last-notify p99. The collation
  re-evaluates the run with those budgets opened (shortfall unbounded, a set
  latency budget infinite) and every other budget as the preset has it,
  except that it judges refused valid shares itself (see the #847 bullet
  below); a budget added to the gate later is not opened until it is
  listed, so it gates report-only runs by default.
- **What it does not exempt:** everything else. The run must reach its gate
  (an artifact of this build's run of this preset, from a clean tree, and a
  gate exit of 0 or 1), and the harness must exit 0 (completed, reconciled
  exactly). No durability finding, every gated phase ran, every tip measured
  (a tip some session never got work on still fails), unanswered submits
  within the preset's budget, and refused valid shares within it but for
  the commit deadline's under overload (below). A report-only
  run that loses or double-counts an acknowledged share, aborts, skips a
  phase or leaves no report fails the suite like any other.
- **Refused valid shares and unanswered submits (#847).** A report-only
  preset must budget both: the matrix and the collation refuse one whose
  `max_rejected_valid_shares` or `max_unanswered_submits` is null, since its
  run would otherwise be gated on neither. The 20x shape budgets both at 0.
  Unanswered submits were 0 in every run of it so far (#695's two dispatches
  of 2026-10-06 and the weekly runs of 10-26, 11-02 and 11-09). Refused valid
  shares in its gated phases (`warm_up`, `steady_state`, `reconnect`) were
  not: 34,670 and 2 in the two 10-06 dispatches, 11,513 on 10-26, then 0 on
  11-02 and 11-09. On 10-26 every one was the server's answer when a share's
  commit deadline passes before COMMIT (`ledger-confirmation-failed`, `share
  was not confirmed by the database`; the frontends logged `share commit
  deadline passed before COMMIT was sent` for each, bar three lock
  timeouts), which is how an append past its capacity sheds load. So the
  collation sets aside exactly that answer, in a report-only run only, and
  only in a phase whose shortfall exceeds the preset's budget, the evidence
  that the phase ran past its capacity. It holds every other refused valid
  share in a gated phase to the preset's budget: that answer in a phase that
  kept its rate, `current chain state is unavailable` (the #716/#779 class),
  `share outcome is not yet known`, `share was not committed because its
  commit gate closed`, and any refusal the phase counts that its rejection
  table does not explain. A phase that reports no shortfall, refusal count
  or rejection table fails. The commit gate's
  answer can also be a deadline (at a tip-change lease's hook), but it is
  the answer to a refusal with no recorded cause too, and the 20x shape gave
  it only twice, on 10-06, so it stays gated: a deep-overload week that
  produces it fails the suite and is read, not hidden.
- **What that set-aside cannot see.** The server sends the same answer for
  any failed ledger write, and the client cannot tell a deadline's from
  another's, so a ledger failure in a phase that is also short of its rate
  is not gated on this point. The first 10-06 dispatch is the example: most
  of its refusals were the payout-revision fence answered as a ledger
  failure (#675, fixed by #698), in phases that were short of their rate. A
  distinct server answer for the commit deadline would close this. Among
  the gated presets in the same suite, only the three 400k points budget
  refused valid shares (at 0, in `steady_state`); the other mainnet shapes,
  the session points and the rental churn preset leave them unbudgeted, as
  they did before #695. The set-aside refusals stay in the phase tables
  and, against the preset's own budget of 0, in the gates table and the
  run's `gate.md`. The collation's report-only line and its PASS verdict
  say how many were set aside, and `verdict.json` carries the count per run
  as `refusals_set_aside`. The shortfall is evidence of overload, not proof:
  a ledger failure that holds sessions until the deadline also makes one.
- The collation keeps it in every table, its preset cell, its runs-table
  gate and its D1 column labelled `report-only, not gated`, its shortfall in
  the phase tables and its failed checks in the gates table. A line above the
  tables names it and counts its runs that reached their gate, held every
  check but their capacity budgets, and passed their own gates. Its D1 cell
  keeps its own text behind the label. It is never shown as a pass.
- Run on its own (the nightly workflow's dispatch, or any selection other
  than a suite), it carries no `gated` and its gates fail the run as before.
- Every other preset in both suites gates. A suite must keep at least one
  gated preset, and `report_only` may name only the suite's own presets,
  never a soak preset (whose own gates the collation cannot repeat), a D1
  cell, or a preset with no budget for refused valid shares or unanswered
  submits. `l3-full`, the suite a tag runs or promotes, takes no
  `report_only`.

The `continue-on-error` is the workflow's, so the weekly run, which reads
`main`'s copy of the file, applies it only once the change reaches `main`.
Until then the `collate` job passes on a weekly run whose 20x job fails its
budgets, but the run's overall conclusion stays failed.

## L4: real-node scenarios

**Runs today:**

- the nightly `live-nightly` variants above;
- the Sunday 03:43 UTC `live-weekly` job, which runs
  `test/prism-weekly-gated-tests.txt` in release mode: #545's 2.x.x migration
  lifecycle, #575's measured cutover of a mainnet-shaped 2.x.x ledger and
  #553's long set of chain events under 2,000 sessions.

#553 runs #521's fixtures unchanged under a load of 2,000 share-only Stratum
sessions (`tests/support/live_session_load.rs`), which adds its own checks:
every acknowledged share durable, only refusals a correct miner can earn,
and every session given work on each lasting tip within 15 s, with #481's
time to usable work reported per frontend. Nightly, at 100 shares/s:
scenarios 1 and 2, scenario 4's crash case, two frontends on two nodes that
disagree about the tip, a node that loses its peer, 5 minutes of external
tips, and #598's guard (2,000 sessions on one frontend at a 1 s reanchor, in
debug). Weekly, at 400 shares/s: scenario 4's other four cases, scenario 5's
20-minute soak and 45 minutes of external tips.

**Proves:** each listed scenario's own assertions on a real regtest node and
PostgreSQL 16, and that every listed id executed.

**Does not prove:** #521 scenario 7 at 2,000 wallets, which fails on #621 in
debug and #622 in release and runs only by hand until both are fixed.

**Faults under load (#554)** run in the load harness's `faults` phase
(`crates/qbit-prism-load/README.md`, "Faults under load"), one fault at a
time while the sessions keep mining, each held to its criteria in the
manifest:

- per PR, `faults-pr-smoke` (`qbit-prism-load::faults`): a SIGTERM drain with
  an offer in flight and a `SETTLEMENT_LOCK` holder, on the fake node;
- nightly, `faults-short-real-node`: every fault but the full WAL volume, on
  the real node with 500 sessions: the slow database, pool exhaustion, the
  lock holder, the frontend SIGKILL, the drain, the rolling restart, the
  reconnect storm, the restart over a candidate backlog, the primary lost
  with its async standby promoted, the fenced switch and a found block across
  a failover;
- weekly, on the Saturday selection beside the soak, `faults-long-real-node`:
  every fault, the full WAL volume included, with 2,000 sessions on a 16 vCPU
  runner;
- on dispatch, `faults-failover-fake-node`: the five database and landing
  faults on the fake node.

They prove D3's loss policy under load (only acknowledged shares in the
replication gap are lost, each listed), that the frontends serve the promoted
primary within 30 s without a restart, that a block mid-landing lands once
across a failover, and that a full WAL volume acknowledges nothing it cannot
keep. They do not prove a real network partition: the relays and endpoints
stand in for one.

## L5: soak and chaos

**Not yet running; owner #556:** the two-hour soak with randomised faults,
judged against #291's criteria.

L5 is not the Saturday 05:41 UTC `soak-weekly` job (#575, manifest lane
`weekly`). That job runs one server lifetime of about 5.5 h with no faults. It
is gated on RSS and descriptor trends, connection drift, bounded WAL, zero
lost shares and exact reconciliation. [prism-soak.md](prism-soak.md) has its
gates.

## L6: shipped images

**Runs:** the `shipped-images` job (#544) on the Sunday schedule, on dispatch
(`images: true`), and on a PR into `3.x.x` or a `3.x.x` push that changes a
path in `WATCHED_PATHS` in `scripts/prism_shipped_image_lane.py`. The job
builds the images with `docker compose build` and brings up `compose.yaml` +
`compose.prism-ha.yaml` under the `prism` profile. cpuminer-opt and
`qbit-prism-miner` then mine against it.

**Proves:** the checks in the driver's `CHECKS`:

- both frontends are ready;
- #281 criterion 1 holds across the frontends;
- each client finds a block and its audit bundle verifies;
- the ledger reconciles exactly;
- the public API lists every found block.

**Does not prove:** anything about capacity. The load is a few miners.

**Reading a failure:** an error outside the checks leaves the checks after it
`not reached`. The job summary and `l6-report.json` (`failed_phase`) name the
phase it stopped in: `node`, `stack`, `resume`, `load`, `quiesce`, `ledger` or
`blocks`. A qbitd RPC that times out names its method. In the `node` phase,
qbitd's `createwallet` takes about 25-30 s on the runner, which is mostly the
create-time P2MR keys. If the call outlasts its 30 s client timeout, the lane
waits for `listwallets` to show the wallet instead of failing (#637).
`createwallet` plus that wait is bounded at 300 s. The report's `wallet`
records which way the wallet arrived and how long it took.

## The 3.1 dual-writer scenarios

**Runs:** `crates/qbit-prism-dual-sim` simulates the pair on one runner: two
PostgreSQL 16 clusters, one regtest `qbitd` per node and one for the
network, two frontends, a balancer stand-in that routes Stratum sessions by
each node's readiness, Stratum load through it, and a fault injector. Each
scenario of the 3.1 contract's matrix (§5) injects its fault and then runs
the invariant checker (§4) over both databases, the chain and every share the
miners saw acknowledged. The scenarios are `#[ignore]` gated tests, never run
by the native shards:

- **Fast lane:** `ci.yml`'s `prism-dual-writer` job runs the ids in
  [test/prism-dual-writer-gated-tests.txt](../test/prism-dual-writer-gated-tests.txt)
  on every PR and push, on an 8 vCPU runner, and is part of the required
  roll-up.
- **Full matrix:** `prism-load-nightly.yml`'s `dual-writer-nightly` job runs
  [test/prism-dual-writer-nightly-gated-tests.txt](../test/prism-dual-writer-nightly-gated-tests.txt)
  (a superset) nightly, on dispatch with `dual_writer=true`, and on a PR when
  the `run-dual-writer-e2e` label is applied (against the PR's merge result;
  a later push needs the label again). Its trend row is an L4 job row.

Both prove execution with `scripts/check_gate_manifest.py`, and upload every
scenario's `report.md`, `report.json`, `invariants.json`, `shares.jsonl`, the
audit bundles it verified and every process's log (`prism-dual-writer` and
`prism-dual-writer-nightly` artifacts). Both write the matrix table
(`scripts/dual_writer_matrix_summary.py`) to their summary, followed by every
scenario of their lane that does not run yet (`runs = false` in the manifest,
waiting on the 3.1 stack's code), each also raised as a warning annotation.

**Proves:** each scenario's own expectations (the miner-visible gap after a
fault, which node took the miners, catch-up, the documented tail of a dead
node) and the payout invariants: no block raises an account's debt except a
recorded #478 race, the non-owner's blocks are carry-free, every pool block on
the chain is landed on both nodes, audited by `qbit-prism-audit-verify`
against its coinbase and identical on both, every acknowledged share is on
both nodes, nothing is credited twice, and every window is unchanged and
reproducible on both nodes. A negative control (`checker-control`) proves the
checker fails when it must.

**Does not prove:** rates or latencies at production scale (debug builds, 29
sessions at 20 shares/s), or the deployed Hashbalancer itself (the stand-in
follows its configuration; D4's CI lab tests the real one).

To reproduce a scenario locally, see the crate's
[README](../crates/qbit-prism-dual-sim/README.md).

## Dispatching a run

Dispatch runs the default branch's copy of the workflow. `ref` picks the
commit that is built and run:

```sh
# The nightly set against a branch (the live variants are on by default).
gh workflow run prism-load-nightly.yml -f preset=nightly -f ref=my-branch

# Named presets only, without the live variants.
gh workflow run prism-load-nightly.yml \
  -f preset=short-plan-fake-node,short-plan-real-node -f ref=3.x.x -f live=false
```

The inputs are:

- `preset`: comma-separated names, `nightly`, `all` (nightly plus manual) or
  `weekly` (the soak);
- `ref`;
- `tip_last_notify_p99_budget_ms` and `max_shortfall`: empty keeps each
  preset's own budget;
- `live`, `weekly`, `fuzz`, `images`, `bridging` and `dual_writer`: add those
  jobs.

A one-off configuration is a checked-in preset on a branch, dispatched with
that branch as `ref`. The harness refuses a flag the preset pins if it is given
again, so a result always matches a reviewed file.

To run the nightly set against a PR, apply the `run-load` label; to run the
dual-writer matrix, apply `run-dual-writer-e2e`. A later push needs the label
applied again. The runner probe is dispatched the same way
(`gh workflow run prism-load-runner-probe.yml -f classes=8,16`).

The production-window matrix is dispatched from its own workflow, once the
file is on `main`:

```sh
# The full suite on a ref.
gh workflow run prism-load-l3.yml -f suite=l3-full -f ref=my-branch

# What a v* tag on this ref would do: promote a matching PR run, or run l3-full.
gh workflow run prism-load-l3.yml -f ref=v3.0.0-rc.1 -f tag_dry_run=true
```

To run `l3-full` on a PR, apply `release-candidate`. A PR that changes
`VERSION` runs it on every push, except a push whose tree already passed it in
that PR ([ci-same-tree-skip.md](ci-same-tree-skip.md)). To run it anyway,
apply `run-full-ci`, then push or re-run all jobs.

## Reading a job summary and `gate.md`

A preset job's summary starts with `### <preset> on <runner>` and the commit.
Next comes the gate's verdict, `### <title>: PASS` or `FAIL`, followed by a
table:

| Column | Meaning |
|---|---|
| Check | Every run gets the exit code, lost acknowledged shares, durability findings and a shortfall row per gated phase. A row is added for each gate the preset sets (see the harness README's gate table) |
| Observed | what the side report says, in the unit shown |
| Budget | the preset's budget, or the dispatch override |
| Result | `pass`; `**FAIL**`; or `info` for a row reported but not gated (ungated phases, the D1 burst) |

A gated figure the report could not measure fails its check and gives the
reason. An ungated one reads `unmeasured: <reason>`. Neither is ever shown as
a pass or as zero. The run's exit codes are:

- `harness-exit-code`: 0 means the run completed and reconciled. 2 to 8 each
  have one meaning in the
  [exit-code table](../crates/qbit-prism-load/README.md#exit-codes): 4 is a
  durability loss, 6 an abort, 8 a contradicted premise.
- `gate-exit-code`: 0 means pass and 1 means fail. Anything else (2, or no
  file) means the gate could not reach a verdict. The nightly does not count
  that commit as tested and runs it again the next night.

D1 presets add #473's verdict table. The folded sections hold `host.json`
(runner label, CPU, memory, kernel, and the mount options and write cache of
the cluster's disk) and `pg_test_fsync`. Compare two runs only when both of
these match.

For more detail, the side report `load-harness-report.json` has every phase's
`client_ack_latency`, `shortfall`, `processes` (per-frontend CPU and RSS) and
`reconciliation`. It also has `time_to_usable_work.tips[]` and, for a
real-node run, the `node` block. The harness README's
[Honest values](../crates/qbit-prism-load/README.md#honest-values) section
defines each field.

## Where evidence lives

| Where | What | Kept | Status |
|---|---|---|---|
| Actions artifact `prism-load-<preset>` | the run directory: `load-harness-report.json`, `gate.md`, both exit codes, `host.json`, `pg_test_fsync.txt`, `logs/`, and the soak's samples and report for a soak | 90 days | running |
| `prism-load-bridging` | both runs' directories (`fake/`, `real/`) and `bridge-row.json` | 90 days | running |
| `prism-live-nightly`, `prism-live-weekly`, `prism-stratum-fuzz`, `prism-shipped-images` | gate manifests and test logs; fuzz logs and crashing inputs; `l6-report.json` and the Compose logs | 30 days | running |
| `prism-load-tested-commit` | the commit the last nightly carried to a verdict (the guard reads it) | 90 days | running |
| `prism-l3-run-<preset>-r<repeat>` | one L3 run's directory, as `prism-load-<preset>` | 90 days | running |
| `prism-l3-plan`, `prism-l3-collated` | the plan (commit, tree, matrix) and a tag's promotion decision; the collated tables, `verdict.json` and, on a promoted tag, `promotion.json` | 90 days | running |
| `prism-l3-verdict-<tree>` | the verdict a tag's promotion looks up by tree | 90 days | running |
| `prism-load-trend-<preset>` | the preset run's trend row (every event) | 7 days | running |
| `prism-load-regression-verdict` | the regression rule's verdict JSON and summary | 90 days | running |
| `ci-evidence` branch | `trend/<lane>/YYYY-MM.jsonl`: one JSON line per preset run, job outcome, missing preset or later promotion, from scheduled runs (and `v*` tag runs once L3's tag hook lands) | permanent | running (#551) |
| Release assets | the rolling `ci-evidence/YYYY-MM` pre-release: soaks, flagged L2 runs and cited runs; a tag's release: its full-suite jobs | permanent | running for the nightly workflow (#551); the tag's release follows L3's tag hook, and the bundle for a release candidate is #557 |

A run cited in [prism-throughput-measurements.md](prism-throughput-measurements.md)
or in an issue can be promoted with `scripts/prism_load_trend.py cite`
([above](#trend-regression-rule-and-evidence-promotion-551)); link the asset.

## Reproducing a run locally

`.github/scripts/prism-load-run.sh` is exactly what a `run` job executes:

```sh
cargo build --locked --release -p qbit-prism-server -p qbit-prism-load
# Only a real-node preset (--node qbitd) needs this. It exports nothing when
# run like this, so set QBITD_BIN yourself.
bash .github/scripts/install-prism-qbit.sh "$HOME/prism-qbit"
export QBITD_BIN="$HOME/prism-qbit/qbit-1.0.1/bin/qbitd"   # the path it prints
PG_BIN_DIR=/usr/lib/postgresql/16/bin RUNNER_LABEL=local \
  .github/scripts/prism-load-run.sh short-plan-fake-node load-out
```

The script needs PostgreSQL 16 server binaries (`PG_BIN_DIR`). The harness
builds and removes its own cluster under `PRISM_LOAD_TMPDIR`, which defaults
to `/tmp/pload`. Extra arguments go to the harness, and only flags the preset
does not pin are accepted, for example `--allow-dirty-tree` for a modified
checkout. The output directory then has the same files as the CI artifact.
Compare against CI only on a host of the same class; `host.json` says what
yours is.

To reproduce the other jobs:

- **A gated or live test.** An id in the gated lists is
  `<package>::<binary>::<test path>`. Split it the way the workflow does, and
  pass only the test path to the filter:
  `PRISM_TEST_DATABASE_URL=… PRISM_TEST_PG_BIN_DIR=… PRISM_TEST_REQUIRE_INTEGRATION=1 cargo test -p <package> --test <binary> -- --ignored --exact <test path>`.
  Leave out `--ignored` for an id from `test/prism-gated-tests.txt`. Check
  that the output says `1 passed`: a filter that matches nothing also exits
  0.
- **L6.** Run
  `python3 scripts/prism_shipped_image_lane.py prepare|build|run --work DIR [--out OUT]`,
  in that order. The script's docstring lists what it needs.
- **The soak.** See [prism-soak.md](prism-soak.md#running-one).

## Keeping this page current

When a lane lands, the PR that lands it replaces the lane's **not yet
running** section with what it runs, what it proves and what it does not. The
same PR updates the table at the top and the manifest's `[lanes]` entry.
