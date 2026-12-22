# qbit-mining-bootstrap 3.x.x development line

Release date: none. This note describes the `3.x.x` line as a whole, not
one release. Its releases are [3.0.0](release-notes-3.0.0.md),
cut on the `3.0.x` branch, and [3.1.0](release-notes-3.1.0.md),
[3.1.1](release-notes-3.1.1.md), [3.1.2](release-notes-3.1.2.md) and
[3.1.3](release-notes-3.1.3.md), cut on `3.x.x`.

## Status

`3.x.x` is the production line, and 3.1.3 is its current release, a patch
release of 3.1.2. Deploy 3.1.3 from the `v3.1.3` tag, not from the `3.x.x`
head, which moves on after the release. 3.0.0 is on the `3.0.x` branch, which
starts at `4c134913`; 3.1.0, and so 3.1.1, 3.1.2 and 3.1.3, contains
everything it adds to 3.0.0-rc.6. The previous production line is `2.x.x`,
whose tip is version 2.0.2 (see `release-notes-2.0.2.md`); the upgrade from
it, from 3.0.0, from 3.1.0, from 3.1.1 and from 3.1.2 is in the 3.1.3 notes.

This line exists so that three engineers can work in parallel on the native
Rust PRISM server without sharing one open pull request. Work is split into
workstreams A, B, and C as decided in #260 and tracked in #263. The README
carries a banner with the same statement.

## What landed

- PR #244, merged at `1398bbc1`: the multi-instance Rust PRISM server
  (`qbit-prism-server`) replaces the Python coordinator runtime under
  `lab/prism/`. Every instance coordinates through PostgreSQL; only the
  canonical share order and each job's accounting boundary are serialized.
- PR #296: borrowed audit body build and verify entry points in `qbit-prism`.
- The integration of the 2.x.x tip v2.0.2 (`504846cc`, PR #258) into this
  line, per #283. It brings:
  - the ckpool version-mask probe (#257), with the settings
    `CKPOOL_VERSION_MASK_PROBE_ATTEMPTS` and
    `CKPOOL_VERSION_MASK_PROBE_RETRY_SECONDS` in `.env.example` and
    `compose.yaml`, read by `docker/ckpool/ckpool-version-mask.py` and
    `docker/ckpool/start-ckpool.sh`;
  - the CI push-branch restriction (#295): push builds run only on `main`,
    `1.x.x`, `2.x.x`, and `3.x.x`, while the sharded lint, compile, and test
    layout from #243 is kept;
  - the 2.0.0 and 2.0.2 release notes, as 2.x.x history;
  - the schema file `crates/qbit-prism/sql/002_candidate_bodies.sql`, carried
    byte-identical to v2.0.2 and digest-pinned by the upgrade tests (#285).
    The Rust migrator enumerates its SQL files explicitly and applies
    `001_share_ledger.sql` plus its own migrations; it never applies
    `002_candidate_bodies.sql`. It accepts a #258 source after the drain
    check, keeping the 002 objects and the capability row, refuses a
    partial 001 (a leftover 001 object without `qbit_share_ledger`), a
    partial 002 or a newer source before any DDL, and after 001 has run
    compares what its `IF NOT EXISTS` left alone, sequences included,
    against a scratch apply of the release SQL, refusing a drifted
    definition transactionally; see `docs/prism-rust-migration.md`.
- `crates/qbit-prism-server/src/ledger.rs` is split into ownership
  submodules, `ledger/candidates.rs`, `ledger/jobs.rs`, `ledger/window.rs`,
  and `ledger/connect.rs`, with no behaviour change and no signature change,
  so parallel workstream pull requests stop colliding on one file.
- One release identity per #284, currently `3.1.3`, the third patch
  release of `3.1.0`, whose candidate `3.1.0-rc.1` followed `3.0.0-rc.6`
  (#557). The single source is
  `[workspace.package].version` in the root `Cargo.toml`, which every crate
  inherits with `version.workspace = true`, plus the `VERSION` file; bump the
  two together. `scripts/check_version_skew.py` (also `make
  check-version-skew`) fails when `VERSION` differs from the version Cargo
  resolves for any workspace crate, and CI runs it in the Rust tests job that
  the merge gate requires.
- #144: the share ledger is partitioned and has a retention path. Migration
  016 drops the two foreign keys onto `qbit_share_ledger(share_id)`, adds the
  partition catalog (`qbit_prism_share_partitioning`,
  `qbit_prism_share_partitions`) and its maintenance functions, and moves
  block solver attribution onto `qbit_pool_blocks.solver_*`, backfilled for
  existing blocks. Migration 017 converts `qbit_share_ledger` into a
  `RANGE (share_seq)` partitioned table by attaching the release table as its
  first partition behind a validated bound, so nothing is copied and no index
  is rebuilt; it is applied inside the migration transaction on an empty
  ledger and by a resumable online runner otherwise, and is recorded only
  after the swap. `qbit-prism-server share-archive` is the retention path:
  plan, seal, archive, verify, detach, drop and restore a whole partition,
  never a `DELETE`, with the archive outside PostgreSQL as the copy of record.
  Readers changed with it: the append path consults `qbit_prism_share_hashes`
  first and bounds its ledger probe with `qbit_prism_share_probe_floor()`,
  `share_id` uniqueness is per leaf with that table as the global authority,
  and the four dashboard solver lookups read `qbit_pool_blocks` instead of
  suffix-matching the ledger. Two behaviour changes are documented and
  intended: a miner's `last_share_at` reads `null` once its last share has
  been archived, and `/audit/share-window` for an anchor inside an archived
  range returns no rows. See `docs/prism-share-ledger-partitioning.md`,
  `docs/prism-ledger-ops.md` and `docs/prism-rust-migration.md`.
- #582: migration 002's share-hash backfill no longer runs inside the
  migration transaction. As one statement it outlasted the statement timeout
  on a production-sized ledger, so `migrate` could not complete. On a `2.x.x`
  source with rows, the legacy shares' headers are now mapped after the
  commit, in batches of consecutive `share_seq` that each take about half a
  second, with a durable cursor (`qbit_prism_share_hash_backfill`). The
  mapping is the single statement's, row for row, and an interrupted
  `migrate` resumes at the cursor. 2 is recorded last, so every start, of
  any native build, refuses the database until the backfill has finished.
  A backfill started from #669 on also declares the capability
  `share_hash_backfill_pending = 1`, in the transaction that creates its
  cursor, and the transaction that records 2 removes it. Every earlier build
  refuses that capability at connect, so recording 2 by hand does not let
  one serve, and a declaration left without its cursor is refused (#669).
  The fence covers only those backfills. One that a #582 build started
  before #669 carries no declaration, and resuming it does not add one, so
  recording 2 by hand could still let a pre-#582 build start with legacy
  headers unmapped: let it finish. `migrate` needs no statement timeout
  above the default 15 s. See `docs/prism-rust-migration.md`.

The following 2.x.x changes were deliberately not carried, because the code
they fixed or configured no longer exists on this line:

- The 2.x.x Python coordinator modules under `lab/prism/` and the tests that
  import them. PRs #245, #248, #250, #252, #253, #256, #259, and #292 fixed
  that runtime; their commits are ancestors of this line, but their Python
  files are removed. Only `lab/prism/Dockerfile` remains.
- The `PRISM_BLOCK_REPLAY_PAGE_SIZE` knob. Its only reader was the Python <!-- retired-setting: PRISM_BLOCK_REPLAY_PAGE_SIZE -->
  coordinator configuration, and the native lane claims one candidate at a
  time.
- The `PRISM_CANDIDATE_STORAGE_VERSION`, `PRISM_CANDIDATE_SPOOL_DIR`, and <!-- retired-setting: PRISM_CANDIDATE_STORAGE_VERSION --> <!-- retired-setting: PRISM_CANDIDATE_SPOOL_DIR -->
  `PRISM_CANDIDATE_SPOOL_RESERVATION_BYTES` settings. No file on this line <!-- retired-setting: PRISM_CANDIDATE_SPOOL_RESERVATION_BYTES -->
  reads them.
- The Python offline pending-block recovery command
  (`lab.prism.recover_pending_blocks`) and its runbook steps.
- `docs/prism-candidate-storage.md`, which documented the Python candidate
  storage lane end to end.

## Not done yet

- The Postgres-backed and live-regtest Rust suites need a PostgreSQL server
  and a `qbitd` binary; see `test/prism-native-tests.sh`. They are not part
  of this note's verification.
- The tree reads 3.1.3 ([its notes](release-notes-3.1.3.md)), a patch
  release of 3.1.2 ([its notes](release-notes-3.1.2.md)), itself a patch
  release of 3.1.1 ([its notes](release-notes-3.1.1.md)), itself a patch
  release of 3.1.0 ([its notes](release-notes-3.1.0.md); its release
  candidate's are [3.1.0-rc.1](release-notes-3.1.0-rc.1.md)), which follows
  the six 3.0.0 candidates
  ([3.0.0-rc.1](release-notes-3.0.0-rc.1.md),
  [3.0.0-rc.2](release-notes-3.0.0-rc.2.md),
  [3.0.0-rc.3](release-notes-3.0.0-rc.3.md),
  [3.0.0-rc.4](release-notes-3.0.0-rc.4.md),
  [3.0.0-rc.5](release-notes-3.0.0-rc.5.md) and
  [3.0.0-rc.6](release-notes-3.0.0-rc.6.md)). 3.0.0 was cut from the
  `3.0.x` branch, which isn't an ancestor of 3.1.0
  ([its notes](release-notes-3.0.0.md)). #291 keeps the rollout record: the
  cutover qualification and the go/no-go.
- Native candidate recovery (#268) landed with #439.

## Upgrade and rollback

The supported production upgrade is to 3.1.3, as its
[notes](release-notes-3.1.3.md#upgrading) and `docs/prism-rust-migration.md`
describe. The Rust migrator refuses to start against a live legacy Python
writer lease and against an undrained legacy block outbox, as a guard against
an accidental cutover.

A dual-writer pair crosses a release whose migration adds a column to a
copied table by migrating both nodes' databases first, back to back, and only
then replacing binaries: the peer sync pulls nothing while the two databases'
copied columns differ. The ledger operations guide has the order and its
limits, what the stop costs while it lasts, what a restored node needs before
its first start, and why a 3.0.0 or 3.0.0-rc.6 binary must never start on a
personalised database, which no check written for that case refuses today:
[upgrading, rolling back and restoring a pair across a schema change](../docs/prism-ledger-ops.md#upgrading-rolling-back-and-restoring-a-pair-across-a-schema-change).
No upgrade from 3.1.0 to 3.1.3 adds such a column.

Decision D5 in #260 declares one-way native migration with forward repair and
isolated-restore reconciliation, without down-migrations. #287 supplies the
numbered procedures and exact queries in `docs/prism-rust-migration.md` and
`docs/prism-ledger-ops.md`, and enforces audit import through production
`self-check`. #291 tracks the rehearsal on production-sized history and its
restore and import timings. The
[3.0.0 notes](release-notes-3.0.0.md#migration-and-recovery-d5)
record the same data-loss boundary:

> Before the first native share is acknowledged, restore the complete
> pre-migration database and artifact backup and restart the pinned old image
> in isolation from the migrated database. After the first native share is
> acknowledged, restoring an older database loses those accepted records.
> Any rollback that discards acknowledged history requires an explicit
> accounting reconciliation and recovery decision; it is not an ordinary
> image rollback. Keep every native frontend stopped while performing an
> isolated restore/recovery operation against its replacement database.
