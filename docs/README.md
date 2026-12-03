# Documentation Map

This directory contains operator docs, API contracts, and durable supporting
references. For public-facing navigation, prefer the short path below.

## Public Entry Points

- [../README.md](../README.md): repository overview and quick starts.
- [../PRISM.md](../PRISM.md): PRISM overview, runbook, reward model, audit
  model, and CTV fanout explanation.
- [../doc/mining.md](../doc/mining.md): qbit mining operator guide.

## Public PRISM References

- [public-dashboard-api/README.md](public-dashboard-api/README.md): dashboard
  API ownership boundary and endpoint conventions.
- [public-dashboard-api-v1.openapi.yaml](public-dashboard-api-v1.openapi.yaml):
  OpenAPI contract for `/public/v1`.
- [prism-public-operator-endpoint-split.md](prism-public-operator-endpoint-split.md):
  every HTTP endpoint classified as public read, operator, or payout-affecting,
  with the evidence behind each call.
- [prism-postgres-replica.md](prism-postgres-replica.md): provisioning and
  operating the hot standby the public read tier answers from, including
  replication slot management and the staleness bound it enforces.
- [prism-storage-sizing.md](prism-storage-sizing.md): storage, VM sizing,
  artifact retention, and monitoring guidance.
- [mainnet-deployment.md](mainnet-deployment.md): fail-closed production
  deployment sequence and go-live checks.
- [prism-rejections.md](prism-rejections.md): stable PRISM rejection reason IDs
  for Stratum errors, metrics, and dashboards. The ckpool comparison lane has
  its own per-worker rejects observability contract in
  [../ckpool/README.md](../ckpool/README.md#rejects-observability).
- [router-integration-notes.md](router-integration-notes.md): router/hash
  aggregator guidance for the qbit ckpool comparison path.

## Supporting Reference

This is useful for reviewers and operators who need implementation detail:

- [prism-rust-migration.md](prism-rust-migration.md): coordinated cutover from
  Python 2.x, native multi-instance operation, and rollback.
- [prism-ledger-ops.md](prism-ledger-ops.md): native ledger invariants,
  transaction ordering, retention, and readiness probes.
- [prism-share-ledger-partitioning.md](prism-share-ledger-partitioning.md):
  the design record for share ledger partitioning and retention (#144): the
  online horizon, the sealing rule, the conversion, the archive format, and
  every native reader against the partition key.
- [prism-audit-body-compression.md](prism-audit-body-compression.md): the
  design record and operator procedure for stored canonical audit bodies as
  zstd envelopes (#913): the format, the codec measurements, the readers and
  writers, the rollout and rollback order, the conversion and how disk space
  comes back.
- [prism-native-metrics.md](prism-native-metrics.md): native cutover metric
  inventory, measurement boundaries, and failure semantics.
- [prism-overload-alerts.md](prism-overload-alerts.md): specification for
  historical Python overload and backlog alert rules (issue #188). Native
  metrics are documented in [prism-native-metrics.md](prism-native-metrics.md);
  this repository holds no live monitoring configuration.
- [prism-capacity-readiness.md](prism-capacity-readiness.md): optional
  Stratum-to-Postgres qualification artifact and standalone validator contract.
- [prism-coordinator-refactor/README.md](prism-coordinator-refactor/README.md):
  historical Python coordinator decomposition and validation evidence.
- [prism-integration-test-gate.md](prism-integration-test-gate.md): the
  shared gate every environment-dependent Rust test goes through, its
  required-mode switch, the execution manifest CI proves against, and how to
  add a gated test.
- [prism-e2e-load-ci.md](prism-e2e-load-ci.md): the end-to-end and load CI
  lanes (#487 L0-L6): what each proves and does not, how to dispatch and read
  a run, where its evidence lives and how to reproduce it locally; and which
  CI jobs run on the organization's self-hosted runners, and how
  `CI_POOL_OFF` sends them back.
- [ci-same-tree-skip.md](ci-same-tree-skip.md): how `ci.yml` and the L3
  workflow skip a pull request's repeated run on a tree that already passed
  (the pass marker, bound to the run that saved it), the `run-full-ci` label,
  the `TREE_PASS_SALT` variable, and what remains possible.
- [prism-stratum-fuzzing.md](prism-stratum-fuzzing.md): the Stratum
  cargo-fuzz targets, their invariants and nightly job, and the per-PR
  property tests for the line codec and target conversions (#575).
- [prism-deleted-test-map.md](prism-deleted-test-map.md): every 2.x.x test
  file absent on 3.x.x, grouped by area, with its native replacement or the
  open issue that closes the gap. `scripts/check_deleted_test_map.py` fails CI
  when a test it cites is gone or its counts drift from its rows.

## Public-Site Guidance

If these docs are published outside the repository, use the public entry points
and public PRISM references for top-level navigation. Link supporting references
from detailed sections when readers need the underlying design or test evidence.
