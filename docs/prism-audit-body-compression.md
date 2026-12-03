# Compressed canonical audit bodies

Design record and operator procedure for #913. `qbit_pool_audit_bundles.canonical_audit_bytes`
holds an audit's exact canonical bytes: every imported legacy audit, and
every native audit `share-archive seal` stores before its shares leave the
ledger. On a production database the issue measured 13,943 imported bodies at
86.93 GiB in the column (PostgreSQL's own LZ4), against 51.37 GiB for the same
bodies as gzip files. Every byte stored there is stored twice on a host that keeps a
primary and a replica, and sealing the first share partition writes the full
bodies of every native audit that intersects it.

This change lets the column hold either the canonical bytes as before (raw)
or a zstd envelope of them, makes every reader read both, lets the two
writers write envelopes when asked, and adds the operator commands to measure,
convert, verify and convert back the rows already stored.

## The stored value

`canonical_audit_bytes` keeps its meaning: NULL is "not stored", and a stored
value is either

- **raw**: the canonical bytes, a JSON object, as every release before this one
  wrote them; or
- **an envelope**: a 48-byte header and one zstd frame of the canonical bytes.

| offset | bytes | field |
| ---: | ---: | --- |
| 0 | 4 | magic `00 51 41 42` (`"\0QAB"`) |
| 4 | 1 | version, `1` |
| 5 | 1 | codec, `1` = zstd |
| 6 | 2 | reserved, `00 00` |
| 8 | 8 | decoded length, unsigned big-endian, 1 to 1 GiB |
| 16 | 32 | SHA-256 of the decoded bytes |
| 48 | rest | exactly one zstd frame that records its content size |

A JSON text cannot begin with a NUL byte, so the first four bytes tell the
representations apart without any other marker, and the row needs no new
column. The artifact's identity is unchanged: `audit_bundle_sha256` is the
SHA-256 of the decoded bytes, `/public/v1/artifacts/<sha256>` serves the
decoded bytes, and its `ETag`, `Content-Type` and cache headers do not
change.

Why one column and no marker columns:

- NULL keeps meaning "not stored", so `share-archive plan`, `seal`, the
  detach and drop checks, `import-audits`, `self-check`, the audit completeness
  counts and the import admission gate need no change and treat an envelope as
  stored.
- A marker column on `qbit_pool_audit_bundles` would be carried by the 3.1
  dual-writer peer sync of a release that does not know it: that sync carries
  every column of the table but `canonical_audit_bytes`, and it stops while the
  two databases' carried columns differ. A new column would stop the sync of
  every older node during a rolling upgrade and carry the marker without the
  bytes it describes.
- A value's own first bytes tell the representations apart (below).

The header carries the decoded digest so a reader refuses an envelope written
for another body before decompressing anything, and so SQL can read what an
envelope claims (the recovery evidence export does).

### Telling the representations apart

Only a value's own first bytes say what it is. PostgreSQL may compress either
representation: an envelope of a repetitive body compresses well (in a test, a
3.8 KB envelope of a 2.7 MB body was stored in 192 bytes), so how PostgreSQL
stored a value decides nothing. Reading the first bytes costs one TOAST chunk
for a value stored uncompressed, and the whole stored value for a compressed
one (`pg_column_size` and `octet_length` tell which without reading it), so:

- `audit-bodies status` reads the first bytes of every value stored
  uncompressed or in at most 1 MiB, and reports every other value as
  *unclassified*, with its count and sizes, never as raw. `status --exact`
  reads them all.
- `verify` reads whole every value it checks, and fails on any row that is
  damaged (`failed`, listed in `failures`) and on any row whose check could
  not run because the decoder had no memory for its declared length or could
  not be created (`unchecked`, listed in `unchecked_rows` with a `reason`).
  An unchecked row is not known to be damaged; rerun once memory allows.
  With `--envelopes-only` it skips a row only once it has read it as raw,
  reading an unclassified row whole to know which it is, so it never passes
  over an envelope. That costs a full
  read of every value PostgreSQL stores compressed in more than 1 MiB: on a
  database not yet converted, or only partly, that is most of the raw corpus
  as stored (S below); after a full conversion, the envelopes are small and
  stored uncompressed, and it reads little beyond them.
- `compress` reads whole every value not already known to be an envelope and
  decides from the bytes it read; `decompress` reads the first bytes of every
  value.
- The recovery-evidence export reads a value's first bytes only when the
  value's own SHA-256 is not its row's digest: a raw row whose bytes
  authenticate is raw, and anything else, every envelope among it, is read.

PostgreSQL is left to decide the column's storage. `ALTER COLUMN ... SET
STORAGE EXTERNAL` would stop it compressing raw rows too, which keep being
written while `PRISM_AUDIT_BODY_CODEC=raw`. Its attempt on an envelope costs a
fast LZ4 pass over a few megabytes at write time, and it keeps a compressed
copy only when that is smaller.

## Validation and the memory bound

One decoder, `crates/qbit-prism-server/src/ledger/audit_body.rs`, serves every
reader and checks, before any allocation proportional to the body:

- the magic, the version (another version is refused by name: "stored
  canonical audit envelope has version N, which this release does not read"),
  the codec and the reserved bytes. Another version or codec means either a
  rollback below a later release that wrote it, or a damaged header: these
  bytes are checked before the digest and no checksum covers them, so a
  corrupted byte looks the same. This release's `verify` counts such a row as
  failed and its `decompress` lists it as damaged; if a later release wrote
  it, that release's `decompress` converts it back;
- a declared length from 1 byte to 1 GiB, PostgreSQL's limit on one value, so
  an envelope never decodes to more than a raw row could hold;
- the header digest against the row's `audit_bundle_sha256`;
- exactly one zstd frame spanning the rest of the value, recording a content
  size equal to the declared length (trailing bytes, a second frame and a frame
  without its size are refused).

The frame is then decoded in one pass into a buffer of exactly the declared
length. zstd never grows that buffer, and in one-pass mode allocates no window
of its own whatever window the frame declares (a test decodes a hand-built
frame whose header declares a 2 GiB window, no single segment). A frame that would produce more bytes fails as it
reaches the end. The result is returned only after its SHA-256 matches the
header and the row. A read therefore holds at most the stored value and its
declared length, both bounded, and the artifact route's existing
`PRISM_PUBLIC_AUDIT_REBUILD_CONCURRENCY` and `PRISM_PUBLIC_AUDIT_ARTIFACT_MAX_IN_FLIGHT`
limits are unchanged. A raw value keeps its own check and message ("stored
canonical audit bytes have a digest mismatch").

Every writer encodes, then decodes the envelope again with the same decoder
and requires the original bytes back before anything is written. Encoding
holds the body, the compressor's tables (about 75 MB for a 303 MB body) and
the compressed frame; the tables are freed before the check, which holds the
body, its envelope and a second, decoded copy of the body (about twice the
body). Both writers work one row at a time, and each step holds this beside
what the writer holds for that row:

- `share-archive seal` first rebuilds the body from its shares, holding the
  body as a JSON value with every share in it, the typed bundle and the
  canonical bytes at once, which is usually more than the encode and the
  check hold; it then keeps only the canonical bytes while it encodes and
  checks them.
- `import-audits` first holds the fetched row (a legacy row's inline JSON
  included) with the parsed bundle and the canonical bytes; then, once the
  bundle is dropped, the fetched row and the canonical bytes while it encodes
  and checks them.

## Codec

zstd at level 9 with long-distance matching and a window that spans the body
(the smallest power of two at or above its length, at most 2^30). A body holds
its share window twice, as `shares` and as `reward_manifest.shares`, about half
a body apart, with one random 64-hex hash per share in both. gzip's 32 KiB
window and zstd's default window of a few MiB see each hash twice; a window
that spans the body sees the second copy as a back reference.

Measured on synthetic native bodies built by the repository's own
audit builder (a few dozen miners, one random hash per share, vardiff
difficulties, per-job ids and timestamps), on one core of a development host.
On these bodies gzip -9 is 1.6 to 1.8 times smaller than PostgreSQL's LZ4; on
the production corpus the issue measured, the gzip files are 1.69 times
smaller than the stored payload (51.37 against 86.93 GiB). The synthetic
bodies are a guide to how the codecs compare with each other, not to the
absolute ratios the historical corpus reaches, which `audit-bodies benchmark`
measures on a restored copy:

| body | gzip -9 | zstd 9 | zstd 9, spanning window | zstd 19, spanning window | PostgreSQL LZ4 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 MB, 14,000 shares | 8.8x | 12.0x | **17.1x** | 19.8x | 5.0x |
| 51 MB, 44,000 shares | 8.1x | 11.4x | **17.2x** | 20.1x | 4.8x |
| 303 MB, 260,000 shares | 6.9x | 11.3x | **16.1x** | 20.6x | 4.3x |

| 303 MB body | gzip -9 | zstd 9, spanning window | zstd 19, spanning window |
| --- | ---: | ---: | ---: |
| compress | 3.1 s | 1.7 s | 105 s |
| decompress | 0.32 s | 0.13 s | 0.13 s |
| compressor memory beyond input and output | < 1 MB | 75 MB | 337 MB |
| decompressor memory beyond output | 0.4 MB | 0.4 MB | 0.4 MB |

zstd at level 9 with the spanning window is about half the size of gzip -9
(the issue's rule asked for at least 20% smaller) and twice as fast both ways;
SHA-256 of the decoded bytes (0.13 s at 303 MB) costs as much as the
decompression. Levels 16 to 19 gain another 10% to 20% at a twentieth of the
speed, which would make sealing a partition take hours; the level is not part
of the format and can change in a later release without touching readers.
The decoder does not depend on the level or the window.

The dependency is the `zstd` crate (0.14, BSD-3-Clause, default features off,
so no pre-1.0 frame decoders and no dictionary builder), which builds the
bundled libzstd (1.6.0) with the C compiler the build already needs for
`ring`; `cargo deny` accepts its licences.

## Readers and writers

Every producer and consumer of `canonical_audit_bytes` in this repository:

| Site | Role | With envelopes |
| --- | --- | --- |
| `audit_canonical_bytes_admitted` (`ledger/audit.rs`): `/public/v1/artifacts/<sha256>`, `share-archive seal`'s rebuild check | reader | decodes through `canonical_from_stored` on the blocking thread that holds the admission permit |
| `decode_canonical_audit_body` (`ledger/audit.rs`): the audit bundle routes (`/audit/blocks/<hash>/bundle`, the public bundle and by-commitment routes), `Ledger::audit_bundle` (`backfill-ctv`) | reader | the same |
| `api/queries/audit_bundle.sql`, `audit_bundle_by_commitment.sql`, `read_schema_ready.sql`, the settlement-artifacts link check (`api/public.rs`) | presence only | unchanged: `IS NOT NULL` |
| `share-archive plan`, `seal`'s selection, `intersecting_audits`, the detach and drop checks (`ledger/archive.rs`) | presence only | unchanged: an envelope is sealed |
| `share-archive seal` | writer | stores `PRISM_AUDIT_BODY_CODEC`; the JSON result adds `written_value_bytes` (the length of the values written, not what PostgreSQL stores) and `codec` |
| `import-audits` (`ledger/migration.rs`) | writer | stores `PRISM_AUDIT_BODY_CODEC`; selection unchanged (`IS NULL`) |
| `audit_completeness`, `self-check`, `scripts/prism_legacy_import_admission_gate.sh` | presence only | unchanged |
| dual-writer peer sync (`ledger/peer_sync.rs`, `ledger/table_inventory.rs`) | excluded | unchanged: the column is local to each database, so each node converts its own rows |
| `scripts/prism-recovery-evidence.sql` | evidence | a value whose digest is not its row's is read for the magic; an envelope row exports the digest its header claims, the SHA-256 of the envelope and its stored metadata; a raw row's line is unchanged |
| `audit-bodies status`, `verify`, `compress`, `decompress`, `benchmark` | operator | new; `verify` also checks every row's metadata columns against its decoded body, which the evidence export can do only for raw rows |
| `tests/jsonb_ceiling_gate.rs` | report only | reports `octet_length`, the envelope's own length for an envelope |

## Rollout, gating and rollback

A release without this change reads an envelope as raw bytes, finds their
digest wrong and answers 500 for that artifact (the bundle route the same;
its `backfill-ctv` fails on the row, and its evidence export shows the row's
bytes not matching their digest). It never serves
other bytes, and every other route and every write path works as before: its
`seal` and `import-audits` write only rows whose bytes are NULL, so they never
touch an envelope. No schema migration and no capability are added, so any
3.1 release still starts against a database that holds envelopes.

1. **Deploy readers everywhere.** Every frontend, every `public-api` (the
   public replica's readers included) and every host that runs operator tools
   against any node's database runs this release or a later one. Writes stay
   raw: `PRISM_AUDIT_BODY_CODEC` is in no environment (step 3 says why).
2. **Measure.** Run `audit-bodies status` on each node's primary and
   `audit-bodies benchmark` on a restored copy of each node's database
   (below), and decide the disk plan for each node: the column's values are
   local to each database, so each node has its own values and its own
   figures.
3. **Enable compressed writes** for `share-archive seal` and `import-audits`
   by running them with `PRISM_AUDIT_BODY_CODEC=zstd`. The setting is read by
   those two commands only; frontends never write the column. While an older
   release still runs anywhere, pass it only to the one command that should
   write envelopes (`PRISM_AUDIT_BODY_CODEC=zstd qbit-prism-server ...`),
   never in an environment file a frontend, `public-api` or other tool also
   reads: an older release does not know the name, and its `run` and
   `check-config` refuse to start in production mode with `set but unread by
   native PRISM: PRISM_AUDIT_BODY_CODEC` (outside production mode they only
   warn).
4. **Convert the existing rows** with `audit-bodies compress --confirm`, on each
   node's primary.
5. **Reclaim** space as below, on each node's primary.

The database cannot tell which release each reader runs: heartbeats carry no
release, and the public replica's readers write nothing. `compress` without
`--confirm` prints the instances heartbeating into the database it runs
against and the precondition, changes nothing and fails. The instances table
is local to each node too, so a dry run on one node never shows another
node's readers. Checking the releases is the operator's step, made on each
node's primary before converting that node.

**Rollback.** Once any envelope exists, the floor for a rollback that keeps
every artifact readable is the first release with this change. To go below
it, do steps 2 to 4 on each node's primary: the column is local to each
database (peer sync does not carry it), so each node's envelopes are
converted back, and proven gone, only on that node.

1. Remove `PRISM_AUDIT_BODY_CODEC` from every environment on every host:
   the command lines, service units, timers and scripts that run
   `share-archive seal` or `import-audits` against any node's database, and
   every environment file, so none of them writes a new envelope. Delete it;
   do not set it to `raw` or leave it blank (`PRISM_AUDIT_BODY_CODEC=`): the
   release below does not know the name, whatever its value, and its `run`
   and `check-config` refuse to start in production mode with `set but
   unread by native PRISM: PRISM_AUDIT_BODY_CODEC` (outside production mode
   they only warn). Let a
   seal or an import that is still running finish, or stop it, before the final
   `decompress` run on its node: each
   value it writes during that run is one `decompress` has to look at again,
   and one written after its last look keeps it `incomplete` even when raw.
2. Check the space, on each node's primary. `audit-bodies decompress` without
   `--confirm` reads the first bytes of every value in that node's database
   and prints `new_value_bytes_estimate`, the decoded size of its envelopes.
   It is an estimate, not a bound: PostgreSQL usually
   compresses the raw values again as it writes them, to about the stored
   size the raw rows had before `compress` (S below), but a value it cannot
   compress takes its decoded size plus PostgreSQL's per-value and per-chunk
   storage and its TOAST index entries, a few percent more. Count it per
   physical copy of that node's database
   ([Disk, WAL and getting space back](#disk-wal-and-getting-space-back)).
3. On each node's primary, run `audit-bodies decompress --confirm`, in
   batches (`--max-new-stored-bytes`) with a `VACUUM` between them if space
   is tight, and rerun it until it reports `outcome: complete` and exits 0
   there, or until the only rows it leaves are damaged envelopes that cannot
   be repaired (step 4). Until then it fails, and counts what it left in
   `remaining`: busy rows, damaged envelopes, rows written during the run
   that its last look counted without
   reading them (they may be raw: a raw seal still running counts there, and
   a rerun settles it), or a batch limit. A run that ends in an error prints
   its summary too, so what it converted before the error is known; if the
   error was a lost reply to a row's `COMMIT`, that row may have been
   converted without being counted, and a rerun classifies it by its bytes.
   `complete` means
   that no envelope was visible to the run; it is not the proof (step 4).
4. Confirm on each node's primary with `audit-bodies status --exact`, which
   reads every value of that node's database: `envelope.rows`,
   `unreadable_envelopes.rows` and `unclassified.rows` are all 0, on every
   node. This is the proof that no envelope is left: it also sees an
   envelope committed after `decompress` last looked, by a seal or an import
   whose transaction was already open while it ran, which step 1 prevents
   from then on.

   A damaged envelope keeps both steps from finishing: `decompress` lists it
   under `damaged`, leaves it and fails, and `status --exact` still counts
   it (in `envelope.rows`, or in `unreadable_envelopes.rows` when its header
   does not parse). It already answers 500 on every release, this one
   included. Repair it the way
   [Converting existing rows](#converting-existing-rows) repairs a raw row
   that fails its digest, with the codec absent so the row is written raw:
   set its `canonical_audit_bytes` to NULL, then run `import-audits` again
   from its sidecar or body (an imported legacy row), or `share-archive seal`
   for its partition (a native row whose shares are still online). Then
   rerun steps 3 and 4. If a row cannot be repaired, the rollback cannot make
   it worse, and on that node the proof is instead: a last
   `decompress --confirm` run whose `remaining` holds only those rows
   (`busy` and `written_behind` 0, `damaged` their count, each listed by
   block hash), then `status --exact` with `unclassified.rows` 0 and
   `envelope.rows` plus `unreadable_envelopes.rows` equal to that count.
5. Roll back, once step 4 holds on every node and every standby has caught
   up with it. A standby can still be replaying the `decompress` WAL, by up
   to `--max-wal-backlog-bytes` or more when its replay is held back, and an
   older reader that reads from it answers 500 for every envelope it still
   holds. After the proof, read `pg_current_wal_lsn()` on each node's
   primary, then wait until every standby of that primary has replayed past
   that position: `replay_lsn` in `pg_stat_replication` on the primary, or
   `pg_last_wal_replay_lsn()` on a cascaded standby, which the primary does
   not show.

A rollback without this keeps the pool running, with 500 for every converted
artifact until a reader release returns.

**Mixed versions during the rollout.** Older and newer readers serve every raw
row identically, and only newer readers serve envelopes, so the order above
never has an older reader see an envelope. Sealing raw and sealing envelopes
can alternate: each row says what it holds.

## Converting existing rows

`audit-bodies compress` (and `decompress`, its inverse) walks the table by
`block_hash`, one row per transaction, on one connection of its own:

1. Read the row's bytes, `audit_bundle_sha256` and `xmin`.
2. A row already in the target representation is skipped: the rows are their
   own progress record, so a rerun resumes wherever the last one stopped.
3. Check the bytes against `audit_bundle_sha256`. A raw row that fails its own
   digest **stops `compress`** and is not touched: it is a corruption to
   investigate, not one to preserve in another form. Such a row already
   answers 500 on every release, and every rerun stops at it again, so
   nothing after it in `block_hash` order is compressed until it is dealt
   with. Either repair it (an imported legacy row: set its
   `canonical_audit_bytes` to NULL and run `import-audits` again from its
   sidecar or body; a native row whose shares are still online: set it to NULL
   and run `share-archive seal` for its partition), or rerun with
   `--skip-damaged`, which lists and counts such rows, leaves them, converts
   every other row, and still fails at the end. A damaged envelope does not
   stop `decompress`: it answers 500 on every release whatever happens, so
   `decompress` always lists and counts it, leaves it, converts every other
   row, and fails at the end. An envelope with a version or codec this release
   does not read is listed as damaged too: either a later release wrote it,
   and that release's `decompress` converts it, or its header is damaged. An
   error that is not a failed check of the value (the decoder could not get
   the memory for a body's declared length, or the encoder failed) is not
   passed over in either direction, `--skip-damaged` or not: it stops the run
   at that row, and every rerun stops there too until its cause, usually
   memory, is dealt with.
4. Encode, then decode with the readers' decoder and require the original
   bytes back.
5. In one short transaction: `UPDATE ... SET canonical_audit_bytes=<new> WHERE
   block_hash=$1 AND xmin=<read version> AND audit_bundle_sha256=<digest>`,
   waiting at most 5 s for the row lock; read the stored value back in the
   same transaction and check it again (an envelope is decoded; raw bytes are
   digested by the server); `COMMIT`.
6. A row that changed after it was read, or that another session holds, is
   read again, three times at most, then left for the next run and listed as
   `busy`.
7. `decompress` then looks again for rows it did not handle itself whose
   version (`xmin`) is at least as new as the oldest transaction running when
   the run began: what a seal or an import wrote behind its cursor, and
   possibly a row written shortly before the run by a transaction still open
   when it began. A look walks the table by `block_hash`, one page of 100 rows
   per statement, and reads only each row's header: its key, its stored size
   and its version. It never reads the value of a row the run converted,
   which would fetch every raw value whole again. For each row it finds it
   reads the first bytes where they are cheap (the value stored uncompressed
   or in at most 1 MiB): a row they show raw is set aside unread. Any other is
   read whole and converted like any other row, with the same pause and rest.
   A look costs one index walk of the table's headers (a few hundred short
   statements for tens of thousands of rows), plus a full read of each row it
   found whose first bytes could not be read cheaply; it repeats while it
   finds any, at most three times, and a fourth only counts.

The summary's `outcome` is `complete` only when nothing visible to the run is
left: busy rows and damaged envelopes, listed (the first 100) and counted,
and the rows written during the run that the last, counting-only look found
but did not read, counted only, are in `remaining`. Those last may be raw
rows, from a raw seal or import still running; the outcome is conservative,
and a rerun, then `status --exact`, settles it. No count is capped. An envelope committed after the run's last
look, by a transaction that was already open while it ran, is not visible to it: hence
the rollback's first step (the codec removed from every environment) and its last
(`status --exact`). The command exits non-zero for anything short of
`complete`, except a `compress` stopped by its own batch limit that left no
busy or damaged row: a run that left one fails whatever else ended it, a
batch limit or a stop included.

Every `audit-bodies` command handles `SIGINT` and `SIGTERM` (as a
container's PID 1 it would otherwise ignore a `SIGTERM`): a read-only one
stops at once, and a conversion before its next row, or its next page of
row headers while it passes over rows it does not convert. A signal that
arrives once the batch is done (`--max-rows`, `--max-new-stored-bytes`)
ends the run `limit`, as the limit would have, so a `compress` exits 0;
the signal was honoured. A crash, a
signal, a refused check or
a lost connection leaves every row either as it was or converted and verified,
never torn. `seal` and `import-audits` write only rows whose bytes are NULL
and a conversion only rows whose bytes are not, so they cannot overwrite each
other; a session advisory lock admits one conversion per database at a time.

A connection that the server or the network closes (a terminated backend,
a restart, a failover) ends a conversion with an error at its next
statement, and the summary of what it did is printed with it. A run that
fails before it has started converting (opening its session, the standby
check, taking its lock, reading the oldest running transaction) prints
only its error. A primary that disappears without closing the connection
(powered off, partitioned away) sends nothing, and the ledger's
connections have no TCP keepalive or user timeout (#886, the general fix
for ledger connections). A conversion therefore bounds each of its own
waits for a reply:

- 120 s for a statement that reads first bytes, no whole value but one of
  at most 1 MiB, or a few rows of catalog: the session's setup, the lock,
  the backlog reading, `compress`'s page of row headers (the first bytes of
  up to 100 values stored uncompressed or in at most 1 MiB), a look's pages
  and first-bytes reads, and a write's `BEGIN`, settings and `ROLLBACK`;
- 3600 s for a page of `decompress`'s row headers, which reads up to 100
  values whole (36 s each);
- 1260 s for a statement that carries a body: a row's read, which the run's
  session does not limit, and its write's `UPDATE`, read-back and
  `COMMIT`, which the server ends within its own 600 s statement and 600 s
  idle limits; the bound is both and a minute more, and a body read gets as
  long as a body sent.

Past its bound the run ends with `no reply from the database within N s
while ...` and its summary, and gives the connection up without using it
again: the row being written was not committed and is as it was, unless
the reply lost was its `COMMIT`'s, when the error names the row and a rerun
settles it as above. A statement kept waiting on a lock that long, for
example behind a `VACUUM FULL`, ends the run the same way. The server ends
the abandoned session, and releases the conversion's lock, within about 2
minutes: the run's session asks for TCP keepalives, a TCP user timeout and,
from PostgreSQL 14 on Linux, a check every 10 s that the client is still
there while a statement runs. Until then a rerun is refused as if another
conversion were running. The stop is read before each row and each page
and during the rests, so the bounded statements of one row (its read, its
write and its read-back), or the first-bytes reads of one page of a look,
can all run before a first `SIGINT` or `SIGTERM` is seen; a second one
exits at once, without a summary. The read-only commands have no such
bounds: a signal abandons them at once.

Throttles, all optional:

- `--duty-cycle F` (default 0.5): after a row that took t, rest
  t × (1 − F) / F.
- `--max-wal-backlog-bytes N` (default 1 GiB): before each row, pause while
  any connected standby, any replication slot or the WAL archive is more than
  N bytes behind the primary. A standby's position is where it has replayed to,
  or for a receiver that never replays (`pg_receivewal`) where it has flushed,
  else written, to; a base backup's walsender is not counted. A slot's is the
  WAL it retains, and the archive's the segments waiting to be archived
  (`pg_ls_archive_statusdir`). A reading this role may not take (a standby
  whose details are hidden, or no access to the archive status) pauses the
  run and says so, as does a standby that reports no position yet: unknown,
  never zero. Grant the role `pg_monitor`, or pass 0 to skip the reading while
  you watch replication and archiving yourself. Any other failure of the
  reading, such as the connection lost to a terminated backend, a restart or a
  failover, ends the run with an error that says so; rerun it. A cascaded
  standby is not visible from the primary; watch its lag directly.
- `--max-rows N` and `--max-new-stored-bytes N`: stop after a bounded batch,
  for example to vacuum and check free disk between batches. The second counts
  the new values as stored (read back after each row), the new space the batch
  takes in either direction: the envelopes for `compress`, the raw values as
  PostgreSQL stores them for `decompress`. The row that reaches the limit is
  finished, with no rest after it; the run then ends `limit` at the next row
  it would convert. A batch that reaches its limit on the last row to convert
  walks on to the end (for `decompress`, through its looks behind the
  cursor) and ends `complete`.

## Disk, WAL and getting space back

A conversion rewrites each value in place. PostgreSQL appends the new TOAST
chunks wherever it has free space and marks the old ones dead; nothing is
returned to the filesystem by the conversion itself. A plain `VACUUM` (or
autovacuum, which the dead chunks trigger) makes the old space reusable inside
the table, and later writes, the conversion's own included, fill it. Only a
rewrite of the table (`VACUUM FULL`, or `pg_repack`) returns space to the
filesystem.

Prototype on this repository's synthetic corpus (37 native-shaped bodies, 1.05
GiB decoded, 16 MB to 303 MB each; PostgreSQL 16, one primary, no standby):

| | before | after `compress` | after `VACUUM` | after `VACUUM FULL` |
| --- | ---: | ---: | ---: | ---: |
| stored values (`pg_column_size`) | 236.4 MB (LZ4) | 65.6 MB | 65.6 MB | 65.6 MB |
| TOAST relation | 242.6 MB | 309.9 MB | 309.9 MB, 241.6 MB of it free | 67.4 MB |
| WAL written | | 319.7 MB | < 0.1 MB | 70.4 MB |

`compress` took 10.5 s (about 100 MB of decoded body a second, one core,
largest body 303 MB, peak memory 1.2 GB) and `decompress` 4.2 s with 322 MB of
WAL. The WAL of the conversion is about the old stored size plus the new one:
with full-page writes, the first change to each old TOAST page after a
checkpoint (marking its chunks dead) logs the whole page.

The figures are per node, since each node converts its own database's
values. For one node's database, S is the stored bytes of its raw values,
the ones to convert, and E their size as envelopes (`benchmark`'s
`corpus.projected_zstd_envelope_bytes`, on a restored copy of that node's
database). Take S from `status` on that node's primary, before the
conversion:

- Plain `status`: `raw.stored_bytes` plus `unclassified.stored_bytes`. Plain
  `status` does not read the first bytes of a value PostgreSQL stores
  compressed in more than 1 MiB, so most of a corpus of large raw bodies is
  counted as unclassified, and `raw.stored_bytes` alone is a small part of
  S. Every unclassified value is raw, apart from the rare envelope
  PostgreSQL stored compressed in more than 1 MiB, so the sum is S or a
  little more.
- `status --exact`: `raw.stored_bytes` is S exactly, but it reads every
  stored value whole, about S of reads on the primary.

Then:

- **Table growth at the peak, per copy:** at most E, the new envelopes
  appended before any dead space is reused; less once autovacuum has run, or
  if the conversion runs in batches with a `VACUUM` between them. Every
  physical copy of that node's database grows the same: a host with its
  primary and a replica on one volume needs 2E free there.
- **WAL:** about S + E on that node, all of it shipped to every standby of its
  primary and to its archive.
  What stays on disk at once is bounded by `max_wal_size`, the replication and
  archive backlog the throttle allows, and any slot that retains more.
- **Reclaim without extra space (the default):** `VACUUM` after the
  conversion, on each node's primary. The filesystem gets nothing back; the
  S − E freed inside the
  table absorbs future seals and imports.
- **Reclaim to the filesystem:** `VACUUM FULL qbit_pool_audit_bundles`, on
  each node's primary, needs E of free space for the new copy plus E of WAL,
  on every physical copy of that node's database, and
  holds an `ACCESS EXCLUSIVE` lock for the whole rewrite, which blocks every
  landing and every artifact read: only with every frontend stopped.
  `pg_repack`, where installed, rewrites online with the same space.
- **Rollback (`decompress`):** writes the raw values back, and PostgreSQL
  compresses them as it stores them, to about S again. While the space
  `compress` freed is still free inside the table (after `VACUUM`, before any
  rewrite), the raw values fill it. Once it has been returned to the
  filesystem (`VACUUM FULL`, `pg_repack`) or reused by later seals and
  imports, `decompress` needs about S of new space per physical copy of each
  node's database, 2S on a volume holding a primary and its replica: several
  times what `compress` needed. Its WAL is about S + E on each node too. The
  dry run prints the decoded size of
  every envelope as an estimate (rollback step 2 says what it leaves out).
- **Reads on a hot standby.** Vacuuming the dead TOAST chunks of converted
  rows is replayed on every hot standby, where it can conflict with a query
  still reading the old versions of those rows; past
  `max_standby_streaming_delay` the standby cancels the query, so a long
  artifact read on a public replica can fail while a conversion and its
  vacuums run. `hot_standby_feedback` on the standby avoids the cancellations
  at the cost of holding back cleanup on the primary; without it, expect some
  failed artifact reads to retry during the conversion.

**A projection from synthetic bodies, not a measurement.** For the corpus the
issue measured (S = 86.93 GiB as PostgreSQL stores it with LZ4, 51.37 GiB as
gzip files), the ratios between codecs measured above (zstd 3.4x to 3.8x
smaller than LZ4, about 2x smaller than gzip -9) put E at roughly 23 to 26
GiB. For each node whose database holds that corpus: about 2 × 25 GiB free for
the in-place conversion on a volume holding its primary and its replica, about
110 GiB of WAL, and for a rollback after the space has been returned, about
2 × 87 GiB. Run `audit-bodies benchmark` on a restored copy of each node's
database for its own number: it measures sampled bodies of that corpus and
projects E.

## Operator procedure

All commands run as the operator against a node's primary, with the frontends
running, and print JSON. `PRISM_DATABASE_URL` selects the database, and each
command acts on that database's rows only: the column is local to each
database (peer sync does not carry it), so every step below that measures,
converts, vacuums, verifies or proves runs on each node's primary in turn
(`benchmark` on a restored copy of each node's database), and its figures are
that node's.

```sh
# On each node's primary: counts, decoded and stored bytes per
# representation, and the table's sizes, of that node's database. Reads the
# first bytes of values stored uncompressed or in at most 1 MiB and
# reports the rest as unclassified; --exact reads every value's. Before a
# conversion, S is raw plus unclassified stored_bytes (see "Disk, WAL and
# getting space back").
qbit-prism-server audit-bodies status

# On a restored copy of each node's database: zstd and gzip -9 on sampled
# bodies, ranked by decoded length (the median and the largest always among
# them; a value stored compressed in more than 1 MiB is ranked by its own
# length), against what the table holds, with the read cost of each and a
# projection for the corpus. Memory: about four times the largest sampled
# body, as for compress; peak_rss_bytes reports what it took.
qbit-prism-server audit-bodies benchmark --sample 16

# What a conversion would do, the instances heartbeating into that node's
# database (check their releases there; another node's readers do not show),
# and the new space it takes: for compress new_value_bytes_upper_bound, the
# most its values can take (every body not known to be an envelope with each
# envelope's header and zstd's worst case, since an envelope is written even
# when it is larger than its body); for decompress new_value_bytes_estimate
# (see Rollback). Changes nothing, and fails.
qbit-prism-server audit-bodies compress

# On each node's primary in turn, the dry run above and then the conversion,
# in batches if disk is tight, with a VACUUM between batches and after the
# last. Resumable: rerun the same command.
qbit-prism-server audit-bodies compress --confirm --max-new-stored-bytes 4000000000
psql "$PRISM_DATABASE_URL" -c 'VACUUM (VERBOSE, TRUNCATE false) qbit_pool_audit_bundles'
qbit-prism-server audit-bodies compress --confirm
psql "$PRISM_DATABASE_URL" -c 'VACUUM (VERBOSE, TRUNCATE false) qbit_pool_audit_bundles'

# On each node's primary: decode every envelope of that node's database and
# check it against its digest and metadata columns. A raw row is not
# checked, but a value PostgreSQL stores compressed in more than 1 MiB is
# read whole to learn that it is raw: before or during a conversion that is
# most of the stored corpus; after one, little beyond the envelopes. Without
# --envelopes-only, every stored body is checked. It fails on a damaged row
# (failures) and on a row it could not check for lack of memory
# (unchecked_rows).
qbit-prism-server audit-bodies verify --envelopes-only

# New seals and imports as envelopes.
PRISM_AUDIT_BODY_CODEC=zstd qbit-prism-server share-archive seal <partition>
PRISM_AUDIT_BODY_CODEC=zstd qbit-prism-server import-audits

# Before a rollback to a release without envelope readers, with
# PRISM_AUDIT_BODY_CODEC removed from every environment, not set to raw
# (see Rollback above), on each
# node's primary in turn: the column is local to each database, so every
# node's envelopes are converted back and proven gone on that node.
qbit-prism-server audit-bodies decompress                 # the space it needs
qbit-prism-server audit-bodies decompress --confirm       # until it exits 0
qbit-prism-server audit-bodies status --exact             # 0 envelopes left
```

`VACUUM (TRUNCATE false)` avoids the brief `ACCESS EXCLUSIVE` lock a vacuum
takes to cut empty pages off the end of the table, whose replay on a hot
standby can cancel the queries reading it.

A standalone database restore (a `pg_dump`, a physical backup or a copy of a
converted database) carries the envelopes byte for byte and serves every
artifact without the audit directory; the legacy gzip sidecars are never
touched. The recovery-evidence export of a converted database matches that
of its restore; between a database before and after a conversion only the
`audits` evidence of the converted rows differs, and `verify` checks those.

## Tests

`crates/qbit-prism-server/src/ledger/audit_body/tests.rs` (no database): the
round trip, every truncation of header and stream, unknown version, codec and
reserved bytes, declared lengths out of range or unrecorded by the frame,
trailing bytes and a second frame, an envelope for another body, a frame
declaring a 2 GiB window (built by hand), and property tests that no damage to an envelope
decodes to other bytes. `ledger/audit_bodies.rs`: the metadata check, the
standby positions the throttle reads, and which summaries fail the command.

`crates/qbit-prism-server/tests/audit_body_compression.rs` (PostgreSQL):
raw, converted, sealed-as-envelope and unsealed native rows side by side
through the artifact route (bytes, `ETag`, 304), the bundle route and both
ledger readers, with `plan`, `status` and `verify`; `import-audits` writing raw
and envelope rows served after their files are gone; a conversion stopped,
bounded, failed by an injected write error and rerun, refused while another
holds the lock, and converted back byte for byte; a row rewritten by another
session during a conversion; a raw row failing its digest; corrupt, truncated,
oversized and future envelopes refused by every reader; a physical copy of a
converted database served without audit files; the recovery evidence
across a conversion, a damaged envelope and a decompress; envelopes PostgreSQL
compressed, counted, verified and exported as envelopes, and large compressed
values reported as unclassified; `decompress` leaving busy and damaged rows
and failing, converting an envelope written behind its cursor, looking behind
its cursor without reading a value it converted (the buffers one page of the
look reads, by `EXPLAIN`, against LZ4-stored raw values), and its batch
limit counted in new stored bytes; a conversion whose backend is terminated,
and one whose reply does not come within its bound;
and metadata columns that disagree with an envelope's body.

## Not measured here

- Production sizes: the payload, table and TOAST sizes before and after, the
  filesystem space recovered, the peak temporary disk, the WAL and the replica
  lag of a conversion on a production-sized restore with a standby. The
  benchmark and the commands above produce those numbers on a restore.
- The codec matrix on the historical corpus itself (legacy `v1` and `v1.1`
  bodies), which may differ from the synthetic native bodies measured here.
- Artifact latency, CPU and memory on the public replica under real traffic,
  for the median and the largest bodies. `benchmark` reports each sampled
  body's fetch, decode and digest times on the host it runs on.
