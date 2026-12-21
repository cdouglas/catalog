# FileIOCatalog Design Notes

High-level design, invariants, and best practices for working in this
codebase. For the intention log the catalog runs on see [LOG.md](LOG.md),
for the catalog file's layout [ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md), and
for the catalog's messages [SPEC.md](SPEC.md), [SPEC_TM.md](SPEC_TM.md) and
[SPEC_ML.md](SPEC_ML.md). Every setting the catalog reads is in
[CONFIGURATION.md](CONFIGURATION.md). For known shortcuts and open issues see
[errata.md](errata.md).

## What This Is

`FileIOCatalog` is an Iceberg catalog whose entire state — namespaces,
tables, views, optionally table metadata, optionally manifest lists — lives
in cloud storage, by default in a single object. There is no separate
metastore. All
mutation goes through cloud-storage conditional writes (`if-match` ETag,
generation number, append offset), provided by the `SupportsAtomicOperations`
extension to `FileIO`.

The catalog is a state machine replicated through an intention log
(intentlog-core, [LOG.md](LOG.md)), and the object is one provider of that
log (`AtomicFileLog`). `LogCatalog`, the catalog's code, runs on any provider:
`FileIOCatalog` is `LogCatalog` over an `AtomicFileLog` by default, and over
the log its `fileio.catalog.log` names otherwise: the segmented log on Azure
Append Blobs (`azure-append`, [LOG_SEGMENTS.md](LOG_SEGMENTS.md)), whose
catalog object holds the checkpoint and its records are in segments, or the
stream log (`kafka`, [KAFKA_LOG.md](KAFKA_LOG.md)), whose records are in a
Kafka topic. The test suites also run it on a shared log whose checkpoints are
stored apart from its records (`InMemorySharedLog`).

The catalog absorbs successive levels of Iceberg state:

| Level                 | External today | Inlined when                        |
|-----------------------|----------------|-------------------------------------|
| Catalog (this project)| —              | always                              |
| `TableMetadata` (JSON)| metadata.json  | `fileio.catalog.inline=true`        |
| Manifest list (Avro)  | snap-*.avro    | `fileio.catalog.inline.manifests=true` |
| Manifest files (Avro) | external       | small ones, `fileio.catalog.inline.manifest.content=true` ([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md)) |
| Data files            | external       | (not absorbed)                      |

When fully inlined, a typical data commit is one ~250-byte atomic write to
one object instead of three writes totalling ~100 KB.

## Architecture

### Snapshot + Mutation

A read of the catalog's log (`CatalogLog.read`) is an **immutable
snapshot**: a `Replica` of the catalog's state (`CatalogState`) at the log
position the read ended at, with the log's committed set. All mutation goes
through a transaction (`CatalogMutation`) that accumulates pending changes
on it and commits them atomically:

1. Read the catalog (`CatalogLog.read`).
2. Stage a `CatalogMutation` on the read.
3. Accumulate changes (`createTable`, `dropNamespace`, etc.).
4. `commit()` appends its intention (`CatalogMutation.intention`) to the
   log as one record.
5. The commit loop (intentlog-core's `LogRuntime.commit`) handles what
   the log reports. After a CAS conflict it replays the new log, checks
   the record's preconditions again, and rebases the same record onto it;
   after a lost append race it resends the same record at the new tail;
   it resends a throttled write after a backoff
   (`fileio.catalog.throttle.retry.min-wait-ms`); it waits a random,
   growing time after each lost race before it reads again, a few of
   its writes' observed latency at first
   (`fileio.catalog.race.retry.basis`); and it settles a write
   whose outcome it did not learn by reading the log for the
   transaction's record, after the same wait, or throws
   `CommitStateUnknownException` (I10). A
   record whose preconditions fail goes back to the caller: the catalog
   (`LogCatalog`) stages a catalog operation again on a fresh read
   (`commitOnAFreshRead`), after the same wait, up to five times, and
   Iceberg re-applies a table commit; a catalog transaction is staged
   again once, on the read its record was rejected on, if only its writes
   that read nothing failed there (or on a fresh read, if a change was
   refused as it staged on the newest read its catalog had), and fails
   otherwise ([errata.md](errata.md) §D12;
   [CATALOG_TRANSACTIONS.md](CATALOG_TRANSACTIONS.md) "One read"). See
   [LOG.md](LOG.md) §"The commit loop".

### Two Mutation Strategies

On the catalog file, every commit is either:

- **Append** — append a length-prefixed intention record to the end of
  the file, conditional on the file's current length.
- **CAS** — atomically replace the entire file with
  `[header][checkpoint][gc][page-outs][record]`, conditional on the file's
  ETag/generation.

Append is fast and incremental; CAS is full-rewrite but compacts the log.
A commit appends while it can, and its writer compacts after it landed once
the log passes its thresholds, by a CAS that holds no record of its own
(§"Compaction Trigger"); a commit replaces the file with its record where
it cannot append (the store takes no append, or refused one as full). See
[ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md) §"Commits on one object". On a log with checkpoints apart, every commit
appends, and a writer whose commit landed compacts by its log's
compaction policy: a GC record, a checkpoint through it, a trim
([LOG.md](LOG.md) §"Compaction").

### Codec Layout

Three codecs cooperate at write/read time:

- `ProtoCodec` handles catalog-level messages: `Checkpoint`, `Intention`,
  `Action` oneof, all catalog/namespace/table/view actions. The envelope around
  them (log.proto) is intentlog-core's `LogEnvelope`.
- `InlineDeltaCodec` handles inline TM delta messages:
  `TableMetadataDelta`, every `TableMetadataUpdate` type,
  `CompactSummary`. The `ManifestFileEntry` an `AddManifestDelta`
  carries is encoded by `ProtoCodec`, which also writes it in the
  checkpoint's manifest pool.
- `InlineMetadataCodec` (with two implementations,
  `StructuralInlineMetadataCodec` and `GzipInlineMetadataCodec`)
  encodes full `TableMetadata` bytes inside `InlineTable`,
  `CreateTableInline`, and `UpdateTableInline.full_metadata`. The codec
  used is identified by a per-record tag on the wire
  (`CODEC_STRUCTURAL` / `CODEC_JSON_GZIP`); see
  [SPEC_TM.md](SPEC_TM.md) §"Inline-TM codecs". The
  writer's `fileio.catalog.inline.tm.codec` property selects the codec
  for new writes; decode always follows the wire tag, so codecs can
  mix freely within a single catalog file.

`ProtoCodec` and `InlineDeltaCodec` write protobuf by hand; nothing is
generated from `catalog.proto`. Inline TM bytes are opaque `bytes`
fields in it, in the format their codec tag names. `catalog.proto`
declares every field the codecs write, with the wire type they use, and
two tests hold it to that: `CatalogProto` checks every catalog
file the suites and fuzzers write against it (through
`CheckpointRoundTrip`), and `TestFormatExplorer` checks the codecs'
field-number constants against it in both directions. So a protobuf
tool given `catalog.proto` decodes the checkpoint and each log record
(past the file's header and length prefixes). The one departure from
`protoc`'s output, a negative int32 as a 5-byte varint, is one `protoc`
readers accept (see the header of `catalog.proto`).

### Replay State

Replay keeps each inline table as fields, not as Iceberg objects.
`CatalogState` maps a table to an `InlineTable`, which holds the table's
encoded bytes, its `TableFields`, or both, and makes either from the
other when asked. `TableFields` holds `TableMetadata`'s fields; its
snapshots and snapshot log are `Chain`s, append-only lists that
successive states share, and its metadata log a `Window`, the newest
entries of such a list up to `write.metadata.previous-versions-max`, so
that a record extends each in place rather than copying it. Landing,
`TableChange` and the encodings read a table through `MetadataView`,
which `TableFields` implements, and which adapts a `TableMetadata` too.

- Every delta applies to the fields (`NativeDelta`), in passes as the
  writer's builders ran: the table updates between two manifest updates
  are one build. The snapshot updates (`AddSnapshot`, `SetSnapshotRef`,
  `RemoveSnapshots`), properties, statistics and both logs apply to the
  fields, reproducing `TableMetadata.Builder` exactly: the sequence-number
  and row-id checks, the next row id, the refs a removal leaves dangling,
  the snapshot log with intermediate snapshots suppressed and the history
  before a removed snapshot cleared, one metadata-log entry per record
  (trimmed to `write.metadata.previous-versions-max`) and last-updated-ms.
  The head updates (location, schemas, specs, sort orders, and the
  removal of schemas and specs) go through the builder on the table's
  head, its metadata without snapshots, refs, logs or statistics, none of
  which they read. So no record's replay builds the whole table
  (SNAPSHOT_PAGING.md "Native replay").
- A full update of an inline table is head only (`head_only`): the
  table's head with only the snapshots its base lacks and its refs'
  targets, and the ids of the base's snapshots it drops
  (`removed_snapshot_ids`); replay keeps the base's other snapshots, in
  their order, and appends the new ones (`NativeDelta.full`), when the
  table is next read, so a table no record or load needs is never
  decoded. Full metadata without `head_only` is the whole table, which
  replaces the table's (a pointer table returning to inline storage).
- Iceberg's objects are made on demand, not per record: a
  `TableMetadata` when a table is loaded (built directly by
  `InlineTableMetadata.create` and kept per version), the encoded bytes
  when a checkpoint is written, a builder only on a table's head.
  That the catalog can produce every object a v3 table would have stored
  (metadata, manifest lists) is the compatibility it keeps; producing
  them is not replay's job.
- `CatalogState` shares what a batch of records leaves alone: its maps
  keyed by namespace, table or view are `SharedMap`s, each in buckets
  of HashMaps by key hash (at least 256, and twice as many whenever a
  map passes 32 entries a bucket on average), of which a builder
  continuing a state copies only the buckets it changes (at most about
  32 entries each, however many tables) and, once, the array of
  buckets of each map it changes; a table's manifest pool and lists
  are persistent maps (`PersistentMap`, a hash array mapped trie), so a
  change copies the few nodes on its path and building a state copies
  nothing; a table's conflict-encoding state is copied on its first change in a
  builder. The committed set is kept as blocks of packed runs, which a
  build prepends to (LOG.md "The committed set and GC"). So a
  fold costs its records, not the catalog. A load reuses the
  `InlineSnapshot`s earlier loads made (`LogCatalog.InlineSnapshots`),
  which the catalog forgets with the pages it read of the table once the
  table is gone: at its drop through the catalog, and at a load of the
  newest state it read that holds no inline table of that id (dropped by
  another writer, or moved to a metadata file). It keeps them, and the rest of
  its tables' decoded forms, within a budget, evicting those of the tables it
  used least recently ([CLIENT_MEMORY.md](CLIENT_MEMORY.md)).
- In the test suites (surefire sets `-Dfileio.catalog.replay.check=true`),
  every native apply also runs through the builder on the whole table
  (`InlineDeltaCodec.applyDelta`) and must give the same metadata, or
  both reject the record; every full update a writer sends must replay to
  the metadata it commits (`LogCatalog.checkFullUpdate`); and every encode
  of an inline table must round-trip exactly (I11).

Replay folds over 100,000 records/s on a 300-snapshot inline table, where
decoding the table, applying each delta through Iceberg's builder and
encoding the table again managed about 200
([REPLAY_BENCH_RESULTS.md](REPLAY_BENCH_RESULTS.md), the JMH
`ReplayBench`).

### Checkpoint memo

A checkpoint writes an inline table that has not changed since a decode
or an earlier encode of the catalog as the bytes it had then
(`CheckpointMemo`), rather than encoding it again. A table's encoding is a
function of its row, inline metadata, manifest prefix, pool, lists and
conflict state, and each of those is immutable once a state holds it: a
builder copies a pool, a list map or a conflict state before it changes
one, and replaces a row or an inline table. So the same objects encode to
the same bytes (I11), and the memo matches them by identity, never by
content. A decode records each table's bytes beside the objects it made of
them, and an encode records what it wrote.

The entry is a field of the table's row (`TblEntry.encoded`), which no
other table holds and the table's next version replaces, so it lives as
long as some state holds the row: each line of states folded from one
decode keeps its tables' encodings, and a line no state continues takes
them with it, in the same collection. A map keyed weakly by the row would
keep each entry's table, pool and lists for an old-generation cycle or
more after the row died, and in a CAS mode, where every state has rows of
its own, every state's tables between cycles. One memo serves one
catalog's state machine. With `fileio.catalog.replay.check` (the suites)
each reuse is checked against a fresh encoding (`TestCheckpointMemo`);
`fileio.catalog.checkpoint.memoize` false encodes every table on every
checkpoint, for ablation. The memo also lets a checkpoint the runtime
stores leave each table as bytes alone ([CLIENT_MEMORY.md](CLIENT_MEMORY.md)
"Rule 1: a checkpoint leaves each table it encodes as bytes").

### Component Separation

This project consumes Iceberg as a Maven SNAPSHOT artifact. The
`SupportsAtomicOperations` interface, the `ManifestListSink` extension
point, and the cloud-provider `SupportsAtomicOperations` implementations
(`S3FileIO`, `GCSFileIO`, `ADLSFileIO`) all live in the iceberg fork
(branch `atomicio`, see the [README](../README.md)). The catalog format
and the FileIO catalog itself live here, in modules:

- `intentlog-core`: the intention log, with no Iceberg in it (the
  enforcer bans Iceberg, Hadoop and Guava): the SPIs, replay, the
  committed set, the commit loop, the envelope, and the SPIs of segment
  and record stores.
- `intentlog-fileio`: the providers over a `SupportsAtomicOperations`
  object: `AtomicFileLog` (the one-object log), `SegmentedLog` and
  `StreamLog`.
- `intentlog-memory`: `InMemorySharedLog`, a shared log with checkpoints
  apart, and in-memory record streams.
- `intentlog-azure` and `intentlog-kafka`: the segmented log's segments on
  Azure Append Blobs, and the stream log's records in Kafka.
- `intentlog-testkit`: the provider contract and the commit-protocol
  fuzzer.
- `iceberg-fileio-catalog`: the catalog, its state machine and codecs.
- `iceberg-fileio-catalog-runtime`: the jar an engine loads beside
  Iceberg's runtime; the engine integration tests are in
  `iceberg-fileio-spark-it`, `iceberg-fileio-flink-it` and
  `iceberg-fileio-kafka-connect-it`.

## Invariants

These hold in the current code and must not regress. I1, I2, I6, I10 and
I11 are the intention log's, for any state machine on any provider; each
says what the catalog adds.

### I1. One intention record per commit

A commit (`LogRuntime.commit`) writes its intention as one record, in one
atomic write: an append, or the replace that compacts. Replay applies the
record whole or not at all, and every resend of it is the same bytes under
the same id. So a reader never sees part of a commit.

In the catalog, a single `doCommit` / `commitTransaction` stages one
intention, with one action per affected table. Every configuration is
subject to this rule:

- **pointer**: one `UpdateTableLocation` / `CreateTable` action referencing
  a pre-written `v<N>.metadata.json`.
- **TM inline**: one `UpdateTableInline` / `CreateTableInline` action
  carrying delta or full metadata (codec-encoded).
- **TM+ML inline (update)**: one `UpdateTableInline` action whose delta
  carries the TM updates *and* the per-snapshot `AddManifestDelta` /
  `RemoveManifestDelta` entries in the same blob.
- **TM+ML inline (create-with-snapshots)**: one `CreateTableInline`
  action whose `metadata` carries the codec-encoded TM (with sentinel
  manifest-list locations for every freshly-created snapshot) and
  whose optional `delta` field carries the matching `AddManifestDelta`
  entries that populate the pool. Apply runs the create and the
  manifest-pool fill in the same `Action.apply()` call.

A compaction or crash mid-flight must not be able to observe a half-applied
commit. ML actions are never written separately from the TM action that
introduces the snapshot they belong to.

### I2. A record applies at most once

Replay applies a record once, whatever copies of it the log holds: a resend
after a lost reply or a lost race, a send the log throttled and that landed
beside its retry, a request delayed in flight. The committed set skips a
copy whose id it holds, and its GC horizon one whose id GC may have dropped
([LOG.md](LOG.md) §"The committed set and GC"). This holds for any state
machine, blind writes included. The protocol fuzzers append a copy of any
record that ever landed, trimmed or compacted ones included, and require
that the state, the committed set and the horizon do not change.

The catalog adds a second line of defence: each action's `verify` checks
preconditions (table version, namespace versions, read-set versions), and
each action's `apply` mutates state so a replay of the same record against
the post-apply state fails `verify` (S2, S3). Both must hold, but for a
change of properties alone by key (SPEC.md §"Property Changes"): it reads
nothing of its namespace, view or table but that it is there, so a copy of
it would apply again, and the committed set alone keeps it once. A versioned
one's copy fails on the version it read, which it moved. (A blind append's
copy still fails on its snapshot ids.)

`apply()` bumps the version of any entity whose state it mutates: the
table on a table update or rename, the namespace's *properties version*
on `SetNamespaceProperty` and `RemoveNamespaceProperty` (in either form),
and the *parent namespace's version* (its children's) on actions that
change its children set (`CreateNamespace`, `DropNamespace`, `CreateTable`,
`CreateTableInline`, `DropTable`, and the views'). `RenameTable` bumps both
the source and the destination namespace. A namespace's two versions are
apart, as a table's concerns are stamped apart: a versioned property change
reads the properties version alone, one by key only that the namespace
exists, a namespace's drop and a binding by version the children's.

### I3. Inline metadata rotation preserves the manifest pool

Replaying an inline TM update (delta, full, or pointer-eviction) must
never silently drop the catalog's per-table manifest pool unless the
eviction is explicitly to pointer mode. `updateInlineMetadata` preserves
the pool; `removeInlineMetadata` clears it. Callers pick by intent, not
convenience. Every `UpdateTableLocation` is such an eviction: a table is
inline or a pointer table, never both, and the metadata file it names
carries a manifest list file for every snapshot (its writer wrote the
inline ones out first). An inline table's pool holds exactly the
manifests its lists name, each under its own path; each list names a
manifest once; and the table has a list for exactly each snapshot whose
manifest list is an `inline://` sentinel (a load skips a path the pool
lacks, so a lost entry would read as a manifest missing, not an error).
`CheckpointRoundTrip` checks this on every catalog file the suites and
fuzzers write (`malformedLists`).

### I3a. A committed snapshot's manifest list never changes

Whether a snapshot's list is inline or a file, and whichever writer
reads it, it lists the same manifests with the same entries (sequence
numbers, spec, adding snapshot, counts, first row id). A delta sends
the lists of only the snapshots it adds, taken from the snapshots
themselves. A full-metadata commit (a create, or an update in full
mode) also sends the list of every inline snapshot it names that the
table no longer holds a list for: its handle loaded the table inline,
and another writer has since evicted it (a replace transaction commits
the snapshots it loaded). Eviction writes inline lists to
files unchanged; a new inline snapshot on a parent whose list is a file
carries its whole list. `TestCatalogFaultProperties` checks this after
every operation, and in v3 tables that a data file's row ids never
change. It checks the numbers each commit assigned too, which replay
assigns again to a record it merges onto a changed table (`Landing`):
from v2, a snapshot's sequence number is above its parent's, at most the
table's last and no other snapshot's, and its manifests' are at most its
own, the ones it wrote its own; in v3, its snapshots' row ids are apart
and below the table's next. And it loads each table through a reader
that has read nothing before, which must read what the checker reads,
whose loads reuse what earlier loads made.

### I4. Inline replay is deterministic

Every reader that replays the same records rebuilds the same metadata
for every inline table, whatever its clock. I6 and I7 rest on this: a
compactor writes a checkpoint of the state it replayed, and a delta
must replay to the metadata its writer committed. The location a table
loads from does not depend on the bytes: it is
`inline://<table>#<id>.<version>` (`LogCatalog.metadataLocation`), keyed
by the table's id and version, so `BaseMetastoreTableOperations` reloads
when the table's version changes, and a table dropped and created again
under its name is another table (see [SPEC_TM.md](SPEC_TM.md) §"Table
Loading").

Two operational rules keep replay deterministic:

1. The base a delta applies to has its version's location,
   `inline://<table>#<id>.<version>`, the one a load of that version
   reports, as its `metadataFileLocation`, not null. Without it,
   `Builder.buildFrom(base).discardChanges().build()` skips
   `addPreviousFile` and the new TM's metadata-log loses the entry for
   the prior version. `NativeDelta` adds the same entry.
2. Every builder replay opens is pinned to the writer's last-updated-ms,
   which the delta carries (`setLastUpdatedMillis`), **before** any update
   is applied. `Builder.lastUpdatedMillis` starts null, and both
   `Builder.setRef` for `main` and `Builder.build` then stamp
   `System.currentTimeMillis()`: setRef as the snapshot-log time of a move
   to a snapshot the builder did not add, build as the table's
   last-updated-ms. `Builder.addSnapshot` does not set the field
   (Iceberg 1.12.0), so a delta that only adds a snapshot needs the pin
   too.

A delta's new snapshots are added in the same builder as its refs and
other metadata updates, as a writer's commit adds its snapshot and moves
the branch in one builder: Iceberg logs main's move to a snapshot that
builder added at the snapshot's own timestamp, which replay reconstructs
as the delta's last-updated-ms plus `timestampDeltaMs`, and a move to any
other snapshot (a rollback) at last-updated-ms.

### I5. Inline-ML snapshots encode as sentinels, never as embedded paths

Every `Snapshot` written into inline-mode `TableMetadata` bytes carries
a non-null `manifestListLocation()`. For snapshots whose manifest list
lives in the catalog's manifest pool (inline-ML), that location is the
sentinel `inline://<snapshotId>`. The `InlineSnapshot` type (which
returns `null` from `manifestListLocation()`) is a runtime in-memory
representation only — before any codec encode of `TableMetadata`
that contains `InlineSnapshot` instances, the snapshots must be
rewritten to `BaseSnapshot` with the sentinel set, using
`TableMetadata.Builder.replaceSnapshots`. The rewrite is the only path
that keeps both codecs (`gzip` and `structural`) producing the same
on-wire shape: a `manifest-list` field with the sentinel, no embedded
`manifests` array, no v1-style path list.

On the read side, `wrapInlineManifests` (`LogCatalog`) reverses the
transformation by swapping each sentinel-bearing `BaseSnapshot` for an
`InlineSnapshot` whose `manifests` come from the pool. Loading rejects
a sentinel without a matching pool entry (`IllegalStateException`,
"catalog state corrupt") — catalog state must always satisfy "sentinel
⇒ pool entry".

The delta-update path emits sentinels through `AddSnapshotUpdate`
(which encodes the manifest-list suffix; for inline-ML the suffix is
empty and the consumer reconstructs `inline://<snapshotId>`). The
full-mode and pointer-mode write paths rely on the I5 rewrite.

### I6. A checkpoint holds exactly the replayed state

Compaction writes a checkpoint of the state a writer replayed from the
checkpoint and log: the log's id, the committed set and its horizon
exactly, and the state machine's `encodeCheckpoint` of the state, which
must round-trip (S4). So replaying the log and decoding a checkpoint of
the result must give the same state. For the catalog: every namespace by
id, with its version and removals, and its properties; every view by id,
with its version and its metadata, inline or a file's location; every
table by id, with its version, metadata location, inline metadata, codec, manifest
list prefix, manifest pool (each manifest with its ordinal, and the
table's next ordinal), manifest lists, sealed snapshot blocks (each
block's digest, Merkle root, leaf count, live ids and the table version
that sealed it) and conflict-encoding state; the catalog's conflict
encoding and snapshot paging (B and W); and the name lookups, id
counters and committed-transaction set. Two things in a replayed state
are not in a checkpoint, by design: a sealed block's page bytes until a
compactor stores them, which the runtime puts before any checkpoint it
writes (`StateMachine.pages`), and the pages a record dropped that no
compactor has deleted yet, which a sweep finds instead. An apply step
may not leave state a checkpoint does not represent: a table with both
a metadata location and inline metadata (the next compaction would keep
only the inline copy), inline state for a dropped table, an inline table
without a prefix.
`CheckpointRoundTrip` checks every catalog file written in
`TestCatalogFaultProperties`, `TestMultiWriterProperties` and the
`TestLocalCatalog*` suites: it compares all of the above but the sealed
blocks and the snapshot paging, whose pages it checks against the newest
root instead (`snapshotPagesProblem`: each page exists and holds its
block's live snapshots).

### I7. A delta replays to the metadata its writer committed

An inline delta must hold every change of its commit, or
`InlineDeltaCodec.computeDelta` must refuse it (return null, so the
commit sends the full metadata). A change the delta has no update for
and does not refuse is lost on replay: a format-version upgrade or a
removed ref made alongside another change, a schema id or count of 0
written as absent, a value derived on replay that the commit did not
derive the same way. Replay must also build as the writer did:
TableMetadata.Builder checks the default spec and sort order against the
current schema on every build, so a run of metadata updates is applied
to one builder and built once (an intermediate state of a replace to a
schema without the partition column does not validate), with the
commit's new snapshots in it (Iceberg logs main's move to a snapshot at
the snapshot's time only if the same builder added it). And it must
number new schemas and specs as the writer did: the builder gives each
the id of an equal one, else one past the last schema or spec id the
table assigned, and replay adds before it removes (a transaction that
cleans up unused specs, then goes back to one). Replay's last column,
partition, schema and spec ids are the base's, up to the highest in the
schemas and specs it adds, so a commit whose last id is above those goes
in full (a transaction that adds a partition field, removes it, and
cleans up the spec that had it). The last schema and spec ids outlive
the schemas and specs that raised them, so no id names two (SPEC_TM.md
"Schema and spec id counters"). `TestInlineDeltaProperties` runs random
Iceberg operations and checks that each commit's delta, replayed on its
base as the inline codec stores it, gives the committed metadata, and
that the codec stores every version exactly, metadata-log paths and
summary values included.

### I8. An inline catalog reads like a pointer catalog

Storing a table inline -- its metadata, its manifest lists, or both --
changes how it is stored, not what a reader sees. The same operations
on a table in a pointer catalog and on one in an inline catalog must
commit or fail alike and read back the same: format version, sequence
numbers and next row id, schemas, specs, sort orders and properties,
snapshots (by position, with their summaries and row-id fields) and
their manifest lists entry by entry and in order, refs and the snapshot
log, and every ref's live data and delete files with their sequence
numbers and row ids. Snapshot ids, UUIDs, timestamps and the names of
manifest and metadata files differ. `TestInlineDifferentialProperties`
checks this after every step of generated schedules, in each inline
mode, with tables moving in and out of inline storage, the metadata
log's length (its bound changes too), and that a worker
sent the inline table (`SerializableTable`, as Spark and Flink send it,
by Java serialization and by Kryo) reads it as the table.

### I9. A catalog operation that races others ends as a serial run

A catalog operation -- a namespace create, drop or property change, a
table create, drop, rename or property change -- depends on what it
read only through its preconditions, which it checks again when its
write conflicts. So one whose writes others' operations preceded must
report what it would have, and leave the catalog as it would, had it
run after them: return the same value or fail the same way, with the
same namespaces, properties and tables. `TestCatalogRaceProperties`
runs one operation with another just before its first write and a
third just before its second, in mixed modes, against a serial run of
the same operations on another copy.

### I10. A landed commit is never reported as failed

A commit's outcome is one of three, and a caller can rely on each: it
returned (the intention took effect, once), it was rejected
(`CommitRejectedException`: it did not and never will), or it is unknown.
The commit loop rejects a commit only before any write, or after a read
of the log that shows its record rejected or absent with no write of it
still able to land. A write whose outcome it did not learn -- a lost
reply, a failed read-back, a throttled write that may have landed -- it
settles by reading the log; if that read fails, or the loop runs out of
attempts while such a write may still be in flight, the commit is
unknown. So is a commit whose id the committed set's GC horizon has
passed, if one of its writes may have landed; otherwise it is rejected,
since replay rejects its record from then on. A retention
shorter than a commit takes is legal but lossy: it makes this case
common, but never incorrect ([LOG.md](LOG.md) "The committed set and
GC"). A writer judges its record by replay's judgment where it landed
before the committed set,
since another compactor's GC can drop the id of a record that applied;
and on a log without conditional appends, it counts a throttled send as
a write that may have landed, never lets a read fall behind the one it
staged on, and settles a write only on a read whose records include it
([LOG.md](LOG.md) §"The commit loop").

**When a commit may be unknown** (`LogRuntime`'s commit loop). Only
after a write of it that may have landed, or an interrupt. A write may
have landed if its reply was lost; its read back failed, lagged past the
visibility wait, or lacked its record; storage throttled it on every
send; it failed its condition (a transport retry of a write that landed
does); or, on a log without conditional appends, storage throttled it
before a send of it that landed. Such a write leaves the commit unknown
when the loop cannot settle it: the read that would fails; a page its
id's lookup needs cannot be read; its id is at or below the horizon; a
later write of the commit fails before it is sent or is refused; the
attempts run out while the write may still land, or, on a log whose
reads may lag, with no read past the tail its lost append named; or the
write was the log's creation, and
the read finds no creation of its own. A commit interrupted while it
waits to send or read again is unknown too. Every other commit ends
committed or rejected, so one none of whose writes failed, was
throttled, lost a race or failed its read back, and that was not
interrupted, is never unknown.

For the catalog the stakes are files: Iceberg deletes a commit's new
files when it fails with `CommitFailedException` (a `CleanableFailure`),
and a caller may run a failed commit again, so a commit that landed must
not report failure. `CatalogLog` maps a rejection to
`CommitFailedException` (or the conflict it explains; a record larger
than the log stores to `RecordTooLargeException`, and a write the store
refused with an error the same write gets again to
`CommitRefusedException`, both `CleanableFailure`s that Iceberg does not
retry) and an unknown outcome to `CommitStateUnknownException`. Work after the commit lands
does not change its outcome: the catalog deletes the metadata files that
dropped out of a table's log through `CatalogUtil.deleteFiles`, which
logs a failure instead of throwing it, and a drop with purge deletes the
table's files once its record lands, logging a file it cannot read or
delete, in a catalog transaction too. A purge
does not run again: a writer that fails after the drop landed leaves the
table's files, which no catalog entry names any more, for a GC by listing
the table's location. A drop that keeps an inline table's files, forced
past a failure to write the table to its metadata directory
(`fileio.catalog.drop.force`), leaves them the same way. Before a commit,
an operation may write files that only its record names, each under a
name of its own: a metadata file and its manifest lists, for an update or
create that goes to a metadata file, and the version of an inline table
a drop keeps the files of. If the commit definitely failed (a
`CleanableFailure`, or `AlreadyExistsException`), the operation hands
them to the catalog's cleanup (`CommitCleanup`), which deletes them off
its thread, on a small pool of daemon threads the JVM's catalogs share;
after an unknown outcome they stay, as its record may name them, for a GC
by listing. Pages are
never among them: a page's name is its content's address, which another
writer's record may name, and only a sweep deletes pages.
`TestCatalogFaultProperties`,
`TestMultiWriterProperties` and the `CommitProtocol` fuzzer check that an
operation reported failed any way but unknown did not take effect, and the
latter two check it again once every delayed write has landed.

### I11. A checkpoint is the replay of the log through its position

Every checkpoint holds exactly what replay of the log through its position
reaches, whoever wrote it and whatever their clock said. So every
checkpoint at one position is the same, and readers that start from
different checkpoints of one log apply the same records and agree. Only a
GC record moves the committed set's horizon; a checkpoint never filters
the set by its writer's clock, which would make readers of a shared log
disagree (the TLA+ models' `ckclock` switch). A
compaction on the catalog file writes the checkpoint of the version it
replaces, then its GC record, then its own record; a compaction on a
shared log appends its GC record first and checkpoints after it
([LOG.md](LOG.md) §"Compaction"). `CheckpointRoundTrip` checks every
replace in the local suites and the fuzzers (its checkpoint equals the
replay of the version replaced, committed set and horizon included);
`InMemorySharedLog` refuses a second checkpoint at a position that
differs from the first; and the `CommitProtocol` and multi-writer
fuzzers check every stored checkpoint against a replay of the log
through it.

For the catalog, a checkpoint writes each inline table's encoded bytes,
while replay may hold the table only as fields (§"Replay State"), so the
inline codec must round-trip exactly: decoding a table's encoding and
encoding the result again gives the same bytes, the order of every map
included. The structural codec writes a snapshot block's summaries as
their keys, the shapes (key lists, in order) the summaries have, and a
column per key, each in its form of fewest bytes (`SummaryBlock`): the
bytes are a function of the snapshots and their order, a decode gives
back each summary's keys in its order, and a decode refuses a block in
any other form, which no writer writes. The checkpoint writes what
the catalog's state holds in maps (namespaces, tables, properties, an
inline table's manifest pool and lists) in the
order of their keys, not in a map's iteration order, which depends on how
the map was built: a fold of a read onto a replica and a replay of the
whole view build their maps differently, and the runtime's check compares
the two. A codec that normalized an order a table's encoding keeps would
make a compaction's checkpoint differ from the replay it replaced
(`TestBlindAppendEncoding` checks I11). In the suites, `InlineTable`
checks the round trip on every encode.

### I12. A conflict encoding admits only what Iceberg's retry commits

Every conflict encoding (`ConflictEncoding`, [SPEC.md](SPEC.md)
§"Conflict Encodings") meets one contract, so the encoding decides how
many records conflict, never what a table holds:

1. **Deterministic** (S1): its witness and its judgment are functions of
   the record and the state replay reached, so every reader admits the
   same records (I4, I11). Its state is in the checkpoint
   (`conflict_state`).
2. **Stable** (S2): a record it rejects where it lands, it rejects at
   every later position, since a writer that read the log may already
   have reported the rejection (I10). A condition that could flip back
   (a ref rolled back, an id reused, a snapshot expired) is guarded by
   stamps that only grow, or by what never comes back (a removed
   snapshot).
3. **Total**: it never throws; what it cannot decode, it coarsens.
4. **Coarsens when blind**, to the Lamport witness, the version read: a
   pointer table, full metadata, a read pin, a pinned update (a catalog
   transaction's update of a table that is not an inline delta,
   [errata.md](errata.md) §D12, or an update Iceberg commits once), a
   record without the footprint it needs.
5. **Merges exactly**: a record admitted on a changed table goes through
   `Landing`, which finalizes its late-bound fields as Iceberg's retry
   would ([SPEC_TM.md](SPEC_TM.md) §"Late-bound fields"), and an
   encoding admits a record only where that merge succeeds.
6. **No false negatives**: what it admits on a changed table is what
   Iceberg's retry of the operation commits there, logically the same
   table.

Each encoding's test extends `ConflictEncodingContract` (S1, S2, the
version a merged record moves the table to, totality).
`TestRebaseProperties` is the oracle of 5 and 6: an operation runs after
a window of commits it did not see, under the encoding and under a
reference that conflicts on the whole version and lets Iceberg retry,
and the two must end alike; it was calibrated against mutants of the
encodings (`fuzz/mutants`). Alike means logically, whatever the
manifests' layout. Where the operation conflicts in both runs and Iceberg's
retry commits it in both, its snapshots are compared without the delete
files that apply to no row there: Iceberg drops those only from a manifest
it filters for another reason (#11131), so which it drops depends on how
the list groups them, and a merged record and its retry group them
differently. Each run, and its reference, must also hold
what holds of any table, whoever committed it (`TableViews`' invariants):
every snapshot keeps the sequence numbers and row ids its parent gave the
files it carries, and every manifest says what its entries hold. Two runs
that end alike can share a defect: where the merge refuses a record (one
that adds more than one snapshot to a table that has moved), the subject
falls back to Iceberg's retry, the reference's own code, and only the
invariants saw that retry's stale sequence numbers (C36 (retry keeps stale
manifest seqs)). A catalog transaction, which Iceberg never retries, has as
its reference its members committed table by table, each table's as an
Iceberg table transaction staged on the same read and retried after the
window: a record admitted must leave both its tables as those do, and one
rejected must leave both as the window did (errata D12).
`TestConflictMatrix` holds the matrix below.

### I13. No namespace holds a table and a view of one name

A namespace's tables and views share one set of names, as Iceberg's view
catalogs require (VIEWS.md V7): every action that binds a name in a
namespace (a table's or a view's create, a rename's new name) checks it
against both kinds, by the condition its writer sent, and a name is freed
only by an action that adds to the namespace's removals, of either kind.
So the rule is stable (S2): a create that lost to the other kind's entity
of its name stays rejected once that entity is dropped or renamed away (the
cross-kind create ABA). `spec/WellFormed` checks the invariant after every
apply, and `TestViewActions$SharedNames` holds a race of each kind. The
TLA+ models state it as `WellNamed` (spec/tla/README.md "Tables and
views"), and their switches for the cross-kind check and a view drop's
removals each break a property.

## Operation × Operation Conflict Matrix

The matrices below fall out of I2 (action versions are bumped on apply)
and the rules in [SPEC.md](SPEC.md) §"Action Verification Rules". They are
the *enforced* rules, backed by `TestProtoActions$ConflictTests` (by the
namespace's version) and `TestProtoActions$ByNameConflictTests` (by name).
An action that binds a name (CN↓, CT, CTI, RT') binds it by the condition
its writer sent (`fileio.catalog.create.condition`): the first matrix is
the `namespace` condition's, and every other action's; the second gives
the binding actions' columns under `name`, the default.

Each row is the **first** action applied (A); each column is a **second**
action (B) whose preconditions were captured against the pre-A state and
is applied to the post-A state. Cells hold:

- **✓** — the pair composes; B.verify succeeds.
- a field name — B.verify fails because A bumped that field.
- **—** — the pair is not meaningful (target doesn't exist).

Assumptions: same namespace or same table unless otherwise noted. Ops on
*different* namespaces/tables always compose. `CN↓` = create child under
the same parent.

|          | CN↓  | DN   | SP   | RP   | CT   | CTI  | DT    | UT    | RT'   | RT    |
|----------|------|------|------|------|------|------|-------|-------|-------|-------|
| **CN↓**  | ns v | ns v | ✓    | ✓    | ns v | ns v | ✓     | ✓     | ns v  | ✓     |
| **DN**   | —    | ns v | gone | gone | ns v | ns v | —     | —     | —     | —     |
| **SP**   | ✓    | ✓    | ns p | ns p | ✓    | ✓    | ✓     | ✓     | ✓     | ✓     |
| **RP**   | ✓    | ✓    | ns p | ns p | ✓    | ✓    | ✓     | ✓     | ✓     | ✓     |
| **CT**   | ns v | ns v | ✓    | ✓    | ns v | ns v | ✓     | ✓     | ns v  | ✓     |
| **CTI**  | ns v | ns v | ✓    | ✓    | ns v | ns v | ✓     | ✓     | ns v  | ✓     |
| **DT**   | ns v | —    | ✓    | ✓    | ns v | ns v | —     | tbl v | tbl v | tbl v |
| **UT**   | ✓    | —    | ✓    | ✓    | ✓    | ✓    | tbl v | tbl v | tbl v | tbl v |
| **RT'**  | ns v | —    | ✓    | ✓    | ns v | ns v | tbl v | tbl v | tbl v | tbl v |
| **RT**   | ✓    | ✓    | ✓    | ✓    | ✓    | ✓    | ✓     | ✓     | ✓     | ✓     |

Views (VIEWS.md) add four actions that fall in the same pattern:
`CreateView` binds a name as `CT` does (its row and column are `CT`'s), `RenameView` as
`RT'` does, `DropView` as `DT` does, and `UpdateView` with whole metadata,
or a versioned change of properties, conflicts on the view's version alone,
under every encoding (its row and column are `UT`'s under `lamport`). An
`UpdateView` that changes an inline view's properties alone by key composes
with every change of the view but its drop, a rename (`RT'`) and a move to
a metadata file (SPEC.md §"Property Changes"). A view and a table of different names compose as two tables do;
a create of either kind fails on the other kind's name.

Legend: **CN↓** `CreateNamespace` (child), **DN** `DropNamespace`,
**SP** `SetNamespaceProperty`, **RP** `RemoveNamespaceProperty`,
**CT** `CreateTable`, **CTI** `CreateTableInline`, **DT** `DropTable`,
**UT** `UpdateTableLocation` / `UpdateTableInline`,
**RT'** `RenameTable` (in-place; bumps both source and destination ns),
**RT** `ReadTable`. "ns v" = parent namespace's version (its children's)
conflicts; "ns p" = the namespace's properties version conflicts, for a
versioned B (by key, B reads only that the namespace exists: ✓); "gone" =
the namespace was dropped; "tbl v" = table version conflicts. A `UT` or `RT` cell of the same table
is the `lamport` encoding's; the others relax `UT` × `UT` (below).

Under `name`, B in the four binding columns needs its namespace to exist
with the removals it read, and its name free; A's apply is the same under
either condition (a create by name still bumps the namespace's version), so
the rows of a create by name, and the columns of every action that binds no
name, are those above. Cells, B binding a name other than A's:

|          | CN↓  | CT       | CTI      | RT'      |
|----------|------|----------|----------|----------|
| **CN↓**  | ✓    | ✓        | ✓        | ✓        |
| **DN**   | gone | gone     | gone     | gone     |
| **SP**   | ✓    | ✓        | ✓        | ✓        |
| **RP**   | ✓    | ✓        | ✓        | ✓        |
| **CT**   | ✓    | ✓        | ✓        | ✓        |
| **CTI**  | ✓    | ✓        | ✓        | ✓        |
| **DT**   | rem  | rem      | rem      | rem      |
| **UT**   | ✓    | ✓        | ✓        | ✓        |
| **RT'**  | rem  | rem      | rem      | rem      |
| **RT**   | ✓    | ✓        | ✓        | ✓        |

"gone" = the namespace B binds in was dropped; "rem" = A freed a name in
that namespace (a drop, a rename out of its name, also within the
namespace, or a child namespace's drop: DN of a child counts in its
parent), so its removals moved. B binding A's own name conflicts on the
name ("taken") in the CN↓ row (a namespace) and the CT, CTI and RT' rows (a
table into it). RT' into the namespace from another frees no name there and
composes, unless its new name is B's. RT' as B also needs its source table
at the version it read (tbl v), as above.

What the matrix says:

1. All changes of a namespace's children serialize on `ns v`, but for
   creates by name: those of different names in one namespace compose,
   and conflict only with a name freed there since their read. Its
   property changes serialize on `ns p` alone, versioned, and compose with
   every change of its children, so a catalog transaction's property
   change, staged on a read that may be long past, is rejected only by
   another property change since (and then staged again where it was
   rejected: [CATALOG_TRANSACTIONS.md](CATALOG_TRANSACTIONS.md) "One
   read"). By key they compose with every change but its drop, one
   another included: two of one key apply in log order (SPEC.md
   §"Property Changes").
2. `DT` and `UT` on the *same* table serialize on `tbl v`. Neither
   conflicts with unrelated ns-level ops except through the parent's
   children-set rule.
3. `DT` and `UT` on *different* tables in the same ns compose. Bumping
   `ns v` on `CT` / `DT` protects ns-level ops; it doesn't pessimize
   unrelated table ops, because those carry table-level preconditions
   that are more precise.
4. `ReadTable` is the read side of optimistic concurrency — it conflicts
   with any update to the same table, nothing else; with refs (a read
   witness, a serializable transaction's read of a table's branches), only
   with an update the encoding cannot tell leaves those refs and the
   schema alone (under `lamport`, any).
5. The root is a parent like any other: an ordinary namespace row with
   id 0, so top-level creates bind their names, and drops serialize, on
   its version and removals. It cannot be named, created, or dropped
   (SPEC.md §State Model).
6. A conflict fails the record, not the operation: Iceberg re-applies a
   table commit on a fresh read, and FileIOCatalog re-applies a catalog
   operation -- a namespace create, drop or property change, a table
   create, rename or drop -- which depends on nothing a concurrent change
   alters but existence, checked again on the fresh read. It makes five
   attempts, waiting before each as the commit loop waits after a lost
   race; once they run out it throws `ServiceUnavailableException`,
   nothing committed, and a create whose table exists by then reports it
   existing. A catalog transaction's writes that read nothing
   (drops, renames, namespace drops and property changes, the names it
   binds) take effect at its commit, bound to the read the commit stages
   on: a record rejected only on their conditions is staged again once,
   on the read it was rejected on, and sent under a new id; one that
   fails a table update's or a read's condition is not, and fails, for
   its caller to run again. Its deltas of inline
   tables are judged where they land, as a table commit's; any other update
   of a table it writes conflicts on the table's whole version as it first
   read it ([errata.md](errata.md) §D12). A table it reads under
   serializable isolation conflicts on the refs it read, as the encoding
   judges them ([SPEC.md](SPEC.md) §"Commits").

### The same table, per conflict encoding

Two updates of one table (`UT` × `UT`) conflict under `lamport` whatever
they change, and Iceberg retries the second on a fresh read. The other
encodings merge the second onto the first where Iceberg's retry would
commit the same (I12). The rows are commits W and R, where R's writer
read the table just before W landed; `TestConflictMatrix` runs each row
under each encoding against Iceberg's retry, on a v2 table partitioned
by one column, inline TM+ML. "Overwrite" is a copy-on-write overwrite of
a partition under serializable isolation (Spark's), which validates that
no data or deletes were added in it.

| W, then R | `lamport` | `lamport-minus-properties` | `concern-vector` | `blind-append` | `partition-vector` | `manifest-window` |
|---|---|---|---|---|---|---|
| property change, append | ↻ | ✓ | ✓ | ✓ | ✓ | ✓ |
| append, property change | ↻ | ↻ | ✓ | ✓ | ✓ | ✓ |
| property change, property change (another key or the same), versioned | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| property change, property change (another key or the same), by key | ↻ | ✓ | ✓ | ✓ | ✓ | ✓ |
| added column renamed, its metrics mode set (either form) | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ |
| added column renamed, another column's metrics mode set (either form) | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| property change, a column's metrics mode set, versioned | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| property change, a column's metrics mode set, by key | ↻ | ✓ | ✓ | ✓ | ✓ | ✓ |
| sort-order change, append | ↻ | ↻ | ✓ | ✓ | ✓ | ✓ |
| statistics, append | ↻ | ↻ | ✓ | ✓ | ✓ | ✓ |
| append to a branch, append to main | ↻ | ↻ | ✓ | ✓ | ✓ | ✓ |
| append, append (another partition or the same) | ↻ | ↻ | ↻ | ✓ | ✓ | ✓ |
| append, merge append | ↻ | ↻ | ↻ | ✓ | ✓ | ✓ |
| append, overwrite of another partition | ↻ | ↻ | ↻ | ↻ | ✓ | ✓ |
| append, delete by filter in another partition | ↻ | ↻ | ↻ | ↻ | ✓ | ✓ |
| append, delete by path in another partition | ↻ | ↻ | ↻ | ↻ | ✓ | ✓ |
| append, delete by path of the file appended | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| delete by path, delete by path of the same file | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| append, compaction (another partition or the same) | ↻ | ↻ | ↻ | ↻ | ✓ | ✓ |
| append to a branch, overwrite on main of the same partition | ↻ | ↻ | ✓ | ✓ | ↻ | ✓ |
| schema change, append | ↻ | ↻ | ↻ | ✓ | ✓ | ✓ |
| schema change, overwrite | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| partition-spec change, append | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| snapshot expiry, append | ↻ | ↻ | ✓ | ✓ | ✓ | ✓ |
| append and an expiry of older snapshots, append | ↻ | ↻ | ↻ | ✓ | ✓ | ✓ |
| append and an expiry of older snapshots, overwrite of another partition | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| two appends and an expiry of the first (a branch keeps R's parent), append | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| two appends and an expiry of the first (a branch keeps R's parent), overwrite of another partition | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ |
| append and an expiry of R's parent, append | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| append, snapshot expiry | ↻ | ↻ | ✓ | ✓ | ✓ | ✓ |
| property change, snapshot expiry | ↻ | ✓ | ✓ | ✓ | ✓ | ✓ |
| snapshot expiry, snapshot expiry | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| tag on (or rollback to) a snapshot the expiry removes, snapshot expiry | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| branch created on main's head, snapshot expiry | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| rollback, append | ↻ | ↻ | ↻ | ↻ | ↻ | ↻ |
| append, overwrite of its partition | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ |
| append, schema change | once | once | once | once | once | once |

Legend: **✓** R merges onto W, in one commit attempt; **↻** R's record
conflicts and Iceberg's retry commits it (a false positive, which costs
an attempt: a read, a staging and a write); **✗** R conflicts and the
retry fails its validation (a real conflict); **once** R conflicts and
fails, since Iceberg commits a schema, spec or ref update once, on the
version it read.

A table's first commits, where R read the table before it had a
snapshot and W gave main its first head (`TestConflictMatrix`'s
`firstCommitOutcomes`): R's first append to a new branch merges as the
row "append to a branch, append to main" does (Iceberg's retry starts the
branch from main's head); R's first append to main, or a replace,
conflicts under every encoding and Iceberg's retry commits it (↻): moved
onto main, which the table has where it lands, R's snapshot starts a
fresh history there, a reset, which Iceberg commits once.

What the per-encoding matrix says:

1. No encoding admits what the retry would not commit (no ✓ where
   `lamport` has ✗ or once), and none turns a real conflict into a merge.
2. Each encoding, in the order listed, merges more of these rows than
   the one before it, but not always the same ones and more:
   `partition-vector` stamps the files of every branch, and judges a
   validated record by its partitions alone, so it misses what
   `concern-vector` sees: that main did not move. `manifest-window` reads
   the branch's own history and sees both.
3. The guards stay whole-table under every encoding: a spec change, a
   rollback, and (for a record that validates) a schema change and any
   snapshot expiry: its retry validates the history from a snapshot its
   record does not name, which may be older than its parent (a v3 row
   delta's deletion vectors, none named, from the table's first), and
   Iceberg's retry cannot determine the history where an expiry cut it
   there (✗; ↻ where it validates from its parent). For a blind R, a
   snapshot expiry is one only where it took what R builds on: R's
   parent, or a snapshot added since R's base (where a branch keeps the
   parent, the first of two appends), which may be R's own retry's (its
   snapshot id and manifests). An expiry of older snapshots, R's parent
   kept, a blind R merges past.
4. An expiry merges as a removal of what it chose on the table it read
   (✓ where its retry would choose again: SPEC.md "Conflict Encodings"),
   after commits that add snapshots, and after any change but a ref's
   reset, another removal of snapshots, the table's, a schema's or a
   spec's. It does not merge after another expiry: its writer cleans up
   files from the table it read, and would delete those the other kept.
   Nor after a reset of any ref, even one that names none of
   what it removes (the expiry rows' last): a reset's stamp is all an
   encoding keeps of it, and a rejection must stay one (S2).
5. Buckets can collide: ref names hash into 16 buckets and partitions
   into 64 by default (Iceberg's Murmur3 bucket hash; the catalog's first
   record names the hash and the counts, SPEC.md "Conflict Encodings"), so
   two branches or partitions that share a bucket conflict (a false
   positive, never a false merge).
6. A catalog transaction's update of an inline table that adds snapshots
   and moves branches to them goes unpinned, as a delta from the version the
   transaction first read, and each encoding judges it as a table commit's:
   an append to an inline-ML table merges onto a moved branch. Any other
   update of a table it writes is pinned (D12) and conflicts under every
   encoding as under `lamport`.
7. A delete by path (or of a data file) checks nothing of the files it
   found: one W removed was in a manifest W rewrote, which R removes, and
   a merge needs the manifests a record removes in its branch's head. One
   that names a file its table lacked, which W appended, deleted nothing
   for it, where the retry deletes it: its producer says it is opaque
   (SPEC.md "Conflict Encodings"), so it lands only where its branch has
   not moved.

## Late-Binding

Writers never allocate entity IDs. A create action carries a negative
late-bound ID, and replay binds it to a real ID:

- `CatalogMutation.intention()` sorts new namespaces by depth (parents
  before children) and numbers new namespaces, tables and views `-1, -2,
  ...` (separate sequences). Actions later in the same transaction
  reference a new entity by its late-bound ID.
- A namespace's version field is set to `-1` when the namespace was
  created in the same txn, and only then: replay fails the read on -1
  with a concrete id, and on a version with a late-bound one. What a
  drop, rename or update names is never late-bound, and its version,
  which its writer read, is 0 or more: replay fails the read on a
  negative one ([SPEC.md](SPEC.md) §"Pointer-Mode Action Messages").
- On replay, `CatalogIntention.apply` binds each late-bound ID, at its
  defining create, to the replaying state's next namespace, table or view
  ID (`ProtoCodec.IdBinding`), and resolves later references to it. Every
  reader replays the log in the same order, so every reader assigns the
  same IDs.
- A record that references a late-bound ID before (or without) the
  create that defines it, whose create names a concrete ID, one of
  whose actions references what another of its actions drops, or two of
  whose actions bind one name, fails the read (`CatalogIntention`'s
  well-formedness check, `selfConsistent`, `nameBoundTwice`;
  `ProtoCodec.UndefinedValueException`): no writer sends one
  ([SPEC.md](SPEC.md) §"Late-Binding").

Binding at replay is what keeps concurrent creates apart. Were writers to
allocate IDs from their own read, two writers that read the same state
and created unrelated entities -- e.g. tables in different namespaces --
would write records with the same ID; both records would verify, and
replay would let the second overwrite the first.

## Compaction Trigger

Compaction is the writer's, and needs no on-disk hint: atomic append and
atomic CAS at the storage layer are enough to linearize commits, and every
write is conditional, so writers configured differently disagree only on
when to compact. The policy (`CompactionPolicy`) says when the log is due,
from the replica a commit landed in or staged on:

- on one object (`CompactionPolicy.limits`), once the log holds
  `max.append.count` intention records after its checkpoint (GC records
  not counted), or the record would take what
  `max.append.size.basis` counts past `max.append.size`: the records after
  the checkpoint (`tail`, the default), or the whole object (`object`, for
  ablation, under which a checkpoint past the size compacts on every
  commit);
- on the segmented log (`CompactionPolicy.share`), once the records since
  the checkpoint reach a share of its bytes
  (`fileio.catalog.log.checkpoint.share`), no fewer than a floor of bytes
  nor more than `max.append.size` or a count of records
  ([AZURE_LOG.md](AZURE_LOG.md) "Configuration").

Both limits are soft: after a lost append race the loop resends without
reading the log again, so its count is a lower bound. By default
(`fileio.catalog.compact.after.commit`) a commit past the limits still
appends, and its writer compacts after it landed, at a point past the
limits it draws, backing off after each compaction that lost; a compaction
that lost to appends is sent again with the records that beat it while it
is likely to land, else dropped, and the commit stands either way. With
`compact.after.commit` false the commit past the limits replaces the log
with its record, fused, for ablation. A commit replaces the log with its
record also where it cannot append ([LOG.md](LOG.md) §"Compaction";
[TAIL_READS.md](TAIL_READS.md) "Compaction after the commit"). On a log
with checkpoints apart, a writer whose commit landed checks the same policy
against the log it landed in, and compacts after the commit.

## Best Practices

### Adding a new catalog action

1. Add the message to `catalog.proto`, a new variant in the
   `Action.action` oneof, and its field-number constants in `ProtoCodec`.
   Regenerate the format explorer's fixtures (`mvn test
   -Dtest=FormatExplorerFixtures -Dexplorer.regenerate=true`).
   `TestFormatExplorer` fails until the constants match `catalog.proto`
   and the fixtures are current.
2. Implement `ProtoCodec.Action` (an interface: `verify`, `apply`,
   `explain`, `bind`) and add a branch for it to `encodeAction` and
   `decodeAction`. `explain` says, in the form `<what>: <why>`, which of
   its own checks failed; conflicts are counted by it.
3. An action that references a namespace, table or view id must
   implement `bind(IdBinding)`, defining the late-bound ids it creates
   and resolving the ones it references. The default `bind` returns the
   action unchanged: its late-bound ids would reach `apply` unbound, and
   `CatalogIntention`'s well-formedness check, which fails the read on a
   record whose reference precedes its create when `bind` throws, would
   not see them. Add it to `CatalogIntention.selfConsistent` too, so a
   record that also drops what it references fails the read, and, if it
   binds a name, to `CatalogIntention.nameBoundTwice`, so a record that
   binds the name twice does.
4. `apply` must bump the version of every entity whose state it mutates,
   including the parent namespace if it changes the namespace's
   children set (I2), and the namespace's removals if it frees a name
   there. `verify` must be stable (S2): once it fails, it fails on every
   later state; add the action to
   `CatalogStateGenerators.writerTransaction` so that N1
   (`spec/TestVerifyStabilityProperties`) checks it. An action that binds
   a name binds it by `ProtoCodec.bindingProblem`.
5. Add an `apply()` row to the conflict matrices above and one test in
   `TestProtoActions$ConflictTests` per cell (and `$ByNameConflictTests`
   for a column of the `name` matrix).
6. Add an idempotency test to `TestProtoActions$IdempotencyTests`:
   replaying the action with a fresh UUID against the post-apply state
   must be rejected.

### Adding a new inline TM delta type

1. Add the message to `catalog.proto` under `TableMetadataUpdate.update`
   and its field-number constants in `InlineDeltaCodec`, and regenerate
   the explorer's fixtures, as for a catalog action.
2. Implement `InlineDeltaCodec.DeltaUpdate` (an interface with
   `applyTo(TableMetadata.Builder)`), and add a branch for it to the
   static `encodeUpdate` and `decodeUpdate` dispatchers. An update that
   references inline state such as the manifest pool is routed in
   `applyDeltaWithManifests` instead of applied to the builder.
3. Update `computeDelta` to emit the new update when relevant; the diff
   should be minimal (only emit when the field differs). It must refuse
   (return null) any change it cannot express (I7);
   `TestInlineDeltaProperties` checks that every delta replays to the
   committed metadata.
4. **Update ordering** matters when a Builder method rejects the
   operation against the current state (e.g. `removeSchemas` rejects
   removing the current schema id). Emit `Add → SetCurrent / SetDefault →
   Remove` so the pointer advances before the prune.
5. **Determinism check.** If the update's `applyTo` reads
   `Builder.lastUpdatedMillis` to stamp a derived field (snapshot-log
   entry, etc.), make sure the rebuild loop in `applyDeltaWithManifests`
   pins that value before `applyTo` runs. See I4.
6. Add unit tests in `TestInlineDelta`: encode/decode round-trip,
   apply against a fresh `TableMetadata`, idempotency on replay, the
   same metadata from repeated replays of the same delta (I4).
7. If the new update type interacts with manifest-pool state, also extend
   the routing in `applyDeltaWithManifests` (see SPEC_TM.md and SPEC_ML.md).
8. Replay applies every delta on the table's fields (`NativeDelta`), which
   fails on an update it does not know. Extend it: a head update (one
   that reads no snapshot, ref, log or statistics) joins those it runs
   through the builder on the table's head; any other is reproduced on
   the fields, as the builder does it. The suites' replay check compares
   each apply with the builder's on the whole table (§"Replay State").
9. Name the concern it changes in `TableChange.of`, which the conflict
   encodings read and stamp by; or set `commitOnce` for it, which gives
   its record the Lamport witness (I12). `TableChange.of` has no default
   branch: an update it does not name changes no concern, and an
   encoding would merge across it.

### Choosing append vs CAS

The default `max.append.count` is 1,000, provisional. Every commit
reads, so a long tail costs every writer what its reads replay of it; a
compaction rewrites the checkpoint and races the others' appends, so a
short one costs compactions. A reader that folds only the records after
the replica it holds (tail reads, [TAIL_READS.md](TAIL_READS.md)) pays
for each record once. In the contention benchmark before tail reads,
when every read replayed every record after the checkpoint (fast
appends on S3 Express, lab/ `c4-knobs`), 100 beat both a replace on
every commit and 1000, under `lamport` and `blind-append`; with tail
reads, 1,000 beat 100 at every point but one, where one run an arm is
noise (S3 Express, campaigns `tr6k` and `tr6m`). The stores' append caps
(S3 Express 10,000 parts, Azure Append Blob 50,000 blocks) only bound the
count: a count above a store's cap costs a refused append, then a
compaction. The
best count depends on the store's latencies and the catalog's size, so it
should be measured per store or set by a principled rule
([errata.md](errata.md) §D14 (knobs fixed, not per store)). GCS has no
append, and the format commits every write there by CAS whatever the
setting (`GCSFileIO.supportsAppend()` is false), and so does an S3
general-purpose bucket, which supports conditional full-object replace but
not conditional append (`S3FileIO.supportsAppend(location)` is true for
directory buckets only), and an Azure catalog object kept as a Block Blob
(`adls.atomic.blob-type` `block-blob`, which `auto`, the default, picks on
an account without a hierarchical namespace).

A writer that loses a race for the object (another writer's append or
replace landed first) waits before it reads again and resends: a time
drawn below a bound that starts at 4 of its writes' observed latency and
doubles with each race the commit loses, up to 64 of them
(`fileio.catalog.race.retry.basis` `latency`; LOG.md §"The commit loop").
On S3 Express as the benchmarks model it, that is within a fifth of the
fixed bound measured there, which `fixed` keeps for ablation: from
`fileio.catalog.race.retry.min-wait-ms` (100 ms, the best of none, 20 and
100 ms in the contention benchmark's `c7-backoff` under `manifest-window`),
doubling up to 1 s.
Without it the writers who lost to one winner all read and resend at
once, and on a store that only replaces, most lose again, each loss a
read of the whole object: at 32 writers on an S3 general-purpose bucket,
a committed operation lost 13.7 races on average.

The default `max.append.size = 16 MiB` is a soft target for the records
after the checkpoint: what a reader replays and a compaction rewrites
beyond the checkpoint. It does not bound the checkpoint, whose size is the
catalog's; the committed set's old ids and inline tables' old snapshots
are paged out of it ([COMMITTED_PAGING.md](COMMITTED_PAGING.md),
[SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md)).

### Inline TM only vs TM+ML

- `inline=false` works on every storage provider; baseline behaviour with
  external `metadata.json` and `snap-*.avro` files.
- `inline=true, inline.manifests=false` saves the metadata-file write
  but keeps Avro manifest lists. Replay needs the fork's
  `TableMetadata.Builder.setLastUpdatedMillis` (I4).
- `inline=true, inline.manifests=true` saves both writes; it also needs
  the fork's `ManifestListSink`, `InlineSnapshot` and
  `TableMetadata.Builder.replaceSnapshots`.
- `inline.manifest.content=true` (with inline lists) also keeps small
  manifests' content in their pool entries instead of writing their files
  ([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md)); off by default.

Every mode needs the Iceberg fork for `SupportsAtomicOperations`. The
fork's `core-fixes` branch also fixes the Iceberg core issues in
[ICEBERG_ISSUES.md](ICEBERG_ISSUES.md), which come back on stock
Iceberg. See the [README](../README.md) for fork dependencies.

### Choosing the inline-TM codec

`fileio.catalog.inline.tm.codec` selects between two encoders for
inline `TableMetadata` bytes; decode always follows the on-wire tag, so
catalogs can carry a mix produced by different writers.

- `structural` (default) — purpose-built binary-columnar encoder. 40%
  smaller at the corpus median, 4–7× faster on lazy-decode workloads
  (current-snapshot lookups, snapshot-history scans). Recommended for
  production.
- `gzip` — Iceberg-style `Codec.GZIP` JSON. Useful when an external
  tool needs to read inline TM bytes by gunzipping them as
  `metadata.json.gz`, or as a diagnostic fallback. Larger and slower
  than `structural`; otherwise functionally equivalent.

## Hand-Rolled Wire Format

`ProtoCodec` and `InlineDeltaCodec` implement protobuf wire format
manually rather than using `protoc`-generated classes: no runtime
`protobuf-java` dependency or build-time `protoc`, and latitude for
lazy scanning (see the header of `catalog.proto`). The wire format is
still standard protobuf (field tags, varints, length-delimited
messages), and `catalog.proto` declares every field the codecs write:
`CatalogProto` and `TestFormatExplorer` check that in every `mvn test`
(see §"Codec Layout").

The trade-off: when adding a new field number, both `encode` and `decode`
need explicit handling, and `decodeXxx` must include a default case that
calls `skipField(wireType)` to preserve forward compatibility. Generated
classes handle this for you; manual codecs require it as a discipline.

## Test Layout

| File | What it covers |
|------|----------------|
| `TestProtoCatalogFormat` | PB codec, replay of catalog files, reader-version gates |
| `TestProtoActions` | Per-action positive/negative tests, conflict matrices (by namespace version, `ConflictTests`; by name, `ByNameConflictTests`), idempotency, randomized tests, inline tables, manifest-pool round-trip |
| `TestProtoCommitKnobs` | `max.append.count` / `max.append.size` thresholds; `MockIO` |
| `TestInlineDelta` | Inline TM delta encode/decode/apply, `computeDelta`, ML delta types |
| `TestInlineManifestEndToEnd` | End-to-end commit→reload across BASELINE / TM_ONLY / TM_ML configs; per-`SnapshotProducer` operation coverage; codec-axis subclass parameterized over `gzip` / `structural` |
| `CatalogTests`, `CatalogTransactionTests`, `ViewCatalogTests` | Abstract suites consumed from the fork's `iceberg-core` test jar and run by the local and cloud subclasses |
| `TestLocalCatalog`, `TestLocalCatalogTransaction`, `TestLocalViewCatalog` | The abstract suites in every `LocalCatalogMode`: append / CAS / compact × pointer / inline TM / inline ML over `InMemoryAtomicFileIO`, the `MEMLOG*` modes on an `InMemorySharedLog`, the `AZLOG*` modes on the segmented log (its segments on Append Blobs in memory) and the `KAFLOG*` modes on the stream log (its records in memory) |
| `TestCatalogFaultProperties` | jqwik: several writers run Iceberg operations through the catalog on faulty storage, in mixed modes, on one object, a shared log, the segmented log or the stream log; the catalog must match a model after every operation (I3a, I6, I10, I11); and every record replay rejected stays rejected (S2): none whose id replay rejected applies later in the log, a late copy of one lands rejected and changes nothing, and at the drain a copy of each is rejected at the log's tail |
| `TestCatalogRaceProperties` | jqwik: a catalog operation raced by others must end as a serial run (I9), on one object, a shared log, the segmented log or the stream log |
| `TestInlineDeltaProperties` | jqwik: each commit's delta replays to the committed metadata, and each codec stores every version exactly (I7) |
| `TestInlineDifferentialProperties` | jqwik: the same schedule on a pointer catalog and an inline one commits alike and reads the same (I8) |
| `Test*Encoding` (`ConflictEncodingContract`), `TestRebaseProperties`, `TestConflictMatrix`, `TestConflictAttribution` | The conflict encodings: each one's contract, the oracle against Iceberg's retry, the per-encoding matrix (I12), and conflicts counted by their reasons |
| `TestSnapshotPaging`, `TestSnapshotPages` | Old snapshots sealed into pages, loads and bring-backs through them, page GC ([SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md)) |
| `TestCatalogRegressions` | One nested group per catalog bug, with the smallest scenario that reproduces it |
| `TestCommittedSetBlocks`, `TestCommittedSetRuns`, `TestCommittedSetGc`, `TestCommittedTransactions`, `TestUuidV7` (intentlog-core) | Committed-set encoding: blocks on the grid against a whole-set reference and the block rule, with stamps drawn at every mark (every suite runs with blocks of 16 ids); runs, GC merge and horizon, tri-state lookup ([LOG.md](LOG.md) "The committed set and GC"; [COMMITTED_PAGING.md](COMMITTED_PAGING.md)); UUIDv7 minting |
| `TestReplay`, `TestLogRuntime` (intentlog-core) | Replay, and the commit loop branch by branch on a scripted log laid out as one object, each test named for the TLA+ action it drives |
| `TestSharedLogRuntime` (intentlog-memory) | The commit loop on a shared log with checkpoints apart: the append branch, creation, compaction, refresh, and the schedules the shared-log model found (`dup`, `lagread`, `p3`), with copies of records that must never apply again |
| `TestAtomicFileLog`, `TestAtomicFileLogContract`, `TestInMemorySharedLogContract`, `TestSegmentedLog`, `TestSegmentedLogContract`, `TestStreamLog`, `TestStreamLogContract` | Each provider's layout and signals, and `SharedLogContract` (P1, P3-P5, I11) on each |
| `TestMemoryCommitProtocol`, `TestAtomicFileCommitProtocol`, `TestSegmentedCommitProtocol`, `TestStreamCommitProtocol` | jqwik: the testkit's `CommitProtocol` on each provider, over `EntityVersionsMachine` paging its history (the runtime's handling of a machine's pages: puts, deletes, sweeps from stale replicas): faults, compactors and GC records inside commits, stale and P3-breaking reads, delayed appends, and copies of any record that ever landed (I2, I10, I11) |
| `TestIcebergCoreIssues` | Canaries asserting each Iceberg core issue ([ICEBERG_ISSUES.md](ICEBERG_ISSUES.md)) is absent; those in Iceberg's Flink module are in the Flink integration tests |
| `TestLoadableByName` | What an engine needs to load the catalog by name: a public no-arg constructor, `io-impl` with atomic operations, the catalog built from its properties alone in every one-object mode |
| `TestSerializableInlineTable` | A table shipped to a worker as Spark and Flink ship one (`SerializableTable`, by Java serialization and Kryo), in pointer and inline modes: the copy, and a copy of each metadata table, reads as the table |
| `TestWindow`, `TestInlineSnapshotReuse` | Replay's shared lists: a `Window` against `TableMetadata.Builder`'s trim of the metadata log, appending to older lists and changing bounds; a load's reuse of the `InlineSnapshot`s earlier loads made, and their release once the table is dropped or leaves inline storage |
| `CheckpointRoundTrip` | Not a test class: checks a catalog file against `catalog.proto` and its replayed state against a checkpoint of it (I6), and a compaction's checkpoint against a replay of what it replaced (I11); the local suites and the fault and multi-writer fuzzers run it on every write and every stored checkpoint, and other suites use it too |
| `TestFormatExplorer` | Codec field-number constants against `catalog.proto` both ways; explorer fixtures current |
| `spec/` (`TestCodecProperties`, `TestInvariantProperties`, `TestCanonicalStateProperty`, `TestVerifyStabilityProperties`, `TestMultiWriterProperties`) | jqwik at the format layer: codec round trip and determinism, well-formedness (references intact, names unique within a parent), builder state through the codec, N1 (every action's verify is stable, S2: an action rejected where its record lands is rejected on every later state, so a late copy of its record never applies), and a multi-writer fuzzer of the commit protocol on one object and on a shared log, with copies of records and late landings |
| `GCSCatalogTest`, `TestS3Catalog`, `ADLSCatalogTest` | Cloud integration tests, pointer mode; append mode on S3 and ADLS, CAS on GCS (require credentials/emulators); `ADLS*Segmented*` on the segmented log |
| `*CAS`, `*InlineTM`, `*InlineML` subclasses | Cloud matrix subclasses overriding `maxAppendCount()` / `inlineTM()` / `inlineML()` -- see [COMPAT.md](COMPAT.md) for status |

The end-to-end suite uses an in-memory `MemoryFileIO`, and the local
suites and fuzzers `InMemoryAtomicFileIO`, which enforces conditional
CAS and append, `InMemorySharedLog`, `InMemoryAppendBlobStore` or
`InMemoryRecordStreams`, so commit→reload cycles run without storage.
Cloud tests verify that the actual provider APIs honour
`SupportsAtomicOperations` semantics; the engines' integration tests
(Spark, Flink, Kafka Connect's coordinator) are
[ENGINE_INTEGRATION.md](ENGINE_INTEGRATION.md)'s.
