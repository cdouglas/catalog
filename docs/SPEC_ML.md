# Inline Manifest Lists (ML)

This document specifies the inline-manifest-list extension to the catalog
format: how the catalog absorbs the *second* level of Iceberg
table state (the manifest list). It builds on inline table metadata
([SPEC_TM.md](SPEC_TM.md)) and the base catalog format ([SPEC.md](SPEC.md)).

## Why

Without inlining, every data commit writes three files:

1. **Manifest file(s)** — Avro files containing data file entries.
2. **Manifest list** — Avro file listing the manifest files for a snapshot.
   Rewritten in full on every commit.
3. **Table metadata** — JSON file with full table state (eliminated by TM
   inlining).

Plus the catalog update.

The manifest list shows the same redundancy pattern as the metadata file:
the entire file is rewritten on every commit, but typically only one
`ManifestFile` entry is new. After 10 commits, ~91% of every write is
redundant; after 100, ~99%.

Inlining manifest lists into the catalog intention record:

- removes the per-commit `snap-*.avro` write entirely;
- combined with TM, reduces a typical data commit from ~100 KB across
  three writes to **a few hundred bytes in one write** (~0.38 KB per
  log record in [sample/](sample/README.md));
- carries forward unchanged manifests at zero per-commit cost (they live
  in the catalog's manifest pool, not in every snapshot's list).

Manifest *files* and data files remain external, but for small manifests,
whose content the catalog may hold too
([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md)). The catalog absorbs two levels
of table state; everything below `ManifestFile` stays where it is.

## Storage Model

Each inline table carries:

- A **manifest pool**: a deduplicated map of `manifest_path` →
  `ManifestFile` entry. Each unique manifest is stored once per table,
  regardless of how many snapshots reference it.
- **Per-snapshot index lists**: each snapshot's manifest list is an array
  of pool indices.

Consecutive snapshots of a `FastAppend` table share all but one entry, so
the pool gets ~50× compression versus storing each snapshot's full list
verbatim.

### In-Memory Form

```java
// On CatalogState
Map<Integer, Map<String, ManifestFile>> manifestPool;     // tblId → path → entry
Map<Integer, Map<Long, List<String>>>    snapshotManifests; // tblId → snapId → ordered paths
Map<Integer, Map<String, Integer>>       poolOrdinals;     // tblId → path → ordinal
Map<Integer, Integer>                    nextOrdinal;      // tblId → next ordinal
```

In memory, manifest references are path-keyed (not index-keyed) so that
expiring snapshots and rewriting the pool don't invalidate other
snapshots' references.

### On-Wire Form

```protobuf
message InlineTable {
  // fields 1-6, 9, 10 and 13: see SPEC_TM.md
  repeated ManifestFileEntry     manifest_pool  = 7;
  repeated uint32                pool_ordinals  = 12;
  uint32                         next_ordinal   = 11;
  repeated SnapshotManifestRefs  snapshot_refs  = 8;
}

message ManifestFileEntry {
  bytes   manifest_uuid          = 19;  // <manifest_prefix><uuid>-m<number>.avro
  int64   manifest_number        = 20;  //   (SPEC_TM.md, field 6)
  string  manifest_path          = 1;   // the path whole, unless 19-20 name it
  int64   manifest_length        = 2;
  int32   partition_spec_id      = 3;
  int32   content                = 4;   // 0 = data, 1 = deletes
  int64   sequence_number        = 5;
  int64   min_sequence_number    = 6;
  bool    no_added_snapshot_id   = 18;  // in a delta: the manifest has none
  fixed64 added_snapshot_id      = 7;
  int32   added_files_count      = 8;   // counts 8-13: omitted when null
  int32   existing_files_count   = 9;   //   or 0, and decode as 0
  int32   deleted_files_count    = 10;
  int64   added_rows_count       = 11;
  int64   existing_rows_count    = 12;
  int64   deleted_rows_count     = 13;
  repeated PartitionFieldSummaryEntry partitions = 14;
  bool    no_partitions          = 17;  // partitions is null, not an empty list
  bytes   key_metadata           = 15;
  int64   first_row_id           = 16;  // present whenever set, 0 included
  InlineManifest inline_manifest = 21;  // the manifest's content, held in
                                        //   the catalog (INLINE_MANIFESTS.md);
                                        //   absent: the manifest is a file
}

message PartitionFieldSummaryEntry {
  bool  contains_null = 1;
  bool  contains_nan  = 2;
  bytes lower_bound   = 3;
  bytes upper_bound   = 4;
}

message SnapshotManifestRefs {
  fixed64         snapshot_id = 1;
  repeated uint32 ordinals    = 2;  // a whole list: its manifests' ordinals
  uint32          base        = 3;  // a change: the entry `base` places before
  repeated uint32 removed     = 4;  //   less its manifests at these positions
  repeated uint32 added       = 5;  //   with (position, ordinal) pairs inserted
}
```

Each pooled manifest has an ordinal, assigned once, when the table first
pools it, from a counter the table keeps (`InlineTable.next_ordinal`); the
checkpoint writes `manifest_pool` in ordinal order with each entry's ordinal
(`pool_ordinals`). A list names ordinals, so a new manifest renumbers
nothing. A list is written whole, or as a change of its parent's list where
that is smaller (`ManifestLists`): the parent's list less the manifests at
`removed`, with `added` inserted, keeping the longest run of the parent's
manifests the list holds in the parent's order; a whole list starts every
chain of 64. The lists go in the table's snapshot order, a parent's before
its children's. So the checkpoint grows with the snapshots plus the
manifests, not their product (but errata D18 (root grows with unmerged
manifests)), and it is a function of the state (I11): the ordinals and the
counter are state, and the choice of whole or change reads only the lists
and the snapshots' parents.
A checkpoint writes a `SnapshotManifestRefs` for every snapshot with an
inline list, even an empty one and even when the pool is empty: the
snapshot's `inline://` manifest-list location resolves through it.

## Delta Updates

Two `TableMetadataUpdate` types carry manifest list changes inside a
delta (an `UpdateTableInline` delta or `ml_delta`, or
`CreateTableInline.delta`):

```protobuf
message AddManifestDelta {
  fixed64            snapshot_id = 1;
  ManifestFileEntry  manifest    = 2;   // full ManifestFile entry
  int32              position    = 3;   // index in the snapshot's list;
                                        //   absent: appended
}

message RemoveManifestDelta {
  fixed64 snapshot_id             = 1;
  string  manifest_path_suffix    = 2;  // the manifest it removes, by path;
  repeated uint32 parent_indices  = 3;  //   or by index in the parent's list
}
```

These are independent updates, not embedded in `AddSnapshot`. Each carries
the snapshot ID it belongs to; in a TM delta it follows that snapshot's
`AddSnapshot` (SPEC_TM). A delta that adds one snapshot, nearly every delta,
leaves its id out of them, of the refs it sets, and of the manifests it wrote
(`ManifestFileEntry.added_snapshot_id`): an absent id is the delta's only new
snapshot, and a manifest with no id says so (`no_added_snapshot_id`). A delta
that adds several states every id. A new snapshot's list starts as its parent's
inline list (empty for none). On apply:

- `AddManifestDelta` adds `manifest` to the table's pool, and
  inserts the path in the snapshot's list at `position`, or at the end
  if it is absent. Writers always set it. A pooled path's entry never
  changes but for its content, which an export drops (below): every list
  that names the path shares it. A path the pool holds must come with an
  entry equal to the pool's in every field, its content where both hold
  one, which the pool keeps, and so must a path a sealed snapshot's list
  the record brings back names (SNAPSHOT_PAGING.md, "Bringing a sealed
  snapshot back"), which joins the pool before the record's updates, and
  a path an update adds more than once with one entry each time; an
  update (a delta, or the manifest updates a full update or a create
  carries) that adds one with another entry does not apply (`pool:
  restates a pooled manifest`). A create's, and a full update's that
  brings a pointer table back inline, meet no pool and bring nothing
  back, so their lists must agree among themselves
  (`TestCatalogRegressions$ACreateOrReinliningThatRestatesAManifest`).
  Writers never send one: a
  commit whose lists give a path another entry than the pool's, or than
  a sealed snapshot's list it brings back (SNAPSHOT_PAGING.md), or two
  entries, in any field (a first row id the first v3 commit gives a
  kept manifest), evicts the table instead (the restate rule below).
  The pool holds a path only while an inline list names it, so one update
  can restate the pool on a version and not on a later one, where the
  lists that named the path expired or sealed, and a copy of a rejected
  record would apply there
  (`TestCatalogRegressions$ARecordRejectedForRestatingThePool`). So a
  delta merged on a later version (SPEC_TM.md §"Late-bound fields") adds
  no path the table holds that one of its own snapshots wrote, which is
  new to the table on its writer's word (Iceberg names each manifest by a
  fresh UUID), and, of the manifests other snapshots wrote, only those
  its parent's inline list names (for a snapshot on another of the
  delta's, the list their chain builds on): a list that keeps them in
  another order, which its writer sends whole. Their pool entry is that
  list's on every version where the list is inline. It brings no sealed
  snapshot back (SNAPSHOT_PAGING.md). On its base the table is as its
  writer read it.
- `RemoveManifestDelta` removes the path from the snapshot's reference
  list, or the paths at `parent_indices` in its parent's list: the list of
  the snapshot its `AddSnapshot` names as parent, which the writer read
  inline, before the delta. A snapshot's list never changes, so the paths
  there are the writer's wherever the parent is; a record whose parent the
  table has no list for does not apply (`Landing.unresolved`): on a later
  version, where a merge would need that list anyway
  (`TestCatalogRegressions$ParentListEvicted`), it refuses the merge; on its
  base, where its writer read the list, it is one no writer sends, and fails
  the read, as do indices past the list's end. A writer names each
  manifest it removes, by a suffix that is never empty (no manifest's path
  is its table's prefix) or by an index: a removal that names none (no
  index, and no suffix or an empty one, which every path ends with) fails
  the read
  (`TestCatalogRegressions$AManifestRemovalThatNamesNoManifest`), and so
  does one that names manifests both ways, by suffix and by index
  (`TestCatalogRegressions$ARemovalNamingItsManifestsTwoWays`).
- A manifest one of the delta's snapshots wrote takes, where a conflict
  encoding admits the delta on a later version of the table, the sequence
  numbers and (v3) first row id that snapshot gets there, as does a
  manifest it kept and gave a first row id (SPEC_TM.md §"Late-bound
  fields"); a snapshot whose parent changes builds its list on the new
  parent's.
- `RemoveSnapshots` (SPEC_TM) drops each removed snapshot's list and the
  pool entries no remaining list references, after the delta's other
  updates: against the lists of its new snapshots as the delta leaves
  them (an expiry in a transaction may remove the snapshot whose
  manifest a new snapshot's list drops:
  `TestCatalogRegressions$ExpiryInATransactionCollectsThePool`). A
  full-mode update prunes the lists of the snapshots its new metadata lacks
  the same way. So a table's pool holds exactly the manifests its lists
  name.
- `ExportManifests` names pooled manifests whose content the writer wrote
  to their files before the record (INLINE_MANIFESTS.md MD4): after the
  delta's other updates, each keeps its pool entry without its content, and
  reads as the file. One the pool no longer holds, or holds without content,
  is passed over: an export judges nothing, so writers exporting together
  never conflict, and it changes no table metadata.

The two manifest updates cover every `SnapshotProducer` subclass in Iceberg —
`FastAppend`, `MergeAppend`, `BaseOverwriteFiles`, `BaseRowDelta`,
`BaseRewriteFiles`, `BaseReplacePartitions`, `StreamingDelete`,
`CherryPickOperation`, `BaseRewriteManifests`. The
`(added ManifestFiles, removed paths)` shape composes through all of them.

| Commit type     | Delta                                         |
|-----------------|-----------------------------------------------|
| `FastAppend`    | 1 `AddManifestDelta`                          |
| `MergeAppend`   | 1+ `AddManifestDelta`, 0+ `RemoveManifestDelta` |
| `Overwrite`     | 1+ `AddManifestDelta`, 0+ `RemoveManifestDelta` |
| `RowDelta`      | 1 `AddManifestDelta` (delete manifest)        |
| `RewriteFiles`  | 1+ `AddManifestDelta`, 0+ `RemoveManifestDelta` |
| `RewriteManifests` | full replacement (large delta)             |

Carried-forward manifests cost **zero bytes** per commit. They live in the
pool already; the new snapshot's list names them by ordinal, or, as a change
of its parent's, not at all.

## Sink Integration

`SnapshotProducer.apply()` checks whether the bound `TableOperations`
implements `ManifestListSink` (and the table does not encrypt its manifest
lists with Iceberg's `StandardEncryptionManager`: an inline list would be
stored unencrypted, so such a table keeps its lists in files):

```java
public interface ManifestListSink {
  void stageManifestListDelta(
      long sequenceNumber,
      long snapshotId,
      Long parentSnapshotId,
      Long nextRowId,
      ManifestListDelta delta,        // added ManifestFiles + removed paths
      Long nextRowIdAfter);

  final class ManifestListDelta {
    public List<ManifestFile> added();
    public List<String> removedPaths();
  }
}
```

When the sink is present, the producer:

1. Computes the full finalized manifest list (sequence numbers, v3+
   `first_row_id` assigned — identical to what `ManifestListWriter`
   would write to Avro).
2. Computes the delta vs. the parent snapshot's manifest list, comparing
   by `manifest_path`.
3. Calls `sink.stageManifestListDelta(...)` with the delta, which
   `FileIOCatalog` does not keep (below).
4. Returns an `InlineSnapshot` (an Iceberg-core class with
   `manifestListLocation() == null`) holding the full in-memory list, so
   the same JVM session can continue without reading the manifest list
   from storage, and the commit can send it, with the producer's commit
   footprint (SPEC_TM.md, AddSnapshot).

**No `snap-*.avro` file is written** when the sink path is taken.

When `ops` does not implement `ManifestListSink`, the producer writes the
manifest list to a `snap-*.avro` file and returns a `BaseSnapshot`, as
Iceberg does.

## FileIOCatalog Integration

`LogCatalog.newTableOps` instantiates `InlineManifestTableOperations`
(extends `FileIOTableOperations` and implements `ManifestListSink`) when
`fileio.catalog.inline.manifests=true`, and `FileIOTableOperations`
otherwise. So `SnapshotProducer` takes the sink path only when the catalog
stores inline lists. A table transaction's operations, and those of a create
transaction of a table found absent, pass the sink on (the fork's
`BaseTransaction` and `BaseMetastoreCatalog`), so its producers stage their
lists through the catalog too.

A commit takes each new snapshot's list from the snapshot: the snapshots
in the new metadata that are `InlineSnapshot`s and not in the base, which
the commit's producers returned. It turns them into manifest updates in
the same intention record that carries the table update
(`FileIOTableOperations.manifestUpdates`). Each snapshot's list is
diffed, by manifest path, against the list replay builds it on: none
for a snapshot without a parent; its parent's, if the commit adds the
parent too; else the parent's inline list in the catalog file the
commit builds on. A manifest the snapshot keeps from that list is not
sent; each other manifest in its list is an `AddManifestDelta` with its
index in the list, and the manifests it drops a `RemoveManifestDelta`: by
their indices in the parent's list (packed, ascending, in one update) when
that is the parent's inline list in the catalog file, by path when the
commit adds the parent too or writes full metadata. A merge that drops a
hundred manifests names each in a byte or two rather than by its ~70-byte
path. If the parent's list is a file, so the catalog holds none, the
snapshot sends its whole list.

A list keeps its writer's order: each added manifest carries its index
in the new list, and replay inserts the added manifests, in order of
index, into the parent's list less the removed ones. When the manifests
a snapshot keeps are not in its parent's order, it removes them all and
adds its whole list.

Only snapshots the commit adds send lists, with one exception: a full
update or a create also sends the list of each inline snapshot in its
metadata that the table holds no inline list for. Full metadata names
every inline snapshot by its sentinel, and a handle that loaded the
table inline can hold one whose list another writer has since written
to a file and dropped, by evicting the table (a replace transaction
commits the snapshots it loaded). A committed snapshot's list never
changes (design.md I3a): one sent again is the list the snapshot has.
A delta's manifest update for any snapshot but an inline-ML one that an
earlier `AddSnapshot` of the delta adds, and full metadata's for a
snapshot the metadata lacks or whose list is a file, fail the read: each
would give its snapshot an inline list, or change one that never changes
(`TestCatalogRegressions$AManifestUpdateOfNoSnapshotTheDeltaAddsInline`).
A new snapshot's list is sent as a delta against its parent's
list, and the replay builds it on the parent's *inline* list
(`NewSnapshotManifests`). A parent whose list is an Avro file has no
inline list, so a snapshot on such a parent carries its whole list.
Such parents come from writers that do not inline manifest lists and
from eviction (see "Writers in Different Modes" below).

The pool holds one entry per manifest path, shared by every snapshot
that lists it. The first snapshot of a table upgraded to v3 lists the
data manifests it keeps with first row ids they did not have before
(v3 spec: every data manifest in a v3 snapshot's list has one), so its
entries differ from the pooled ones; replacing those would change the
lists of the snapshots before it (design.md I3a). Such a commit
(errata D22 (v3 upgrade evicts inline-ML table)), and any whose lists give a
path another entry than the pool's or than another list of the commit (a
retried transaction's two snapshots naming one manifest at different
sequence numbers, which Iceberg without the fork's fix of C36 (retry keeps
stale manifest seqs) commits), writes a metadata file, which holds each
snapshot's list as it is, and the table returns inline with a later update
that fits in full.

The commit does not use the deltas the sink is offered: it would have
to find them through the table handle that received them, and a catalog
transaction's commit has only its tables' new metadata.

The manifest updates ride in whichever form the table update takes
(see [SPEC_TM.md](SPEC_TM.md) §"Delivery Modes"): appended to the TM
delta, or bundled with full metadata as the `UpdateTableInline.ml_delta`
payload. A full update or a create sends the payload whenever the commit
adds an inline snapshot or names one the table has no list for, even
with no updates in it (a delete that matched nothing changes no
manifests); the replay registers the list of every inline snapshot of
the new metadata that has none, so the invariant *sentinel ⇒ list*
holds. A metadata-file update (eviction) writes each inline snapshot's
list to an Avro file instead.

A multi-table `commitTransaction` follows the same path: each table's
new snapshots hold their lists, and its `stageUpdate` sends them.

### Create-with-snapshots

A `createTransaction()` whose snapshot producers (any of them:
`newAppend`, `newFastAppend`, `newOverwrite`, `newDelete`, ...) run
before `commitTransaction()` lands as a single inline create with
embedded snapshots. The `CreateTableInline` action carries their
manifest updates in its optional `delta` field, built as a full
update's are: the first snapshot's whole list, and each later
snapshot's `AddManifestDelta` and `RemoveManifestDelta` updates against
its parent's, so the payload may be empty.
`InlineDeltaCodec.applyManifestsOnly` consumes it on apply, the way a
full-mode update does. The TM bytes inside the same action carry
sentinel manifest-list locations (`inline://<snapshotId>`) for every
freshly-created snapshot — see
[SPEC_TM.md](SPEC_TM.md) §"Commit Protocol" for the `InlineSnapshot →
BaseSnapshot+sentinel` rewrite that produces them. Without the rewrite,
the `gzip` codec falls into Iceberg's v1-embedded-manifests serialization
branch and decodes manifests with `partitionSpecId` hardcoded to 0;
multi-spec create transactions surface the wrong spec on read.

### ID collision under inline-ML

`InlineDeltaCodec.computeDelta` returns `null` when two racing replace
transactions have independently assigned the same schema / spec /
sort-order id to different content (see [SPEC_TM.md](SPEC_TM.md)
§"Concurrent-replace id collisions"). The commit then takes full mode,
which carries the manifest updates as its `ml_delta` payload, so
the new snapshots' lists land atomically with the TM replacement.

### Writers in Different Modes

Writers sharing a catalog need not agree on `fileio.catalog.inline*`:
each writer's properties decide only how *it* writes. A table is either
inline or a pointer table, never both: an `UpdateTableLocation` (a
metadata file location) clears the table's inline state, pool included.

- A **pointer writer** (no inline TM) committing to an inline-ML table,
  and an inline writer **evicting** one (an update that does not fit in
  `fileio.catalog.inline.max.update.size`, restates a pooled manifest,
  above, or is in a record larger than the log stores, SPEC_TM.md "Size
  Budget"), write a metadata file. A metadata file can name only manifest
  list files, so
  `writeUpdateMetadata` first writes each `InlineSnapshot`'s list to
  `<metadata dir>/snap-<snapshotId>-<uuid>.avro`
  (`ManifestListFiles.write`, the same writer `SnapshotProducer` uses;
  the manifests are already final, so they are copied unchanged). The
  snapshot then names that file. A v3 table's snapshot without a first
  row id (from before the upgrade) gets the v2 list it had; an encrypted
  snapshot (`key_id` set) cannot be written, and the commit fails. Each
  manifest whose content the catalog holds is written to its file first
  ([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md) MD7). The lists are written
  before the catalog commit; a commit that definitely fails hands them,
  with its metadata file, to the catalog's cleanup (SPEC_TM.md
  §"Inline → Pointer (Eviction)").
- An **inline-TM writer** committing a snapshot to an inline-ML table
  writes an Avro manifest list for it; the table stays inline, in mixed
  mode.
- An **inline-ML writer** committing on a parent whose list is a file
  sends the new snapshot's whole list (above). Committing to a pointer
  table, it brings the table back inline if the full metadata, with the
  manifest updates, fits; the older snapshots keep their files.

A committed snapshot's manifest list never changes, whether it is
inline or a file, so any writer reads the same manifests.

### Loading

`loadFrom(CatalogState)` detects inline tables and, for each snapshot whose
ID is in the table's `snapshotManifests` map, makes an `InlineSnapshot`
whose manifest list resolves from the pool, on first use where loads are
lazy (`fileio.catalog.load.lazy`, the default); a snapshot whose list is the
same object in the state as at an earlier load keeps the `InlineSnapshot`
that load made (`LogCatalog.InlineSnapshots`). Snapshots without inline ML
(from a writer that does not inline lists, or from before an eviction) stay
`BaseSnapshot`s with their `manifestListLocation`; sealed snapshots come
from their pages (SNAPSHOT_PAGING.md §"Loads"). A snapshot whose location is
the `inline://` sentinel but which has no inline list fails the load
(catalog state corrupt). A table with both inline lists and list files
(mixed mode) loads with a warning, or fails with
`fileio.catalog.inline.strict=true`.

The `InlineSnapshot`'s manifests are Iceberg's own classes,
`GenericManifestFile` with `GenericPartitionFieldSummary` partitions,
not the catalog's decoded entries. Iceberg compares manifests by
equality, which for `GenericManifestFile` is by path: expiry's
`ReachableFileCleanup` finds the manifests retained snapshots still
use that way, and would find none among entries equal only to
themselves, and delete their files. And Iceberg's Avro manifest-list
writer takes only `GenericPartitionFieldSummary` records, so a writer
that does not inline, or an eviction, could not otherwise write a list
holding a partitioned table's inline manifest.

## Configuration

`fileio.catalog.inline.manifests` has a writer keep the manifest lists of
the snapshots it commits inline, through the sink; it needs
`fileio.catalog.inline` (inline table metadata), since the lists' updates
ride in the table's update, and a catalog given one without the other fails
to initialize (`IllegalArgumentException`). The lists count toward
`fileio.catalog.inline.max.update.size` and the log's bound on a record
(SPEC_TM.md §"Size Budget"). `fileio.catalog.inline.strict` makes a load of
a mixed-mode table fail rather than warn ("Loading"). Each is a writer's own
setting ("Writers in Different Modes"); [CONFIGURATION.md](CONFIGURATION.md)
lists each with its default.

Valid combinations:

| `inline` | `inline.manifests` | Behaviour                          |
|----------|--------------------|------------------------------------|
| false    | false              | Baseline: pointer TM, Avro ML     |
| true     | false              | TM-only: inline TM, Avro ML       |
| true     | true               | TM+ML: inline TM + inline ML      |
| false    | true               | rejected                          |

## Gradual Migration

Existing snapshots keep their `manifestListLocation` (pointer to Avro).
Only new snapshots produced while `inline.manifests=true` get inline ML.
The loader handles mixed snapshots: `InlineSnapshot` for those with inline
data, `BaseSnapshot` for those with Avro pointers. There is no one-time
rewrite.

`InlineSnapshot.equals` compares only the snapshot's scalar identity, not
its manifest list, so a `BaseSnapshot` and an `InlineSnapshot` with the
same snapshot ID and scalar fields compare equal. This is load-bearing for
expiration and retention logic that builds `Set<Snapshot>` over a mix of
the two types.

## What Remains External

```
The catalog (its log, and its pages):
  ├── Catalog state (namespaces, table registry)
  ├── Per-table: TableMetadata (schemas, specs, properties, snapshot history)
  ├── Per-table: Manifest list (ManifestFile entries in the pool)
  └── Per-table, if enabled: small manifests' content (INLINE_MANIFESTS.md)

External storage:
  ├── Manifest files (.avro) — data file entries with column statistics
  └── Data files (.parquet/.orc)
```

Query engines reading an inline-ML snapshot get the manifest list from the
catalog (no `snap-*.avro` read) but still read individual manifest files:
from external storage, or, for a manifest whose content the catalog holds,
through the table's FileIO ([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md) MD1).

## Iceberg-Core Hooks

The iceberg fork's `atomicio` branch adds these extension points to core
for inline tables, beside the atomic-operations hooks:

| Hook | File | Notes |
|------|------|-------|
| `ManifestListSink` interface       | `core/.../ManifestListSink.java`  | A `TableOperations` mix-in a snapshot producer hands its manifest-list delta to |
| `SnapshotProducer.apply()` sink check | `core/.../SnapshotProducer.java` | Routes to the sink when `ops` implements it, unless the table encrypts its manifest lists |
| `InlineSnapshot` class             | `core/.../InlineSnapshot.java`    | Public; a snapshot that holds its manifest list in memory, or makes it on first use; equal by scalar identity |
| Sink forwarding                    | `core/.../BaseTransaction.java`, `BaseMetastoreCatalog.java` | A table transaction's operations, and a create transaction's of a table found absent (`AbsentTableOperationsWithSink`), are a sink where the table's are |
| `CommitFootprint`, `SnapshotProducer.footprint` | `core/.../CommitFootprint.java`, `SnapshotProducer.java` | What a producer's commit depends on, on its `InlineSnapshot` (SPEC_TM.md, AddSnapshot) |
| `BaseSnapshot.equals` loosened     | `core/.../BaseSnapshot.java`      | Accepts any `Snapshot` with matching scalars |
| `TableMetadata.Builder.replaceSnapshots` | `core/.../TableMetadata.java` | Swaps snapshot implementations: an `InlineSnapshot` for a `BaseSnapshot` naming its sentinel before an encode, or its list file at an eviction |
| `TableMetadata.Builder.setLastUpdatedMillis` | `core/.../TableMetadata.java` | Lets replay pin the writer's last-updated-ms (SPEC_TM.md §"Replay determinism") |
| `SerializableTable`, `ShippableSnapshots` | `core/.../SerializableTable.java`, `ShippableSnapshots.java` | A table without a `metadata.json` ships to a worker with its metadata as JSON and its inline snapshots' manifests; a lazily loaded one ships the supplier of the snapshots it has not loaded |
| `RewriteTablePathUtil`             | `core/.../RewriteTablePathUtil.java` | Refuses a snapshot without a manifest-list file (errata D4 (path rewrite refuses inline tables)) |

`ManifestListSink`, `InlineSnapshot` and `CommitFootprint` are additions an
upstream Iceberg could take as they are. The equality and builder changes
are errata S1 (fork changes Builder and BaseSnapshot): a catalog on a stock
Iceberg would need them upstreamed, or replaced by a parser-level wrap that
builds `InlineSnapshot`s from the `inline://` sentinel.
