# Manifest updates

**Updates 12, 13 and 20** of a [TableMetadataDelta](TableMetadataDelta.md) · `message
AddManifestDelta`, `message RemoveManifestDelta`, `message ManifestFileEntry`, `message
ExportManifests`, `message ManifestName` in [catalog.proto][proto] · a new snapshot's manifest
list, as a change of its parent's, and pooled manifests whose content went to their files

An inline-ML table keeps its snapshots' manifest lists in the catalog, not in Avro files: one
pool of the table's manifests, and for each snapshot a list naming pooled manifests
([SPEC_ML.md][SPEC_ML]). A commit sends its new snapshot's list as a change of its parent's: the
manifests it adds, each with its entry, and those it removes. A manifest the list keeps costs
nothing, so an append's list costs one entry however many manifests the table has.

## At a glance

| | |
|---|---|
| Written by | [`InlineDeltaCodec#computeDelta`][InlineDeltaCodec], after the table updates, for each inline-ML snapshot the commit adds; also in `UpdateTableInline.ml_delta` and `CreateTableInline.delta`, beside metadata sent whole |
| Applies | a new snapshot's list starts as its parent's inline list (empty for none); each `AddManifestDelta` pools its manifest and inserts it in the list; each `RemoveManifestDelta` takes manifests out; each `ExportManifests`, after the delta's other updates, drops the content of the pooled manifests it names, which stay pooled as files |
| Its record's rejections | `pool: restates a pooled manifest`; past its base, `merge: …` (its prefix, or the parent list it removes by index, is not the table's, among others) |
| Fails the read | in a delta, an update for any snapshot but an inline-ML one an earlier update of the delta adds; beside metadata sent whole, one for a snapshot the metadata lacks or whose list is a file; an entry that does not decode, or whose `inline_manifest` no writer sends (see its fields); a removal naming no manifest (no index, and no path suffix or an empty one), or naming manifests both by path suffix and by index; an export naming no manifest, one twice, or one by a name in neither form or in both, or by a UUID not of 16 bytes; on the version its writer read, names under a prefix not the table's, or a removal by index from a parent list the table lacks or past its end |

### Fields

<!-- generated: fields AddManifestDelta -->

|   # | Field         | Type              | catalog.proto says                                                                                                                                                                                |
| --: | ------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `snapshot_id` | fixed64           |                                                                                                                                                                                                   |
|   2 | `manifest`    | ManifestFileEntry |                                                                                                                                                                                                   |
|   3 | `position`    | int32             | Optional: the manifest's index in the snapshot's list, which replay builds from the parent's, less the removed manifests, inserting the added ones at their positions in order. Absent: appended. |

<!-- end generated -->

<!-- generated: fields RemoveManifestDelta -->

|   # | Field                  | Type                     | catalog.proto says                    |
| --: | ---------------------- | ------------------------ | ------------------------------------- |
|   1 | `snapshot_id`          | fixed64                  | absent: the delta's only new snapshot |
|   2 | `manifest_path_suffix` | string                   |                                       |
|   3 | `parent_indices`       | repeated uint32 (packed) |                                       |

<!-- end generated -->

<!-- generated: fields ExportManifests -->

|   # | Field       | Type                  | catalog.proto says |
| --: | ----------- | --------------------- | ------------------ |
|   1 | `manifests` | repeated ManifestName |                    |

<!-- end generated -->

<!-- generated: fields ManifestName -->

|   # | Field             | Type   | catalog.proto says |
| --: | ----------------- | ------ | ------------------ |
|   1 | `manifest_uuid`   | bytes  | 16 bytes           |
|   2 | `manifest_number` | int64  |                    |
|   3 | `manifest_path`   | string |                    |

<!-- end generated -->

A delta that adds one snapshot leaves `snapshot_id` out of both: absent, it is the delta's only
new snapshot. Writers always set `position`. An export names each manifest as an entry does
([Names](#names)): by its commit's UUID and number under the table's prefix, or by its path
whole.

### The entry

<!-- generated: fields ManifestFileEntry -->

|   # | Field                  | Type                                | catalog.proto says                                                                                                                            |
| --: | ---------------------- | ----------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
|  19 | `manifest_uuid`        | bytes                               | 16 bytes                                                                                                                                      |
|  20 | `manifest_number`      | int64                               |                                                                                                                                               |
|   1 | `manifest_path`        | string                              |                                                                                                                                               |
|   2 | `manifest_length`      | int64                               |                                                                                                                                               |
|   3 | `partition_spec_id`    | int32                               |                                                                                                                                               |
|   4 | `content`              | int32                               | 0=data, 1=deletes                                                                                                                             |
|   5 | `sequence_number`      | int64                               |                                                                                                                                               |
|   6 | `min_sequence_number`  | int64                               |                                                                                                                                               |
|  18 | `no_added_snapshot_id` | bool                                | In an AddManifestDelta: true when the manifest has no added snapshot id.                                                                      |
|   7 | `added_snapshot_id`    | fixed64                             | Absent: the manifest has none, but in an AddManifestDelta, where it is the delta update's snapshot (no_added_snapshot_id says it has none).   |
|   8 | `added_files_count`    | int32                               |                                                                                                                                               |
|   9 | `existing_files_count` | int32                               |                                                                                                                                               |
|  10 | `deleted_files_count`  | int32                               |                                                                                                                                               |
|  11 | `added_rows_count`     | int64                               |                                                                                                                                               |
|  12 | `existing_rows_count`  | int64                               |                                                                                                                                               |
|  13 | `deleted_rows_count`   | int64                               |                                                                                                                                               |
|  14 | `partitions`           | repeated PartitionFieldSummaryEntry |                                                                                                                                               |
|  17 | `no_partitions`        | bool                                | True when the manifest has no partition summaries (null, as in a v1 manifest); absent for a list, which may be empty (an unpartitioned spec). |
|  15 | `key_metadata`         | bytes                               |                                                                                                                                               |
|  16 | `first_row_id`         | int64                               | Present whenever the manifest has one, 0 included (a v3 table's first data manifest); absent for a manifest whose rows have no ids yet.       |
|  21 | `inline_manifest`      | InlineManifest                      | The manifest's content, where the catalog holds it instead of a file at its path (docs/INLINE_MANIFESTS.md). Absent: the manifest is a file.  |

<!-- end generated -->

<!-- generated: fields PartitionFieldSummaryEntry -->

|   # | Field           | Type  | catalog.proto says |
| --: | --------------- | ----- | ------------------ |
|   1 | `contains_null` | bool  |                    |
|   2 | `contains_nan`  | bool  |                    |
|   3 | `lower_bound`   | bytes |                    |
|   4 | `upper_bound`   | bytes |                    |

<!-- end generated -->

<!-- generated: fields InlineManifest -->

|   # | Field            | Type   | catalog.proto says                              |
| --: | ---------------- | ------ | ----------------------------------------------- |
|   1 | `format_version` | uint32 | 1 to 3                                          |
|   2 | `schema_id`      | int32  | present, 0 included                             |
|   3 | `avro_codec`     | string | absent: deflate; else null, snappy or zstandard |
|   4 | `body`           | bytes  |                                                 |

<!-- end generated -->

`ProtoCodec` writes a manifest Iceberg's `SnapshotProducer` named under the table's manifest
prefix as its commit's UUID and its number (`<prefix><uuid>-m<number>.avro`), anything else as
its path whole; then its length, and the rest when they are not 0 or absent: the spec id, the
content, the sequence numbers, the counts. `added_snapshot_id` is left out when it is the
update's snapshot, and `no_added_snapshot_id` says the manifest has none. The partition
summaries are written for every field, and `no_partitions` marks a manifest with none at all (a
v1 manifest's), which an empty list (an unpartitioned spec's) is not. `first_row_id` is present
whenever the manifest has one, 0 included. `inline_manifest` is present only where the writer
holds the manifest in the catalog rather than in a file (`fileio.catalog.inline.manifest.content`,
off by default): the body of the Avro file its writer wrote, from which a read regenerates that
file byte for byte ([INLINE_MANIFESTS.md][INLINE_MANIFESTS]).

### Apply

```
add(m, d, t)                          m: an AddManifestDelta of delta d, t: the table
  s := m.snapshot_id, or d's only new snapshot if absent
  if s is in neither t nor d's earlier updates:
                                      fail the read                 no writer sends one
  e := m.manifest
  if e is named by uuid and number:   e.path := t.manifest_prefix + uuid + "-m" + number + ".avro"
  if e.added_snapshot_id is absent and not e.no_added_snapshot_id:
                                      e.added_snapshot_id := s
  if d lands past its base:           finalize e's sequence numbers and first row id there
  t.pool[e.path] := e                 an entry the pool holds already is equal (Verify)
  insert e.path in s's list at m.position, or at its end if absent

remove(r, d, t)                       r: a RemoveManifestDelta of delta d
  if r.manifest_path_suffix is empty, or absent with no r.parent_indices:
                                      fail the read                 no writer sends one
  s := r.snapshot_id, or d's only new snapshot if absent
  remove from s's list the manifest whose path ends with r.manifest_path_suffix,
    and those at r.parent_indices in the list of s's parent, as the writer read it

export(x, d, t)                       x: an ExportManifests of delta d, after its other updates
  for each name n in x.manifests:
    p := n's path, resolved as an entry's
    if t.pool holds p with content:   t.pool[p] := t.pool[p] without its content
                                      else nothing: gone, or exported already
```

When the delta's updates are applied, the lists of the snapshots it removes are dropped, and the
pool keeps exactly the manifests some list names; then its exports apply.

### Example

The manifest the append to `ns.t`'s main wrote ([the delta](TableMetadataDelta.md#example)): named
by its commit's UUID and number 0 under the table's prefix, one data file in `books`, the list's
first:

<!-- generated: dump append AddManifestDelta -->

```
offset  bytes                      field                              value
     0  12 31                      AddManifestDelta.manifest = 2      ManifestFileEntry, 49 bytes
     2  9a 01 10 0a 1b 2c 3d 4e …    manifest_uuid = 19               16 bytes
    21  a0 01 00                     manifest_number = 20             0
    24  10 dc 37                     manifest_length = 2              7132
    27  28 03                        sequence_number = 5              3
    29  30 03                        min_sequence_number = 6          3
    31  40 01                        added_files_count = 8            1
    33  58 01                        added_rows_count = 11            1
    35  72 0e                        partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
    37  1a 05 62 6f 6f 6b 73           lower_bound = 3                5 bytes
    44  22 05 62 6f 6f 6b 73           upper_bound = 4                5 bytes
    51  18 00                      AddManifestDelta.position = 3      0
```

53 bytes. [Open in the explorer](../../format-explorer/index.html#build=AddManifestDelta:12319a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010dc372803300340015801720e1a05626f6f6b732205626f6f6b731800)

<!-- end generated -->

A rewrite of main's two files, in `books` and `music`, removes both of its parent's manifests by
their indices in the parent's list:

<!-- generated: dump rewrite RemoveManifestDelta -->

```
offset  bytes                      field                                   value
     0  1a 02 00 01                RemoveManifestDelta.parent_indices = 3  0, 1
```

4 bytes. [Open in the explorer](../../format-explorer/index.html#build=RemoveManifestDelta:1a020001)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeManifestFileEntry`][ProtoCodec], [`ProtoCodec#decodeManifestFileEntry`][ProtoCodec], [`InlineDeltaCodec#decodeAddManifest`][InlineDeltaCodec], [`InlineDeltaCodec#decodeRemoveManifest`][InlineDeltaCodec], [`InlineDeltaCodec#decodeExportManifests`][InlineDeltaCodec] |
| Write | [`LogCatalog.FileIOTableOperations#budgetExport`][LogCatalog] |
| Apply | [`NativeDelta#apply`][NativeDelta], [`InlineDeltaCodec#resolve`][InlineDeltaCodec], [`InlineDeltaCodec#exportManifests`][InlineDeltaCodec], [`CatalogState.Builder#exportManifests`][CatalogState] |
| Judge | [`ProtoCodec.UpdateTableInlineAction#checkResolved`][ProtoCodec], [`Landing#unresolved`][Landing], [`Landing#unmergeable`][Landing] |
| Tests | [`TestPooledManifests`][TestPooledManifests], [`TestInlineManifestEndToEnd`][TestInlineManifestEndToEnd], [`TestInlineDelta`][TestInlineDelta], [`TestInlineManifests`][TestInlineManifests], [`TestInlineManifestContent`][TestInlineManifestContent] |

## Full description

### Names

`SnapshotProducer` names each manifest it writes `<commit UUID>-m<N>.avro` in the table's
metadata directory. An entry under the table's manifest prefix is written as the UUID's 16 bytes
and N, which replay resolves under the prefix of the table where the record lands. That prefix is
the writer's unless the table left inline storage and came back, so a delta that names a manifest
this way carries the prefix's CRC-32 (`TableMetadataDelta.manifest_prefix_digest`), and replay
resolves the names only under a prefix with that digest. On a later version, its record is
rejected otherwise (`merge: its manifests' names are under another prefix than the table's`); on
the version its writer read, the prefix is the writer's, and a record whose digest is another
fails the read.

### The pool

A pooled path's entry never changes but for its content, which an export drops ([Exporting
content](#exporting-content)): every list that names the path shares it. The lists of sealed
snapshots a record brings back join the pool before its manifest updates
([SealedBlocks](../checkpoint/SealedBlocks.md#bringing-a-snapshot-back)). An update that adds a
path the pool holds, or one a list its record brings back names, must bring an entry equal to
that one in every field, its content where both hold one, and the pool keeps its own; one that
adds a path with another entry, or one path twice with two entries, does not apply (`pool:
restates a pooled manifest`). Writers never send one: a commit whose lists would give a pooled
or brought-back manifest another entry (a first row id, which the first v3 commit gives a kept
manifest) moves the table to a metadata file instead
([UpdateTableLocation](../records/UpdateTableLocation.md)). The pool holds a path only while an
inline list names it, so this check can say of one update otherwise on a later version, once the
lists that named the path expired or sealed. A delta merged past its base therefore adds no path
the table holds that its own snapshots wrote, and, of the manifests other snapshots wrote, only
those its parent's inline list names, whose entry the pool holds while that list is inline
([TableMetadataDelta](TableMetadataDelta.md#where-it-cannot-merge)): a rejection here stays one
wherever a copy of the record lands. A manifest a delta's snapshot wrote is new to the table, on
its writer's word.

### Exporting content

A writer that holds manifests in the catalog keeps each table's pooled content within a budget of
its own (`fileio.catalog.inline.manifest.content.table.bytes`, 256 KiB by default; no record
carries it). A commit that would take the table past it first writes the table's oldest held
manifests, by the sequence number that added each, to their files, as their writers wrote them,
and its delta names them in an `ExportManifests`: replay drops their content from the pool, and
they read as files ([INLINE_MANIFESTS.md][INLINE_MANIFESTS] MD4). The commit's own manifests stay
inline, even past the budget. An export judges nothing: one of a manifest the pool no longer holds,
or holds without content, is passed over, so writers exporting together never conflict, and a
later record that brings an exported manifest's entry with its content applies, the pool keeping
its entry without. An export changes no table metadata, and no conflict encoding reads it.

### Removing a manifest

A removal names a manifest by its path, or by its index in the parent's list: the list of the
snapshot the new one's `AddSnapshot` names as parent, which the writer read inline. A snapshot's
list never changes, so the paths there are the writer's wherever the parent is. On a later
version an expiry may have dropped the parent's list (`merge: the parent's list whose manifests
it removes by index is gone`), or a move of the table to a metadata file and back to inline
storage, which keeps the parent with its list in a file (`merge: its parent has no inline manifest
list where it lands`): the record does not merge there, and its writer's retry reads again. On
the version its writer read, the list is there: a record whose indices name one it lacks, or an
index past its end, fails the read.

### Past its base

Where a conflict encoding admits the delta on a later version, a manifest one of its snapshots
wrote takes the sequence numbers that snapshot gets there, and on v3 the first row id, as
Iceberg's manifest list writer would assign them ([late-bound
fields](TableMetadataDelta.md#late-bound-fields)). A snapshot whose parent changes there builds
its list on the new parent's.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[SPEC_ML]: ../../SPEC_ML.md
[INLINE_MANIFESTS]: ../../INLINE_MANIFESTS.md
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[InlineDeltaCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/InlineDeltaCodec.java
[NativeDelta]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/NativeDelta.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[Landing]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/Landing.java
[TestPooledManifests]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestPooledManifests.java
[TestInlineManifestEndToEnd]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineManifestEndToEnd.java
[TestInlineDelta]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineDelta.java
[TestInlineManifests]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineManifests.java
[TestInlineManifestContent]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineManifestContent.java
