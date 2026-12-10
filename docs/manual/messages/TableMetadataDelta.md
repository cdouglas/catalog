# TableMetadataDelta

**In** `UpdateTableInline` and `CreateTableInline` · `message TableMetadataDelta` in
[catalog.proto][proto] · applied update by update to the table where its record lands · finalized
there when that is past the version its writer read

What a commit changed in an inline table, against the version its writer read (its base): a list
of updates, each one of Iceberg's metadata updates, with the commit's time and the base's
numbering. Replay applies them to the table where the record lands as Iceberg's
`TableMetadata.Builder` applies them to a version. A writer sends a delta for nearly every commit
to an inline table; when a commit cannot be expressed as one, or is too large, the record carries
the table's metadata instead ([UpdateTableInline](../records/UpdateTableInline.md#payloads)).

## At a glance

| | |
|---|---|
| Carried in | `UpdateTableInline.delta` (a commit); `UpdateTableInline.ml_delta` and `CreateTableInline.delta` (manifest updates only: the lists of the snapshots full metadata, or a create, brings) |
| Written by | [`InlineDeltaCodec#computeDelta`][InlineDeltaCodec], from the metadata the writer read and the metadata it commits |
| Applies where | its record applies ([UpdateTableInline](../records/UpdateTableInline.md#verify)): on its base, or on a later version its table's conflict encoding admits and where its late-bound fields can be finalized |
| Changes | the table, update by update; its new snapshots' manifest lists and the table's manifest pool; then the record makes the table one version later |
| Its record's rejections | on a later version, `merge: …` (it cannot be finalized there); and `pool: restates a pooled manifest` |
| Fails the read | `last_updated_ms` absent; an update of a type the reader does not know, or one that does not decode; a manifest update for a snapshot neither the table nor an earlier update holds; on the version its writer read, a delta that names what the table lacks there |

### Fields

<!-- generated: fields TableMetadataDelta -->

|   # | Field                       | Type                         | catalog.proto says                                                                                                                                                                                                                                                                                                                                                   |
| --: | --------------------------- | ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   2 | `last_updated_ms`           | int64                        | Required: the committed metadata's last-updated-ms, which replay sets (Iceberg no longer derives it from a snapshot's timestamp), no earlier than the last-updated-ms of a later version it lands on. A new snapshot's timestamp is relative to it.                                                                                                                  |
|   3 | `base_last_sequence_number` | int64                        | The base the writer computed the delta on: its last sequence number, and its next row id (v3). Replay moves the sequence numbers and row ids the delta's snapshots assigned by how far the table it lands on has moved past them (SPEC_TM.md "Late-bound fields"). Absent in a delta of manifest updates only (CreateTableInline.delta, UpdateTableInline.ml_delta). |
|   4 | `base_next_row_id`          | int64                        |                                                                                                                                                                                                                                                                                                                                                                      |
|   1 | `updates`                   | repeated TableMetadataUpdate |                                                                                                                                                                                                                                                                                                                                                                      |
|   5 | `manifest_prefix_digest`    | fixed32                      | The CRC-32 of the manifest prefix of the table the writer read, when a manifest it adds is named under it: replay resolves the names under the prefix of the table where the record lands, which must be the same (a table that left inline storage and returned may have another).                                                                                  |

<!-- end generated -->

InlineDeltaCodec writes `last_updated_ms`, the base's numbering, the updates in order, then the
digest. `base_last_sequence_number` is absent in a delta of manifest updates only,
`base_next_row_id` unless the table has row lineage (v3), and `manifest_prefix_digest` unless a
manifest the delta adds is named under the table's manifest prefix
([ManifestUpdates](ManifestUpdates.md#names)).

### The updates

Each update is one `TableMetadataUpdate`, which holds one of:

<!-- generated: fields TableMetadataUpdate -->

|   # | Field                         | Type                                      | catalog.proto says |
| --: | ----------------------------- | ----------------------------------------- | ------------------ |
|   1 | `add_snapshot`                | AddSnapshot, oneof `update`               |                    |
|   2 | `set_snapshot_ref`            | SetSnapshotRef, oneof `update`            |                    |
|   3 | `remove_snapshots`            | RemoveSnapshots, oneof `update`           |                    |
|   4 | `add_schema`                  | AddSchema, oneof `update`                 |                    |
|   5 | `set_current_schema`          | SetCurrentSchema, oneof `update`          |                    |
|   6 | `add_partition_spec`          | AddPartitionSpec, oneof `update`          |                    |
|   7 | `set_default_partition_spec`  | SetDefaultPartitionSpec, oneof `update`   |                    |
|   8 | `add_sort_order`              | AddSortOrder, oneof `update`              |                    |
|   9 | `set_default_sort_order`      | SetDefaultSortOrder, oneof `update`       |                    |
|  10 | `set_properties`              | SetTableProperties, oneof `update`        |                    |
|  11 | `set_table_location`          | SetTableLocation, oneof `update`          |                    |
|  12 | `add_manifest`                | AddManifestDelta, oneof `update`          |                    |
|  13 | `remove_manifest`             | RemoveManifestDelta, oneof `update`       |                    |
|  14 | `remove_schemas`              | RemoveSchemas, oneof `update`             |                    |
|  15 | `remove_partition_specs`      | RemovePartitionSpecs, oneof `update`      |                    |
|  16 | `set_statistics`              | SetStatistics, oneof `update`             |                    |
|  17 | `remove_statistics`           | RemoveStatistics, oneof `update`          |                    |
|  18 | `set_partition_statistics`    | SetPartitionStatistics, oneof `update`    |                    |
|  19 | `remove_partition_statistics` | RemovePartitionStatistics, oneof `update` |                    |
|  20 | `export_manifests`            | ExportManifests, oneof `update`           |                    |
|  21 | `merged_properties`           | SetTableProperties, oneof `update`        | by key             |

<!-- end generated -->

| Updates | Page |
|---|---|
| `add_snapshot` | [AddSnapshot](AddSnapshot.md), with its summary and [footprint](CommitFootprint.md) |
| `add_manifest`, `remove_manifest` | [ManifestUpdates](ManifestUpdates.md): a new snapshot's manifest list |
| `export_manifests` | [ManifestUpdates](ManifestUpdates.md#exporting-content): pooled manifests whose content went to their files |
| `set_snapshot_ref`, `remove_snapshots` | [TableUpdates](TableUpdates.md#refs-and-snapshots) |
| `add_schema`, `set_current_schema`, `remove_schemas` | [TableUpdates](TableUpdates.md#schemas) |
| `add_partition_spec`, `set_default_partition_spec`, `remove_partition_specs` | [TableUpdates](TableUpdates.md#partition-specs) |
| `add_sort_order`, `set_default_sort_order` | [TableUpdates](TableUpdates.md#sort-orders) |
| `set_properties`, `set_table_location` | [TableUpdates](TableUpdates.md#properties-and-location) |
| `set_statistics`, `remove_statistics`, `set_partition_statistics`, `remove_partition_statistics` | [TableUpdates](TableUpdates.md#statistics) |

An update of a type the reader does not know fails the read: a reader that knows it would apply
it, so one that skipped it, applying the rest, would hold another table.

### Apply

```
apply(d, t, next)                     d: the delta, t: the table where its record lands,
                                      next: the version the record makes it
  late := t is past d's base          (a conflict encoding admitted d there)
  pass := []
  for each update u in d.updates, in order:
    if u is an export:                (applied below)
    else if u is a manifest update:
      apply pass to t, as one build   (Iceberg's builder: snapshots, refs, schemas, …)
      pass := []
      if u's snapshot is in neither t nor d's earlier updates:
                                      fail the read                 no writer sends one
      apply u to the snapshot's list and the table's pool             (ManifestUpdates)
    else:
      pass := pass + [u]
  apply pass to t
  drop the lists of the snapshots d removed, and pool entries no list names
  apply d's exports to the table's pool                                (ManifestUpdates)
  t.last_updated_ms := d.last_updated_ms
  if late: finalize d's late-bound fields on t                         (below)
```

A pass applies its updates to the table's fields as the builder applies them to the whole table
([`NativeDelta`][NativeDelta]: the snapshots, refs, properties, logs and statistics natively, the
head updates through the builder on the table's head). A new snapshot's time, sequence number
and schema come from the delta and the base, and so do the totals and manifest counts its summary
leaves out ([AddSnapshot](AddSnapshot.md#derived-fields)).

### Example

An append to `ns.t`'s main in `books`, as Iceberg's fast append commits it on version 4: its
snapshot (blind), main moved to it, and the one manifest it wrote, named under the table's
prefix:

<!-- generated: dump append TableMetadataDelta -->

```
offset  bytes                      field                                             value
     0  10 80 d0 ea b6 b7 33       TableMetadataDelta.last_updated_ms = 2            1767225600000
     7  18 02                      TableMetadataDelta.base_last_sequence_number = 3  2
     9  0a 2c                      TableMetadataDelta.updates = 1                    TableMetadataUpdate, 44 bytes
    11  0a 2a                        add_snapshot = 1                                AddSnapshot, 42 bytes
    13  09 58 4b 8b b4 45 ac c9 …      snapshot_id = 1                               993514608193653592
    22  12 00                          manifest_list = 2                             ""
    24  1a 0e                          summary = 3                                   CompactSummary, 14 bytes
    26  10 01                            added_data_files = 2                        1
    28  18 01                            added_records = 3                           1
    30  20 0a                            added_files_size = 4                        10
    32  60 01                            changed_partition_count = 12                1
    34  90 01 00                         manifests_replaced = 18                     0
    37  80 02 01                         inherits_parent_extra = 32                  true
    40  20 00                          timestamp_delta_ms = 4                        0
    42  39 9e 0e 69 bf f0 bc b7 …      parent_snapshot_id = 7                        4014885335013592734
    51  52 02                          footprint = 10                                CommitFootprint, 2 bytes
    53  08 01                            kind = 1                                    BLIND
    55  0a 10                      TableMetadataDelta.updates = 1                    TableMetadataUpdate, 16 bytes
    57  12 0e                        set_snapshot_ref = 2                            SetSnapshotRef, 14 bytes
    59  0a 04 6d 61 69 6e              ref_name = 1                                  "main"
    65  1a 06 62 72 61 6e 63 68        ref_type = 3                                  "branch"
    73  0a 37                      TableMetadataDelta.updates = 1                    TableMetadataUpdate, 55 bytes
    75  62 35                        add_manifest = 12                               AddManifestDelta, 53 bytes
    77  12 31                          manifest = 2                                  ManifestFileEntry, 49 bytes
    79  9a 01 10 0a 1b 2c 3d 4e …        manifest_uuid = 19                          16 bytes
    98  a0 01 00                         manifest_number = 20                        0
   101  10 dc 37                         manifest_length = 2                         7132
   104  28 03                            sequence_number = 5                         3
   106  30 03                            min_sequence_number = 6                     3
   108  40 01                            added_files_count = 8                       1
   110  58 01                            added_rows_count = 11                       1
   112  72 0e                            partitions = 14                             PartitionFieldSummaryEntry, 14 bytes
   114  1a 05 62 6f 6f 6b 73               lower_bound = 3                           5 bytes
   121  22 05 62 6f 6f 6b 73               upper_bound = 4                           5 bytes
   128  18 00                          position = 3                                  0
   130  2d 94 78 78 06             TableMetadataDelta.manifest_prefix_digest = 5     fixed32
```

135 bytes. [Open in the explorer](../../format-explorer/index.html#build=TableMetadataDelta:1080d0eab6b73318020a2c0a2a09584b8bb445acc90d12001a0e10011801200a60019001008002012000399e0e69bff0bcb737520208010a10120e0a046d61696e1a066272616e63680a37623512319a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010dc372803300340015801720e1a05626f6f6b732205626f6f6b7318002d94787806)

<!-- end generated -->

The snapshot ids come from a seeded sequence, and the time and commit UUID are pinned, so the
bytes repeat ([how](../README.md#generated-blocks)).

### Code

| | |
|---|---|
| Encode, decode | [`InlineDeltaCodec#computeDelta`][InlineDeltaCodec], [`InlineDeltaCodec#encodeDelta`][InlineDeltaCodec], [`InlineDeltaCodec#decodeDelta`][InlineDeltaCodec] |
| Judge | [`ConflictEncodings#rejection`][ConflictEncodings], [`ProtoCodec.UpdateTableInlineAction#checkResolved`][ProtoCodec], [`Landing#unresolved`][Landing], [`Landing#unmergeable`][Landing] |
| Apply | [`InlineDeltaCodec#applyDeltaWithManifests`][InlineDeltaCodec], [`NativeDelta#apply`][NativeDelta], [`Landing#of`][Landing] (late-bound fields) |
| Tests | [`TestInlineDelta`][TestInlineDelta], [`TestInlineDeltaProperties`][TestInlineDeltaProperties], [`TestRebaseProperties`][TestRebaseProperties] |

## Full description

### Update order

A writer sends the table updates first, then the manifest updates (each after its snapshot's
`AddSnapshot`), then any export: Iceberg logs main's move to a snapshot the same build added at the snapshot's
time, so a snapshot and the ref that moves to it must apply in one pass, as the writer built
them. Schemas and specs go added, then set current or default, then removed: the builder refuses
to remove the current schema or default spec, so a replace that swaps them moves the pointer
first. Replay applies the updates in the order sent.

### Ids left out

A delta that adds one snapshot, nearly every delta, leaves that snapshot's id out of the
updates that name it: `SetSnapshotRef.snapshot_id`, `AddManifestDelta.snapshot_id` and
`RemoveManifestDelta.snapshot_id`, and a manifest's `added_snapshot_id` when it wrote the
manifest. Absent, the id is the delta's only new snapshot. A delta that adds several, or none,
states every one. The append above leaves it out three times, 9 bytes each.

### Late-bound fields

On its base, every field replays as the writer committed it. A conflict encoding may admit an
unpinned delta on a later version, where commits its writer did not see have landed; replay then
finalizes there what depends on the base, as Iceberg's retry of the operation computes it
([SPEC_TM.md][SPEC_TM] "Late-bound fields"):

| What | Finalized as |
|---|---|
| Sequence numbers | the new snapshots numbered after the table's last sequence number, and a manifest they wrote moved by as much (one numbered above `base_last_sequence_number`) |
| Row ids (v3) | a snapshot's `first_row_id`, and a data manifest's at or above `base_next_row_id`, moved by how far the table's next row id is past the base's |
| Parent, totals and manifest counts | the first new snapshot of a chain a ref moves takes the branch's head as its parent, and its summary's `total-*` counts are counted from that head's, stated or not; a new snapshot's `manifests-created` and `manifests-kept`, where its summary has them (stated, or left to replay), count the inline list it lands with: the [derivation](AddSnapshot.md#derived-counts) replay makes on the base, made where the record lands (`manifests-replaced`, what the delta itself rewrote, stays the writer's) |
| Times | the snapshots' times and the table's last-updated time no earlier than the table's |
| Retention | a branch the delta advances keeps its retention |

### Where it cannot merge

A delta whose fields cannot be finalized on a version applies only on its base, whatever the
encoding; its record is rejected there as `merge: <why>`. These are what the finalization needs,
not what makes a merge correct, which is the encoding's to judge:

| `merge: …` | Why |
|---|---|
| `it adds more than one snapshot to a table that has moved` | a later snapshot's manifests hold the earlier ones' sequence numbers and row ids |
| `its base had no row lineage` | the table is v3 where it lands, and the delta was computed before |
| `it numbers a new schema, spec or sort order on its base` | the builder numbers what it adds by what the table holds |
| `it removes what it found unused on its base` | a commit since may use the schemas or specs |
| `its schema is gone`, `its partition spec is gone`, `its sort order is gone`, `its snapshot's schema is gone`, `a manifest's partition spec is gone`, `a manifest's schema is gone` | it names one the table no longer has (a manifest's schema: the one its content was written with, which it regenerates with) |
| `it sets a ref to a snapshot the table no longer has` | |
| `a ref it moves to a new snapshot is a tag, or two branches it moves share a chain` | its new snapshots' parents would be ambiguous |
| `it stages a snapshot, whose branch it does not name` | a staged snapshot's parent is its producer's branch, which the record does not name |
| `its snapshot id is in the table already`, `a manifest it wrote is in the table already` | |
| `it brings back sealed snapshots` | verify judges the lists it brings back against the table's pool, which holds a path only while an inline list names it: a version past its base may no longer hold one its base held, and a copy of a record rejected for restating the pool would apply there |
| `it adds another snapshot's manifest its parent's list does not name` | the same, for the entry its list gives the manifest; one its parent's inline list names (a list that keeps it in another place) has that list's entry wherever that list is inline |
| `its manifest list is a file, written for its base` | a list file cannot be finalized |
| `its parent has no inline manifest list`, `… where it lands`, `the head of its branch has no inline manifest list` | replay builds a new snapshot's list on its parent's |
| `its branch's history back to its parent has a snapshot without an inline manifest list` | a snapshot its branch added since the delta's base, on the way from the head back to the delta's parent, has a list file: a head that had one may since have a child with an inline list, and a copy of a record refused on the first head would apply on the second |
| `a manifest it removes is not in its branch's head` | |
| `its snapshot's list names a manifest the table lacks` | |
| `its list keeps data manifests without row ids, which its retry would give ids` | v3: the list it would keep is not the retry's |
| `it gives row ids to a manifest the table's lists hold with others` | the pool's entry is every list's |
| `its retry would drop delete files older than every data file it keeps` | a merging producer drops them, which the delta does not |

And on any version, its base included, a delta must find what it names by reference: its
manifests' prefix (`manifest_prefix_digest`), the parent whose extra summary entries a snapshot
takes ([AddSnapshot](AddSnapshot.md#summaries)), and the parent list whose manifests it removes by
index ([ManifestUpdates](ManifestUpdates.md#removing-a-manifest)). Past its base, a record that
does not is rejected as `merge: <why>`. On its base it always does: sealing keeps a table's
version, so the table there is as its writer read it, and a writer names only what it read. A
record that does not is one no writer sends, and fails the read.

### Sent whole instead

[`InlineDeltaCodec#computeDelta`][InlineDeltaCodec] returns no delta, and the writer sends the
table's metadata, when the commit changes nothing it can express, or what replay would derive
from the delta differs from what the writer committed: a format-version upgrade, a removed ref, a
change to the encryption keys, a new schema or spec the builder would number otherwise, a sort
order or spec that does not bind to the commit's schema, snapshot-log entries other than
replay's, new snapshots whose sequence numbers or row ids do not follow the base's, two racing
replaces that gave one id to different sort orders ([SPEC_TM.md][SPEC_TM] "Delivery Modes").

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[SPEC_TM]: ../../SPEC_TM.md
[InlineDeltaCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/InlineDeltaCodec.java
[NativeDelta]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/NativeDelta.java
[Landing]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/Landing.java
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[ConflictEncodings]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncodings.java
[TestInlineDelta]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineDelta.java
[TestInlineDeltaProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineDeltaProperties.java
[TestRebaseProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestRebaseProperties.java
