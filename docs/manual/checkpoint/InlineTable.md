# InlineTable

**An inline table's row** · `message InlineTable`, `message SnapshotManifestRefs` in
[catalog.proto][proto] · in `Checkpoint.inline_tables` · its metadata, its manifest pool and its
snapshots' lists, and its sealed blocks

A table whose metadata the catalog holds ([SPEC_TM.md][SPEC_TM]): no metadata file, and, for an
inline-ML table, no manifest list files either ([SPEC_ML.md][SPEC_ML]). The row holds the table's
metadata, encoded, with its inline snapshots; one pool of the manifests their lists name, each
once; each inline snapshot's list, as the pooled manifests' ordinals; and an entry for each block
of old snapshots sealed into a page ([Sealed blocks](SealedBlocks.md)). A pointer table is a
[Table](Table.md) row instead; no table is both.

## At a glance

| | |
|---|---|
| In | `Checkpoint.inline_tables`, by id |
| Changed by | [CreateTableInline](../records/CreateTableInline.md) (adds it at version 1); [UpdateTableInline](../records/UpdateTableInline.md) (its metadata, pool, lists and sealed blocks; a full update of a pointer table makes this row); [RenameTable](../records/RenameTable.md); [DropTable](../records/DropTable.md) (removes it); [UpdateTableLocation](../records/UpdateTableLocation.md) (makes it a pointer table's row) |
| Read by | every record on the table, by its version or by its encoding's [stamps](../conflict/stamps.md); a load, which builds Iceberg's `TableMetadata` from it |
| Fails the read | `metadata_codec` absent, or a codec the reader does not know; a different number of `manifest_pool` entries and `pool_ordinals`; a list naming an ordinal the pool lacks; a list change whose base is past the lists before it, whose `added` is not pairs, or that is no change of its base's list; a sealed block that fails its read ([Sealed blocks](SealedBlocks.md)); rows not by ascending id; an id also a pointer table's, or not below `next_table_id`; a namespace that does not come before it; a name its namespace holds already; a negative version |

### Fields

<!-- generated: fields InlineTable -->

|   # | Field             | Type                          | catalog.proto says                                                                                                                                                                                          |
| --: | ----------------- | ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `id`              | int32                         |                                                                                                                                                                                                             |
|   2 | `version`         | int32                         |                                                                                                                                                                                                             |
|   3 | `namespace_id`    | int32                         |                                                                                                                                                                                                             |
|   4 | `name`            | string                        |                                                                                                                                                                                                             |
|   5 | `metadata`        | bytes                         | encoded TableMetadata bytes; see metadata_codec                                                                                                                                                             |
|   6 | `manifest_prefix` | string                        | The table's metadata directory when it went inline (its write.metadata.path, or its location's metadata folder): the dictionary entry its manifests' names are under (ManifestFileEntry).                   |
|   9 | `metadata_codec`  | InlineMetadataCodec           | codec for `metadata`                                                                                                                                                                                        |
|  10 | `conflict_state`  | bytes                         | as Table.conflict_state                                                                                                                                                                                     |
|   7 | `manifest_pool`   | repeated ManifestFileEntry    | The table's pooled manifests, each once, in the order of their ordinals (pool_ordinals).                                                                                                                    |
|  12 | `pool_ordinals`   | repeated uint32 (packed)      | The ordinal of each manifest_pool entry, in its order.                                                                                                                                                      |
|  11 | `next_ordinal`    | uint32                        | The ordinal the table's next newly pooled manifest takes: a pooled manifest's ordinal is assigned once, when the table first pools it, so a new manifest renumbers nothing (SNAPSHOT_PAGING.md "Lists").    |
|   8 | `snapshot_refs`   | repeated SnapshotManifestRefs | Each snapshot's manifest list, whole or as a change of its parent's, a parent's before its children's (SnapshotManifestRefs).                                                                               |
|  13 | `sealed_blocks`   | repeated SealedBlock          | The table's sealed snapshot blocks, by block (docs/SNAPSHOT_PAGING.md): their snapshots are in pages, not in `metadata`, nor their lists in snapshot_refs, nor the entries only they name in manifest_pool. |

<!-- end generated -->

<!-- generated: fields SnapshotManifestRefs -->

|   # | Field         | Type                     | catalog.proto says                                                                                                                                                                                                                                                                                                                                    |
| --: | ------------- | ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `snapshot_id` | fixed64                  |                                                                                                                                                                                                                                                                                                                                                       |
|   2 | `ordinals`    | repeated uint32 (packed) | A whole list: its manifests' ordinals, in the list's order.                                                                                                                                                                                                                                                                                           |
|   3 | `base`        | uint32                   | A list as a change of another (its parent's): the entry `base` places before this one in snapshot_refs, less its manifests at `removed` (its positions, ascending), with manifests inserted by `added`: pairs of a position in this list and an ordinal, by ascending position. A whole list starts every chain of 64. Absent (0): the list is whole. |
|   4 | `removed`     | repeated uint32 (packed) |                                                                                                                                                                                                                                                                                                                                                       |
|   5 | `added`       | repeated uint32 (packed) |                                                                                                                                                                                                                                                                                                                                                       |

<!-- end generated -->

ProtoCodec writes `id`, `version`, `namespace_id`, `name`, `metadata`, `manifest_prefix` and
`metadata_codec` (written even when 0) always, and `conflict_state` when not empty; then the pool,
its entries in the order of their ordinals ([ManifestFileEntry](../messages/ManifestUpdates.md)),
with `pool_ordinals` packed after them, and `next_ordinal` when above 0; then each inline
snapshot's list; then the sealed blocks, by block.

### Example

Inline table `ns.t` of the example catalog ([Checkpoint](Checkpoint.md#example)), after its
create and five appends to main, one file each in `books`, `music` and `poetry` in turn: version
6, five pooled manifests, the lists of the two snapshots still inline, and blocks 0 and 1 sealed.
The sealed snapshots' lists are in their pages, but the manifests stay pooled: the newest lists
name them all.

<!-- generated: dump catalog InlineTable 1 1 -->

```
offset  bytes                      field                              value
     0  08 01                      InlineTable.id = 1                 1
     2  10 06                      InlineTable.version = 2            6
     4  18 01                      InlineTable.namespace_id = 3       1
     6  22 01 74                   InlineTable.name = 4               "t"
     9  2a f7 06 1f 8b 08 00 00 …  InlineTable.metadata = 5           887 bytes
   899  32 17 6d 65 6d 3a 2f 2f …  InlineTable.manifest_prefix = 6    "mem:///w/ns/t/metadata/"
   924  48 01                      InlineTable.metadata_codec = 9     CODEC_STRUCTURAL
   926  52 38 0a 36 00 00 00 00 …  InlineTable.conflict_state = 10    56 bytes
   984  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
   986  9a 01 10 0a 1b 2c 3d 4e …    manifest_uuid = 19               16 bytes
  1005  a0 01 00                     manifest_number = 20             0
  1008  10 de 37                     manifest_length = 2              7134
  1011  28 01                        sequence_number = 5              1
  1013  30 01                        min_sequence_number = 6          1
  1015  39 21 4d 76 b1 26 49 da …    added_snapshot_id = 7            5681934310416207137
  1024  40 01                        added_files_count = 8            1
  1026  58 01                        added_rows_count = 11            1
  1028  72 0e 1a 05 62 6f 6f 6b …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1044  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
  1046  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1065  a0 01 00                     manifest_number = 20             0
  1068  10 dd 37                     manifest_length = 2              7133
  1071  28 02                        sequence_number = 5              2
  1073  30 02                        min_sequence_number = 6          2
  1075  39 9e 0e 69 bf f0 bc b7 …    added_snapshot_id = 7            4014885335013592734
  1084  40 01                        added_files_count = 8            1
  1086  58 01                        added_rows_count = 11            1
  1088  72 0e 1a 05 6d 75 73 69 …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1104  3a 3c                      InlineTable.manifest_pool = 7      ManifestFileEntry, 60 bytes
  1106  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1125  a0 01 00                     manifest_number = 20             0
  1128  10 de 37                     manifest_length = 2              7134
  1131  28 03                        sequence_number = 5              3
  1133  30 03                        min_sequence_number = 6          3
  1135  39 58 4b 8b b4 45 ac c9 …    added_snapshot_id = 7            993514608193653592
  1144  40 01                        added_files_count = 8            1
  1146  58 01                        added_rows_count = 11            1
  1148  72 10 1a 06 70 6f 65 74 …    partitions = 14                  PartitionFieldSummaryEntry, 16 bytes
  1166  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
  1168  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1187  a0 01 00                     manifest_number = 20             0
  1190  10 dd 37                     manifest_length = 2              7133
  1193  28 04                        sequence_number = 5              4
  1195  30 04                        min_sequence_number = 6          4
  1197  39 12 36 9b 3b 2c dc 84 …    added_snapshot_id = 7            1838836630410704402
  1206  40 01                        added_files_count = 8            1
  1208  58 01                        added_rows_count = 11            1
  1210  72 0e 1a 05 62 6f 6f 6b …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1226  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
  1228  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1247  a0 01 00                     manifest_number = 20             0
  1250  10 de 37                     manifest_length = 2              7134
  1253  28 05                        sequence_number = 5              5
  1255  30 05                        min_sequence_number = 6          5
  1257  39 aa be db 52 26 79 d0 …    added_snapshot_id = 7            5318884365430406826
  1266  40 01                        added_files_count = 8            1
  1268  58 01                        added_rows_count = 11            1
  1270  72 0e 1a 05 6d 75 73 69 …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1286  62 05 00 01 02 03 04       InlineTable.pool_ordinals = 12     0, 1, 2, 3, 4
  1293  58 05                      InlineTable.next_ordinal = 11      5
  1295  42 0f                      InlineTable.snapshot_refs = 8      SnapshotManifestRefs, 15 bytes
  1297  09 12 36 9b 3b 2c dc 84 …    snapshot_id = 1                  1838836630410704402
  1306  12 04 03 02 01 00            ordinals = 2                     3, 2, 1, 0
  1312  42 0f                      InlineTable.snapshot_refs = 8      SnapshotManifestRefs, 15 bytes
  1314  09 aa be db 52 26 79 d0 …    snapshot_id = 1                  5318884365430406826
  1323  18 01                        base = 3                         1
  1325  2a 02 00 04                  added = 5                        0, 4
  1329  6a 34                      InlineTable.sealed_blocks = 13     SealedBlock, 52 bytes
  1331  08 00                        block = 1                        0
  1333  12 10 1a 76 43 3c 47 f6 …    digest = 2                       16 bytes
  1351  1a 10 08 20 73 a5 43 58 …    merkle_root = 3                  16 bytes
  1369  22 08 21 4d 76 b1 26 49 …    live_ids = 4                     5681934310416207137
  1379  28 01                        leaves = 5                       1
  1381  30 04                        table_version = 6                4
  1383  6a 3c                      InlineTable.sealed_blocks = 13     SealedBlock, 60 bytes
  1385  08 01                        block = 1                        1
  1387  12 10 d3 2c 58 1b 50 10 …    digest = 2                       16 bytes
  1405  1a 10 d3 c0 ad 66 1e ca …    merkle_root = 3                  16 bytes
  1423  22 10 58 4b 8b b4 45 ac …    live_ids = 4                     993514608193653592, 4014885335013592734
  1441  28 02                        leaves = 5                       2
  1443  30 06                        table_version = 6                6
```

1445 bytes. [Open in the explorer](../../format-explorer/index.html#build=InlineTable:0801100618012201742af7061f8b08000000000000ffb5544d8f1c3510ed1e85681329ecb28940b9ad8c84408c67daedee9e9ee1940312111244840308e5e0b1ab672dfa0bdb9d6833da5b6efc84fc01843872e6ce8d33f01b38728572f77cecc222d8033e74cbaeaa57cfafca35fafd604d8ac654c2d1a760ac6e6ab288c7c4896509b4ebb4220b922926e3650e3429b8a0896440e7cb99a2b148212f22c955c2c898948d14ae072015548be974fa6c5adba9f326611db5f05507b5045a77d5120c59a41b43d72ae140d1ca92059b65b3384eb3c8af8d5d366557d5d473416ab233066a8493a75089fe141d871d027cb126eeac05a46d9de9a4cf7ed9b3d050aac1d123b231a945e5fd71372606496a0368c0684021062c5d3b723e5e7b1fcf611381f7855563cefe390e39e87a45ce9f9c3f19130585e84a64de82dcf26e8571daabd69f0eb42eda2fb0fd7b5267446d7df57af6288a769e8b6d3a83326fb8f608fd86a1a40393be1efbd4bd0ebdde3b8a8d71b4310acc96a8dd9d0c242f19772cfb7bb6a66901af05e8b926cf8c7630c164587d37914dd51ab0bed1a86c1448a4fedc3a85eaee2b5b8bd69e36ae4f9d7296e779c2b334e1511265799cf92a153d762534f6eb9ad87f8dd8d471898ac953728ed9acc36eb54e4b7f1facce5e8ebf5a76e865b31a1a4c57804e557b55cbeebcbdaa6996b3394f388b1296c5d18cf1996f23f79f01928825799e729e468ca7f378c693eb01cce73c654916791e59ea21ae17cf729ee73ccb507c16cda22489ae09704501b1097fbb310a6fe9bad435e0a408ee5e91e6ee1591c1e12ddf5bfd9c098f845238367078085ae8126cf0ba6b9c2829be6151e25ba00a4a70787e67f03420b16d713bb86db76fc85351af1069df02b2e96ab7856b1b3b3cd12ddc6b95a875812d60a934e06757b0e1d2d3a0563f87e0784832c46cf81d6a0938fa56db591b1eef910cb4a59008f5eafeec4b685d7034005d80de9c5cb8f84dd1b650abcd6f340a82d1e8e0f6f0bf772f083e7fd00a9c97270f87fc276cc2e24944856b2a2d75431f7ff4e0d1e30f3efef4e46d7ca09576272acd929867bce0cb3960eb002cb1f84a25524529648cc17cb64c67ea9dff0f39086e1e3c5207b78fb397ef8d7f7d71ffdb1f7ef9e4adb39f1efe81ebf0b30fbffefefdef7ebc1306dffcfcf46518e0bae13f7e8d42bc7f705992775f098f76ed56db897b934d82908571c8c3244cf72818f92778228e141507000032176d656d3a2f2f2f772f6e732f742f6d657461646174612f480152380a360000000000000600000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003a3a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d757369633a3c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472793a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e6a0010010dd37280430043912369b3b2cdc841940015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e7a0010010de372805300539aabedb522679d04940015801720e1a056d7573696322056d75736963620500010203045805420f0912369b3b2cdc8419120403020100420f09aabedb522679d04918012a0200046a34080012101a76433c47f67cb746e7fe5cf00b4a5e1a10082073a54358d756e929a16d1ee41da22208214d76b12649da4e280130046a3c08011210d32c581b50104ff72d49a8d54fdbc8e91a10d3c0ad661ecad6319a0c159fa865f0dc2210584b8bb445acc90d9e0e69bff0bcb73728023006)

<!-- end generated -->

The second list, the head's, as a change of the first: the same manifests, with the fifth append's
inserted at position 0.

<!-- generated: dump catalog SnapshotManifestRefs 2 -->

```
offset  bytes                      field                                 value
     0  09 aa be db 52 26 79 d0 …  SnapshotManifestRefs.snapshot_id = 1  5318884365430406826
     9  18 01                      SnapshotManifestRefs.base = 3         1
    11  2a 02 00 04                SnapshotManifestRefs.added = 5        0, 4
```

15 bytes. [Open in the explorer](../../format-explorer/index.html#build=SnapshotManifestRefs:09aabedb522679d04918012a020004)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeInlineTable`][ProtoCodec], [`ProtoCodec#decodeInlineTable`][ProtoCodec], [`ProtoCodec#decodeSnapshotManifestRefs`][ProtoCodec] |
| Lists | [`ManifestLists#diff`][ManifestLists], [`ManifestLists#changed`][ManifestLists] |
| In replay | [`InlineTable`][InlineTable], [`TableFields`][TableFields], [`NativeDelta#apply`][NativeDelta] |
| Tests | [`CheckpointRoundTrip`][CheckpointRoundTrip], [`TestPooledManifests`][TestPooledManifests], [`TestSnapshotPaging`][TestSnapshotPaging] |

## Full description

### The metadata

`metadata` is Iceberg's `TableMetadata` encoded by `metadata_codec`: the structural codec
(`CODEC_STRUCTURAL`, the catalog's default) or Iceberg's JSON, gzipped (`CODEC_JSON_GZIP`). It
holds the table's head and its inline snapshots, not the sealed ones; an inline-ML snapshot's
manifest list is `inline://<snapshot id>`, its list in this row. Replay keeps it as its encoded
bytes, its fields, or both, each made from the other when first needed, and applies every delta
to the fields ([TableMetadataDelta](../messages/TableMetadataDelta.md)). The reader does not
decode it with the checkpoint: a load, or a record that applies to the table, does.

### The pool and its ordinals

The pool holds each manifest an inline list names, once, with its entry; a pooled path's entry
never changes, so every list that names it shares it ([Manifest
updates](../messages/ManifestUpdates.md#the-pool)). A manifest named under the table's metadata
directory is written as its commit's UUID and number, resolved under `manifest_prefix`
([Names](../messages/ManifestUpdates.md#names)).

Each pooled manifest has an ordinal, given once, when the table first pools it, from
`next_ordinal`: a new manifest renumbers nothing, so a list written as ordinals stays the same as
manifests come and go. When no inline list names a manifest any more (an expiry, a seal), it
leaves the pool; its ordinal is not given again.

### The lists

`snapshot_refs` holds each inline snapshot's list in the table's snapshot order, a parent's
before its children's. A list is whole, as its manifests' ordinals in order (`ordinals`), or a
change of a list before it: `base` says how many entries back that list is; `removed`, the
positions in it the change drops; `added`, pairs of a position in the new list and an ordinal. A
change is written only where it is shorter than the whole list, and a whole list starts every
chain of 64, so reading a list never walks far. Under fast appends each list holds every manifest
the table has, so whole lists would grow the checkpoint with their product; as changes it grows
with the snapshots plus the manifests ([SNAPSHOT_PAGING.md](../../SNAPSHOT_PAGING.md#lists-stable-ordinals-and-deltas)).
A list of a snapshot the table no longer holds (one a full update dropped) comes last, by id.

### Sealed blocks

With snapshot paging, a block of old snapshots leaves the row for a page: its snapshots leave
`metadata`, their lists `snapshot_refs`, and the entries only they named the pool. The row keeps
an entry for each block: [Sealed blocks](SealedBlocks.md).

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[SPEC_TM]: ../../SPEC_TM.md
[SPEC_ML]: ../../SPEC_ML.md
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[ManifestLists]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ManifestLists.java
[InlineTable]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/InlineTable.java
[TableFields]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/TableFields.java
[NativeDelta]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/NativeDelta.java
[CheckpointRoundTrip]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/CheckpointRoundTrip.java
[TestPooledManifests]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestPooledManifests.java
[TestSnapshotPaging]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestSnapshotPaging.java
