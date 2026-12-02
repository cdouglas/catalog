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
     9  2a e4 06 1f 8b 08 00 00 …  InlineTable.metadata = 5           868 bytes
   880  32 17 6d 65 6d 3a 2f 2f …  InlineTable.manifest_prefix = 6    "mem:///w/ns/t/metadata/"
   905  48 01                      InlineTable.metadata_codec = 9     CODEC_STRUCTURAL
   907  52 38 0a 36 00 00 00 00 …  InlineTable.conflict_state = 10    56 bytes
   965  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
   967  9a 01 10 0a 1b 2c 3d 4e …    manifest_uuid = 19               16 bytes
   986  a0 01 00                     manifest_number = 20             0
   989  10 de 37                     manifest_length = 2              7134
   992  28 01                        sequence_number = 5              1
   994  30 01                        min_sequence_number = 6          1
   996  39 21 4d 76 b1 26 49 da …    added_snapshot_id = 7            5681934310416207137
  1005  40 01                        added_files_count = 8            1
  1007  58 01                        added_rows_count = 11            1
  1009  72 0e 1a 05 62 6f 6f 6b …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1025  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
  1027  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1046  a0 01 00                     manifest_number = 20             0
  1049  10 dd 37                     manifest_length = 2              7133
  1052  28 02                        sequence_number = 5              2
  1054  30 02                        min_sequence_number = 6          2
  1056  39 9e 0e 69 bf f0 bc b7 …    added_snapshot_id = 7            4014885335013592734
  1065  40 01                        added_files_count = 8            1
  1067  58 01                        added_rows_count = 11            1
  1069  72 0e 1a 05 6d 75 73 69 …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1085  3a 3c                      InlineTable.manifest_pool = 7      ManifestFileEntry, 60 bytes
  1087  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1106  a0 01 00                     manifest_number = 20             0
  1109  10 de 37                     manifest_length = 2              7134
  1112  28 03                        sequence_number = 5              3
  1114  30 03                        min_sequence_number = 6          3
  1116  39 58 4b 8b b4 45 ac c9 …    added_snapshot_id = 7            993514608193653592
  1125  40 01                        added_files_count = 8            1
  1127  58 01                        added_rows_count = 11            1
  1129  72 10 1a 06 70 6f 65 74 …    partitions = 14                  PartitionFieldSummaryEntry, 16 bytes
  1147  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
  1149  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1168  a0 01 00                     manifest_number = 20             0
  1171  10 dd 37                     manifest_length = 2              7133
  1174  28 04                        sequence_number = 5              4
  1176  30 04                        min_sequence_number = 6          4
  1178  39 12 36 9b 3b 2c dc 84 …    added_snapshot_id = 7            1838836630410704402
  1187  40 01                        added_files_count = 8            1
  1189  58 01                        added_rows_count = 11            1
  1191  72 0e 1a 05 62 6f 6f 6b …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1207  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
  1209  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1228  a0 01 00                     manifest_number = 20             0
  1231  10 de 37                     manifest_length = 2              7134
  1234  28 05                        sequence_number = 5              5
  1236  30 05                        min_sequence_number = 6          5
  1238  39 aa be db 52 26 79 d0 …    added_snapshot_id = 7            5318884365430406826
  1247  40 01                        added_files_count = 8            1
  1249  58 01                        added_rows_count = 11            1
  1251  72 0e 1a 05 6d 75 73 69 …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1267  62 05 00 01 02 03 04       InlineTable.pool_ordinals = 12     0, 1, 2, 3, 4
  1274  58 05                      InlineTable.next_ordinal = 11      5
  1276  42 0f                      InlineTable.snapshot_refs = 8      SnapshotManifestRefs, 15 bytes
  1278  09 12 36 9b 3b 2c dc 84 …    snapshot_id = 1                  1838836630410704402
  1287  12 04 03 02 01 00            ordinals = 2                     3, 2, 1, 0
  1293  42 0f                      InlineTable.snapshot_refs = 8      SnapshotManifestRefs, 15 bytes
  1295  09 aa be db 52 26 79 d0 …    snapshot_id = 1                  5318884365430406826
  1304  18 01                        base = 3                         1
  1306  2a 02 00 04                  added = 5                        0, 4
  1310  6a 34                      InlineTable.sealed_blocks = 13     SealedBlock, 52 bytes
  1312  08 00                        block = 1                        0
  1314  12 10 6c 98 fa 57 55 6c …    digest = 2                       16 bytes
  1332  1a 10 62 44 ea db c4 5d …    merkle_root = 3                  16 bytes
  1350  22 08 21 4d 76 b1 26 49 …    live_ids = 4                     5681934310416207137
  1360  28 01                        leaves = 5                       1
  1362  30 04                        table_version = 6                4
  1364  6a 3c                      InlineTable.sealed_blocks = 13     SealedBlock, 60 bytes
  1366  08 01                        block = 1                        1
  1368  12 10 df 2e bb 9e 14 6b …    digest = 2                       16 bytes
  1386  1a 10 47 0c 6f a2 2d c4 …    merkle_root = 3                  16 bytes
  1404  22 10 58 4b 8b b4 45 ac …    live_ids = 4                     993514608193653592, 4014885335013592734
  1422  28 02                        leaves = 5                       2
  1424  30 06                        table_version = 6                6
```

1426 bytes. [Open in the explorer](../../format-explorer/index.html#build=InlineTable:0801100618012201742ae4061f8b08000000000000ffad54cd8edc4410b64721da440abb6c2210b755232110e319b7dbf67886130784222e881312caa1a7bb3cdbc26e9bee76a2cd686fdcf20879810871e4cc1d4e9c81e7e00ad5b667661716c14af4c15675557df5d54fd7e4f7a32d291b5373173d056355a3c92a9912c7d715445da72459915c5291ac0b88d292f1281514a2e57a21a384675094b16032a5644aaa4670d703901aead57c3e7f36d776eebc8a5b1759f8ba032d20d25dbd064356d9a8e85ac91dc8a8b6644517f92249b23cf667d48ba6ea6a1d792e484d74c6804638710e35ef6fd1709010e0cb2d71172d206deb4c277cf4eb96a5824a0e861e914e89e6b5b747694a0c9254065081de808518b09476e472baf5369ec3e881f9c2a63117ffec871c94de90cb27974fa64442c9bb0a99b72076bc5b6e9cf255eb6f075a57f557d8fe3da8335c5bdfbd9e3d164539cfc5369dc1328f5c7b845ea058d28149df8f43e8be0e7dbdf7141be3a2c648303ba2767f3390bca6dcb3ecf36c4dd302a60568b925cf8c7230c360d87d37134ddd1ab07ed022d1481048fdb97512ab7be8ace6ad3d6f5c1f3a63b4288a94e559cae234ce8b24f75d2a7bec9a2b9cd72db1ffea31f6718d1513e7e412a35987d36a9d123e1feccea11c7fd5ecd1ab66330c98aa018deaf6a691dd5bfbaa667941972c65344e699ec40bca167e8cdc7f0648639a1645c6581653962d93054b6f07b05cb28ca679ec79e49987b89d3f2d5851b03cc7e2d37811a7697c4b801b1a8843f8d39d49784fe94a69c04d113cbc21ccc31b3c83e37b7eb6fa3d139e7029716de0f2e051a92ab0c19bae71bc8af00df30adf4224a10287f70f064b0302c716c5c16c27be25ceb9de20d2610444d369b7836b1b3b3cd11ddc1b35d7aac411b09130e077573072e96944563d87e0740832f88cfc8e95005c7d9bddae0d4f0f4806da8a0b847afd70f715b42e381980ae408f375712bfcbdb16b41c7f9349104c2647f787ffa34741f0c9472dc77d79f678887f46673499c567efe173ac953b4be542242585252fd6b9c824039478bc5e8a422e202f339eae9948e4fbff174e10dc3dfa4c1edd3fcd5f7e38fded9bb7bffde1d7cfdfbdf8f9f11f788ebff8f4c5f71f7ff7e3833078f5cbd3976180e78efff8330931b7e07aba1fbc169eec4749db997b87ce82908649c8c234cc0e28e8f927fc613c98f106000032176d656d3a2f2f2f772f6e732f742f6d657461646174612f480152380a360000000000000600000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003a3a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d757369633a3c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472793a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e6a0010010dd37280430043912369b3b2cdc841940015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e7a0010010de372805300539aabedb522679d04940015801720e1a056d7573696322056d75736963620500010203045805420f0912369b3b2cdc8419120403020100420f09aabedb522679d04918012a0200046a34080012106c98fa57556c0af40bbced32c9e3acec1a106244eadbc45decca1ceae2b508e1032e2208214d76b12649da4e280130046a3c08011210df2ebb9e146bcb7be71155b979c26b491a10470c6fa22dc47930aa64377eefe9dedf2210584b8bb445acc90d9e0e69bff0bcb73728023006)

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
