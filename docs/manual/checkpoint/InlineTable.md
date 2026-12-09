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
     9  2a de 06 1f 8b 08 00 00 …  InlineTable.metadata = 5           862 bytes
   874  32 17 6d 65 6d 3a 2f 2f …  InlineTable.manifest_prefix = 6    "mem:///w/ns/t/metadata/"
   899  48 01                      InlineTable.metadata_codec = 9     CODEC_STRUCTURAL
   901  52 38 0a 36 00 00 00 00 …  InlineTable.conflict_state = 10    56 bytes
   959  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
   961  9a 01 10 0a 1b 2c 3d 4e …    manifest_uuid = 19               16 bytes
   980  a0 01 00                     manifest_number = 20             0
   983  10 de 37                     manifest_length = 2              7134
   986  28 01                        sequence_number = 5              1
   988  30 01                        min_sequence_number = 6          1
   990  39 21 4d 76 b1 26 49 da …    added_snapshot_id = 7            5681934310416207137
   999  40 01                        added_files_count = 8            1
  1001  58 01                        added_rows_count = 11            1
  1003  72 0e 1a 05 62 6f 6f 6b …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1019  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
  1021  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1040  a0 01 00                     manifest_number = 20             0
  1043  10 dd 37                     manifest_length = 2              7133
  1046  28 02                        sequence_number = 5              2
  1048  30 02                        min_sequence_number = 6          2
  1050  39 9e 0e 69 bf f0 bc b7 …    added_snapshot_id = 7            4014885335013592734
  1059  40 01                        added_files_count = 8            1
  1061  58 01                        added_rows_count = 11            1
  1063  72 0e 1a 05 6d 75 73 69 …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1079  3a 3c                      InlineTable.manifest_pool = 7      ManifestFileEntry, 60 bytes
  1081  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1100  a0 01 00                     manifest_number = 20             0
  1103  10 de 37                     manifest_length = 2              7134
  1106  28 03                        sequence_number = 5              3
  1108  30 03                        min_sequence_number = 6          3
  1110  39 58 4b 8b b4 45 ac c9 …    added_snapshot_id = 7            993514608193653592
  1119  40 01                        added_files_count = 8            1
  1121  58 01                        added_rows_count = 11            1
  1123  72 10 1a 06 70 6f 65 74 …    partitions = 14                  PartitionFieldSummaryEntry, 16 bytes
  1141  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
  1143  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1162  a0 01 00                     manifest_number = 20             0
  1165  10 dd 37                     manifest_length = 2              7133
  1168  28 04                        sequence_number = 5              4
  1170  30 04                        min_sequence_number = 6          4
  1172  39 12 36 9b 3b 2c dc 84 …    added_snapshot_id = 7            1838836630410704402
  1181  40 01                        added_files_count = 8            1
  1183  58 01                        added_rows_count = 11            1
  1185  72 0e 1a 05 62 6f 6f 6b …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1201  3a 3a                      InlineTable.manifest_pool = 7      ManifestFileEntry, 58 bytes
  1203  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19               16 bytes
  1222  a0 01 00                     manifest_number = 20             0
  1225  10 de 37                     manifest_length = 2              7134
  1228  28 05                        sequence_number = 5              5
  1230  30 05                        min_sequence_number = 6          5
  1232  39 aa be db 52 26 79 d0 …    added_snapshot_id = 7            5318884365430406826
  1241  40 01                        added_files_count = 8            1
  1243  58 01                        added_rows_count = 11            1
  1245  72 0e 1a 05 6d 75 73 69 …    partitions = 14                  PartitionFieldSummaryEntry, 14 bytes
  1261  62 05 00 01 02 03 04       InlineTable.pool_ordinals = 12     0, 1, 2, 3, 4
  1268  58 05                      InlineTable.next_ordinal = 11      5
  1270  42 0f                      InlineTable.snapshot_refs = 8      SnapshotManifestRefs, 15 bytes
  1272  09 12 36 9b 3b 2c dc 84 …    snapshot_id = 1                  1838836630410704402
  1281  12 04 03 02 01 00            ordinals = 2                     3, 2, 1, 0
  1287  42 0f                      InlineTable.snapshot_refs = 8      SnapshotManifestRefs, 15 bytes
  1289  09 aa be db 52 26 79 d0 …    snapshot_id = 1                  5318884365430406826
  1298  18 01                        base = 3                         1
  1300  2a 02 00 04                  added = 5                        0, 4
  1304  6a 34                      InlineTable.sealed_blocks = 13     SealedBlock, 52 bytes
  1306  08 00                        block = 1                        0
  1308  12 10 40 dd aa 51 78 dc …    digest = 2                       16 bytes
  1326  1a 10 10 fd 45 ec e9 c8 …    merkle_root = 3                  16 bytes
  1344  22 08 21 4d 76 b1 26 49 …    live_ids = 4                     5681934310416207137
  1354  28 01                        leaves = 5                       1
  1356  30 04                        table_version = 6                4
  1358  6a 3c                      InlineTable.sealed_blocks = 13     SealedBlock, 60 bytes
  1360  08 01                        block = 1                        1
  1362  12 10 96 06 fa 04 84 b1 …    digest = 2                       16 bytes
  1380  1a 10 3b 0e 96 c4 38 56 …    merkle_root = 3                  16 bytes
  1398  22 10 58 4b 8b b4 45 ac …    live_ids = 4                     993514608193653592, 4014885335013592734
  1416  28 02                        leaves = 5                       2
  1418  30 06                        table_version = 6                6
```

1420 bytes. [Open in the explorer](../../format-explorer/index.html#build=InlineTable:0801100618012201742ade061f8b08000000000000ff95543b8fe44410b6e7d8d3de49c72e7b2710d9aa911088f18cdbedd70c11014227124484842ee8e92ecfb6ce6e9beef69df6469b91f113ee0f2044484c4e460cfc073252a8b6e7b1078b603bb055afafbeaeaaae3b7f1c6f48d59a86bbe81918ab5a4d96c99438beaa21ea7b25c992e4928a64554294568c47a9a0102d56858c129e4159c582c9949229a95bc1dd00401a6896f3f9fcf95cdbb9f3266e5d64e1ab1eb48048f7cd0a0c59665b43df49ee40468d254b5ae445926479eccfd62edaba6f74e4b92035d11b031ae1c405347cd0a2e32821c0971be22e3b40dad6995ef8ecaf7a560a6a393a7a443a259a37de1fa52931485219400346031662c452da91abe9c6fb780edb08bc2fac5b73f9ef71c841e935b97a72f5644a2454bcaf91790762c7bbe3c6295fb5413bd2ba6ebfc6f69f499de1dafaee0decb128ca792eb6ed0d9679cb754018048a251d990cfd38a41eea30d47b4fb1352e6a8d04b3236af79a91e42bc63dcbe19e9d693bc06b017a6ec873a31ccc301976dfcd44db7406ac1fb448b41204527f619dc4ea1e3aab79672f5a37a4ce182dcb32657996b2388df332c97d97aa01bbe10ae77543ec7f466cfbb8c28a890b7285d9acc369b54e097f1feccea11c7fb7ecd1eb763d0e986a009d9aeea691dd7bfbaa667949172c65344e699ec40565851f23f7bf01d298a665993196c594658ba460e9ed00160b96d1348f3d8f3cf310b78ba7252b4b96e7587c1a17719ac6b704b8a1813884bfdf9984f794ae9506dc14c1c31bd23cbc21f2e49e1fad61cd1c9d7229716be0eee051a56ab0c19bae75bc8ef009f31a9f4224a10687fa07a3a70181538be2e8b613df12175caf11e93001a2edb5dbc175ad1d5fe80eee8d866b55e104d84818f0ab2bd87219684456bd80e06c4c32c66cf99d2801b8f9d6bb557b74764032d0d55c20d4eb07dd53e85c703a025d83de6aae5d3c0ceff2ae032d279320984c8eef8fff478f8220fce4a38ee3aa3c7f3ce63ea7339acce2f3f7f02536ca9da7b210494561c1cb552e32c900251eaf16a29405e455c6d31513897c3f08ee1e7f268fef9fe52f3f9cfef6f5dbdffdf8ebe7ef5efefcf84f3c275f7cfacd0f1f7fffd38330f8f697672fc300cf6bfee3cf244452c10747e1e9bedfdacedc3b741684344c4216a661768843dfbf00214863799606000032176d656d3a2f2f2f772f6e732f742f6d657461646174612f480152380a360000000000000600000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003a3a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d757369633a3c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472793a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e6a0010010dd37280430043912369b3b2cdc841940015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e7a0010010de372805300539aabedb522679d04940015801720e1a056d7573696322056d75736963620500010203045805420f0912369b3b2cdc8419120403020100420f09aabedb522679d04918012a0200046a340800121040ddaa5178dc049be06fc98c073498231a1010fd45ece9c8346b6903898afa1175d12208214d76b12649da4e280130046a3c080112109606fa0484b11c441fd52f09f9f411041a103b0e96c438561758d980ac06df63212a2210584b8bb445acc90d9e0e69bff0bcb73728023006)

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
decode it with the checkpoint: a load, or a record that applies to the table, does. A decode
fails on what no writer writes: a snapshot block's summaries, for one, are in the one form their
writer chooses (`SummaryBlock`), each column in its form of fewest bytes.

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
