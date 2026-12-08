# Sealed blocks

**An inline table's old snapshots, in pages** · `message SealedBlock`, `message SnapshotPage`,
`message BroughtBack` in [catalog.proto][proto] · in `InlineTable.sealed_blocks`, the log's page
store, and `UpdateTableInline.brought_back` · replay never reads a page

With snapshot paging ([SNAPSHOT_PAGING.md][PAGING]), an inline table's old snapshots leave the
checkpoint: replay cuts them into blocks by sequence number and seals each block behind a line,
its snapshots, their lists and the manifest entries they name going to a page, which the
compactor puts before the checkpoint that names it. The checkpoint keeps an entry for the block
(`SealedBlock`): the page's digest, a Merkle root of its snapshots, and which of them have not
expired. A load reads the pages; replay never does. A record that moves a ref onto a sealed
snapshot, or adds a snapshot on one, brings the snapshot back with a proof against the root
(`BroughtBack`).

## At a glance

| | |
|---|---|
| In | `InlineTable.sealed_blocks`, by block; each block's page in the log's page store, named `snap.<table id>.<table version>.<block>.<digest>`; `UpdateTableInline.brought_back` |
| Written by | replay, at the record whose sequence number passes the line ([`SnapshotSealing#seal`][SnapshotSealing], [`SnapshotPages#seal`][SnapshotPages]); the page, by the compactor whose checkpoint first names it; a bring-back, by a writer that moves a ref onto a sealed snapshot or adds a snapshot on one ([`SnapshotPages#bringBack`][SnapshotPages]) |
| Changed by | an expiry of a sealed snapshot, or its bring-back, takes its id out of `live_ids`, and a block left with none drops from the checkpoint; a full update of a pointer table installs blocks whose pages its writer put ([UpdateTableInline](../records/UpdateTableInline.md), `imported_blocks`) |
| Its record's rejections | `sealed: no proof of snapshot <id>`, `sealed: brings back a snapshot of no sealed block`, `sealed: snapshot <id> restates pooled manifest <path>`, `sealed: snapshot <id> restates manifest <path> of snapshot <id>`; and, for a record that needs a sealed snapshot it does not bring back, `sealed: parent <id>`, `sealed: ref <name> to <id>`, `sealed: window reaches <id>`, `sealed: a full update holds sealed snapshot <id>`; for a record that adds snapshots on a later version than it read, built on what the sealing line crossed since, `sealed: a snapshot added since its base`, `sealed: parent <id>, its block sealed since its base`; and, admitted by its encoding there, built on a parent behind the line at its base that is not its branch's head, `sealed: parent <id>, behind the sealing line at its base`; for imported blocks, `import: …` |
| Fails the read | in a checkpoint: blocks out of order, a block without live ids, live ids unsorted or more than its leaves, a digest or Merkle root not 16 bytes. A page whose name is not its bytes' digest, another table's or block's, or of a reader version above 1, fails the load that reads it |

### Fields

<!-- generated: fields SealedBlock -->

|   # | Field           | Type                      | catalog.proto says                               |
| --: | --------------- | ------------------------- | ------------------------------------------------ |
|   1 | `block`         | uint64                    | k: sequence numbers [k * B, (k + 1) * B)         |
|   2 | `digest`        | bytes                     | the page's: SHA-256, truncated to 16 bytes       |
|   3 | `merkle_root`   | bytes                     | of its snapshots' leaves, in order               |
|   4 | `live_ids`      | repeated fixed64 (packed) | its snapshots that have not expired, ascending   |
|   5 | `leaves`        | uint32                    | how many it sealed: the leaves under merkle_root |
|   6 | `table_version` | uint32                    | the table's at the record that sealed it         |

<!-- end generated -->

<!-- generated: fields SnapshotPage -->

|   # | Field                | Type                          | catalog.proto says                                                                                                                                                               |
| --: | -------------------- | ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `min_reader_version` | int32                         | SnapshotPages.READER_VERSION, now 1                                                                                                                                              |
|   2 | `table_uuid`         | string                        |                                                                                                                                                                                  |
|   3 | `table_id`           | int32                         |                                                                                                                                                                                  |
|   8 | `table_version`      | uint32                        | The table's version at the record that sealed it: a table that leaves inline storage and comes back seals its blocks under new names, so a page dropped once is garbage for good |
|   4 | `block`              | uint64                        |                                                                                                                                                                                  |
|   5 | `snapshots`          | bytes                         | StructuralInlineMetadataCodec's snapshot block of them, gzipped, in the table's order                                                                                            |
|   6 | `pool`               | repeated ManifestFileEntry    | The entries their lists name, each once, in the order first named                                                                                                                |
|   7 | `lists`              | repeated SnapshotManifestRefs | Each inline list, whole or as a change of its parent's in the page, by index in `pool`, in the page's order                                                                      |

<!-- end generated -->

<!-- generated: fields BroughtBack -->

|   # | Field         | Type           | catalog.proto says                                                                                                        |
| --: | ------------- | -------------- | ------------------------------------------------------------------------------------------------------------------------- |
|   1 | `snapshot_id` | fixed64        |                                                                                                                           |
|   2 | `block`       | uint64         |                                                                                                                           |
|   3 | `index`       | uint32         | its place among the block's leaves                                                                                        |
|   4 | `leaf`        | bytes          | Its canonical encoding: a snapshot block of it alone (1), its list's length (2) and entries (3), if it had an inline list |
|   5 | `proof`       | repeated bytes | sibling hashes, bottom up                                                                                                 |

<!-- end generated -->

ProtoCodec writes every field of a `SealedBlock`, `live_ids` packed as 8-byte little-endian ids,
and every field of a `BroughtBack`, one `proof` field a sibling. A page is written by
[`SnapshotPages#seal`][SnapshotPages], every field of it.

### Example

The example catalog's table `ns.t` ([Checkpoint](Checkpoint.md#example)) pages at blocks of 2
sequence numbers and a window of 1, so block k seals once its last sequence number reaches 2k + 3.
Its five appends sealed block 0 (sequence number 1) at the third, as version 4, and block 1 (2
and 3) at the fifth, as version 6. Block 1's entry:

<!-- generated: dump catalog SealedBlock 2 -->

```
offset  bytes                      field                              value
     0  08 01                      SealedBlock.block = 1              1
     2  12 10 df 2e bb 9e 14 6b …  SealedBlock.digest = 2             16 bytes
    20  1a 10 47 0c 6f a2 2d c4 …  SealedBlock.merkle_root = 3        16 bytes
    38  22 10 58 4b 8b b4 45 ac …  SealedBlock.live_ids = 4           993514608193653592, 4014885335013592734
    56  28 02                      SealedBlock.leaves = 5             2
    58  30 06                      SealedBlock.table_version = 6      6
```

60 bytes. [Open in the explorer](../../format-explorer/index.html#build=SealedBlock:08011210df2ebb9e146bcb7be71155b979c26b491a10470c6fa22dc47930aa64377eefe9dedf2210584b8bb445acc90d9e0e69bff0bcb73728023006)

<!-- end generated -->

Its page, `snap.1.6.1.<digest>`: the two snapshots, the three manifests their lists name, and the
lists, by index in the page's pool:

<!-- generated: dump page SnapshotPage 1 1 -->

```
offset  bytes                      field                                value
     0  08 01                      SnapshotPage.min_reader_version = 1  1
     2  12 24 36 64 31 63 32 62 …  SnapshotPage.table_uuid = 2          "6d1c2b8e-4f3a-4c1e-9b7d-2a5e8f0c3d41"
    40  18 01                      SnapshotPage.table_id = 3            1
    42  40 06                      SnapshotPage.table_version = 8       6
    44  20 01                      SnapshotPage.block = 4               1
    46  2a f8 02 1f 8b 08 00 00 …  SnapshotPage.snapshots = 5           376 bytes
   425  32 3a                      SnapshotPage.pool = 6                ManifestFileEntry, 58 bytes
   427  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19                 16 bytes
   446  a0 01 00                     manifest_number = 20               0
   449  10 dd 37                     manifest_length = 2                7133
   452  28 02                        sequence_number = 5                2
   454  30 02                        min_sequence_number = 6            2
   456  39 9e 0e 69 bf f0 bc b7 …    added_snapshot_id = 7              4014885335013592734
   465  40 01                        added_files_count = 8              1
   467  58 01                        added_rows_count = 11              1
   469  72 0e 1a 05 6d 75 73 69 …    partitions = 14                    PartitionFieldSummaryEntry, 14 bytes
   485  32 3a                      SnapshotPage.pool = 6                ManifestFileEntry, 58 bytes
   487  9a 01 10 0a 1b 2c 3d 4e …    manifest_uuid = 19                 16 bytes
   506  a0 01 00                     manifest_number = 20               0
   509  10 de 37                     manifest_length = 2                7134
   512  28 01                        sequence_number = 5                1
   514  30 01                        min_sequence_number = 6            1
   516  39 21 4d 76 b1 26 49 da …    added_snapshot_id = 7              5681934310416207137
   525  40 01                        added_files_count = 8              1
   527  58 01                        added_rows_count = 11              1
   529  72 0e 1a 05 62 6f 6f 6b …    partitions = 14                    PartitionFieldSummaryEntry, 14 bytes
   545  32 3c                      SnapshotPage.pool = 6                ManifestFileEntry, 60 bytes
   547  9a 01 10 1b 2c 3d 4e 5f …    manifest_uuid = 19                 16 bytes
   566  a0 01 00                     manifest_number = 20               0
   569  10 de 37                     manifest_length = 2                7134
   572  28 03                        sequence_number = 5                3
   574  30 03                        min_sequence_number = 6            3
   576  39 58 4b 8b b4 45 ac c9 …    added_snapshot_id = 7              993514608193653592
   585  40 01                        added_files_count = 8              1
   587  58 01                        added_rows_count = 11              1
   589  72 10 1a 06 70 6f 65 74 …    partitions = 14                    PartitionFieldSummaryEntry, 16 bytes
   607  3a 0d                      SnapshotPage.lists = 7               SnapshotManifestRefs, 13 bytes
   609  09 9e 0e 69 bf f0 bc b7 …    snapshot_id = 1                    4014885335013592734
   618  12 02 00 01                  ordinals = 2                       0, 1
   622  3a 0e                      SnapshotPage.lists = 7               SnapshotManifestRefs, 14 bytes
   624  09 58 4b 8b b4 45 ac c9 …    snapshot_id = 1                    993514608193653592
   633  12 03 02 00 01               ordinals = 2                       2, 0, 1
```

638 bytes. [Open in the explorer](../../format-explorer/index.html#build=SnapshotPage:0801122436643163326238652d346633612d346331652d396237642d3261356538663063336434311801400620012af8021f8b08000000000000ffad8f3d4ec3401085d756142905490811b4a641a170e2ff1f4443815084a0a65def8e93158e6dec4d24b8024740a2a6a04142a241a2e60a3905378035eb28a1679ad9799afde63d5569b13461291c8d4668c7314c27085cdb760dd37643cbb79d5e18daaee978466086b6e7562aeab4b21c0acc59962a5d4c29509d628ef5982550a25d9e719ce87033c709e3b73a8504b8d0b7e46601242ba818e5da6adc23539c4e0429c70567155a27d93ce52b5c9e95525de1b66738653194bcd44901980345b5975f1b7ac9ee00f5e411f9a7f6d76104222826fa028ab28ad05b930ac8134c04aabdd6ae21e7a82b411be85ad908dec4790e29ad9baa22a4aa8da6ecfd3e426727392653d0c6f2be660e4d6b68680392cd668c6b0ef589159b10e220f2884b6d101336a29004d4072f76b113d9c4a287ffc511fe1a83e346f3b1cd3ebededffcabf3fbd7d3e7cfad6f519dfd8bc5cbc17879a9a0a7e5e24141a2442059aa523dffc6fd019e21538e49020000323a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d75736963323a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b73323c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472793a0d099e0e69bff0bcb737120200013a0e09584b8bb445acc90d1203020001)

<!-- end generated -->

A second writer rolls `ns.t`'s main back onto the snapshot of sequence number 3, the block's
second leaf: its record brings it back with the leaf and one sibling hash, the first leaf's.

<!-- generated: dump bring-back BroughtBack -->

```
offset  bytes                      field                              value
     0  09 58 4b 8b b4 45 ac c9 …  BroughtBack.snapshot_id = 1        993514608193653592
     9  10 01                      BroughtBack.block = 2              1
    11  18 01                      BroughtBack.index = 3              1
    13  22 81 05 0a c6 03 01 01 …  BroughtBack.leaf = 4               641 bytes
   657  2a 10 fd be e5 22 6f 7c …  BroughtBack.proof = 5              16 bytes
```

675 bytes. [Open in the explorer](../../format-explorer/index.html#build=BroughtBack:09584b8bb445acc90d100118012281050ac60301011b696e6c696e653a2f2f3939333531343630383139333635333539320000000f096f7065726174696f6e011061646465642d646174612d66696c65730016746f74616c2d657175616c6974792d64656c65746573000d61646465642d7265636f726473000d746f74616c2d7265636f72647300176368616e6765642d706172746974696f6e2d636f756e740016746f74616c2d706f736974696f6e2d64656c6574657300116d616e6966657374732d63726561746564001061646465642d66696c65732d73697a650012746f74616c2d64656c6574652d66696c6573000f696365626572672d76657273696f6e01126d616e6966657374732d7265706c61636564000e6d616e6966657374732d6b6570740010746f74616c2d66696c65732d73697a650010746f74616c2d646174612d66696c65730006617070656e6402000206020002140047417061636865204963656265726720312e31322e302028636f6d6d697420346437633266316539613862366335643365326631613062396338643765366635613462336332642900043c06584b8bb445acc90dffffffff0f9e0e69bff0bcb73700a8da769b010000000300000000000000000101000006617070656e6410031a3c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472791a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d757369631a3a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b732a10fdbee5226f7c66864708a6c6cc62a9ac)

<!-- end generated -->

### Code

| | |
|---|---|
| Sealing | [`SnapshotSealing#seal`][SnapshotSealing], [`SnapshotPages#seal`][SnapshotPages], [`CatalogStateMachine#pages`][CatalogStateMachine] |
| Encode, decode | [`ProtoCodec#encodeSealedBlock`][ProtoCodec], [`ProtoCodec#decodeSealedBlock`][ProtoCodec], [`SnapshotPages#decode`][SnapshotPages], [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeBroughtBack`][ProtoCodec] |
| The proof | [`SnapshotPages#leaf`][SnapshotPages], [`SnapshotPages#merkleRoot`][SnapshotPages], [`SnapshotPages#verify`][SnapshotPages], [`SnapshotPages.BroughtBack#proves`][SnapshotPages] |
| What needs a sealed snapshot | [`SnapshotSealing#reason`][SnapshotSealing], [`ProtoCodec.UpdateTableInlineAction#explain`][ProtoCodec] |
| Loads, garbage | [`SnapshotPages#read`][SnapshotPages], [`LogCatalog#deleteOrphanPages`][LogCatalog] |
| Tests | [`TestSnapshotPages`][TestSnapshotPages], [`TestSnapshotPaging`][TestSnapshotPaging], [`CheckpointRoundTrip`][CheckpointRoundTrip] |

## Full description

### Sealing

Block k of a table holds the snapshots with sequence numbers in [k · B, (k + 1) · B), and seals
once the table's last sequence number reaches (k + 1) · B + W, B and W the catalog's
[paging](Checkpoint.md#the-settings). Replay checks after each record it applies to the table,
so sealing is a function of the state: every replica seals the same blocks at the same records,
with the same pages, reading no clock and no page. A block holds the snapshots in its range that
exist when it seals, but those a ref targets, which stay inline. Sealed blocks never change: a new
snapshot's sequence number is above the table's last, and a merge moves only the new snapshots'.
A v1 table, all of whose snapshots have sequence number 0, does not page.

### The page

A page holds one block: its snapshots in the structural codec's snapshot block, gzipped, in the
table's order; the manifest entries their lists name, each once, in the order first named; and
each list as a `SnapshotManifestRefs` of indices in the page's pool, as an inline table's lists
are of ordinals ([InlineTable](InlineTable.md#the-lists)). It is a function of the block, so every
compactor that seals it writes the same bytes under the same name; the name carries the table's
version at the sealing record, so a table that leaves inline storage and comes back seals its
blocks under new names. The compactor puts it before the checkpoint that names it, and a put that
fails fails the compaction before anything is sent. Until then the page exists only in the
replicas that replayed its seal, whose loads read it from there.

### The Merkle root and the leaves

A snapshot's leaf is its canonical encoding: field 1, the structural codec's snapshot block of it
alone; then, if it has an inline list, field 2, the list's length, and a field 3 for each entry,
resolved. A leaf hashes as SHA-256 of a 0 byte and the leaf, and two nodes as SHA-256 of a 1 byte
and the two, each truncated to 16 bytes. Each level pairs neighbours, and an odd last node rises
as it is. The block's root covers its leaves in sequence order, and `leaves` says how many there
are.

### Bringing a snapshot back

A ref moved onto a sealed snapshot needs it inline: a ref's target always is, and the next commit
on the branch builds on its list. So does a snapshot a record adds on a sealed one, which replay
builds on its parent's list and summary (a transaction that moves a ref onto a sealed snapshot and
commits there). The writer, whose load read the page, sends the snapshot's leaf
and the sibling hashes up to the block's root, bottom first. Replay checks that the block is the
table's, the snapshot among its live ids, and the leaf at `index` hashes up to the root, then
moves the snapshot inline, takes its id out of the live ids, and applies the record. A record
whose proof fails, or whose snapshot has expired since its writer read it, does not apply
(`sealed: …`), and its writer reads again. The lists a record brings back join the pool in its
order, before the lists it sends, and pooled entries never change. So one whose leaf's list names
a manifest with another entry than the pool holds, or than the list of a snapshot the record
brings back before it, does not apply either (`sealed: snapshot <id> restates pooled manifest
<path>`, `sealed: snapshot <id> restates manifest <path> of snapshot <id>`); nor does one whose
own lists add a manifest with another entry than a list it brings back names (`pool: restates a
pooled manifest`, [ManifestUpdates](../messages/ManifestUpdates.md#the-pool)). The last two
depend on the record alone once its proofs hold, so they are rejections wherever the record lands.
The first does not: the pool holds a path only while an inline list names it, and once the
snapshots whose lists named it expire or seal, a later version holds it no more, or holds another
entry. So a record that brings snapshots back applies only on the version its writer read, whatever
the encoding (`merge: it brings back sealed snapshots`,
[TableMetadataDelta](../messages/TableMetadataDelta.md#where-it-cannot-merge)), where a rejection
for restating the pool is one for good. A writer brings a snapshot back for a ref it resets onto
it, which commits once, or for the parent of a snapshot it adds, which no merge takes either (it
would build the snapshot on its branch's head): none of its records merges less. A writer, seeing
any of these in its read, writes a metadata file instead.

What a record needed may come back inline after it was rejected: a tag on its sealed parent, or on
the sealed snapshots of its branch's history. A copy of it landing later would then pass every
check of what is sealed where it lands. So a record that adds snapshots, landing on a later
version than the one it read, does not apply where the sealing line crossed, since its base, the
block of the snapshots numbered after its base's last sequence number (`sealed: a snapshot added
since its base`) or the block of a parent it does not add (`sealed: parent <id>, its block sealed
since its base`). The line moves only with the table's last sequence number, and a block it
crossed never seals again, so the rejection stays one wherever the record lands later. It does not
wait for the table to hold a sealed block.

A parent whose block the line had crossed by the record's base may have been sealed there or held
inline by a ref, and the state does not say which. A record built on one its base held sealed, which
it did not bring back, is rejected there (`sealed: parent <id>`); once a tag brings the parent back,
nothing of the above refuses a copy of it. So a record its encoding admits on a later version than
it read, built on a parent behind the line at its base, applies only where that parent is its
branch's head (`sealed: parent <id>, behind the sealing line at its base`): a ref holds it, and held
it at the base unless the branch was reset onto it since, which the record's witness reads. A
writer's record builds on its branch's head at its base, so only one whose branch moved since, its
head far behind the table's newest snapshot, meets this, and its writer reads again.

### Garbage

An expiry of sealed snapshots takes their ids out of the live ids; the page is never rewritten. A
block whose live ids empty drops from the checkpoint, and its page is garbage, as are the pages
of a table that was dropped or moved to a metadata file: sequence numbers and table versions only
rise and table ids are never given again, so none of these can be undone. The compactor whose
checkpoint drops a page deletes it once the checkpoint lands; a page whose delete failed is found
by a sweep, [`LogCatalog#deleteOrphanPages`][LogCatalog], which an operator schedules.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[PAGING]: ../../SNAPSHOT_PAGING.md
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[SnapshotSealing]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/SnapshotSealing.java
[SnapshotPages]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/SnapshotPages.java
[CatalogStateMachine]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogStateMachine.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestSnapshotPages]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestSnapshotPages.java
[TestSnapshotPaging]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestSnapshotPaging.java
[CheckpointRoundTrip]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/CheckpointRoundTrip.java
