# Checkpoint

**The catalog's state** · `message Checkpoint`, `message SnapshotPaging` in [catalog.proto][proto]
· the `state` of a log checkpoint ([log.proto][logproto]'s `LogCheckpoint`) · a function of the
state

A compaction replaces the records it covers with a checkpoint: the catalog's state as replay left
it after the last of them. The log's envelope carries the catalog's identity and its committed
set ([LOG.md](../../LOG.md)); this message is the rest: the catalog's settings, its id counters,
and its entities, each in the order of its key, so that two compactors at one position write the
same bytes. A read starts from it and replays the records after it.

## At a glance

| | |
|---|---|
| In | `LogCheckpoint.state`, every compaction's |
| Written by | a compaction: [`CatalogStateMachine#encodeCheckpoint`][CatalogStateMachine], [`ProtoCodec#encodeCheckpointState`][ProtoCodec] |
| Read by | every read that starts from the checkpoint: [`ProtoCodec#decodeCheckpointState`][ProtoCodec] |
| Holds | the reader version it needs; the next namespace, table and view ids; the conflict encoding and the snapshot paging, once a record has set them; every [namespace](Namespace.md) and its properties, [pointer table](Table.md), [inline table](InlineTable.md) and [view](View.md) |
| Fails the read | `min_reader_version` absent, or above this build's (2); a conflict encoding or bucket hash the reader does not know, or a configuration that is not its encoding's; paging with a block of 0; rows that are not as the encoder writes them (each kind by ascending id, the root's namespace row first, a row after its namespace, each name once); an id counter not past every id of its kind; an entity that fails its own read |

### Fields

<!-- generated: fields Checkpoint -->

|   # | Field                  | Type                       | catalog.proto says                                                                                                                                                                                                                                                                                                                                                                           |
| --: | ---------------------- | -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   4 | `min_reader_version`   | int32                      | The reader version this checkpoint needs: 2 (ProtoCodec SUPPORTED_READER_VERSION, VIEWS_READER_VERSION) when it holds a view, else 1, the version before views; a reader that supports less refuses it. First, so a reader can refuse the checkpoint before decoding the rest.                                                                                                               |
|   2 | `next_namespace_id`    | int32                      | ID allocation state: replay binds a transaction's late-bound ids to these, in log order (see CreateNamespace).                                                                                                                                                                                                                                                                               |
|   3 | `next_table_id`        | int32                      |                                                                                                                                                                                                                                                                                                                                                                                              |
|   7 | `next_view_id`         | int32                      | Absent until the catalog's first view (then past 1); absent reads as 1.                                                                                                                                                                                                                                                                                                                      |
|   5 | `conflict_encoding`    | ConflictEncoding           | The catalog's conflict encoding (ConflictEncoding): how replay decides whether a table update conflicts with what landed since its writer read the table, and how it buckets refs and partitions. Absent until a record sets one (SetConflictEncoding), and then replay judges by the Lamport clock, "lamport". A reader that does not know the encoding or its hash refuses the checkpoint. |
|   6 | `snapshot_paging`      | SnapshotPaging             | How the catalog pages its inline tables' old snapshots (docs/SNAPSHOT_PAGING.md): absent until a record sets it (SetSnapshotPaging), and then no snapshot is paged.                                                                                                                                                                                                                          |
|  10 | `namespaces`           | repeated Namespace         | Catalog contents, each in order of its key (id; namespace id and then key for properties), so that a checkpoint is a function of the state (I11). A reader fails one whose rows are not so, whose namespace rows do not start with the root's, whose rows come before their namespaces' (a namespace's parent has a lower id), or that holds a name twice where names are unique.            |
|  11 | `tables`               | repeated Table             |                                                                                                                                                                                                                                                                                                                                                                                              |
|  12 | `namespace_properties` | repeated NamespaceProperty |                                                                                                                                                                                                                                                                                                                                                                                              |
|  13 | `inline_tables`        | repeated InlineTable       | Inline table metadata (tables with metadata stored in the catalog)                                                                                                                                                                                                                                                                                                                           |
|  14 | `views`                | repeated View              | Views, pointer and inline, in order of id (docs/VIEWS.md)                                                                                                                                                                                                                                                                                                                                    |

<!-- end generated -->

<!-- generated: fields SnapshotPaging -->

|   # | Field    | Type   | catalog.proto says |
| --: | -------- | ------ | ------------------ |
|   1 | `block`  | uint32 |                    |
|   2 | `window` | uint32 |                    |

<!-- end generated -->

ProtoCodec writes `min_reader_version` first, so a reader refuses a checkpoint it cannot read
before decoding the rest; then the id counters (`next_view_id` only past 1), the encoding and the
paging once a record has set them, and the entities: namespaces, pointer tables, namespace
properties, inline tables, views, each by id (properties by namespace id, then key). A reader
checks each row against those before it as it comes, and fails a checkpoint whose rows are not
so; a table's `conflict_state` waits for the encoding, which decodes it.

### Example

The checkpoint of the example catalog: namespace `ns` with a property and its empty child
`ns.old`, inline table `ns.t` with two sealed blocks, pointer table `ns.p` and inline view `ns.w`
([`ManualFixtures#exampleCatalog`][ManualFixtures]). The entities are not expanded here; each
has its page.

<!-- generated: dump catalog Checkpoint 1 0 -->

```
offset  bytes                      field                                 value
     0  20 02                      Checkpoint.min_reader_version = 4     2
     2  10 03                      Checkpoint.next_namespace_id = 2      3
     4  18 03                      Checkpoint.next_table_id = 3          3
     6  38 02                      Checkpoint.next_view_id = 7           2
     8  2a 17 0a 0f 6d 61 6e 69 …  Checkpoint.conflict_encoding = 5      ConflictEncoding, 23 bytes
    33  32 04 08 02 10 01          Checkpoint.snapshot_paging = 6        SnapshotPaging, 4 bytes
    39  52 08 08 00 10 01 18 00 …  Checkpoint.namespaces = 10            Namespace, 8 bytes
    49  52 0a 08 01 10 06 18 00 …  Checkpoint.namespaces = 10            Namespace, 10 bytes
    61  52 0b 08 02 10 01 18 01 …  Checkpoint.namespaces = 10            Namespace, 11 bytes
    74  5a 37 08 02 10 01 18 01 …  Checkpoint.tables = 11                Table, 55 bytes
   131  62 14 08 01 12 05 6f 77 …  Checkpoint.namespace_properties = 12  NamespaceProperty, 20 bytes
   153  6a a5 0b 08 01 10 06 18 …  Checkpoint.inline_tables = 13         InlineTable, 1445 bytes
  1601  72 bf 02 08 01 10 01 18 …  Checkpoint.views = 14                 View, 319 bytes
```

1923 bytes. [Open in the explorer](../../format-explorer/index.html#build=Checkpoint:20021003180338022a170a0f6d616e69666573742d77696e646f7710011810200032040802100152080800100118002200520a08011006180022026e73520b08021001180122036f6c645a370802100118012201702a2c6d656d3a2f2f2f772f6e732f702f6d657461646174612f30303030302d702e6d657461646174612e6a736f6e6214080112056f776e65721a09616e616c79746963736aa50b0801100618012201742af7061f8b08000000000000ffb5544d8f1c3510ed1e85681329ecb28940b9ad8c84408c67daedee9e9ee1940312111244840308e5e0b1ab672dfa0bdb9d6833da5b6efc84fc01843872e6ce8d33f01b38728572f77cecc222d8033e74cbaeaa57cfafca35fafd604d8ac654c2d1a760ac6e6ab288c7c4896509b4ebb4220b922926e3650e3429b8a0896440e7cb99a2b148212f22c955c2c898948d14ae072015548be974fa6c5adba9f326611db5f05507b5045a77d5120c59a41b43d72ae140d1ca92059b65b3384eb3c8af8d5d366557d5d473416ab233066a8493a75089fe141d871d027cb126eeac05a46d9de9a4cf7ed9b3d050aac1d123b231a945e5fd71372606496a0368c0684021062c5d3b723e5e7b1fcf611381f7855563cefe390e39e87a45ce9f9c3f19130585e84a64de82dcf26e8571daabd69f0eb42eda2fb0fd7b5267446d7df57af6288a769e8b6d3a83326fb8f608fd86a1a40393be1efbd4bd0ebdde3b8a8d71b4310acc96a8dd9d0c242f19772cfb7bb6a66901af05e8b926cf8c7630c164587d37914dd51ab0bed1a86c1448a4fedc3a85eaee2b5b8bd69e36ae4f9d7296e779c2b334e1511265799cf92a153d762534f6eb9ad87f8dd8d471898ac953728ed9acc36eb54e4b7f1facce5e8ebf5a76e865b31a1a4c57804e557b55cbeebcbdaa6996b3394f388b1296c5d18cf1996f23f79f01928825799e729e468ca7f378c693eb01cce73c654916791e59ea21ae17cf729ee73ccb507c16cda22489ae09704501b1097fbb310a6fe9bad435e0a408ee5e91e6ee1591c1e12ddf5bfd9c098f845238367078085ae8126cf0ba6b9c2829be6151e25ba00a4a70787e67f03420b16d713bb86db76fc85351af1069df02b2e96ab7856b1b3b3cd12ddc6b95a875812d60a934e06757b0e1d2d3a0563f87e0784832c46cf81d6a0938fa56db591b1eef910cb4a59008f5eafeec4b685d7034005d80de9c5cb8f84dd1b650abcd6f340a82d1e8e0f6f0bf772f083e7fd00a9c97270f87fc276cc2e24944856b2a2d75431f7ff4e0d1e30f3efef4e46d7ca09576272acd929867bce0cb3960eb002cb1f84a25524529648cc17cb64c67ea9dff0f39086e1e3c5207b78fb397ef8d7f7d71ffdb1f7ef9e4adb39f1efe81ebf0b30fbffefefdef7ebc1306dffcfcf46518e0bae13f7e8d42bc7f705992775f098f76ed56db897b934d82908571c8c3244cf72818f92778228e141507000032176d656d3a2f2f2f772f6e732f742f6d657461646174612f480152380a360000000000000600000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003a3a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d757369633a3c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472793a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e6a0010010dd37280430043912369b3b2cdc841940015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e7a0010010de372805300539aabedb522679d04940015801720e1a056d7573696322056d75736963620500010203045805420f0912369b3b2cdc8419120403020100420f09aabedb522679d04918012a0200046a34080012101a76433c47f67cb746e7fe5cf00b4a5e1a10082073a54358d756e929a16d1ee41da22208214d76b12649da4e280130046a3c08011210d32c581b50104ff72d49a8d54fdbc8e91a10d3c0ad661ecad6319a0c159fa865f0dc2210584b8bb445acc90d9e0e69bff0bcb7372802300672bf020801100118012201772ab1021f8b08000000000000ff7d90dd6ec2300c855f05f93a59698176f4551017267159b4262df90121d4779f430189495b2ea238c7c7feec1b9c0d5d644a46430b55571fb654a26cd44acb357d1e246ebaa5dcea52ad0e0dadb1ae404037788b519ec9073338684b01fda030de03b064dba2282e850bc585b383fa228b01dadd0de275244e09d127155f9acccd975cd750afe7c4fcc3651dda9ccf91004fa7643cb1c06e12cf5ac64598c4eca85e0ea6a1e3e0af7ffb98c1b8234cfb692f4025efc9bd46928ff68f7046faa545632944b4a3b4ac974ddd54d5a65ee6f37bae90ac4566696f93004d1da63eca0c1a4654ccb2036eb1cfa4a3a7c01cf755be6fecd4e775f1cd6fea49c585d18bce0f76e1c2475ea53698bfb33ea2ff7e0cf684ee87e35cee3feab709d9ff03cbfcbef91d0200003800)

<!-- end generated -->

Its paging, blocks of 2 sequence numbers and a window of 1:

<!-- generated: dump catalog SnapshotPaging -->

```
offset  bytes                      field                              value
     0  08 02                      SnapshotPaging.block = 1           2
     2  10 01                      SnapshotPaging.window = 2          1
```

4 bytes. [Open in the explorer](../../format-explorer/index.html#build=SnapshotPaging:08021001)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeCheckpointState`][ProtoCodec], [`ProtoCodec#decodeCheckpointState`][ProtoCodec], [`ProtoCodec#checkEncoding`][ProtoCodec], [`ProtoCodec#checkPaging`][ProtoCodec] |
| The state machine | [`CatalogStateMachine#encodeCheckpoint`][CatalogStateMachine], [`CatalogStateMachine#decodeCheckpoint`][CatalogStateMachine], [`CheckpointMemo`][CheckpointMemo] |
| Tests | [`CheckpointRoundTrip`][CheckpointRoundTrip], [`TestProtoCatalogFormat`][TestProtoCatalogFormat] |

## Full description

### The reader version

A checkpoint says which readers can read it: 1 for a catalog without views, 2 once it holds one,
since a reader before views would drop them. A reader that supports less refuses the checkpoint,
and so the catalog. Records carry no version of their own: a record appended after a checkpoint
is read by any reader that accepts the checkpoint ([SPEC.md](../../SPEC.md#schema-evolution)).

### The id counters

Replay binds a record's late-bound ids to the counters, in log order
([CreateNamespace](../records/CreateNamespace.md)), and every create advances one. An id is never
given twice: a dropped table's id stays retired, which makes a sealed page of a dropped table
garbage for good ([Sealed blocks](SealedBlocks.md#garbage)). `next_view_id` is absent until the
catalog's first view, and absent reads as 1.

### The settings

The conflict encoding and the snapshot paging are fixed by the catalog's first record
([SetConflictEncoding](../records/SetConflictEncoding.md),
[SetSnapshotPaging](../records/SetSnapshotPaging.md)): a setting writers chose could let two
compactors at one position write different checkpoints. Absent, replay judges by the table's
version (`lamport`) and pages no snapshot. `SnapshotPaging` cuts an inline table's snapshots into
blocks of `block` sequence numbers, and block k seals once the table's last sequence number
reaches (k + 1) · `block` + `window` ([Sealed blocks](SealedBlocks.md)).

### A function of the state

The bytes depend on the state alone (design.md I11): everything a map holds is written in the
order of its keys, never in a map's iteration order, which depends on how the map was built. An
inline table unchanged since a decode or an earlier encode is written as the bytes it had
(`CheckpointMemo`; `fileio.catalog.checkpoint.memoize`), which under the suites' replay check is
compared with a fresh encoding. [`CheckpointRoundTrip`][CheckpointRoundTrip] checks every catalog
file the suites write: its replayed state encodes to its checkpoint's bytes exactly.

The pages of the blocks the state sealed are not in the checkpoint: the compactor puts each
before the checkpoint that names it ([Sealed blocks](SealedBlocks.md#the-page)).

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[logproto]: ../../../intentlog-core/src/main/proto/log.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogStateMachine]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogStateMachine.java
[CheckpointMemo]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CheckpointMemo.java
[ManualFixtures]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/ManualFixtures.java
[CheckpointRoundTrip]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/CheckpointRoundTrip.java
[TestProtoCatalogFormat]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoCatalogFormat.java
