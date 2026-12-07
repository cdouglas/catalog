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
    49  52 0c 08 01 10 05 18 00 …  Checkpoint.namespaces = 10            Namespace, 12 bytes
    63  52 0b 08 02 10 01 18 01 …  Checkpoint.namespaces = 10            Namespace, 11 bytes
    76  5a 37 08 02 10 01 18 01 …  Checkpoint.tables = 11                Table, 55 bytes
   133  62 14 08 01 12 05 6f 77 …  Checkpoint.namespace_properties = 12  NamespaceProperty, 20 bytes
   155  6a 92 0b 08 01 10 06 18 …  Checkpoint.inline_tables = 13         InlineTable, 1426 bytes
  1584  72 bf 02 08 01 10 01 18 …  Checkpoint.views = 14                 View, 319 bytes
```

1906 bytes. [Open in the explorer](../../format-explorer/index.html#build=Checkpoint:20021003180338022a170a0f6d616e69666573742d77696e646f7710011810200032040802100152080800100118002200520c08011005180022026e733001520b08021001180122036f6c645a370802100118012201702a2c6d656d3a2f2f2f772f6e732f702f6d657461646174612f30303030302d702e6d657461646174612e6a736f6e6214080112056f776e65721a09616e616c79746963736a920b0801100618012201742ae4061f8b08000000000000ffad54cd8edc4410b64721da440abb6c2210b755232110e319b7dbf67886130784222e881312caa1a7bb3cdbc26e9bee76a2cd686fdcf20879810871e4cc1d4e9c81e7e00ad5b667661716c14af4c15675557df5d54fd7e4f7a32d291b5373173d056355a3c92a9912c7d715445da72459915c5291ac0b88d292f1281514a2e57a21a384675094b16032a5644aaa4670d703901aead57c3e7f36d776eebc8a5b1759f8ba032d20d25dbd064356d9a8e85ac91dc8a8b6644517f92249b23cf667d48ba6ea6a1d792e484d74c6804638710e35ef6fd1709010e0cb2d71172d206deb4c277cf4eb96a5824a0e861e914e89e6b5b747694a0c9254065081de808518b09476e472baf5369ec3e881f9c2a63117ffec871c94de90cb27974fa64442c9bb0a99b72076bc5b6e9cf255eb6f075a57f557d8fe3da8335c5bdfbd9e3d164539cfc5369dc1328f5c7b845ea058d28149df8f43e8be0e7dbdf7141be3a2c648303ba2767f3390bca6dcb3ecf36c4dd302a60568b925cf8c7230c360d87d37134ddd1ab07ed022d1481048fdb97512ab7be8ace6ad3d6f5c1f3a63b4288a94e559cae234ce8b24f75d2a7bec9a2b9cd72db1ffea31f6718d1513e7e412a35987d36a9d123e1feccea11c7fd5ecd1ab66330c98aa018deaf6a691dd5bfbaa667941972c65344e699ec40bca167e8cdc7f0648639a1645c6581653962d93054b6f07b05cb28ca679ec79e49987b89d3f2d5851b03cc7e2d37811a7697c4b801b1a8843f8d39d49784fe94a69c04d113cbc21ccc31b3c83e37b7eb6fa3d139e7029716de0f2e051a92ab0c19bae71bc8af00df30adf4224a10287f70f064b0302c716c5c16c27be25ceb9de20d2610444d369b7836b1b3b3cd11ddc1b35d7aac411b09130e077573072e96944563d87e0740832f88cfc8e95005c7d9bddae0d4f0f4806da8a0b847afd70f715b42e381980ae408f375712bfcbdb16b41c7f9349104c2647f787ffa34741f0c9472dc77d79f678887f46673499c567efe173ac953b4be542242585252fd6b9c824039478bc5e8a422e202f339eae9948e4fbff174e10dc3dfa4c1edd3fcd5f7e38fded9bb7bffde1d7cfdfbdf8f9f11f788ebff8f4c5f71f7ff7e3833078f5cbd3976180e78efff8330931b7e07aba1fbc169eec4749db997b87ce82908649c8c234cc0e28e8f927fc613c98f106000032176d656d3a2f2f2f772f6e732f742f6d657461646174612f480152380a360000000000000600000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003a3a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d757369633a3c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472793a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e6a0010010dd37280430043912369b3b2cdc841940015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e7a0010010de372805300539aabedb522679d04940015801720e1a056d7573696322056d75736963620500010203045805420f0912369b3b2cdc8419120403020100420f09aabedb522679d04918012a0200046a34080012106c98fa57556c0af40bbced32c9e3acec1a106244eadbc45decca1ceae2b508e1032e2208214d76b12649da4e280130046a3c08011210df2ebb9e146bcb7be71155b979c26b491a10470c6fa22dc47930aa64377eefe9dedf2210584b8bb445acc90d9e0e69bff0bcb7372802300672bf020801100118012201772ab1021f8b08000000000000ff7d90dd6ec2300c855f05f93a59698176f4551017267159b4262df90121d4779f430189495b2ea238c7c7feec1b9c0d5d644a46430b55571fb654a26cd44acb357d1e246ebaa5dcea52ad0e0dadb1ae404037788b519ec9073338684b01fda030de03b064dba2282e850bc585b383fa228b01dadd0de275244e09d127155f9acccd975cd750afe7c4fcc3651dda9ccf91004fa7643cb1c06e12cf5ac64598c4eca85e0ea6a1e3e0af7ffb98c1b8234cfb692f4025efc9bd46928ff68f7046faa545632944b4a3b4ac974ddd54d5a65ee6f37bae90ac4566696f93004d1da63eca0c1a4654ccb2036eb1cfa4a3a7c01cf755be6fecd4e775f1cd6fea49c585d18bce0f76e1c2475ea53698bfb33ea2ff7e0cf684ee87e35cee3feab709d9ff03cbfcbef91d0200003800)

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
