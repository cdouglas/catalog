# LogCheckpoint

**The log's checkpoint** · `message LogCheckpoint` in [log.proto][logproto] · the log's identity,
the position it covers, the committed set, and the state machine's checkpoint · written by a
compaction, read first by every read

The intention log replicates a state machine, of which the catalog is one ([LOG.md][LOG]). Its
checkpoint is the envelope the runtime owns: the log's id, the ids of the records replay applied
(the committed set), and, as opaque bytes, the state machine's checkpoint, the catalog's
[Checkpoint](../checkpoint/Checkpoint.md). A read starts from it and replays the records after it.

## At a glance

| | |
|---|---|
| In | the log's checkpoint: the head of `AtomicFileLog`'s object, a shared log's checkpoint apart from its records, the segmented log's catalog object |
| Written by | a compaction ([`LogRuntime`][LogRuntime], [`LogEnvelope#encodeCheckpoint`][LogEnvelope]) |
| Read by | every read: [`LogEnvelope#decodeCheckpoint`][LogEnvelope], then [`Replay`][Replay] from it |
| Fails the read | `min_reader_version` absent, or above this build's (2); `log_id` or `state` absent; a committed set that does not decode ([Committed set](CommittedSet.md)); a state the state machine cannot read |

### Fields

<!-- generated: fields LogCheckpoint -->

|   # | Field                | Type                               | log.proto says                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| --: | -------------------- | ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `min_reader_version` | int32                              | The envelope reader version this checkpoint needs (LogEnvelope SUPPORTED_READER_VERSION, now 2); a reader that supports less refuses it. Written first, so a reader fails before it decodes the rest.                                                                                                                                                                                                                                             |
|   2 | `log_id`             | bytes                              | The log's identity: a UUIDv7 (16 bytes), minted when the log is created.                                                                                                                                                                                                                                                                                                                                                                          |
|   5 | `through`            | bytes                              | The position the checkpoint covers, as the log's provider encodes it (LogTail.position: InMemorySharedLog's is the record count, a big-endian int64): a read checks that the records after the checkpoint start there (docs/TAIL_READS.md "Positions"). Written by a log that stores checkpoints apart from its records; absent from one written with its records in one write (AtomicFileLog's replace, whose frames' trailers check the joint). |
|   3 | `committed`          | CommittedTransactions              | The ids of the records replay applied, less those GC dropped. Absent when the set is empty and no GC has run.                                                                                                                                                                                                                                                                                                                                     |
|   4 | `state`              | bytes (catalog.proto's Checkpoint) | The state machine's checkpoint (the catalog: iceberg.catalog.Checkpoint).                                                                                                                                                                                                                                                                                                                                                                         |

<!-- end generated -->

`LogEnvelope` writes `min_reader_version` first, so a reader that cannot read the checkpoint fails
before it decodes the rest; then `log_id`, `through` when the log stores its checkpoint apart from
its records, `committed` unless the set is empty with no horizon, and `state`.

### Example

The checkpoint of the example log ([`ManualFixtures#exampleLog`][ManualFixtures]): the example
catalog's records ([Checkpoint](../checkpoint/Checkpoint.md#example)), each with an id a second
after the last, replayed, then compacted once with the committed set's oldest block paged out. It
is on one object, so it names no position. Its committed set and state have their own pages.

<!-- generated: dump log-checkpoint LogCheckpoint 1 0 -->

```
offset  bytes                      field                                 value
     0  08 02                      LogCheckpoint.min_reader_version = 1  2
     2  12 10 01 9b 7a 18 c8 00 …  LogCheckpoint.log_id = 2              16 bytes
    20  1a a6 01 21 ff af da 76 …  LogCheckpoint.committed = 3           CommittedTransactions, 166 bytes
   189  22 f2 0e 20 02 10 03 18 …  LogCheckpoint.state = 4               Checkpoint, 1906 bytes
```

2098 bytes. [Open in the explorer](../../format-explorer/index.html#build=LogCheckpoint:08021210019b7a18c8007a3c9e516b2f0d4c8a171aa60121ffafda769b0100002a25080c10aadbddcd01180321d0afda769b0100002a10aa25ae9f682e226c3b1935fb29d248c83239080e10eab6b7331a308f0125a6c93971c039fd4840e807266123fd15477982b180e8074a1065ae3652b9a48680e807abe6d488a83f990574003239080e10ebb6b7331a30ef61ac8b795e04fe5670fcc0e80729cae371f2269f418900e8076f3a978a0aac51d9aa80e807f84f1c75cd2d19f7564022f20e20021003180338022a170a0f6d616e69666573742d77696e646f7710011810200032040802100152080800100118002200520c08011005180022026e733001520b08021001180122036f6c645a370802100118012201702a2c6d656d3a2f2f2f772f6e732f702f6d657461646174612f30303030302d702e6d657461646174612e6a736f6e6214080112056f776e65721a09616e616c79746963736a920b0801100618012201742ae4061f8b08000000000000ffad54cd8edc4410b64721da440abb6c2210b755232110e319b7dbf67886130784222e881312caa1a7bb3cdbc26e9bee76a2cd686fdcf20879810871e4cc1d4e9c81e7e00ad5b667661716c14af4c15675557df5d54fd7e4f7a32d291b5373173d056355a3c92a9912c7d715445da72459915c5291ac0b88d292f1281514a2e57a21a384675094b16032a5644aaa4670d703901aead57c3e7f36d776eebc8a5b1759f8ba032d20d25dbd064356d9a8e85ac91dc8a8b6644517f92249b23cf667d48ba6ea6a1d792e484d74c6804638710e35ef6fd1709010e0cb2d71172d206deb4c277cf4eb96a5824a0e861e914e89e6b5b747694a0c9254065081de808518b09476e472baf5369ec3e881f9c2a63117ffec871c94de90cb27974fa64442c9bb0a99b72076bc5b6e9cf255eb6f075a57f557d8fe3da8335c5bdfbd9e3d164539cfc5369dc1328f5c7b845ea058d28149df8f43e8be0e7dbdf7141be3a2c648303ba2767f3390bca6dcb3ecf36c4dd302a60568b925cf8c7230c360d87d37134ddd1ab07ed022d1481048fdb97512ab7be8ace6ad3d6f5c1f3a63b4288a94e559cae234ce8b24f75d2a7bec9a2b9cd72db1ffea31f6718d1513e7e412a35987d36a9d123e1feccea11c7fd5ecd1ab66330c98aa018deaf6a691dd5bfbaa667941972c65344e699ec40bca167e8cdc7f0648639a1645c6581653962d93054b6f07b05cb28ca679ec79e49987b89d3f2d5851b03cc7e2d37811a7697c4b801b1a8843f8d39d49784fe94a69c04d113cbc21ccc31b3c83e37b7eb6fa3d139e7029716de0f2e051a92ab0c19bae71bc8af00df30adf4224a10287f70f064b0302c716c5c16c27be25ceb9de20d2610444d369b7836b1b3b3cd11ddc1b35d7aac411b09130e077573072e96944563d87e0740832f88cfc8e95005c7d9bddae0d4f0f4806da8a0b847afd70f715b42e381980ae408f375712bfcbdb16b41c7f9349104c2647f787ffa34741f0c9472dc77d79f678887f46673499c567efe173ac953b4be542242585252fd6b9c824039478bc5e8a422e202f339eae9948e4fbff174e10dc3dfa4c1edd3fcd5f7e38fded9bb7bffde1d7cfdfbdf8f9f11f788ebff8f4c5f71f7ff7e3833078f5cbd3976180e78efff8330931b7e07aba1fbc169eec4749db997b87ce82908649c8c234cc0e28e8f927fc613c98f106000032176d656d3a2f2f2f772f6e732f742f6d657461646174612f480152380a360000000000000600000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003a3a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d757369633a3c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472793a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e6a0010010dd37280430043912369b3b2cdc841940015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e7a0010010de372805300539aabedb522679d04940015801720e1a056d7573696322056d75736963620500010203045805420f0912369b3b2cdc8419120403020100420f09aabedb522679d04918012a0200046a34080012106c98fa57556c0af40bbced32c9e3acec1a106244eadbc45decca1ceae2b508e1032e2208214d76b12649da4e280130046a3c08011210df2ebb9e146bcb7be71155b979c26b491a10470c6fa22dc47930aa64377eefe9dedf2210584b8bb445acc90d9e0e69bff0bcb7372802300672bf020801100118012201772ab1021f8b08000000000000ff7d90dd6ec2300c855f05f93a59698176f4551017267159b4262df90121d4779f430189495b2ea238c7c7feec1b9c0d5d644a46430b55571fb654a26cd44acb357d1e246ebaa5dcea52ad0e0dadb1ae404037788b519ec9073338684b01fda030de03b064dba2282e850bc585b383fa228b01dadd0de275244e09d127155f9acccd975cd750afe7c4fcc3651dda9ccf91004fa7643cb1c06e12cf5ac64598c4eca85e0ea6a1e3e0af7ffb98c1b8234cfb692f4025efc9bd46928ff68f7046faa545632944b4a3b4ac974ddd54d5a65ee6f37bae90ac4566696f93004d1da63eca0c1a4654ccb2036eb1cfa4a3a7c01cf755be6fecd4e775f1cd6fea49c585d18bce0f76e1c2475ea53698bfb33ea2ff7e0cf684ee87e35cee3feab709d9ff03cbfcbef91d0200003800)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`LogEnvelope#encodeCheckpoint`][LogEnvelope], [`LogEnvelope#decodeCheckpoint`][LogEnvelope] |
| Replay | [`Replay`][Replay], [`StateMachine`][StateMachine] |
| Tests | [`TestLogRuntime`][TestLogRuntime], [`TestSharedLogRuntime`][TestSharedLogRuntime], [`CheckpointRoundTrip`][CheckpointRoundTrip] |

## Full description

### The log's id

`log_id` is a UUIDv7 minted when the log is created, and every checkpoint after restates it. A
committed set's pages carry it, and a reader checks it on every page it reads
([Committed set](CommittedSet.md#pages)); the segmented log names its segments under it, so
catalogs given one location keep their logs apart ([AZURE_LOG.md](../../AZURE_LOG.md)).

### The position it covers

A log that stores its checkpoint apart from its records (a shared log, the segmented log) says in
`through` where the records after the checkpoint start, as its provider encodes a position (the
shared log in memory: the record count, a big-endian 8-byte number). A read checks that the
records it reads after the checkpoint start there, and fails on a gap
([LOG.md](../../LOG.md#the-log-spi), "Positions"). `AtomicFileLog` writes its checkpoint and the
records after it in one object, whose frames' trailers check the joint, so its checkpoints have
none ([ATOMIC_FILE_LOG.md](../../ATOMIC_FILE_LOG.md)).

### The reader version

The envelope has a reader version of its own, apart from the state machine's: 2 since the
committed set was paged. A reader that supports less refuses the checkpoint, and so the log.

[logproto]: ../../../intentlog-core/src/main/proto/log.proto
[LOG]: ../../LOG.md
[LogEnvelope]: ../../../intentlog-core/src/main/java/org/intentlog/wire/LogEnvelope.java
[LogRuntime]: ../../../intentlog-core/src/main/java/org/intentlog/LogRuntime.java
[Replay]: ../../../intentlog-core/src/main/java/org/intentlog/Replay.java
[StateMachine]: ../../../intentlog-core/src/main/java/org/intentlog/StateMachine.java
[ManualFixtures]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/ManualFixtures.java
[TestLogRuntime]: ../../../intentlog-core/src/test/java/org/intentlog/TestLogRuntime.java
[TestSharedLogRuntime]: ../../../intentlog-memory/src/test/java/org/intentlog/memory/TestSharedLogRuntime.java
[CheckpointRoundTrip]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/CheckpointRoundTrip.java
