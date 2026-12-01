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
   189  22 83 0f 20 02 10 03 18 …  LogCheckpoint.state = 4               Checkpoint, 1923 bytes
```

2115 bytes. [Open in the explorer](../../format-explorer/index.html#build=LogCheckpoint:08021210019b7a18c8007a3c9e516b2f0d4c8a171aa60121ffafda769b0100002a25080c10aadbddcd01180321d0afda769b0100002a10aa25ae9f682e226c3b1935fb29d248c83239080e10eab6b7331a308f0125a6c93971c039fd4840e807266123fd15477982b180e8074a1065ae3652b9a48680e807abe6d488a83f990574003239080e10ebb6b7331a30ef61ac8b795e04fe5670fcc0e80729cae371f2269f418900e8076f3a978a0aac51d9aa80e807f84f1c75cd2d19f7564022830f20021003180338022a170a0f6d616e69666573742d77696e646f7710011810200032040802100152080800100118002200520a08011006180022026e73520b08021001180122036f6c645a370802100118012201702a2c6d656d3a2f2f2f772f6e732f702f6d657461646174612f30303030302d702e6d657461646174612e6a736f6e6214080112056f776e65721a09616e616c79746963736aa50b0801100618012201742af7061f8b08000000000000ffb5544d8f1c3510ed1e85681329ecb28940b9ad8c84408c67daedee9e9ee1940312111244840308e5e0b1ab672dfa0bdb9d6833da5b6efc84fc01843872e6ce8d33f01b38728572f77cecc222d8033e74cbaeaa57cfafca35fafd604d8ac654c2d1a760ac6e6ab288c7c4896509b4ebb4220b922926e3650e3429b8a0896440e7cb99a2b148212f22c955c2c898948d14ae072015548be974fa6c5adba9f326611db5f05507b5045a77d5120c59a41b43d72ae140d1ca92059b65b3384eb3c8af8d5d366557d5d473416ab233066a8493a75089fe141d871d027cb126eeac05a46d9de9a4cf7ed9b3d050aac1d123b231a945e5fd71372606496a0368c0684021062c5d3b723e5e7b1fcf611381f7855563cefe390e39e87a45ce9f9c3f19130585e84a64de82dcf26e8571daabd69f0eb42eda2fb0fd7b5267446d7df57af6288a769e8b6d3a83326fb8f608fd86a1a40393be1efbd4bd0ebdde3b8a8d71b4310acc96a8dd9d0c242f19772cfb7bb6a66901af05e8b926cf8c7630c164587d37914dd51ab0bed1a86c1448a4fedc3a85eaee2b5b8bd69e36ae4f9d7296e779c2b334e1511265799cf92a153d762534f6eb9ad87f8dd8d471898ac953728ed9acc36eb54e4b7f1facce5e8ebf5a76e865b31a1a4c57804e557b55cbeebcbdaa6996b3394f388b1296c5d18cf1996f23f79f01928825799e729e468ca7f378c693eb01cce73c654916791e59ea21ae17cf729ee73ccb507c16cda22489ae09704501b1097fbb310a6fe9bad435e0a408ee5e91e6ee1591c1e12ddf5bfd9c098f845238367078085ae8126cf0ba6b9c2829be6151e25ba00a4a70787e67f03420b16d713bb86db76fc85351af1069df02b2e96ab7856b1b3b3cd12ddc6b95a875812d60a934e06757b0e1d2d3a0563f87e0784832c46cf81d6a0938fa56db591b1eef910cb4a59008f5eafeec4b685d7034005d80de9c5cb8f84dd1b650abcd6f340a82d1e8e0f6f0bf772f083e7fd00a9c97270f87fc276cc2e24944856b2a2d75431f7ff4e0d1e30f3efef4e46d7ca09576272acd929867bce0cb3960eb002cb1f84a25524529648cc17cb64c67ea9dff0f39086e1e3c5207b78fb397ef8d7f7d71ffdb1f7ef9e4adb39f1efe81ebf0b30fbffefefdef7ebc1306dffcfcf46518e0bae13f7e8d42bc7f705992775f098f76ed56db897b934d82908571c8c3244cf72818f92778228e141507000032176d656d3a2f2f2f772f6e732f742f6d657461646174612f480152380a360000000000000600000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003a3a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d757369633a3c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472793a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e6a0010010dd37280430043912369b3b2cdc841940015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e7a0010010de372805300539aabedb522679d04940015801720e1a056d7573696322056d75736963620500010203045805420f0912369b3b2cdc8419120403020100420f09aabedb522679d04918012a0200046a34080012101a76433c47f67cb746e7fe5cf00b4a5e1a10082073a54358d756e929a16d1ee41da22208214d76b12649da4e280130046a3c08011210d32c581b50104ff72d49a8d54fdbc8e91a10d3c0ad661ecad6319a0c159fa865f0dc2210584b8bb445acc90d9e0e69bff0bcb7372802300672bf020801100118012201772ab1021f8b08000000000000ff7d90dd6ec2300c855f05f93a59698176f4551017267159b4262df90121d4779f430189495b2ea238c7c7feec1b9c0d5d644a46430b55571fb654a26cd44acb357d1e246ebaa5dcea52ad0e0dadb1ae404037788b519ec9073338684b01fda030de03b064dba2282e850bc585b383fa228b01dadd0de275244e09d127155f9acccd975cd750afe7c4fcc3651dda9ccf91004fa7643cb1c06e12cf5ac64598c4eca85e0ea6a1e3e0af7ffb98c1b8234cfb692f4025efc9bd46928ff68f7046faa545632944b4a3b4ac974ddd54d5a65ee6f37bae90ac4566696f93004d1da63eca0c1a4654ccb2036eb1cfa4a3a7c01cf755be6fecd4e775f1cd6fea49c585d18bce0f76e1c2475ea53698bfb33ea2ff7e0cf684ee87e35cee3feab709d9ff03cbfcbef91d0200003800)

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
