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
   189  22 ec 0e 20 02 10 03 18 …  LogCheckpoint.state = 4               Checkpoint, 1900 bytes
```

2092 bytes. [Open in the explorer](../../format-explorer/index.html#build=LogCheckpoint:08021210019b7a18c8007a3c9e516b2f0d4c8a171aa60121ffafda769b0100002a25080c10aadbddcd01180321d0afda769b0100002a10aa25ae9f682e226c3b1935fb29d248c83239080e10eab6b7331a308f0125a6c93971c039fd4840e807266123fd15477982b180e8074a1065ae3652b9a48680e807abe6d488a83f990574003239080e10ebb6b7331a30ef61ac8b795e04fe5670fcc0e80729cae371f2269f418900e8076f3a978a0aac51d9aa80e807f84f1c75cd2d19f7564022ec0e20021003180338022a170a0f6d616e69666573742d77696e646f7710011810200032040802100152080800100118002200520c08011005180022026e733001520b08021001180122036f6c645a370802100118012201702a2c6d656d3a2f2f2f772f6e732f702f6d657461646174612f30303030302d702e6d657461646174612e6a736f6e6214080112056f776e65721a09616e616c79746963736a8c0b0801100618012201742ade061f8b08000000000000ff95543b8fe44410b6e7d8d3de49c72e7b2710d9aa911088f18cdbedd70c11014227124484842ee8e92ecfb6ce6e9beef69df6469b91f113ee0f2044484c4e460cfc073252a8b6e7b1078b603bb055afafbeaeaaae3b7f1c6f48d59a86bbe81918ab5a4d96c99438beaa21ea7b25c992e4928a64554294568c47a9a0102d56858c129e4159c582c9949229a95bc1dd00401a6896f3f9fcf95cdbb9f3266e5d64e1ab1eb48048f7cd0a0c59665b43df49ee40468d254b5ae445926479eccfd62edaba6f74e4b92035d11b031ae1c405347cd0a2e32821c0971be22e3b40dad6995ef8ecaf7a560a6a393a7a443a259a37de1fa52931485219400346031662c452da91abe9c6fb780edb08bc2fac5b73f9ef71c841e935b97a72f5644a2454bcaf91790762c7bbe3c6295fb5413bd2ba6ebfc6f69f499de1dafaee0decb128ca792eb6ed0d9679cb754018048a251d990cfd38a41eea30d47b4fb1352e6a8d04b3236af79a91e42bc63dcbe19e9d693bc06b017a6ec873a31ccc301976dfcd44db7406ac1fb448b41204527f619dc4ea1e3aab79672f5a37a4ce182dcb32657996b2388df332c97d97aa01bbe10ae77543ec7f466cfbb8c28a890b7285d9acc369b54e097f1feccea11c7fb7ecd1eb763d0e986a009d9aeea691dd7bfbaa667949172c65344e699ec40565851f23f7bf01d298a665993196c594658ba460e9ed00160b96d1348f3d8f3cf310b78ba7252b4b96e7587c1a17719ac6b704b8a1813884bfdf9984f794ae9506dc14c1c31bd23cbc21f2e49e1fad61cd1c9d7229716be0eee051a56ab0c19bae75bc8ef009f31a9f4224a10687fa07a3a70181538be2e8b613df12175caf11e93001a2edb5dbc175ad1d5fe80eee8d866b55e104d84818f0ab2bd87219684456bd80e06c4c32c66cf99d2801b8f9d6bb557b74764032d0d55c20d4eb07dd53e85c703a025d83de6aae5d3c0ceff2ae032d279320984c8eef8fff478f8220fce4a38ee3aa3c7f3ce63ea7339acce2f3f7f02536ca9da7b210494561c1cb552e32c900251eaf16a29405e455c6d31513897c3f08ee1e7f268fef9fe52f3f9cfef6f5dbdffdf8ebe7ef5efefcf84f3c275f7cfacd0f1f7fffd38330f8f697672fc300cf6bfee3cf244452c10747e1e9bedfdacedc3b741684344c4216a661768843dfbf00214863799606000032176d656d3a2f2f2f772f6e732f742f6d657461646174612f480152380a360000000000000600000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003a3a9a01100a1b2c3d4e5f4a6b8c7d8e9fa0b1c2d3a0010010de372801300139214d76b12649da4e40015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e4a0010010dd3728023002399e0e69bff0bcb73740015801720e1a056d7573696322056d757369633a3c9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e5a0010010de372803300339584b8bb445acc90d4001580172101a06706f657472792206706f657472793a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e6a0010010dd37280430043912369b3b2cdc841940015801720e1a05626f6f6b732205626f6f6b733a3a9a01101b2c3d4e5f6a4b7c8d8e9fa0b1c2d3e7a0010010de372805300539aabedb522679d04940015801720e1a056d7573696322056d75736963620500010203045805420f0912369b3b2cdc8419120403020100420f09aabedb522679d04918012a0200046a340800121040ddaa5178dc049be06fc98c073498231a1010fd45ece9c8346b6903898afa1175d12208214d76b12649da4e280130046a3c080112109606fa0484b11c441fd52f09f9f411041a103b0e96c438561758d980ac06df63212a2210584b8bb445acc90d9e0e69bff0bcb7372802300672bf020801100118012201772ab1021f8b08000000000000ff7d90dd6ec2300c855f05f93a59698176f4551017267159b4262df90121d4779f430189495b2ea238c7c7feec1b9c0d5d644a46430b55571fb654a26cd44acb357d1e246ebaa5dcea52ad0e0dadb1ae404037788b519ec9073338684b01fda030de03b064dba2282e850bc585b383fa228b01dadd0de275244e09d127155f9acccd975cd750afe7c4fcc3651dda9ccf91004fa7643cb1c06e12cf5ac64598c4eca85e0ea6a1e3e0af7ffb98c1b8234cfb692f4025efc9bd46928ff68f7046faa545632944b4a3b4ac974ddd54d5a65ee6f37bae90ac4566696f93004d1da63eca0c1a4654ccb2036eb1cfa4a3a7c01cf755be6fecd4e775f1cd6fea49c585d18bce0f76e1c2475ea53698bfb33ea2ff7e0cf684ee87e35cee3feab709d9ff03cbfcbef91d0200003800)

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
