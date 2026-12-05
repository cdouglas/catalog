# LogRecord

**One entry of the log** · `message LogRecord`, `message AdvanceHorizon`, `message PageOut`,
`message InstallSegment`, `message RetiredSegment` in [log.proto][logproto] · an intention with
its id, a GC of the committed set, or a page-out; in a segmented log's catalog object, its own
entries

Every entry after a checkpoint is a `LogRecord`: most carry the state machine's intention (the
catalog's [records](../README.md#records)) with the id that dedups it; the runtime adds two of its
own, which change only the [committed set](CommittedSet.md). A segmented log keeps four more kinds
in its catalog object, which it reads itself and leaves out of every view replay sees.

## At a glance

| | |
|---|---|
| In | the records after a log's checkpoint: `AtomicFileLog`'s frames, a shared log's entries, a segmented log's segments and catalog object |
| Written by | a commit (an intention, by [`LogRuntime`][LogRuntime]); a compaction (an `AdvanceHorizon` with its checkpoint, a `PageOut` for each block it pages); the segmented log (its own entries) |
| Read by | replay ([`Replay`][Replay]): an intention applies if its id is above the committed set's floor and not in it, and the state machine's verify passes; an `AdvanceHorizon` or a `PageOut` changes the committed set |
| Fails the read | no body, or two; an intention without an id, or whose id is not a UUIDv7; any other record with an id; an `AdvanceHorizon` without its watermark; a `PageOut` without a 16-byte digest, of a node off the grid, or of no ids; a segment entry or a stream record with an id, or in a view; an empty segment prefix; a stream record without a name or an id; a Retired entry without its segment's end, or with one in another segment; and, for an intention, whatever the state machine fails the read on |

### Fields

<!-- generated: fields LogRecord -->

|   # | Field                | Type                                            | log.proto says                                                                                                                                                                                                                                                                                                                                                                                            |
| --: | -------------------- | ----------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `id`                 | bytes                                           | An intention's UUIDv7 (16 bytes): replay applies a record whose id the committed set does not hold, and a writer learns from the set whether its record did. Required with an intention; no other record has one, and a reader fails one that does.                                                                                                                                                       |
|   2 | `intention`          | bytes (catalog.proto's Intention), oneof `body` | The state machine's intention (the catalog: iceberg.catalog.Intention).                                                                                                                                                                                                                                                                                                                                   |
|   3 | `advance_horizon`    | AdvanceHorizon, oneof `body`                    | A GC of the committed set. Only these move the horizon, so every checkpoint is a replay of the log before it, whatever clock wrote it.                                                                                                                                                                                                                                                                    |
|   4 | `page_out`           | PageOut, oneof `body`                           | Seals the oldest inline block into its page and raises the floor.                                                                                                                                                                                                                                                                                                                                         |
|   5 | `install_segment`    | InstallSegment, oneof `body`                    | A segmented log's provider records (docs/LOG_SEGMENTS.md), in its catalog object only: the log reads them there and leaves them out of every view, so the runtime's replay never sees one. Neither carries an id. A segment holding one is malformed.                                                                                                                                                     |
|   6 | `retired_segment`    | RetiredSegment, oneof `body`                    |                                                                                                                                                                                                                                                                                                                                                                                                           |
|   7 | `checkpoint_through` | bytes, oneof `body`                             | The position the catalog object's checkpoint covers (LogTail.position's encoding), the frame right after the checkpoint: a checkpoint is opaque to its log, and the runtime checks the one it wrote against this.                                                                                                                                                                                         |
|   8 | `segment_prefix`     | string, oneof `body`                            | Where the log's segments are: the prefix their objects are named under, <prefix>/<log id>/<name>, as the log's creator wrote it (on Azure, a Blob URL). The frame right after checkpoint_through, and only there; every checkpoint restates it. Absent: the default every client derives from the catalog object's own location (docs/LOG_SEGMENTS.md D13), so a log created at its default carries none. |
|   9 | `stream`             | RecordStreamRef, oneof `body`                   | A stream log's provider record (docs/KAFKA_LOG.md), in its catalog object only, the frame right after checkpoint_through: the stream its records are in. Every checkpoint restates it.                                                                                                                                                                                                                    |

<!-- end generated -->

<!-- generated: fields AdvanceHorizon -->

|   # | Field          | Type    | log.proto says |
| --: | -------------- | ------- | -------------- |
|   1 | `watermark_ms` | fixed64 |                |

<!-- end generated -->

<!-- generated: fields PageOut -->

|   # | Field    | Type   | log.proto says              |
| --: | -------- | ------ | --------------------------- |
|   1 | `level`  | uint32 |                             |
|   2 | `index`  | uint64 |                             |
|   3 | `count`  | uint32 |                             |
|   4 | `digest` | bytes  | As CommittedPageRef.digest. |

<!-- end generated -->

[`LogEnvelope`][LogEnvelope] writes an intention's `id` and then its `intention`, and a runtime or
provider entry's body alone.

### Example

The example log's first record ([LogCheckpoint](LogCheckpoint.md#example)), under an id of
2026-01-01T00:00:00Z: the catalog's first, which sets its conflict encoding and its snapshot paging
([SetConflictEncoding](../records/SetConflictEncoding.md),
[SetSnapshotPaging](../records/SetSnapshotPaging.md)). Its intention is the catalog's, not
expanded here.

<!-- generated: dump log-record LogRecord 1 0 -->

```
offset  bytes                      field                              value
     0  0a 10 01 9b 76 da a8 00 …  LogRecord.id = 1                   16 bytes
    18  12 27 1a 1b 62 19 0a 17 …  LogRecord.intention = 2            Intention, 39 bytes
```

59 bytes. [Open in the explorer](../../format-explorer/index.html#build=LogRecord:0a10019b76daa80077499a4e214d76b1f1bc12271a1b62190a170a0f6d616e69666573742d77696e646f771001181020001a086a060a0408021001)

<!-- end generated -->

## Full description

### Intentions

An intention's `id` is a UUIDv7 its writer mints for the record, the same in every copy it sends
of it. Replay applies the record only if the committed set admits the id (above the floor, and not
held: a copy of a record that applied is skipped, unread), then only if the state machine's verify
passes where the record lands; it adds the id to the set only if the record applied. A writer
whose outcome is unknown looks its id up: in the set, its record applied; above the floor and not
in it, it did not, nor can it.

### AdvanceHorizon

A GC of the committed set: it drops the pages whose top is at or below `watermark_ms`, and the
ids at or below it, raises the horizon to the newest id it drops, and the floor to at least the
horizon ([Committed set](CommittedSet.md#the-floor-and-the-horizon)). Its writer, a compactor,
picks the watermark from its clock less the retention (`fileio.catalog.committed.retention.ms`),
below the id of any record it writes after it. Only these records move the horizon, so every
checkpoint is the replay of the log before it, whatever clock wrote it. It applies wherever it
lands; applied again, it drops the ids at or below its watermark that applied since, as any GC
record landing there would, so a segmented log never copies one. A page whose ids straddle the
watermark is kept whole, so the ids it holds below it stay known.

The example compaction's GC, which would drop the page it put:

<!-- generated: dump advance-horizon LogRecord -->

```
offset  bytes                      field                              value
     0  1a 09                      LogRecord.advance_horizon = 3      AdvanceHorizon, 9 bytes
     2  09 ff af da 76 9b 01 00 …    watermark_ms = 1                 1767225602047
```

11 bytes. [Open in the explorer](../../format-explorer/index.html#build=LogRecord:1a0909ffafda769b010000)

<!-- end generated -->

### PageOut

Seals the committed set's oldest block into its page, which the record's writer put before it,
and raises the floor to the block's top. Replay applies it only if the oldest block is still the
one its writer paged (its node, its count and its digest) and is not the newest; otherwise it
changes nothing (a late id or a GC changed the block, or another `PageOut` sealed it), and its page
is an orphan. Twice changes nothing. Its writer keeps the block's top below the id of any record
it writes after it, so the floor never passes an id the log has seen.

The example compaction's:

<!-- generated: dump page-out LogRecord -->

```
offset  bytes                      field                              value
     0  22 1c                      LogRecord.page_out = 4             PageOut, 28 bytes
     2  08 0c                        level = 1                        12
     4  10 aa db dd cd 01            index = 2                        431451562
    10  18 03                        count = 3                        3
    12  22 10 aa 25 ae 9f 68 2e …    digest = 4                       16 bytes
```

30 bytes. [Open in the explorer](../../format-explorer/index.html#build=LogRecord:221c080c10aadbddcd0118032210aa25ae9f682e226c3b1935fb29d248c8)

<!-- end generated -->

### A segmented log's entries

A segmented log on Azure Append Blobs ([AZURE_LOG.md](../../AZURE_LOG.md),
[LOG_SEGMENTS.md](../../LOG_SEGMENTS.md)) keeps in its catalog object, after the checkpoint, the
position the checkpoint covers (`checkpoint_through`), the segments' prefix when it is not the
default (`segment_prefix`), and an `InstallSegment` for each segment it adds, each setting its own
record limit, and a `RetiredSegment` for each a checkpoint covers until its object is deleted,
with where the segment ended: once its Install is gone, that is the only record of the end, which
voids a late append there. The log reads them there and leaves them out of every view, so replay
never meets one; none carries an id.

<!-- generated: fields InstallSegment -->

|   # | Field      | Type   | log.proto says                                                                                                                                                                 |
| --: | ---------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
|   1 | `ordinal`  | uint64 |                                                                                                                                                                                |
|   2 | `name`     | string | The segment's name, seg-<ordinal>-<nonce>. Its object is <prefix>/<log id>/<name>: the log's id is its checkpoint's log_id, so no entry carries it (docs/LOG_SEGMENTS.md D12). |
|   3 | `location` | string | Where the segment is, as a URL, in place of the store and name; empty for one in the log's store.                                                                              |
|   4 | `limit`    | uint64 | The segment ends at its limit-th record, or earlier at a seal frame. Set by the segment's own Install, before it takes any record.                                             |

<!-- end generated -->

<!-- generated: fields RetiredSegment -->

|   # | Field           | Type    | log.proto says                                                                                                                                                                                                                             |
| --: | --------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
|   1 | `ordinal`       | uint64  |                                                                                                                                                                                                                                            |
|   2 | `name`          | string  |                                                                                                                                                                                                                                            |
|   3 | `location`      | string  |                                                                                                                                                                                                                                            |
|   4 | `end`           | bytes   | The position after its last record (LogTail.position's encoding), in this segment. Required: with the Install gone, it is the only record of where the segment ended, which voids a late append there; a reader fails an entry without it. |
|   5 | `retired_at_ms` | fixed64 | The compactor's clock when it retired the segment; it is deleted, by its name, once the retirement TTL has passed since.                                                                                                                   |

<!-- end generated -->

### A stream log's entry

A stream log ([KAFKA_LOG.md](../../KAFKA_LOG.md)) keeps its records in a stream, a Kafka topic's
partition 0, and in its catalog object (format 5), after the checkpoint, only the position the
checkpoint covers (`checkpoint_through`, the stream's offset after the last record it covers,
8 bytes big-endian) and the stream (`stream`: its name and the id its store gave it, which a
stream created again under that name does not share). Every checkpoint restates both. The log
reads them there and leaves them out of every view, so replay never meets one; neither carries an
id.

<!-- generated: fields RecordStreamRef -->

|   # | Field  | Type   | log.proto says                                                                                                           |
| --: | ------ | ------ | ------------------------------------------------------------------------------------------------------------------------ |
|   1 | `name` | string | Its name in the log's stream store (Kafka: the topic, partition 0).                                                      |
|   2 | `id`   | bytes  | The store's id of it (Kafka: the topic id), which a stream deleted and created again under the same name does not share. |

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`LogEnvelope#encodeRecord`][LogEnvelope], [`LogEnvelope#encodeAdvanceHorizon`][LogEnvelope], [`LogEnvelope#encodePageOut`][LogEnvelope], [`LogEnvelope#decodeRecord`][LogEnvelope] |
| Replay | [`Replay`][Replay], [`CommittedSet#advanceHorizon`][CommittedSet], [`CommittedSet#pagedOut`][CommittedSet] |
| Tests | [`TestLogRuntime`][TestLogRuntime], [`TestSharedLogPaging`][TestSharedLogPaging], [`TestSegmentWire`][TestSegmentWire], [`TestStreamWire`][TestStreamWire] |

[logproto]: ../../../intentlog-core/src/main/proto/log.proto
[LogEnvelope]: ../../../intentlog-core/src/main/java/org/intentlog/wire/LogEnvelope.java
[LogRuntime]: ../../../intentlog-core/src/main/java/org/intentlog/LogRuntime.java
[Replay]: ../../../intentlog-core/src/main/java/org/intentlog/Replay.java
[CommittedSet]: ../../../intentlog-core/src/main/java/org/intentlog/CommittedSet.java
[TestLogRuntime]: ../../../intentlog-core/src/test/java/org/intentlog/TestLogRuntime.java
[TestSharedLogPaging]: ../../../intentlog-memory/src/test/java/org/intentlog/memory/TestSharedLogPaging.java
[TestSegmentWire]: ../../../intentlog-core/src/test/java/org/intentlog/segments/TestSegmentWire.java
[TestStreamWire]: ../../../intentlog-core/src/test/java/org/intentlog/streams/TestStreamWire.java
