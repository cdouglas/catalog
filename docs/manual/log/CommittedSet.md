# Committed set

**The ids of the records that applied** · `message CommittedTransactions`, `message
CommittedBlock`, `message CommittedPageRef`, `message CommittedPage` in [log.proto][logproto] ·
in `LogCheckpoint.committed`, and pages apart from the log · how a writer learns whether its
record applied, and why a copy of a record never applies twice

Replay applies a record only if its id is not among those that applied before, and a writer whose
outcome is unknown learns it by looking its id up ([LOG.md][LOG], "The committed set and GC").
Every id is a UUIDv7, which leads with its timestamp, so the set is kept as blocks on a grid over
the ids' timestamps, its newest ids inline in the checkpoint and its older ones in pages
([COMMITTED_PAGING.md][PAGING]). Two marks divide it: the floor F, at or below which replay applies
no record, and the horizon H, at or below which the set no longer knows.

## At a glance

| | |
|---|---|
| In | `LogCheckpoint.committed`; each page an object in the log's page store, named `<level>-<index>-<digest hex>` (`AtomicFileLog`: under `<location>.committed/`) |
| Changed by | replay: each record that applies adds its id; a [`PageOut`](LogRecord.md#pageout) seals the oldest block into a page and raises the floor; an [`AdvanceHorizon`](LogRecord.md#advancehorizon) drops pages and ids and raises the horizon |
| Read by | replay, which admits a record only if its id is above the floor and not in the set ([`CommittedSet#mayApply`][CommittedSet]); a writer's lookup of its own id ([`CommittedSet#contains`][CommittedSet], [`LogRuntime#committed`][LogRuntime]) |
| Fails the read | a block or page reference cut short; blocks out of order or overlapping; a block's node out of range, a block with no entry, an entry outside its block; a floor below the horizon; pages out of order or outside (horizon, floor]. A page whose reader version, log id, node or digest is not the reference's fails the lookup that reads it |

### Fields

<!-- generated: fields CommittedTransactions -->

|   # | Field                          | Type                      | log.proto says                                                                                                                                                                                                                                                                               |
| --: | ------------------------------ | ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   3 | `highest_dropped_timestamp_ms` | fixed64                   | GC horizon H: the largest timestamp_ms of any UUIDv7 that has been dropped from this set by a GC record. 0 (absent) means no GC has happened yet. Queries for UUIDs whose timestamp_ms <= this value are UNKNOWN: the entry may have been committed and aged out, or it may never have been. |
|   4 | `floor_ms`                     | fixed64                   | The floor F, at or above H: replay applies no record whose id's timestamp_ms is at or below it, so it never needs a page. Absent when it equals H.                                                                                                                                           |
|   5 | `pages`                        | repeated CommittedPageRef | The pages that hold the ids in (H, F], oldest first: page i holds the ids in (top of page i - 1, top of page i], every one that applied there.                                                                                                                                               |
|   6 | `blocks`                       | repeated CommittedBlock   | The blocks, oldest first: the ids above F.                                                                                                                                                                                                                                                   |

<!-- end generated -->

<!-- generated: fields CommittedBlock -->

|   # | Field            | Type   | log.proto says                                                                                                                                                                                                                                                                                            |
| --: | ---------------- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `level`          | uint32 |                                                                                                                                                                                                                                                                                                           |
|   2 | `index`          | uint64 |                                                                                                                                                                                                                                                                                                           |
|   3 | `packed_entries` | bytes  | Per entry, newest first, back-to-back: varint delta_ms -- gap from the entry before; the first's from the node's top, (index + 1) * 2^level - 1 10 bytes -- 12 bits rand_a + 62 bits rand_b + 6 bits zero pad The decoder reconstructs each UUID by reapplying the version (0x7) and variant (0b10) bits. |

<!-- end generated -->

<!-- generated: fields CommittedPageRef -->

|   # | Field              | Type    | log.proto says                                                                                                                     |
| --: | ------------------ | ------- | ---------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `level`            | uint32  | The sealed block's node; its top, (index + 1) * 2^level - 1, is the floor the page raised.                                         |
|   2 | `index`            | uint64  |                                                                                                                                    |
|   3 | `count`            | uint32  | The ids the page holds.                                                                                                            |
|   4 | `max_timestamp_ms` | fixed64 | Its newest id's timestamp_ms: the horizon when GC drops the page. No id above it and at or below the top applied.                  |
|   5 | `digest`           | bytes   | The first 16 bytes of the SHA-256 of the sealed block's CommittedBlock message (node and entries), as CommittedSetCodec writes it. |

<!-- end generated -->

<!-- generated: fields CommittedPage -->

|   # | Field                | Type   | log.proto says                                                        |
| --: | -------------------- | ------ | --------------------------------------------------------------------- |
|   1 | `min_reader_version` | int32  | The envelope reader version the page needs, as a checkpoint's.        |
|   2 | `log_id`             | bytes  | The log's id: a reader checks it, the node and the digest.            |
|   3 | `level`              | uint32 | The sealed block's node.                                              |
|   4 | `index`              | uint64 |                                                                       |
|   5 | `packed_entries`     | bytes  | The block's packed entries, verbatim (CommittedBlock.packed_entries). |

<!-- end generated -->

[`CommittedSet`][CommittedSet] writes the horizon when it is past 0, the floor when it is past the
horizon, then the page references and the blocks, oldest first. A page's body is written once, by
the compactor that seals its block ([`LogEnvelope#encodePage`][LogEnvelope]).

### Example

The example log's set ([LogCheckpoint](LogCheckpoint.md#example)), after its compaction paged out
the oldest block. The suites cut blocks at 4 ids (`intentlog.committed.block.ids`), so a few ids
show the paging; a log in production cuts them at 2^16. No GC has run, so the horizon is absent.

<!-- generated: dump log-checkpoint CommittedTransactions -->

```
offset  bytes                      field                               value
     0  21 ff af da 76 9b 01 00 …  CommittedTransactions.floor_ms = 4  1767225602047
     9  2a 25                      CommittedTransactions.pages = 5     CommittedPageRef, 37 bytes
    11  08 0c                        level = 1                         12
    13  10 aa db dd cd 01            index = 2                         431451562
    19  18 03                        count = 3                         3
    21  21 d0 af da 76 9b 01 00 …    max_timestamp_ms = 4              1767225602000
    30  2a 10 aa 25 ae 9f 68 2e …    digest = 5                        16 bytes
    48  32 39                      CommittedTransactions.blocks = 6    CommittedBlock, 57 bytes
    50  08 0e                        level = 1                         14
    52  10 ea b6 b7 33               index = 2                         107862890
    57  1a 30 8f 01 25 a6 c9 39 …    packed_entries = 3                48 bytes
   107  32 39                      CommittedTransactions.blocks = 6    CommittedBlock, 57 bytes
   109  08 0e                        level = 1                         14
   111  10 eb b6 b7 33               index = 2                         107862891
   116  1a 30 ef 61 ac 8b 79 5e …    packed_entries = 3                48 bytes
```

166 bytes. [Open in the explorer](../../format-explorer/index.html#build=CommittedTransactions:21ffafda769b0100002a25080c10aadbddcd01180321d0afda769b0100002a10aa25ae9f682e226c3b1935fb29d248c83239080e10eab6b7331a308f0125a6c93971c039fd4840e807266123fd15477982b180e8074a1065ae3652b9a48680e807abe6d488a83f990574003239080e10ebb6b7331a30ef61ac8b795e04fe5670fcc0e80729cae371f2269f418900e8076f3a978a0aac51d9aa80e807f84f1c75cd2d19f75640)

<!-- end generated -->

The page that compaction put before its `PageOut`:

<!-- generated: dump committed-page CommittedPage -->

```
offset  bytes                      field                                 value
     0  08 02                      CommittedPage.min_reader_version = 1  2
     2  12 10 01 9b 7a 18 c8 00 …  CommittedPage.log_id = 2              16 bytes
    20  18 0c                      CommittedPage.level = 3               12
    22  20 aa db dd cd 01          CommittedPage.index = 4               431451562
    28  2a 23 2f cd c1 06 44 8d …  CommittedPage.packed_entries = 5      35 bytes
```

65 bytes. [Open in the explorer](../../format-explorer/index.html#build=CommittedPage:08021210019b7a18c8007a3c9e516b2f0d4c8a17180c20aadbddcd012a232fcdc106448da6cec99e40e807e0ea6fd1ab32635612c0e80774969388535dac7c6f00)

<!-- end generated -->

### Code

| | |
|---|---|
| The set | [`CommittedSet`][CommittedSet], [`CommittedSetCodec`][CommittedSetCodec] (the whole-set reference) |
| Pages | [`CommittedSet#sealable`][CommittedSet], [`CommittedSet#pagedOut`][CommittedSet], [`LogEnvelope#encodePage`][LogEnvelope], [`LogEnvelope#decodePage`][LogEnvelope], [`PageStore`][PageStore] |
| Tests | [`TestCommittedSetBlocks`][TestCommittedSetBlocks], [`TestSharedLogPaging`][TestSharedLogPaging], [`TestAtomicFileLogPaging`][TestAtomicFileLogPaging] |

## Full description

### The floor and the horizon

| Ids | Where they are | Replay | A lookup |
|---|---|---|---|
| above the floor F | the blocks, in the checkpoint | applies a record whose id the set does not hold | exact, in memory |
| in (H, F] | pages the checkpoint names | applies none, without looking | exact, by reading the page |
| at or below the horizon H | nowhere | applies none | unknown |

Replay never reads a page: it admits only ids above the floor. A record at or below it is a copy of
one that already applied, or a commit slower than the admission window (`fileio.catalog.committed.admission.ms`),
which its writer retries with a new id. A writer whose own id is in (H, F] reads the page: its
record applied if and only if the page holds the id. Only a GC record moves the horizon, and only a
`PageOut` the floor, so every checkpoint is the replay of the log before it, whatever clock its
compactor had.

### Blocks

A node (k, a) is the span of milliseconds [a · 2^k, (a + 1) · 2^k). The blocks are the largest
nodes holding at most N ids, among those holding any; a millisecond is a block however many ids
it holds. They are a function of the ids alone, whatever order replay added them in, so every
replica at a position writes the same bytes. A block's entries come newest first: each entry is
its timestamp's gap from the one before as a varint (the first's from the node's top), then its 10
bytes of random material, the UUIDv7's version and variant bits left out. For commit traffic,
which clusters, that is about 30% smaller than the ids whole.

### Pages

A compaction seals the oldest blocks older than the admission window, while the inline set is
larger than the page threshold (`fileio.catalog.committed.page.threshold`): for each, it puts the
page, then sends a [`PageOut`](LogRecord.md#pageout), which raises the floor to the block's top. A
page's name is its node and the digest of its block, so every compactor that seals the block puts
the same bytes under the same name, and the page never changes. A `PageOut` that lands after the
block changed (a late id in it, a GC, another `PageOut`) changes nothing, and its page is an
orphan. A GC drops the pages it passes, which the compactor whose checkpoint drops them deletes;
`LogRuntime#sweep` deletes the orphans.

[logproto]: ../../../intentlog-core/src/main/proto/log.proto
[LOG]: ../../LOG.md
[PAGING]: ../../COMMITTED_PAGING.md
[CommittedSet]: ../../../intentlog-core/src/main/java/org/intentlog/CommittedSet.java
[CommittedSetCodec]: ../../../intentlog-core/src/main/java/org/intentlog/wire/CommittedSetCodec.java
[LogEnvelope]: ../../../intentlog-core/src/main/java/org/intentlog/wire/LogEnvelope.java
[LogRuntime]: ../../../intentlog-core/src/main/java/org/intentlog/LogRuntime.java
[PageStore]: ../../../intentlog-core/src/main/java/org/intentlog/PageStore.java
[TestCommittedSetBlocks]: ../../../intentlog-core/src/test/java/org/intentlog/TestCommittedSetBlocks.java
[TestSharedLogPaging]: ../../../intentlog-memory/src/test/java/org/intentlog/memory/TestSharedLogPaging.java
[TestAtomicFileLogPaging]: ../../../intentlog-fileio/src/test/java/org/intentlog/fileio/TestAtomicFileLogPaging.java
