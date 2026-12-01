# SetSnapshotPaging

**Action 13** · `message SetSnapshotPaging` in [catalog.proto][proto] · judged by an empty
catalog · fixes how replay pages old snapshots

Sets the catalog's snapshot paging: the blocks of sequence numbers replay seals an inline table's
old snapshots in, and how far behind the table's last a block seals
([SNAPSHOT_PAGING.md](../../SNAPSHOT_PAGING.md#blocks)). Sealing is a function of the state that
every replica computes at the same record, so the grid is fixed for the catalog's life: like a
[SetConflictEncoding](SetConflictEncoding.md), the record applies only to a catalog that has no
paging and has never had a table.

## At a glance

| | |
|---|---|
| Written by | the writer that creates the catalog ([`CatalogLog#bootstrap`][CatalogLog], from [`LogCatalog#initialize`][LogCatalog]), after the SetConflictEncoding in its first record: `fileio.catalog.snapshot.block` (default 256) and `fileio.catalog.snapshot.window` (default 1,024); none with a block of 0, or on a log without a page store |
| Applies where | the paging is well formed (a block above 0), and the catalog has no paging and has never had a table |
| Changes | sets the catalog's block and window, which its checkpoints keep |
| Rejections | `paging: already set`, `paging: the catalog has had tables`; a block of 0 or less, or a window below 0, fails the read |

### Fields

<!-- generated: fields SetSnapshotPaging -->

|   # | Field    | Type           | catalog.proto says |
| --: | -------- | -------------- | ------------------ |
|   1 | `paging` | SnapshotPaging |                    |

<!-- end generated -->

<!-- generated: fields SnapshotPaging -->

|   # | Field    | Type   | catalog.proto says |
| --: | -------- | ------ | ------------------ |
|   1 | `block`  | uint32 |                    |
|   2 | `window` | uint32 |                    |

<!-- end generated -->

ProtoCodec writes both fields of `SnapshotPaging` always.

### Verify

```
verify(p, S)                          p: the SetSnapshotPaging, S: the state where its record lands
  if p.paging.block ≤ 0 or p.paging.window < 0:
                                       fail the read                 no writer sends one
  if S has paging (a block above 0):   reject "paging: already set"
  if S has had a table:                reject "paging: the catalog has had tables"
                                       its next table id is not 1: ids are never reused
  admit
```

`block` and `window` are unsigned on the wire and read into a Java `int`, where a value of 2^31
or more is negative, and fails the read, as a block of 0 does: a reader of wider ints would page
by it.

### Apply

```
apply(p, S)
  S.paging := (p.paging.block, p.paging.window)
```

From the next record on, replay seals block k of an inline table, the snapshots with sequence
numbers in [k·block, (k+1)·block), once the table's last sequence number reaches
(k+1)·block + window.

### Example

The first record's paging at the defaults:

<!-- generated: dump set-paging -->

```
offset  bytes                      field                              value
     0  6a 08                      Action.set_snapshot_paging = 13    SetSnapshotPaging, 8 bytes
     2  0a 06                        paging = 1                       SnapshotPaging, 6 bytes
     4  08 80 02                       block = 1                      256
     7  10 80 08                       window = 2                     1024
```

10 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:6a080a06088002108008)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeSetSnapshotPaging`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.SetSnapshotPagingAction#verify`][ProtoCodec], [`ProtoCodec.SetSnapshotPagingAction#explain`][ProtoCodec], [`ProtoCodec.SetSnapshotPagingAction#apply`][ProtoCodec], [`CatalogState.Builder#setSnapshotPaging`][CatalogState] |
| Staged by | [`CatalogLog#bootstrap`][CatalogLog] |
| Tests | [`TestProtoActions.Explanations`][TestProtoActions], [`TestSnapshotPaging`][TestSnapshotPaging] |

## Full description

### Paging, once

A catalog pages from its first record or never. Paging is not tied to the encoding: a catalog
whose first record set an encoding and no paging may still take a SetSnapshotPaging until it has
a table. What replay decides when another writer's change lands first:

<!-- generated: judge set-paging nothing first-record first-record-paged table-first -->

| Lands first                                            | Verdict                              |
| ------------------------------------------------------ | ------------------------------------ |
| nothing                                                | ✓                                    |
| another writer's first record: `lamport`, no paging    | ✓                                    |
| another writer's first record: `lamport`, paging 16/64 | `paging: already set`                |
| a table created, with no first record before it        | `paging: the catalog has had tables` |

<!-- end generated -->

A writer that opens a catalog that exists pages as its log says, whatever its own properties:
the block and window are the catalog's, read from its checkpoint and first record, not the
writer's. A catalog with no paging keeps every inline table's snapshots in its checkpoint.

### Edge cases

- **No page store.** A log without a page store cannot hold a sealed block's page, so a writer
  that creates a catalog on one sends no SetSnapshotPaging, whatever its properties say.
- **A window of 0.** A block seals as soon as the table's last sequence number passes its end:
  only the block the last sequence number is in, and every ref's target, stay inline.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogLog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogLog.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestSnapshotPaging]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestSnapshotPaging.java
