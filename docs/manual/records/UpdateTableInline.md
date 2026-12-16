# UpdateTableInline

**Action 9** · `message UpdateTableInline` in [catalog.proto][proto] · judged by the
[conflict encoding](../conflict/README.md) · writes [stamps](../conflict/stamps.md)

A commit to a table the catalog keeps inline: a delta against the version the writer read, the
table's metadata whole (or its head), or a metadata file's location that moves the table out of
the catalog. Every commit to an inline table through Iceberg's API is one of these.

## At a glance

|               |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Written by    | a commit to an inline table through Iceberg's API ([`LogCatalog.FileIOTableOperations`][LogCatalog]), and a catalog transaction's ([`CatalogMutation#updateTableInlineDelta`][CatalogMutation], [`CatalogMutation#updateTableInline`][CatalogMutation])                                                                                                                                                                                                                                 |
| Payload       | one of `delta` (a [TableMetadataDelta][SPEC_TM]) or `full_metadata` (encoded by `full_metadata_codec`); none fails the read. A table moving to a metadata file (an eviction) is an `UpdateTableLocation` (Action 7)                                                                                                                                                                                                                                                                     |
| Applies where | the table exists, and is at `version`; or a later version where the encoding admits the record's witness and its delta merges there (an unpinned delta only)                                                                                                                                                                                                                                                                                                                            |
| Changes       | the table's metadata, its manifest lists, its sealed blocks; its version becomes the version where the record lands, plus one; the encoding's [stamps](../conflict/stamps.md) at that version                                                                                                                                                                                                                                                                                           |
| Rejections    | `table: gone`, `sealed: …`, the encoding's (`whole: …`, `concern: …`, `ref: …`, `partition: …`, `window: …`), `merge: …`, `pool: restates a pooled manifest`, `import: …`; a version past the table's, a head-only update of a pointer table, a delta on the version its writer read of a pointer table, a new schema or spec numbered at or below the table's last assigned id or a lowered one, and a delta naming what the table lacks on the version its writer read, fail the read |

### Fields

<!-- generated: fields UpdateTableInline -->

|   # | Field                  | Type                                | catalog.proto says                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| --: | ---------------------- | ----------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `id`                   | int32                               |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
|   2 | `version`              | int32                               | must match current                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|   3 | `delta`                | TableMetadataDelta, oneof `payload` | structured metadata changes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
|   4 | `full_metadata`        | bytes, oneof `payload`              | encoded TableMetadata; see full_metadata_codec                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
|   6 | `full_metadata_codec`  | InlineMetadataCodec                 | Codec for `full_metadata`, which writers send with it alone. A codec the reader does not know fails the read.                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
|   7 | `ml_delta`             | TableMetadataDelta                  | Optional, with full_metadata only: manifest updates for the lists of the inline-ML snapshots the commit adds, and of any inline snapshot the table holds no list for, so they land with the metadata.                                                                                                                                                                                                                                                                                                                                                                 |
|  10 | `head_only`            | bool                                | With full_metadata on an inline table: full_metadata holds the table's head with only the snapshots the version it read lacks, and the ones its refs target. Replay keeps that version's other snapshots, minus removed_snapshot_ids, in their order, and appends the new ones (SNAPSHOT_PAGING.md, "Native replay"), never building the whole table from the record. Absent, full_metadata holds the whole table (as on a pointer table returning to inline storage), which replaces the table's. Set on a pointer table, it fails the read.                         |
|   9 | `removed_snapshot_ids` | repeated int64 (packed)             | With head_only: the ids of the snapshots of the version the update read that it drops.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
|   8 | `pinned`               | bool                                | True when the update applies only on the version it names, whatever the catalog's conflict encoding: an update Iceberg commits once (a schema or spec update, a ref change through manageSnapshots), or a catalog transaction's update that is not an inline delta, which must find the table at the version the transaction first read (errata D12). A transaction's inline delta is judged by the encoding, as a commit's. Absent: a delta may apply on a later version if the encoding admits it there, finalized where it lands (SPEC_TM.md "Late-bound fields"). |
|  11 | `brought_back`         | repeated BroughtBack                | Sealed snapshots it brings back inline first, each with its proof                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
|  12 | `imported_blocks`      | repeated SealedBlock                | With full_metadata on a pointer table (re-inlining), the blocks of its history its writer put as import pages before sending it: replay installs them as sealed, on the writer's word, and reads no page (SNAPSHOT_PAGING.md, "Re-inlining")                                                                                                                                                                                                                                                                                                                          |

<!-- end generated -->

ProtoCodec writes `id`, `version` and the payload's field, then the payload's companions
(`full_metadata_codec`, `ml_delta`, `head_only`, `removed_snapshot_ids` with `full_metadata`),
`pinned` when true, and `brought_back` and `imported_blocks` when there are any.

### Verify

```
verify(u, S)                          u: the UpdateTableInline, S: the state where its record lands
  if u has neither delta nor full_metadata:
                                        fail the read                 no writer sends one
  if u.version < 0:                     fail the read                 no writer reads one
  t := S.tables[u.id]
  if t is none:                         reject "table: gone"
  if t.version < u.version:             fail the read                 no writer reads one ahead
  for each b in u.brought_back, in order:
    if b's proof fails against t's sealed block:
                                        reject "sealed: no proof of snapshot …"
    if b's list names a manifest with another entry than t's pool, or than the list of a snapshot
       u brings back before b:          reject "sealed: snapshot … restates …"
  if u needs a sealed snapshot it does not bring back:
                                        reject "sealed: …"
  if t.version ≠ u.version, u.delta adds snapshots, and since its base the sealing line crossed
     the block after its base's last sequence number, or its parent's:
                                        reject "sealed: …"     whatever came back inline since
  if u.delta, t is inline and t.version = u.version:   t is as its writer read it
    if u.delta names what t lacks:      fail the read                 a writer names what it read
  W := witness(u, t)                        by payload and encoding (Conflict)
  if W fails on t:                      reject its reason     "whole: …", "concern: …", "ref: …", …
  if t.version ≠ u.version:                 it lands past the version its writer read
    if u.pinned:                        reject "merge: pinned"
    if t is a pointer table:            reject "merge: a pointer table"
    if u.delta cannot merge onto t:     reject "merge: " + why
    if u.delta moves a branch to new snapshots built on a parent behind the sealing line at its
       base, which is not that branch's head in t:
                                        reject "sealed: parent …, behind the sealing line at its base"
  if u.head_only and t is a pointer table:
                                        fail the read                 no writer sends one
  if t is inline and u numbers a new schema or spec at or below t's last schema or spec id
     (u.delta's AddSchema and AddPartitionSpec, each raising it; a schema or spec of
     u.full_metadata's head t lacks), or u.full_metadata's head has a lower last schema or spec id
     than t, or one below its own highest:
                                        fail the read                 no writer renumbers
  if u's manifest updates add a manifest with another entry than t's pool, a list u brings back,
     or another of its updates gives it:
                                        reject "pool: restates a pooled manifest"
  if an imported block fails its check: reject "import: …"
  admit
```

Replay decodes `delta` where it judges or applies it. A delta that does not decode is not
rejected: it fails the read, naming the record ([LOG.md](../../LOG.md#replay)).

### Apply

```
apply(u, S)
  bring back u.brought_back's snapshots, each checked by its proof
  next := S.tables[u.id].version + 1
  delta:              apply u.delta to t's fields, its late-bound fields finalized at next
  full_metadata:      head_only: t's head := u's, keeping t's snapshots but removed_snapshot_ids
                      otherwise: t := u.full_metadata
                      apply ml_delta's lists; drop the lists of snapshots t no longer has;
                      install imported_blocks as sealed
  seal the blocks of snapshots t's last sequence number has passed       (snapshot paging)
  t.version := next
  the encoding observes the change, stamping what it changed at next     (Conflict)
```

### Example

A property set (`retention` = `7d`), staged as a delta on `ns.t` (id 1) at version 4, versioned
(`set_properties`):

<!-- generated: dump property-delta -->

```
offset  bytes                      field                              value
     0  4a 22                      Action.update_table_inline = 9     UpdateTableInline, 34 bytes
     2  08 01                        id = 1                           1
     4  10 04                        version = 2                      4
     6  1a 1c                        delta = 3                        TableMetadataDelta, 28 bytes
     8  10 80 d0 ea b6 b7 33           last_updated_ms = 2            1767225600000
    15  0a 13                          updates = 1                    TableMetadataUpdate, 19 bytes
    17  52 11                            set_properties = 10          SetTableProperties, 17 bytes
    19  0a 0f 0a 09 72 65 74 65 …          updated = 1                "retention": "7d"
```

36 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:4a22080110041a1c1080d0eab6b7330a1352110a0f0a09726574656e74696f6e12023764)

<!-- end generated -->

### Code

|                 |                                                                                                                                                                                                                                                                                                                |
| --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Encode, decode  | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeUpdateTableInline`][ProtoCodec], the delta: [`InlineDeltaCodec#computeDelta`][InlineDeltaCodec]                                                                                                                                                    |
| Verify, explain | [`ProtoCodec.UpdateTableInlineAction#verify`][ProtoCodec], [`ProtoCodec.UpdateTableInlineAction#explain`][ProtoCodec], [`ProtoCodec.UpdateTableInlineAction#checkResolved`][ProtoCodec], [`Landing#unresolved`][Landing], [`ConflictEncodings#rejection`][ConflictEncodings], [`Landing#unmergeable`][Landing] |
| Apply           | [`ProtoCodec.UpdateTableInlineAction#apply`][ProtoCodec], [`NativeDelta#apply`][NativeDelta], [`ConflictEncodings#observe`][ConflictEncodings]                                                                                                                                                                 |
| Staged by       | [`CatalogMutation#updateTableInlineDelta`][CatalogMutation], [`CatalogMutation#pin`][CatalogMutation]                                                                                                                                                                                                          |
| Tests           | [`TestRebaseProperties`][TestRebaseProperties], [`TestConflictMatrix`][TestConflictMatrix], [`TestInlineDeltaProperties`][TestInlineDeltaProperties], [`TestConflictAttribution`][TestConflictAttribution]                                                                                                     |

## Full description

### Payloads

- **`delta`**: what the commit changed, against the version its writer read: snapshots added and
  removed, refs moved, schemas, specs, sort orders, properties, statistics, and each new
  snapshot's manifest list as changes to its parent's
  ([TableMetadataDelta](../messages/TableMetadataDelta.md)). A writer sends a delta whenever
  the change fits the update size (`fileio.catalog.inline.max.update.size`).
- **`full_metadata`**: the table's metadata, in the codec `full_metadata_codec` names. On an
  inline table it is the head only (`head_only`): the snapshots the version read lacks, and those
  its refs target, with `removed_snapshot_ids` naming the snapshots of that version it drops.
  Whole, it is a pointer table returning inline, which replaces what the catalog had.

Field 5 is reserved: the payload had a third case, a metadata location, which no writer sent. A
writer evicts a table, when an update is larger than the update size, with an
`UpdateTableLocation` (Action 7).

### Landing past the version read

An update applies on the version its writer read. It may also apply on a later one, if it is a
delta, not `pinned`, and the catalog's [conflict encoding](../conflict/README.md) admits its
witness there; replay then merges it onto the commits that landed first, as Iceberg's retry
would have, and finalizes its late-bound fields there (sequence numbers, row ids, snapshot
parents: [SPEC_TM.md][SPEC_TM] "Late-bound fields"). A writer pins an update Iceberg commits once
(a schema or spec change, a ref change through `manageSnapshots`), and a catalog transaction pins
its update of a table that is not an inline delta. A transaction's inline delta is judged as a
commit's is ([in a catalog transaction](../conflict/encodings.md#in-a-catalog-transaction)).

A change of properties alone goes in its writer's form (`fileio.catalog.property.merge`;
[SPEC.md][SPEC] "Property Changes"). Versioned, the default, it reads the table's properties
(`set_properties`), as any delta that changes them with more does: under the encodings that keep
them apart, another property change since rejects it, and under `lamport-minus-properties`,
which keeps no stamp of properties, any change does. What replay decides for the property set
above when another writer's change lands first (each cell is a real replay):

<!-- generated: judge property-delta -->

| Lands first                        | `lamport`        | `lamport-minus-properties`  | `concern-vector`      | `blind-append`        | `partition-vector`    | `manifest-window`     |
| ---------------------------------- | ---------------- | --------------------------- | --------------------- | --------------------- | --------------------- | --------------------- |
| nothing                            | ✓                | ✓                           | ✓                     | ✓                     | ✓                     | ✓                     |
| a property set                     | `whole: lamport` | `whole: touches properties` | `concern: properties` | `concern: properties` | `concern: properties` | `concern: properties` |
| an append to main in `books`       | `whole: lamport` | `whole: touches properties` | ✓                     | ✓                     | ✓                     | ✓                     |
| an append to main in `music`       | `whole: lamport` | `whole: touches properties` | ✓                     | ✓                     | ✓                     | ✓                     |
| an append to branch `b` in `books` | `whole: lamport` | `whole: touches properties` | ✓                     | ✓                     | ✓                     | ✓                     |
| an expiry of main's first snapshot | `whole: lamport` | `whole: touches properties` | ✓                     | ✓                     | ✓                     | ✓                     |
| main rolled back                   | `whole: lamport` | `whole: touches properties` | ✓                     | ✓                     | ✓                     | ✓                     |
| a column renamed                   | `whole: lamport` | `whole: touches properties` | ✓                     | ✓                     | ✓                     | ✓                     |

<!-- end generated -->

By key (`merged_properties`, only in a delta of properties alone), it reads the table itself (a
rename, a move between pointer and inline storage, a location or format change), and the schema
if it sets a column's metrics mode, so another property change since, of any key, leaves it
alone: its keys apply after it, in log order. The same set by key:

<!-- generated: dump property-delta-by-key -->

```
offset  bytes                      field                              value
     0  4a 23                      Action.update_table_inline = 9     UpdateTableInline, 35 bytes
     2  08 01                        id = 1                           1
     4  10 04                        version = 2                      4
     6  1a 1d                        delta = 3                        TableMetadataDelta, 29 bytes
     8  10 80 d0 ea b6 b7 33           last_updated_ms = 2            1767225600000
    15  0a 14                          updates = 1                    TableMetadataUpdate, 20 bytes
    17  aa 01 11                         merged_properties = 21       SetTableProperties, 17 bytes
    20  0a 0f 0a 09 72 65 74 65 …          updated = 1                "retention": "7d"
```

37 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:4a23080110041a1d1080d0eab6b7330a14aa01110a0f0a09726574656e74696f6e12023764)

<!-- end generated -->

<!-- generated: judge property-delta-by-key -->

| Lands first                        | `lamport`        | `lamport-minus-properties`       | `concern-vector` | `blind-append` | `partition-vector` | `manifest-window` |
| ---------------------------------- | ---------------- | -------------------------------- | ---------------- | -------------- | ------------------ | ----------------- |
| nothing                            | ✓                | ✓                                | ✓                | ✓              | ✓                  | ✓                 |
| a property set                     | `whole: lamport` | ✓                                | ✓                | ✓              | ✓                  | ✓                 |
| an append to main in `books`       | `whole: lamport` | `concern: other than properties` | ✓                | ✓              | ✓                  | ✓                 |
| an append to main in `music`       | `whole: lamport` | `concern: other than properties` | ✓                | ✓              | ✓                  | ✓                 |
| an append to branch `b` in `books` | `whole: lamport` | `concern: other than properties` | ✓                | ✓              | ✓                  | ✓                 |
| an expiry of main's first snapshot | `whole: lamport` | `concern: other than properties` | ✓                | ✓              | ✓                  | ✓                 |
| main rolled back                   | `whole: lamport` | `concern: other than properties` | ✓                | ✓              | ✓                  | ✓                 |
| a column renamed                   | `whole: lamport` | `concern: other than properties` | ✓                | ✓              | ✓                  | ✓                 |

<!-- end generated -->

### Snapshot paging

`brought_back` and `imported_blocks` carry snapshots the catalog keeps in pages rather than
inline: a ref moved onto a sealed snapshot, or a snapshot added on one, brings it back with a
proof, and a pointer table
returning inline puts its history in import pages first ([SNAPSHOT_PAGING.md][SNAPSHOT_PAGING]).

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[SPEC]: ../../SPEC.md
[SPEC_TM]: ../../SPEC_TM.md
[SNAPSHOT_PAGING]: ../../SNAPSHOT_PAGING.md
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[InlineDeltaCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/InlineDeltaCodec.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[ConflictEncodings]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncodings.java
[Landing]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/Landing.java
[NativeDelta]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/NativeDelta.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestRebaseProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestRebaseProperties.java
[TestConflictMatrix]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestConflictMatrix.java
[TestInlineDeltaProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineDeltaProperties.java
[TestConflictAttribution]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestConflictAttribution.java
