# The catalog format manual

A reference to the catalog's records, one page each: what a record carries, byte by byte; when
replay applies it and what it changes; an example; and where the code is. The specs of record
stay [catalog.proto][proto] and [log.proto][logproto] for the bytes and [SPEC.md](../SPEC.md),
[SPEC_TM.md](../SPEC_TM.md) and [LOG.md](../LOG.md) for the design; this manual is organized for
looking a record up. Its tables, dumps and verdicts are generated from the code and checked by
the build, so they say what the code does today.

It holds every record, the messages inside a table's commits, the checkpoint's entities, and the
log's envelope; the [conflict
encodings](conflict/README.md), how they decide, with [each encoding](conflict/encodings.md) in
real replays; and one piece of shared state, [conflict_state](conflict/stamps.md).

## Records

| Action | Record | Judged by | Page |
|---:|---|---|---|
| 1 | `CreateNamespace` | its namespace's condition | [CreateNamespace](records/CreateNamespace.md) |
| 2 | `DropNamespace` | the namespace's version (its children's) | [DropNamespace](records/DropNamespace.md) |
| 3 | `SetNamespaceProperty` | the version of the namespace's properties, or (by key) its existence | [SetNamespaceProperty](records/SetNamespaceProperty.md) |
| 4 | `RemoveNamespaceProperty` | the version of the namespace's properties, or (by key) its existence | [RemoveNamespaceProperty](records/RemoveNamespaceProperty.md) |
| 5 | `CreateTable` | its namespace's condition | [CreateTable](records/CreateTable.md) |
| 6 | `DropTable` | the table's version | [DropTable](records/DropTable.md) |
| 7 | `UpdateTableLocation` | the conflict encoding (the version) | [UpdateTableLocation](records/UpdateTableLocation.md) |
| 8 | `ReadTable` | the conflict encoding | [ReadTable](records/ReadTable.md) |
| 9 | `UpdateTableInline` | the conflict encoding | [UpdateTableInline](records/UpdateTableInline.md) |
| 10 | `CreateTableInline` | its namespace's condition | [CreateTableInline](records/CreateTableInline.md) |
| 11 | `RenameTable` | the table's version and its new namespace's condition | [RenameTable](records/RenameTable.md) |
| 12 | `SetConflictEncoding` | an empty catalog | [SetConflictEncoding](records/SetConflictEncoding.md) |
| 13 | `SetSnapshotPaging` | an empty catalog | [SetSnapshotPaging](records/SetSnapshotPaging.md) |
| 14 | `CreateView` | its namespace's condition | [CreateView](records/CreateView.md) |
| 15 | `UpdateView` | the view's version, or (properties by key) its existence | [UpdateView](records/UpdateView.md) |
| 16 | `DropView` | the view's version | [DropView](records/DropView.md) |
| 17 | `RenameView` | the view's version and its new namespace's condition | [RenameView](records/RenameView.md) |

## Messages inside records

A commit to an inline table carries what it changed as a delta of updates, each one of Iceberg's
metadata updates:

| Message | In | Page |
|---|---|---|
| `TableMetadataDelta`, `TableMetadataUpdate` | `UpdateTableInline.delta`, `.ml_delta`; `CreateTableInline.delta` | [TableMetadataDelta](messages/TableMetadataDelta.md) |
| `AddSnapshot`, `CompactSummary` | update 1 | [AddSnapshot](messages/AddSnapshot.md) |
| `CommitFootprint`, `FootprintCheck`, `PartitionScope`, `PartitionTuple`, `PartitionValue` | `AddSnapshot.footprint` | [CommitFootprint](messages/CommitFootprint.md) |
| `AddManifestDelta`, `RemoveManifestDelta`, `ManifestFileEntry`, `PartitionFieldSummaryEntry` | updates 12, 13 | [Manifest updates](messages/ManifestUpdates.md) |
| `SetSnapshotRef`, `RemoveSnapshots`, schemas, specs, sort orders, properties, location, statistics | updates 2-11, 14-19 | [Table updates](messages/TableUpdates.md) |

## The checkpoint

A compaction writes the catalog's state as a checkpoint, each entity a row of it:

| Message | In | Page |
|---|---|---|
| `Checkpoint`, `SnapshotPaging` | `LogCheckpoint.state` | [Checkpoint](checkpoint/Checkpoint.md) |
| `Namespace`, `NamespaceProperty` | `Checkpoint.namespaces`, `.namespace_properties` | [Namespace](checkpoint/Namespace.md) |
| `Table` | `Checkpoint.tables` | [Table](checkpoint/Table.md) |
| `InlineTable`, `SnapshotManifestRefs` | `Checkpoint.inline_tables` | [InlineTable](checkpoint/InlineTable.md) |
| `View` | `Checkpoint.views` | [View](checkpoint/View.md) |
| `SealedBlock`, `SnapshotPage`, `BroughtBack` | `InlineTable.sealed_blocks`, the log's page store, `UpdateTableInline.brought_back` | [Sealed blocks](checkpoint/SealedBlocks.md) |

Their examples are one catalog, built from a writer's records with their times and UUIDs pinned,
so its bytes repeat ([`ManualFixtures#exampleCatalog`][ManualFixtures]).

## The log

The intention log carries the catalog's checkpoint and records in an envelope of its own,
[log.proto][logproto]'s, whatever state machine it replicates:

| Message | In | Page |
|---|---|---|
| `LogCheckpoint` | the log's checkpoint | [LogCheckpoint](log/LogCheckpoint.md) |
| `CommittedTransactions`, `CommittedBlock`, `CommittedPageRef`, `CommittedPage` | `LogCheckpoint.committed`, pages apart from the log | [Committed set](log/CommittedSet.md) |
| `LogRecord`, `AdvanceHorizon`, `PageOut`, `InstallSegment`, `RetiredSegment` | the records after the checkpoint | [LogRecord](log/LogRecord.md) |

Their examples are one log: the example catalog's intentions with fixed ids, replayed, then
compacted once with a block of its committed set paged out
([`ManualFixtures#exampleLog`][ManualFixtures]).

## How a page reads

A record's page opens with one line: its action number, its message in catalog.proto, what
judges it, and what it changes. Then a paragraph says what it is for, and the page has two parts.

**At a glance** is the reference, meant to be read in a minute:

| Section | What it holds |
|---|---|
| (card) | who writes the record, where it applies, what it changes, the reasons replay gives for rejecting it |
| Fields | each field's number, name and type, and its proto's comment on it (catalog.proto's, or log.proto's for the envelope; generated); then how the codec writes them |
| Verify | replay's check of the record on the state where it lands, as pseudo-code |
| Apply | what replay changes when the check passes, as pseudo-code |
| Example | a record a writer staged, dumped field by field (generated), with a link that opens it in the [explorer](../format-explorer/index.html) |
| Code | where each part is implemented and tested (checked) |

**Full description** is the explanation: why the record has the form it has, what replay decides
for it after other writers' changes (each verdict a real replay, generated), and its edge cases.

A message's page has the same parts, its card saying which records carry the message, how
replay applies it, and which of its values fail the read; it has no verdicts of its own, since
replay judges the record. A page of shared state (the stamps a conflict encoding keeps, a
namespace's removals) has the same parts, with its layout in place of fields, and says which
records read and write it.

## Notation

Pseudo-code reads `r` for the record, `S` for the catalog's state where the record lands, and
`S.tables[id]`, `S.namespaces[id]` for its entries. `admit` and `reject "<reason>"` end the
check; a reason is the string replay reports ([reasons](conflict/README.md#rejection-reasons)).
`fail the read` stops replay, naming the record: a value no writer sends and the format gives no
meaning, which replay never decides one way. An operator may skip the record by its id
([LOG.md](../LOG.md#replay)).

A dump lists one field per line: its offset in the record (decimal), its bytes (hex, at most
eight, then `…`), its name and number, indented by nesting, and its value. A nested message's
line shows its tag and length; its fields follow.

A grid shows a table's conflict stamps when a record lands: a row per kind of stamp, a column per
stamp, marking those the record's witness reads and those that changed since its writer read the
table ([reading the figures](conflict/README.md#reading-the-figures)).

### Wire format

Records are protobuf, written by hand ([`ProtoCodec`][ProtoCodec]). A field is a tag, then its
value; the tag is a varint of `number << 3 | wire type`. For the fields numbered below 16 the tag
is one byte:

```
 7   6   5   4   3   2   1   0
+---+---------------+-----------+
| 0 | field number  | wire type |      0x42 = 0 1000 010: field 8, length-delimited
+---+---------------+-----------+
```

| Wire type | Used for | Value |
|---:|---|---|
| 0 | `int32`, `int64`, `bool`, enums, `sint64` | a varint: 7 bits a byte, low first, the high bit set on every byte but the last |
| 1 | `fixed64`: snapshot ids, timestamps of the committed set | 8 bytes, little-endian |
| 2 | strings, bytes, messages, packed numbers | a varint length, then that many bytes |

Two departures from what `protoc` writes, both of which `protoc`'s readers accept: a negative
`int32` (a late-bound id, a version of -1) is the 5-byte varint of its 32-bit two's complement,
not 10 bytes; and the fields of entities and actions are written even when 0 or empty. Only
`AddSnapshot.timestamp_delta_ms` is zigzag (`sint64`). [SPEC.md](../SPEC.md) §"Wire Format
Details" has the rest.

## Generated blocks

A page marks what the code computes, each marker at the start of its line:

```
  <!-- generated: fields ReadTable -->
  …
  <!-- end generated -->
```

The kinds are `fields <message>` (from catalog.proto or log.proto), `dump <example> [<message> [<n>
[<depth>]]]` (a record a writer stages, encoded by `ProtoCodec`; or the nth message of a type it
holds, alone; `catalog`, `page` and `bring-back` dump the example catalog's checkpoint, a sealed
block's page and a record that brings a snapshot back, and `log-checkpoint`, `log-record`,
`page-out`, `advance-horizon` and `committed-page` the example log's; messages nested deeper than
`<depth>` are not expanded),
`judge <example> [<change>…]` (replay's verdicts after other
writers' changes, every one or those named: a column for each conflict encoding; for a record that
binds a name, one for each create condition; for a record judged by an entry's version, one
column; a column that is not an encoding's must be the same under every encoding; and for a
catalog's first record, one column of verdicts on a catalog that has no log yet), `grid
<example> <encoding> <change>` (the stamps the record's witness reads after one change), and
`layout`, `buckets` and `stamps <encoding>` (the conflict encodings' state). An example is a record staged by a `CatalogMutation`, or committed
through Iceberg and the catalog object put back to the version it was staged on, so another
writer's change lands first. Iceberg draws snapshot ids and commit UUIDs at random and stamps
commits with the clock, so the examples' writers take snapshot ids from a seeded sequence, and a
dump pins a delta's time to 2026-01-01, its snapshots' times to the delta's, and its commit UUIDs
to fixed ones, each in place: a dump repeats on every run.
[`ManualFixtures`][ManualFixtures] computes them, and [`TestManual`][TestManual], in every
`mvn test`, fails when a block is stale, a code reference names a class or member its file does
not declare, or a link names a file that does not exist. A block's tables come column-aligned, as
an editor's table formatter writes them, and the check ignores the spacing of a table's cells, so
a page saved from an editor (Obsidian, VS Code) stays current. After a change to the format:

```bash
# From fileio-catalog/
mvn test -pl iceberg-fileio-catalog -Dtest=ManualFixtures -Dmanual.regenerate=true
```

[proto]: ../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[logproto]: ../../intentlog-core/src/main/proto/log.proto
[ProtoCodec]: ../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[ManualFixtures]: ../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/ManualFixtures.java
[TestManual]: ../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestManual.java
