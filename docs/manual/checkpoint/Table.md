# Table

**A pointer table's row** · `message Table` in [catalog.proto][proto] · in `Checkpoint.tables` ·
the location of its current metadata file, its version, and its conflict encoding's state

A table kept in metadata files, as any Iceberg catalog keeps one: the catalog holds the location
of its current metadata file, and Iceberg reads the rest from there. Replay never reads the file.
An inline table, whose metadata the catalog holds, is an [InlineTable](InlineTable.md) row
instead; no table is both.

## At a glance

| | |
|---|---|
| In | `Checkpoint.tables`, by id |
| Changed by | [CreateTable](../records/CreateTable.md) (adds it at version 1); [UpdateTableLocation](../records/UpdateTableLocation.md) (a new metadata file; an inline table that moves to one becomes this row); [RenameTable](../records/RenameTable.md); [DropTable](../records/DropTable.md) (removes it); a full [UpdateTableInline](../records/UpdateTableInline.md) brings it back inline, as an InlineTable row |
| Read by | every record on the table, by its version or by its encoding's [stamps](../conflict/stamps.md): [UpdateTableLocation](../records/UpdateTableLocation.md), [ReadTable](../records/ReadTable.md), [RenameTable](../records/RenameTable.md), [DropTable](../records/DropTable.md) |
| Fails the read | rows not by ascending id; an id also an inline table's, or not below `next_table_id`; a namespace that does not come before it; a name its namespace holds already; a negative version; a `conflict_state` its encoding cannot decode |

### Fields

<!-- generated: fields Table -->

|   # | Field               | Type   | catalog.proto says                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| --: | ------------------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `id`                | int32  |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
|   2 | `version`           | int32  |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
|   3 | `namespace_id`      | int32  |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
|   4 | `name`              | string |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
|   5 | `metadata_location` | string |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
|   6 | `conflict_state`    | bytes  | The conflict encoding's state of the table, in the encoding's own layout; absent while it has none (a table it has not observed, an encoding that keeps none, or every stamp 0). Under the concern encodings (all but lamport) it is stamps, each the version of the table at which something last changed, as one packed field: repeated uint32 stamps = 1; // a tag, a length, then a varint each An encoding keeps only the stamps its witnesses read (ConcernStamps.Layout), in this order: 1. its concerns: under lamport-minus-properties one, anything other than properties; under the others properties, schema, partition specs, sort orders, the table itself, snapshot removal; 2. under all but lamport-minus-properties, for each kind of change to a ref (advanced, reset, dropped manifests), each of its ConflictEncoding.ref_buckets' (a ref's name hashed); 3. for each kind of change to the files of a partition it keeps (delete files added under blind-append and partition-vector, then data files added and data files removed under partition-vector), each of its ConflictEncoding.partition_buckets' (a partition's spec and values hashed). At the default 16 ref and 64 partition buckets that is 1 stamp under lamport-minus-properties, 54 under concern-vector and manifest-window, 118 under blind-append, 246 under partition-vector. |

<!-- end generated -->

ProtoCodec writes the first five fields always, and `conflict_state` when the encoding keeps a
state for the table that is not empty.

### Example

Pointer table `ns.p` of the example catalog ([Checkpoint](Checkpoint.md#example)), as its create
left it. Its `conflict_state` is absent, as it is while the encoding keeps no state for a table:
one it has not observed, or one whose every stamp is 0.

<!-- generated: dump catalog Table -->

```
offset  bytes                      field                              value
     0  08 02                      Table.id = 1                       2
     2  10 01                      Table.version = 2                  1
     4  18 01                      Table.namespace_id = 3             1
     6  22 01 70                   Table.name = 4                     "p"
     9  2a 2c 6d 65 6d 3a 2f 2f …  Table.metadata_location = 5        "mem:///w/ns/p/metadata/00000-p.metadata.json"
```

55 bytes. [Open in the explorer](../../format-explorer/index.html#build=Table:0802100118012201702a2c6d656d3a2f2f2f772f6e732f702f6d657461646174612f30303030302d702e6d657461646174612e6a736f6e)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeTable`][ProtoCodec], [`ProtoCodec#decodeTable`][ProtoCodec] |
| Its stamps | [`ConcernStamps`][ConcernStamps] |
| Tests | [`TestProtoActions`][TestProtoActions], [`TestProtoCatalogFormat`][TestProtoCatalogFormat] |

## Full description

### The metadata file

`metadata_location` is the table's current metadata file, the one Iceberg's commit wrote; a
commit's [UpdateTableLocation](../records/UpdateTableLocation.md) names the next. The catalog
never reads it to replay: a pointer table's commits conflict on its version (or, under the
encodings beyond `lamport`, on a whole-table stamp: a metadata file is opaque to them).

### The conflict state

`conflict_state` is the encoding's state of the table, in the encoding's own layout: under every
encoding but `lamport`, stamps, each the table version at which something the encoding watches
last changed, as one packed field. Its layout and the stamps each encoding keeps are on their own
page: [conflict_state](../conflict/stamps.md). The encoding decodes it once the checkpoint's
encoding is read, which may come after the table's row.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[ConcernStamps]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernStamps.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestProtoCatalogFormat]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoCatalogFormat.java
