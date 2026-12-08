# Table updates

**Updates 2-11 and 14-19** of a [TableMetadataDelta](TableMetadataDelta.md) · their messages in
[catalog.proto][proto] · each one of Iceberg's metadata updates, applied as the builder applies it

The updates of a table's head and history other than its new snapshots and their lists: refs and
snapshot removals, schemas, partition specs, sort orders, properties, the location, and
statistics. Each is one of Iceberg's `MetadataUpdate`s, and replay applies it as Iceberg's
`TableMetadata.Builder` does, its checks included, natively on the table's fields where the
builder would only read them ([`NativeDelta`][NativeDelta]).

## At a glance

| | |
|---|---|
| Written by | [`InlineDeltaCodec#computeDelta`][InlineDeltaCodec], diffing the metadata the commit makes against the metadata its writer read |
| Applies | as the builder applies the update, in the delta's order |
| On a later version | refs a commit moves to its new snapshots, snapshot removals (an expiry), properties and statistics merge where the encoding admits them; an update that adds, sets or removes a schema, spec or sort order applies only on its base (`merge: …`, [TableMetadataDelta](TableMetadataDelta.md#where-it-cannot-merge)), and writers pin it |
| Fails the read | an update that does not decode, a sort field whose kind, direction or null order is `UNSPECIFIED`, an update the builder refuses where it lands (no writer sends one: its own builder took it, and replay merges a delta past its base only where it can), a new schema or spec whose id is at or below the table's last assigned one (no writer sends one: [below](#schemas)) |

## Refs and snapshots

<!-- generated: fields SetSnapshotRef -->

|   # | Field                   | Type    | catalog.proto says                    |
| --: | ----------------------- | ------- | ------------------------------------- |
|   1 | `ref_name`              | string  |                                       |
|   2 | `snapshot_id`           | fixed64 | absent: the delta's only new snapshot |
|   3 | `ref_type`              | string  |                                       |
|   4 | `min_snapshots_to_keep` | int32   |                                       |
|   5 | `max_snapshot_age_ms`   | int64   |                                       |
|   6 | `max_ref_age_ms`        | int64   |                                       |

<!-- end generated -->

<!-- generated: fields RemoveSnapshots -->

|   # | Field          | Type           | catalog.proto says |
| --: | -------------- | -------------- | ------------------ |
|   1 | `snapshot_ids` | repeated int64 |                    |

<!-- end generated -->

```
apply(r, t)                           r: a SetSnapshotRef
  s := r.snapshot_id, or the delta's only new snapshot if absent
  t.refs[r.ref_name] := {r.ref_type, s, its retention: r's fields, unset where absent}
  if r.ref_name is main:              log main's move in the snapshot log: at s's time if this pass
                                      added s, else at the delta's time (a rollback)

apply(x, t)                           x: a RemoveSnapshots
  remove each snapshot of x.snapshot_ids from t, with its statistics
  once the delta's other updates applied: drop their lists, and pool entries no list names
```

A delta sets each ref it creates or moves, with its retention when set; a ref's removal goes in
full metadata ([sent whole](TableMetadataDelta.md#sent-whole-instead)). An expiry, a delta that
removes snapshots and nothing else, may land on a later version where the encoding admits it
(`fileio.catalog.expiry.merge`): it removes what it chose on its base, none of which a ref there
names.

A tag on main's head, `v1`, as `manageSnapshots` commits it:

<!-- generated: dump tag TableMetadataDelta -->

```
offset  bytes                      field                                             value
     0  10 80 d0 ea b6 b7 33       TableMetadataDelta.last_updated_ms = 2            1767225600000
     7  18 02                      TableMetadataDelta.base_last_sequence_number = 3  2
     9  0a 14                      TableMetadataDelta.updates = 1                    TableMetadataUpdate, 20 bytes
    11  12 12                        set_snapshot_ref = 2                            SetSnapshotRef, 18 bytes
    13  0a 02 76 31                    ref_name = 1                                  "v1"
    17  11 9e 0e 69 bf f0 bc b7 …      snapshot_id = 2                               4014885335013592734
    26  1a 03 74 61 67                 ref_type = 3                                  "tag"
```

31 bytes. [Open in the explorer](../../format-explorer/index.html#build=TableMetadataDelta:1080d0eab6b73318020a1412120a027631119e0e69bff0bcb7371a03746167)

<!-- end generated -->

An expiry of main's first snapshot, its files kept:

<!-- generated: dump expire TableMetadataDelta -->

```
offset  bytes                      field                                             value
     0  10 80 d0 ea b6 b7 33       TableMetadataDelta.last_updated_ms = 2            1767225600000
     7  18 02                      TableMetadataDelta.base_last_sequence_number = 3  2
     9  0a 0c                      TableMetadataDelta.updates = 1                    TableMetadataUpdate, 12 bytes
    11  1a 0a                        remove_snapshots = 3                            RemoveSnapshots, 10 bytes
    13  08 a1 9a d9 8b eb a4 92 …      snapshot_ids = 1                              5681934310416207137
```

23 bytes. [Open in the explorer](../../format-explorer/index.html#build=TableMetadataDelta:1080d0eab6b73318020a0c1a0a08a19ad98beba492ed4e)

<!-- end generated -->

## Schemas

<!-- generated: fields AddSchema -->

|   # | Field            | Type  | catalog.proto says |
| --: | ---------------- | ----- | ------------------ |
|   1 | `schema_id`      | int32 |                    |
|   2 | `last_column_id` | int32 |                    |
|   3 | `schema_json`    | bytes |                    |

<!-- end generated -->

<!-- generated: fields SetCurrentSchema -->

|   # | Field       | Type  | catalog.proto says |
| --: | ----------- | ----- | ------------------ |
|   1 | `schema_id` | int32 |                    |

<!-- end generated -->

<!-- generated: fields RemoveSchemas -->

|   # | Field        | Type           | catalog.proto says |
| --: | ------------ | -------------- | ------------------ |
|   1 | `schema_ids` | repeated int32 |                    |

<!-- end generated -->

```
apply(a, t)                           a: an AddSchema
  if a.schema_id <= t.last_schema_id:             fail the read       no writer renumbers
  t.addSchema(parse(gunzip(a.schema_json)))       the builder numbers it past t.last_schema_id,
                                                   and raises the last column and schema ids
apply(c, t)                           c: a SetCurrentSchema
  t.current_schema := c.schema_id
apply(x, t)                           x: a RemoveSchemas
  remove each schema of x.schema_ids from t       never the current one
```

A schema goes as Iceberg's JSON of it (`SchemaParser`), gzipped. Replay applies neither
`schema_id` nor `last_column_id`: the builder numbers what it adds (an equal schema's id, else one
past the last schema id the table assigned) and raises the last column and schema ids, so a writer
whose commit the builder would number otherwise sends it whole. A delta adds, then sets current,
then removes, since the builder refuses to remove the current schema. `RemoveSchemas` comes from
an expiry that cleans up the schemas no snapshot reaches (`cleanExpiredMetadata`), or from a
replace, and leaves the last schema id where it is.

The table keeps the last schema id it assigned, which no removal lowers, so a schema's id names
it for the table's life: [inline manifest content](../../INLINE_MANIFESTS.md) names the schema its
header was written with by id. An `AddSchema` applies only on the version its writer read (`merge:
…` past it), whose builder numbered it past the last schema id, so one whose `schema_id` is at or
below it fails the read, as does a full update that lowers the counter or adds a schema at or below
it ([UpdateTableInline](../records/UpdateTableInline.md#verify);
[SPEC_TM.md](../../SPEC_TM.md#schema-and-spec-id-counters)).

A column added, `price`, as `updateSchema` commits it:

<!-- generated: dump add-column TableMetadataDelta -->

```
offset  bytes                      field                                             value
     0  10 80 d0 ea b6 b7 33       TableMetadataDelta.last_updated_ms = 2            1767225600000
     7  18 02                      TableMetadataDelta.base_last_sequence_number = 3  2
     9  0a 91 01                   TableMetadataDelta.updates = 1                    TableMetadataUpdate, 145 bytes
    12  22 8e 01                     add_schema = 4                                  AddSchema, 142 bytes
    15  08 01                          schema_id = 1                                 1
    17  10 03                          last_column_id = 2                            3
    19  1a 87 01 1f 8b 08 00 00 …      schema_json = 3                               135 bytes
   157  0a 04                      TableMetadataDelta.updates = 1                    TableMetadataUpdate, 4 bytes
   159  2a 02                        set_current_schema = 5                          SetCurrentSchema, 2 bytes
   161  08 01                          schema_id = 1                                 1
```

163 bytes. [Open in the explorer](../../format-explorer/index.html#build=TableMetadataDelta:1080d0eab6b73318020a9101228e01080110031a87011f8b08000000000000ff75ce310e83300c05d0bbfcd91d0a5bae823a44c1504b2150c70c0871f70615a83a74b4f5dfb757d832311cb2e91c0c841c9e3cf89bb4707742271cdb0cd7ac3836c90f7bbe4c04e5d72cca255a34d3d925c9b0d147548443046fdc8fbafc77e50749fd45eb8b4e2a817f5ce763fe1e8ce3ce1edb1b29f75614ce0000000a042a020801)

<!-- end generated -->

## Partition specs

<!-- generated: fields AddPartitionSpec -->

|   # | Field               | Type  | catalog.proto says |
| --: | ------------------- | ----- | ------------------ |
|   1 | `spec_id`           | int32 |                    |
|   2 | `last_partition_id` | int32 |                    |
|   3 | `spec_json`         | bytes |                    |

<!-- end generated -->

<!-- generated: fields SetDefaultPartitionSpec -->

|   # | Field     | Type  | catalog.proto says |
| --: | --------- | ----- | ------------------ |
|   1 | `spec_id` | int32 |                    |

<!-- end generated -->

<!-- generated: fields RemovePartitionSpecs -->

|   # | Field      | Type           | catalog.proto says |
| --: | ---------- | -------------- | ------------------ |
|   1 | `spec_ids` | repeated int32 |                    |

<!-- end generated -->

As schemas: a spec goes as Iceberg's JSON of it (`PartitionSpecParser`), gzipped; replay applies
neither `spec_id` nor `last_partition_id`, and the builder binds each spec it adds to the schema
current by then, the commit's, and numbers it past the last spec id the table assigned. A delta
adds, then sets the default, then removes, and an `AddPartitionSpec` whose `spec_id` is at or below
the last spec id fails the read.

## Sort orders

<!-- generated: fields AddSortOrder -->

|   # | Field      | Type               | catalog.proto says |
| --: | ---------- | ------------------ | ------------------ |
|   1 | `order_id` | int32              |                    |
|   2 | `fields`   | repeated SortField |                    |

<!-- end generated -->

<!-- generated: fields SortField -->

|   # | Field             | Type          | catalog.proto says                                   |
| --: | ----------------- | ------------- | ---------------------------------------------------- |
|   1 | `source_id`       | int32         |                                                      |
|   2 | `kind`            | TransformKind |                                                      |
|   3 | `transform_param` | int32         | bucket N or truncate N; absent for non-parameterized |
|   4 | `direction`       | SortDirection |                                                      |
|   5 | `null_order`      | NullOrderKind |                                                      |

<!-- end generated -->

<!-- generated: fields SetDefaultSortOrder -->

|   # | Field      | Type  | catalog.proto says |
| --: | ---------- | ----- | ------------------ |
|   1 | `order_id` | int32 |                    |

<!-- end generated -->

A sort order goes field by field, not as JSON: the transforms a sort field takes are a closed set
(identity, year, month, day, hour, `bucket[N]`, `truncate[N]`, void), each with a direction and a
null order. The encoder refuses a transform outside it, so a sort order Iceberg extends is never
written short. The enums' values start at 1, and a field whose kind, direction or null order is
0 (`UNSPECIFIED`) does not decode. Replay ignores `order_id`, as it ignores a schema's.

A sort order by `id`, ascending, as `replaceSortOrder` commits it:

<!-- generated: dump sort-order TableMetadataDelta -->

```
offset  bytes                      field                                             value
     0  10 80 d0 ea b6 b7 33       TableMetadataDelta.last_updated_ms = 2            1767225600000
     7  18 02                      TableMetadataDelta.base_last_sequence_number = 3  2
     9  0a 0e                      TableMetadataDelta.updates = 1                    TableMetadataUpdate, 14 bytes
    11  42 0c                        add_sort_order = 8                              AddSortOrder, 12 bytes
    13  08 01                          order_id = 1                                  1
    15  12 08                          fields = 2                                    SortField, 8 bytes
    17  08 01                            source_id = 1                               1
    19  10 01                            kind = 2                                    IDENTITY
    21  20 01                            direction = 4                               ASC
    23  28 01                            null_order = 5                              NULLS_FIRST
    25  0a 04                      TableMetadataDelta.updates = 1                    TableMetadataUpdate, 4 bytes
    27  4a 02                        set_default_sort_order = 9                      SetDefaultSortOrder, 2 bytes
    29  08 01                          order_id = 1                                  1
```

31 bytes. [Open in the explorer](../../format-explorer/index.html#build=TableMetadataDelta:1080d0eab6b73318020a0e420c0801120808011001200128010a044a020801)

<!-- end generated -->

## Properties and location

<!-- generated: fields SetTableProperties -->

|   # | Field     | Type               | catalog.proto says |
| --: | --------- | ------------------ | ------------------ |
|   1 | `updated` | map<string,string> |                    |
|   2 | `removed` | repeated string    |                    |

<!-- end generated -->

<!-- generated: fields SetTableLocation -->

|   # | Field      | Type   | catalog.proto says |
| --: | ---------- | ------ | ------------------ |
|   1 | `location` | string |                    |

<!-- end generated -->

```
apply(p, t)                           p: a SetTableProperties
  t.properties := t.properties with p.updated set, and p.removed removed
apply(l, t)                           l: a SetTableLocation
  t.location := l.location
```

One property set, `retention` = `7d` ([UpdateTableInline](../records/UpdateTableInline.md#example)'s
delta):

<!-- generated: dump property-delta TableMetadataDelta -->

```
offset  bytes                      field                                   value
     0  10 80 d0 ea b6 b7 33       TableMetadataDelta.last_updated_ms = 2  1767225600000
     7  0a 13                      TableMetadataDelta.updates = 1          TableMetadataUpdate, 19 bytes
     9  52 11                        set_properties = 10                   SetTableProperties, 17 bytes
    11  0a 0f 0a 09 72 65 74 65 …      updated = 1                         "retention": "7d"
```

28 bytes. [Open in the explorer](../../format-explorer/index.html#build=TableMetadataDelta:1080d0eab6b7330a1352110a0f0a09726574656e74696f6e12023764)

<!-- end generated -->

## Statistics

<!-- generated: fields SetStatistics -->

|   # | Field             | Type  | catalog.proto says |
| --: | ----------------- | ----- | ------------------ |
|   1 | `statistics_json` | bytes |                    |

<!-- end generated -->

<!-- generated: fields RemoveStatistics -->

|   # | Field         | Type    | catalog.proto says |
| --: | ------------- | ------- | ------------------ |
|   1 | `snapshot_id` | fixed64 |                    |

<!-- end generated -->

<!-- generated: fields SetPartitionStatistics -->

|   # | Field                       | Type  | catalog.proto says |
| --: | --------------------------- | ----- | ------------------ |
|   1 | `partition_statistics_json` | bytes |                    |

<!-- end generated -->

<!-- generated: fields RemovePartitionStatistics -->

|   # | Field         | Type    | catalog.proto says |
| --: | ------------- | ------- | ------------------ |
|   1 | `snapshot_id` | fixed64 |                    |

<!-- end generated -->

```
apply(s, t)                           s: a SetStatistics
  f := StatisticsFileParser(gunzip(s.statistics_json))   it names its snapshot
  t.statistics[f.snapshot_id] := f                       replacing any it had
apply(r, t)                           r: a RemoveStatistics
  remove t.statistics[r.snapshot_id], if any
```

The partition statistics updates are the same, of partition statistics files. A delta sends each
file the commit's metadata has that its base lacks or has otherwise, in the order the metadata
lists them, then a removal for each file the commit dropped, unless the delta removes the
snapshot, which takes its statistics with it. A conflict encoding takes a record with any of them
as a statistics change (concern `statistics`).

### Code

| | |
|---|---|
| Encode, decode | [`InlineDeltaCodec#computeDelta`][InlineDeltaCodec], [`InlineDeltaCodec#decodeSetSnapshotRef`][InlineDeltaCodec], [`InlineDeltaCodec#decodeAddSchema`][InlineDeltaCodec], [`InlineDeltaCodec#decodeAddSortOrder`][InlineDeltaCodec] |
| Apply | [`NativeDelta#apply`][NativeDelta] (natively, and the head updates through the builder on the table's head) |
| Tests | [`TestInlineDelta`][TestInlineDelta], [`TestInlineDeltaProperties`][TestInlineDeltaProperties], [`TestInlineDifferentialProperties`][TestInlineDifferentialProperties] |

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[InlineDeltaCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/InlineDeltaCodec.java
[NativeDelta]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/NativeDelta.java
[TestInlineDelta]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineDelta.java
[TestInlineDeltaProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineDeltaProperties.java
[TestInlineDifferentialProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineDifferentialProperties.java
