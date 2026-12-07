# AddSnapshot

**Update 1** of a [TableMetadataDelta](TableMetadataDelta.md) · `message AddSnapshot` in
[catalog.proto][proto] · adds a snapshot to the table · what replay can derive from the base is
not sent

A snapshot a commit adds to an inline table: its id, parent and summary, and what replay cannot
derive from the table where it lands. The sequence number, the time and the schema follow from
the delta and the table, so a snapshot costs about 60 bytes: the append in the example is 60. It
carries the producer's [footprint](CommitFootprint.md), which the conflict encodings read.

## At a glance

| | |
|---|---|
| Written by | [`InlineDeltaCodec#computeDelta`][InlineDeltaCodec], for each snapshot the commit's metadata has that its base lacks, in the metadata's order |
| Applies | as Iceberg's builder adds a snapshot: the table gains it, with its derived fields; a ref moves to it only by a `SetSnapshotRef` |
| Its record's rejections | past its base, `merge: the parent whose summary entries its snapshot takes is gone`, `merge: its snapshot id is in the table already`, `merge: its snapshot's schema is gone` |
| Fails the read | a summary, footprint or field that does not decode; a footprint or check of a kind the reader does not know; on the version its writer read, `inherits_parent_extra` with a parent the table lacks |

### Fields

<!-- generated: fields AddSnapshot -->

|   # | Field                | Type            | catalog.proto says                                                                                                                                                                                                                               |
| --: | -------------------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
|   1 | `snapshot_id`        | fixed64         |                                                                                                                                                                                                                                                  |
|   2 | `manifest_list`      | string          | its manifest list's path, whole; empty: inline                                                                                                                                                                                                   |
|   3 | `summary`            | CompactSummary  |                                                                                                                                                                                                                                                  |
|   4 | `timestamp_delta_ms` | sint64          | The snapshot's timestamp less the delta's last_updated_ms.                                                                                                                                                                                       |
|   5 | `schema_id`          | int32           | Present, 0 included, unless it is the base's current schema, which replay uses when it is absent.                                                                                                                                                |
|   6 | `added_rows`         | int64           | Present for a v3+ snapshot, 0 included (a snapshot that adds no rows); absent for a snapshot without row lineage.                                                                                                                                |
|   7 | `parent_snapshot_id` | fixed64         | The snapshot's parent; absent for a snapshot without one (a table's first, or a replace transaction's). Replay never infers it from the base's current snapshot, which is wrong for staged, branch and cherry-picked snapshots and for replaces. |
|   8 | `first_row_id`       | int64           | Optional: v3+ row lineage starting row ID for this snapshot.                                                                                                                                                                                     |
|   9 | `key_id`             | string          | Optional: encryption key ID carried on the snapshot.                                                                                                                                                                                             |
|  10 | `footprint`          | CommitFootprint | Optional: what the producer's commit depends on beyond what it writes, which an inline snapshot's producer says (Iceberg's SnapshotProducer.footprint). Absent: not known, and a conflict encoding that needs it coarsens.                       |

<!-- end generated -->

InlineDeltaCodec writes `snapshot_id`, `manifest_list` (empty for an inline-ML snapshot) and the
summary always, then `timestamp_delta_ms`, and the rest when present: `schema_id` unless it is
the base's current schema, `added_rows` for every v3 snapshot, `parent_snapshot_id` unless the
snapshot has no parent, `first_row_id` whenever it has one, `key_id` for an encrypted table,
`footprint` when its producer said one. `timestamp_delta_ms` is the format's only zigzag field.

### The summary

<!-- generated: fields CompactSummary -->

|   # | Field                           | Type               | catalog.proto says                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| --: | ------------------------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
|   1 | `operation`                     | OperationType      |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|   2 | `added_data_files`              | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|   3 | `added_records`                 | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|   4 | `added_files_size`              | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|   5 | `total_data_files`              | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|   6 | `total_records`                 | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|   7 | `total_files_size`              | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|   8 | `added_delete_files`            | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|   9 | `total_delete_files`            | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  10 | `total_equality_deletes`        | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  11 | `total_position_deletes`        | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  12 | `changed_partition_count`       | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  13 | `deleted_data_files`            | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  14 | `deleted_records`               | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  16 | `removed_files_size`            | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  17 | `manifests_created`             | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  18 | `manifests_replaced`            | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  19 | `manifests_kept`                | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  20 | `entries_processed`             | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  21 | `removed_delete_files`          | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  22 | `added_position_deletes`        | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  23 | `removed_position_deletes`      | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  24 | `added_equality_deletes`        | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  25 | `removed_equality_deletes`      | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  26 | `added_position_delete_files`   | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  27 | `removed_position_delete_files` | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  28 | `added_equality_delete_files`   | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  29 | `removed_equality_delete_files` | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  30 | `added_dvs`                     | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  31 | `removed_dvs`                   | int64              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  15 | `extra`                         | map<string,string> |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|  32 | `inherits_parent_extra`         | bool               | In an AddSnapshot of a delta (TableMetadataDelta): the summary also has the extra entries of its parent's summary (the entries of it these typed fields would not hold), less those named in dropped_extra and those extra sets. Its parent is the snapshot AddSnapshot names, which the writer read: replay takes them from the parent where the record lands, and a record whose parent the table no longer has does not apply there (SPEC_TM.md "Summaries"). Iceberg's iceberg-version and the engine's entries are the same in every snapshot a writer makes. |
|  33 | `dropped_extra`                 | repeated string    |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |

<!-- end generated -->

Iceberg's summary is a map of strings; this one keeps each count Iceberg writes in a typed field,
numbered so the field number names the key. A count is present whenever the summary has it, 0
included: an absent count is one the summary lacks. `operation` is absent for `APPEND`, the
default. `extra` holds every other entry, and any entry the typed fields cannot hold exactly (an
operation not in `OperationType`, a count not written as a plain decimal).

### Apply

```
apply(a, d, t)                        a: the AddSnapshot, d: its delta, t: the table as the
                                      delta's earlier updates left it
  s.id := a.snapshot_id
  s.parent := a.parent_snapshot_id, or none if absent
  s.sequence_number := t.last_sequence_number + 1          (0 on a v1 table)
  s.timestamp := d.last_updated_ms + a.timestamp_delta_ms
  s.manifest_list := a.manifest_list, or "inline://<s.id>" if empty
  s.schema_id := a.schema_id, or t's current schema if absent
  s.summary := a.summary's entries
  if a.summary.inherits_parent_extra:
    s.summary += the parent's extra entries, less dropped_extra and those a.summary states
  s.added_rows, s.first_row_id, s.key_id := a's
  add s to t                          as the builder adds a snapshot (its checks included)
```

Past its base, replay finalizes the snapshot's sequence number, row ids, parent, totals and
manifest counts there ([late-bound fields](TableMetadataDelta.md#late-bound-fields)).

### Example

The snapshot of the append to `ns.t`'s main ([the delta](TableMetadataDelta.md#example)): one
data file added in one partition, on main's head as its parent, its other summary entries its
parent's:

<!-- generated: dump append AddSnapshot 1 -->

```
offset  bytes                      field                               value
     0  09 58 4b 8b b4 45 ac c9 …  AddSnapshot.snapshot_id = 1         993514608193653592
     9  12 00                      AddSnapshot.manifest_list = 2       ""
    11  1a 20                      AddSnapshot.summary = 3             CompactSummary, 32 bytes
    13  10 01                        added_data_files = 2              1
    15  18 01                        added_records = 3                 1
    17  20 0a                        added_files_size = 4              10
    19  28 03                        total_data_files = 5              3
    21  30 03                        total_records = 6                 3
    23  38 1e                        total_files_size = 7              30
    25  48 00                        total_delete_files = 9            0
    27  50 00                        total_equality_deletes = 10       0
    29  58 00                        total_position_deletes = 11       0
    31  60 01                        changed_partition_count = 12      1
    33  88 01 01                     manifests_created = 17            1
    36  90 01 00                     manifests_replaced = 18           0
    39  98 01 02                     manifests_kept = 19               2
    42  80 02 01                     inherits_parent_extra = 32        true
    45  20 00                      AddSnapshot.timestamp_delta_ms = 4  0
    47  39 9e 0e 69 bf f0 bc b7 …  AddSnapshot.parent_snapshot_id = 7  4014885335013592734
    56  52 02                      AddSnapshot.footprint = 10          CommitFootprint, 2 bytes
    58  08 01                        kind = 1                          BLIND
```

60 bytes. [Open in the explorer](../../format-explorer/index.html#build=AddSnapshot:09584b8bb445acc90d12001a2010011801200a28033003381e48005000580060018801019001009801028002012000399e0e69bff0bcb73752020801)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`InlineDeltaCodec#computeDelta`][InlineDeltaCodec], [`InlineDeltaCodec#decodeAddSnapshot`][InlineDeltaCodec] |
| Apply | [`NativeDelta#apply`][NativeDelta], [`Landing#of`][Landing] (late-bound fields), [`Landing#unresolved`][Landing] (the summary's parent) |
| Tests | [`TestInlineDelta`][TestInlineDelta], [`TestInlineDeltaProperties`][TestInlineDeltaProperties] |

## Full description

### Derived fields

| Field | Derived as |
|---|---|
| sequence number | the table's last sequence number, plus one for each snapshot the delta has added so far (0 on v1) |
| time | the delta's `last_updated_ms` plus `timestamp_delta_ms` |
| manifest list | `manifest_list`, whole; empty: `inline://<snapshot id>`, the snapshot's inline list |
| schema | `schema_id`, or the current schema where the snapshot is added |

A snapshot's time is relative to the delta's time, the commit's, which is the same wherever the
record lands: adding a snapshot moves the table's last-updated time, so a time relative to the
table as earlier updates left it would be wrong. A writer whose new snapshots would be numbered
otherwise, or whose next row id is not the base's advanced by their added rows, sends the table
whole ([TableMetadataDelta](TableMetadataDelta.md#sent-whole-instead)).

### The parent

`parent_snapshot_id` is sent whenever the snapshot has a parent. Replay never takes the table's
current snapshot for it, which is wrong for a snapshot staged on a branch, cherry-picked, or of a
replace. Absent, the snapshot has none: a table's first, or a replace's.

### Summaries

A snapshot's summary repeats most of its parent's extra entries: Iceberg's `iceberg-version`, an
engine's name and version, an application's ids. A writer whose base holds the snapshot's parent
sends only the extra entries that differ, with `inherits_parent_extra`: the summary is the
entries the record states, and the parent's extra entries (those the typed fields would not
hold) less `dropped_extra` and those the record states. The operation is always stated. A writer
inherits where that is shorter; the example's summary inherits `iceberg-version`.

Replay takes the parent's entries where the record lands, in key order, so every replica builds
the same map. A snapshot's summary never changes, so they are the writer's wherever the parent
is. On a later version an expiry may have removed the parent: the record does not merge there
(`merge: the parent whose summary entries its snapshot takes is gone`), and its writer's retry
reads again. On the version its writer read, the parent is there: a record whose parent is not
fails the read.

### Row lineage

On a v3 table, `added_rows` is present for every snapshot, 0 included, and `first_row_id`
whenever the snapshot has one. Past its base, a snapshot's first row id moves by how far the
table's next row id is past the base's (`TableMetadataDelta.base_next_row_id`), as Iceberg's
retry assigns it.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[InlineDeltaCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/InlineDeltaCodec.java
[NativeDelta]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/NativeDelta.java
[Landing]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/Landing.java
[TestInlineDelta]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineDelta.java
[TestInlineDeltaProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineDeltaProperties.java
