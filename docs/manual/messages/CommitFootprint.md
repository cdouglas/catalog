# CommitFootprint

**In** [AddSnapshot](AddSnapshot.md) (field 10) · `message CommitFootprint` in [catalog.proto][proto]
· what a commit depends on beyond what it writes · read by the conflict encodings, kept nowhere

What the producer of a new snapshot says its commit depends on: nothing (`BLIND`, a fast or merge
append, whose retry commits on any version of its branch), the checks its retry would make
(`VALIDATED`, an overwrite, a row delta, a rewrite, a delete, a dynamic partition overwrite), or
it cannot say (`OPAQUE`). A conflict encoding that merges records reads it to decide whether a
commit can land on a table changed since its writer read it, as Iceberg's retry would commit
there. Replay keeps no footprint: it reads the record's when it judges the record.

## At a glance

| | |
|---|---|
| Written by | the fork's snapshot producers (`SnapshotProducer#footprint`), carried by the inline snapshot an inline-ML producer returns, and encoded with its `AddSnapshot` |
| Read by | `blind-append` (whether every new snapshot is blind), `partition-vector` (its checks, as the partition stamps they read), `manifest-window` (its checks, against the manifests landed since its parent): [the encodings](../conflict/encodings.md) |
| Absent | not known: the snapshot's producer is not one the writer knows (a snapshot with a manifest list file), and an encoding that needs it judges the record by its version |
| Fails the read | a kind of footprint or check the reader does not know, `UNSPECIFIED` included |

### Fields

<!-- generated: fields CommitFootprint -->

|   # | Field    | Type                    | catalog.proto says                                                                                                |
| --: | -------- | ----------------------- | ----------------------------------------------------------------------------------------------------------------- |
|   1 | `kind`   | FootprintKind           |                                                                                                                   |
|   2 | `checks` | repeated FootprintCheck | A VALIDATED commit's checks, in its producer's order: what its retry would check of the commits since its parent. |

<!-- end generated -->

<!-- generated: fields FootprintCheck -->

|   # | Field        | Type           | catalog.proto says                                               |
| --: | ------------ | -------------- | ---------------------------------------------------------------- |
|   1 | `kind`       | CheckKind      |                                                                  |
|   2 | `filter`     | string         | The row filter, as Iceberg's expression JSON (ExpressionParser). |
|   3 | `partitions` | PartitionScope | Partitions; present, if empty, for a scope of none.              |

<!-- end generated -->

A check's scope is a row filter (`filter`), partitions (`partitions`), or neither: every file.

<!-- generated: fields PartitionScope -->

|   # | Field    | Type                    | catalog.proto says |
| --: | -------- | ----------------------- | ------------------ |
|   1 | `tuples` | repeated PartitionTuple |                    |

<!-- end generated -->

<!-- generated: fields PartitionTuple -->

|   # | Field     | Type                    | catalog.proto says |
| --: | --------- | ----------------------- | ------------------ |
|   1 | `spec_id` | int32                   |                    |
|   2 | `values`  | repeated PartitionValue |                    |

<!-- end generated -->

<!-- generated: fields PartitionValue -->

|   # | Field   | Type  | catalog.proto says |
| --: | ------- | ----- | ------------------ |
|   1 | `value` | bytes |                    |

<!-- end generated -->

A partition value is its field's Iceberg single-value serialization, as a manifest's partition
summaries bound it; a tuple has a value for each field of its spec, in order, absent for null.

### The kinds

| Kind | Its producer | Its retry |
|---|---|---|
| `BLIND` | a fast or merge append | commits on any version of its branch: it validates nothing and writes only new manifests |
| `VALIDATED` | an overwrite, a row delta, a rewrite, a delete, a dynamic partition overwrite | checks only its `checks`: each validation, in its scope, and that no data or delete files were added where it deletes by a filter or drops a partition (its retry would delete them too). A file it names to delete and finds needs no check: a commit since that removed it rewrote the manifest the record removes, which must be in its branch's head |
| `OPAQUE` | anything else: a commit that validates its ancestry, appends a manifest that keeps its path, has no parent, or cherry-picks; and a delete, overwrite or row delta that names a file to delete (by path, or as a data or delete file) that its parent lacks | may check anything: an encoding judges it as a commit it knows nothing of. A delete of a name its parent lacks deleted nothing for it, where its retry on a table that has the file deletes it, which no check of the commits since can tell |

| Check | Holds when no commit since its parent |
|---|---|
| `NO_DATA_ADDED` | added data files in its scope |
| `NO_DELETES_ADDED` | added delete files in its scope |
| `NO_DATA_REMOVED` | removed data files in its scope |

### Example

The rewrite of main's two files into two new ones, validated from the snapshot it read: its one
check is that no delete files were added for the files it removes, named by their partitions,
`books` and `music`, each once:

<!-- generated: dump rewrite CommitFootprint -->

```
offset  bytes                      field                              value
     0  08 03                      CommitFootprint.kind = 1           VALIDATED
     2  12 1e                      CommitFootprint.checks = 2         FootprintCheck, 30 bytes
     4  08 02                        kind = 1                         NO_DELETES_ADDED
     6  1a 1a                        partitions = 3                   PartitionScope, 26 bytes
     8  0a 0b                          tuples = 1                     PartitionTuple, 11 bytes
    10  08 00                            spec_id = 1                  0
    12  12 07                            values = 2                   PartitionValue, 7 bytes
    14  0a 05 62 6f 6f 6b 73               value = 1                  5 bytes
    21  0a 0b                          tuples = 1                     PartitionTuple, 11 bytes
    23  08 00                            spec_id = 1                  0
    25  12 07                            values = 2                   PartitionValue, 7 bytes
    27  0a 05 6d 75 73 69 63               value = 1                  5 bytes
```

34 bytes. [Open in the explorer](../../format-explorer/index.html#build=CommitFootprint:0803121e08021a1a0a0b080012070a05626f6f6b730a0b080012070a056d75736963)

<!-- end generated -->

An overwrite's, scoped by a row filter, is on [the encodings' page](../conflict/encodings.md#in-a-record),
with what a footprint costs.

### Code

| | |
|---|---|
| Encode, decode | [`InlineDeltaCodec#encodeFootprint`][InlineDeltaCodec], [`InlineDeltaCodec#decodeFootprint`][InlineDeltaCodec], [`InlineDeltaCodec#decodeCheck`][InlineDeltaCodec] |
| Read | [`TableChange`][TableChange] (a record's footprints, as the encodings read them), [`Footprint`][Footprint] |
| Tests | [`TestFootprints`][TestFootprints], [`TestRebaseProperties`][TestRebaseProperties] |

## Full description

### Why a commit says it

An encoding that merges a record onto a version of its table its writer did not read must commit
what Iceberg's retry would commit there. The retry reruns the operation's validations against the
commits since the snapshot it read, and fails where they fail; the footprint is that list, so
replay can run it without the operation. A blind append's retry validates nothing, so it commits
on any version of its branch. A producer the writer does not know gives no footprint, and the
record is judged as opaque.

### Unknown kinds

A footprint or check of a kind the reader does not know fails the read: read as none, or as
opaque, it would make the reader judge the record otherwise than a reader that knows the kind,
which may merge it.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[InlineDeltaCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/InlineDeltaCodec.java
[TableChange]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/TableChange.java
[Footprint]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/Footprint.java
[TestFootprints]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestFootprints.java
[TestRebaseProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestRebaseProperties.java
