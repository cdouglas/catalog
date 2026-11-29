# conflict_state: a table's stamps

**Shared state** · `Table.conflict_state` (field 6) and `InlineTable.conflict_state` (field 10)
in [catalog.proto][proto] · read by the [conflict encoding](README.md) for
[ReadTable](../records/ReadTable.md), [UpdateTableInline](../records/UpdateTableInline.md) and
`UpdateTableLocation`; written for every change to the table

What the catalog's conflict encoding keeps of a table: for each piece of the table's state a
record may depend on, the table version at which it last changed. This page is the reference for
the stamps' layout and bytes. [Conflict encodings](README.md) explains how a record's witness
reads them, and [the encodings, one at a time](encodings.md) shows each encoding's stamps in real
replays.

## At a glance

| | |
|---|---|
| Kept by | every encoding but `lamport`, per table, in the checkpoint; replay rebuilds it from the log |
| Bytes | a sequence of varints, field 1, repeated and not packed, in the order below; nothing for a table the encoding has not observed (every stamp 0) |
| A stamp | a table version; 0 is "never changed since the table was created" |
| Written | when a change applies: the stamps of what it changed, at the table's new version; a change the encoding cannot see into (a metadata location, a rename, full metadata that changes more than properties and statistics) stamps every one |
| Read | by a witness, where its record lands on a version later than its writer read |

## Layout

<!-- generated: layout -->

| Encoding                   | Stamps | Concerns | Ref kinds × buckets | Partition kinds × buckets | Bytes, every stamp below 128 | Bytes, below 16,384 |
| -------------------------- | -----: | -------: | ------------------- | ------------------------- | ---------------------------: | ------------------: |
| `lamport`                  |      0 |        0 | none                | none                      |                            0 |                   0 |
| `lamport-minus-properties` |      6 |        2 | 4 × 1               | none                      |                           12 |                  18 |
| `concern-vector`           |     71 |        7 | 4 × 16              | none                      |                          142 |                 213 |
| `blind-append`             |    263 |        7 | 4 × 16              | 3 × 64                    |                          526 |                 789 |
| `partition-vector`         |    263 |        7 | 4 × 16              | 3 × 64                    |                          526 |                 789 |
| `manifest-window`          |     71 |        7 | 4 × 16              | none                      |                          142 |                 213 |

The order of the stamps, `blind-append`'s (the others keep a prefix of it, but `lamport-minus-properties`, whose two concerns are its own):

```
  0-6    concerns: properties, schema, partition specs, sort orders, the table, statistics, snapshot removal
  7-22   ref ADVANCE (advanced), buckets 0-15
 23-38   ref RESET (reset), buckets 0-15
 39-54   ref DROP (dropped manifests), buckets 0-15
 55-70   ref RETENTION (retention), buckets 0-15
 71-134  partition DELETES_ADDED (delete files added), buckets 0-63
135-198  partition DATA_ADDED (data files added), buckets 0-63
199-262  partition DATA_REMOVED (data files removed), buckets 0-63
```

<!-- end generated -->

`lamport-minus-properties` keeps two concerns of its own (properties, and everything else) and
one ref bucket, whose four stamps it never reads: only a change it cannot see into writes them.

## Buckets

A ref's stamps are its bucket's, and a bucket's stamps are shared by every ref whose name falls
in it. Sharing makes conflicts coarser, never missed: a commit to one ref moves the stamps a
witness of another ref in its bucket reads.

**A ref's bucket** is `floorMod(h, 16)`, where `h` is Java's `String.hashCode` of the name: over
its UTF-16 code units `c[0..n)`, `h = 0; h = 31·h + c[i]` for each `i`, in 32-bit two's
complement arithmetic.

**A partition's bucket** is `floorMod(h, 64)`, where `h = spec_id; h = 31·h + b(v)` for each of
the partition's values `v` in field order, and `b(v)` is Java's `ByteBuffer.hashCode` of the
value in Iceberg's single-value serialization (the bytes a manifest's partition summaries
bound): `b = 1; b = 31·b + byte[i]` for each byte from the last to the first, each byte signed.
A partition with a null value, and a manifest whose files may span partitions (its summaries'
bounds differ, or include a null or NaN) are in every bucket; so are the delete files of an
unpartitioned spec. An unpartitioned spec's data files are in the bucket of its spec id.

<!-- generated: buckets -->

| Ref               | `String.hashCode` | Bucket of 16 |
| ----------------- | ----------------: | -----------: |
| `main`            |           3343801 |            9 |
| `b`               |                98 |            2 |
| `audit`           |          93166555 |           11 |
| `wap`             |            117478 |            6 |
| `release-2026.11` |        1535580870 |            6 |
| `été`             |            227742 |           14 |

| Partition                             | Spec id | Values, serialized              |      Hash | Bucket of 64 |
| ------------------------------------- | ------: | ------------------------------- | --------: | -----------: |
| unpartitioned                         |       0 | none                            |         0 |            0 |
| `category = 'books'`                  |       1 | `62 6f 6f 6b 73`                | 138131944 |           40 |
| `id_bucket = 7`                       |       2 | `07 00 00 00`                   |    923590 |            6 |
| `ts_day = 2026-01-01`                 |       3 | `e6 4f 00 00`                   |    926037 |           21 |
| `category = 'books'`, `id_bucket = 7` |       4 | `62 6f 6f 6b 73`, `07 00 00 00` | -11950621 |           35 |

<!-- end generated -->

## Example

Table `ns.t`, partitioned by `category`, after its create (version 1), an append to main in
`books` (2) and one in `music` (3), and branch `b` created on main's head (4):

<!-- generated: stamps concern-vector -->

`ns.t` at version 4 under `concern-vector`: 142 bytes, 71 stamps, these not 0:

| Stamp | What                  | Version |
| ----: | --------------------- | ------: |
|    16 | ref ADVANCE, bucket 9 |       3 |
|    25 | ref RESET, bucket 2   |       4 |

<!-- end generated -->

<!-- generated: stamps blind-append -->

`ns.t` at version 4 under `blind-append`: 526 bytes, 263 stamps, these not 0:

| Stamp | What                           | Version |
| ----: | ------------------------------ | ------: |
|    16 | ref ADVANCE, bucket 9          |       3 |
|    25 | ref RESET, bucket 2            |       4 |
|   139 | partition DATA_ADDED, bucket 4 |       3 |
|   144 | partition DATA_ADDED, bucket 9 |       2 |

<!-- end generated -->

The appends advanced `main` (bucket 9) at 2 and 3, and a stamp keeps the latest; creating `b`
reset bucket 2 at 4. Under `blind-append` the appends' data files were added in `books`
(partition bucket 9) at 2 and in `music` (bucket 4) at 3. A read witness of `main` at version 4
reads stamps 1 (the schema), 16 (`ADVANCE` of bucket 9) and 32 (`RESET` of bucket 9): all at or
below 4, so it holds.

## Code

| | |
|---|---|
| The stamps and their codec | [`ConcernStamps`][ConcernStamps], [`ConcernStamps.Codec`][ConcernStamps] |
| Dimensions | [`ConcernEncoding`][ConcernEncoding], [`ConcernVectorEncoding#BUCKETS`][ConcernVectorEncoding], [`BlindAppendEncoding#PARTITION_BUCKETS`][BlindAppendEncoding], [`TableChange.Concern`][TableChange] |
| Buckets | [`ConcernStamps#bucket`][ConcernStamps], [`PartitionKey#bucket`][PartitionKey] |
| Written, read | [`ConcernEncoding#observe`][ConcernEncoding], [`ConcernEncoding#admits`][ConcernEncoding] |

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ConcernStamps]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernStamps.java
[ConcernEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernEncoding.java
[ConcernVectorEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernVectorEncoding.java
[BlindAppendEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/BlindAppendEncoding.java
[TableChange]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/TableChange.java
[PartitionKey]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/PartitionKey.java
