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
| Bytes | one packed field 1 (tag `0a`, the length, then each stamp a varint), in the order below; nothing while every stamp is 0. A decode fails unless the field holds as many stamps as the layout keeps |
| A stamp | a table version; 0 is "never changed since the table was created" |
| Written | when a change applies: the stamps of what it changed, at the table's new version; a change the encoding cannot see into (a metadata location, a rename, full metadata that changes more than properties and statistics) stamps every one |
| Read | by a witness, where its record lands on a version later than its writer read |

## Layout

Each encoding keeps only the stamps its witnesses read, at the catalog's bucket counts (the
default 16 ref and 64 partition buckets here; [Buckets](#buckets)):

<!-- generated: layout -->

| Encoding                   | Stamps | Concerns | Ref kinds × buckets | Partition kinds × buckets | Bytes, every stamp below 128 | Bytes, below 16,384 |
| -------------------------- | -----: | -------: | ------------------- | ------------------------- | ---------------------------: | ------------------: |
| `lamport`                  |      0 |        0 | none                | none                      |                            0 |                   0 |
| `lamport-minus-properties` |      1 |        1 | none                | none                      |                            3 |                   4 |
| `concern-vector`           |     54 |        6 | 3 × 16              | none                      |                           56 |                 110 |
| `blind-append`             |    118 |        6 | 3 × 16              | 1 × 64                    |                          120 |                 239 |
| `partition-vector`         |    246 |        6 | 3 × 16              | 3 × 64                    |                          249 |                 495 |
| `manifest-window`          |     54 |        6 | 3 × 16              | none                      |                           56 |                 110 |

The order of the stamps, `partition-vector`'s. `concern-vector` and `manifest-window` keep its first 54, `blind-append` keeps its first 118; `lamport-minus-properties` keeps 1 stamp of its own (other than properties).

```
  0-5    concerns: properties, schema, partition specs, sort orders, the table, snapshot removal
  6-21   ref ADVANCE (advanced), buckets 0-15
 22-37   ref RESET (reset), buckets 0-15
 38-53   ref DROP (dropped manifests), buckets 0-15
 54-117  partition DELETES_ADDED (delete files added), buckets 0-63
118-181  partition DATA_ADDED (data files added), buckets 0-63
182-245  partition DATA_REMOVED (data files removed), buckets 0-63
```

<!-- end generated -->

What each leaves out is what none of its witnesses reads. `lamport-minus-properties` keeps when
anything but properties last changed: a record that touches properties reads the version. No
encoding keeps a statistics stamp, since no witness reads one: a statistics change itself reads
the version (everything but properties under `lamport-minus-properties`). `blind-append` keeps
`DELETES_ADDED`, which a blind commit to a v3 table reads in the partitions it adds files to, and
not `DATA_ADDED` or `DATA_REMOVED`, which only `partition-vector`'s validated commits read.
Stamping what a layout does not keep changes nothing; reading it is a programming error
(`IllegalStateException`), and the encodings' contract test checks that every witness it draws
reads only stamps its encoding keeps.

## Buckets

A ref's stamps are its bucket's, and a bucket's stamps are shared by every ref whose name falls
in it. Sharing makes conflicts coarser, never missed: a commit to one ref moves the stamps a
witness of another ref in its bucket reads.

The catalog's first record names the hash and the bucket counts (`SetConflictEncoding`'s
`ConflictEncoding`: `bucket_hash`, `ref_buckets`, `partition_buckets`), from its writer's
properties `fileio.catalog.conflict.bucket.hash` (default `murmur3_x86_32`),
`fileio.catalog.conflict.ref.buckets` (default 16) and
`fileio.catalog.conflict.partition.buckets` (default 64); every checkpoint keeps them. Each kind
an encoding buckets has 1 to 4,096 buckets, and a kind it does not has 0; a reader that does not
know the hash refuses the catalog, as it refuses an encoding it does not know.

The one hash, `MURMUR3_X86_32`, is Iceberg's bucket hash: Murmur3 x86 32-bit with seed 0, as the
table spec's Appendix B gives it (Iceberg's `BucketUtil`). A bucket of `n` is
`(murmur3(bytes) & 0x7fffffff) % n`.

**A ref's bucket** hashes the name in UTF-8: exactly Iceberg's `bucket[n]` transform of the name
as a string.

**A partition's bucket** hashes its spec id (4 bytes, little-endian), then, for each of its
values in field order, the value's length (4 bytes, little-endian) and the value in Iceberg's
single-value serialization (the bytes a manifest's partition summaries bound). A partition with
a null value, and a manifest whose files may span partitions (its summaries' bounds differ, or
include a null or NaN) are in every bucket; so are the delete files of an unpartitioned spec. An
unpartitioned spec's data files hash its spec id alone.

The spec's own example, `iceberg`, is the first row; the rest are checked against
[`BucketHash`][BucketHash], [`PartitionKey`][PartitionKey] and Iceberg's bucket transform as the
manual is generated:

<!-- generated: buckets -->

| Ref               | Bytes hashed (UTF-8)                           |     Murmur3 | Bucket of 16 |
| ----------------- | ---------------------------------------------- | ----------: | -----------: |
| `iceberg`         | `69 63 65 62 65 72 67`                         |  1210000089 |            9 |
| `main`            | `6d 61 69 6e`                                  | -1384061680 |            0 |
| `b`               | `62`                                           | -1780580861 |            3 |
| `audit`           | `61 75 64 69 74`                               |  -470546771 |           13 |
| `wap`             | `77 61 70`                                     |  -815177821 |            3 |
| `release-2026.11` | `72 65 6c 65 61 73 65 2d 32 30 32 36 2e 31 31` |  1224834817 |            1 |
| `été`             | `c3 a9 74 c3 a9`                               |   865297935 |           15 |

| Partition                             | Spec id | Bytes hashed                                                     |    Murmur3 | Bucket of 64 |
| ------------------------------------- | ------: | ---------------------------------------------------------------- | ---------: | -----------: |
| unpartitioned                         |       0 | `00 00 00 00`                                                    |  593689054 |           30 |
| `category = 'books'`                  |       1 | `01 00 00 00 05 00 00 00 62 6f 6f 6b 73`                         | 1071486081 |            1 |
| `id_bucket = 7`                       |       2 | `02 00 00 00 04 00 00 00 07 00 00 00`                            | -977079065 |           39 |
| `ts_day = 2026-01-01`                 |       3 | `03 00 00 00 04 00 00 00 e6 4f 00 00`                            | 2065461525 |           21 |
| `category = 'books'`, `id_bucket = 7` |       4 | `04 00 00 00 05 00 00 00 62 6f 6f 6b 73 04 00 00 00 07 00 00 00` |  930212283 |           59 |

<!-- end generated -->

## Example

Table `ns.t`, partitioned by `category`, after its create (version 1), an append to main in
`books` (2) and one in `music` (3), and branch `b` created on main's head (4):

<!-- generated: stamps concern-vector -->

`ns.t` at version 4 under `concern-vector`: 56 bytes, 54 stamps, these not 0:

| Stamp | What                  | Version |
| ----: | --------------------- | ------: |
|     6 | ref ADVANCE, bucket 0 |       3 |
|    25 | ref RESET, bucket 3   |       4 |

<!-- end generated -->

<!-- generated: stamps blind-append -->

`ns.t` at version 4 under `blind-append`: 120 bytes, 118 stamps, these not 0:

| Stamp | What                  | Version |
| ----: | --------------------- | ------: |
|     6 | ref ADVANCE, bucket 0 |       3 |
|    25 | ref RESET, bucket 3   |       4 |

<!-- end generated -->

The appends advanced `main` (bucket 0) at 2 and 3, and a stamp keeps the latest; creating `b`
reset bucket 3 at 4. The appends added data files, of which `blind-append` keeps no stamp, and no
delete files, so its partition stamps are all 0. A read witness of `main` at version 4 reads
stamps 1 (the schema), 6 (`ADVANCE` of bucket 0) and 22 (`RESET` of bucket 0): all at or
below 4, so it holds.

## Code

| | |
|---|---|
| The stamps and their codec | [`ConcernStamps`][ConcernStamps], [`ConcernStamps.Codec`][ConcernStamps] |
| Layouts | [`ConcernStamps.Layout`][ConcernStamps], each encoding's constructor ([`ConcernVectorEncoding`][ConcernVectorEncoding], [`BlindAppendEncoding`][BlindAppendEncoding]), [`TableChange.Concern`][TableChange] |
| Buckets | [`ConflictEncodings.Config`][ConflictEncodings], [`BucketHash`][BucketHash], [`ConcernStamps.Layout#bucket`][ConcernStamps], [`PartitionKey#bucket`][PartitionKey] |
| Tests | [`TestConflictBuckets`][TestConflictBuckets], [`TestFootprints`][TestFootprints], [`ConflictEncodingContract`][ConflictEncodingContract] |
| Written, read | [`ConcernEncoding#observe`][ConcernEncoding], [`ConcernEncoding#admits`][ConcernEncoding] |

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ConcernStamps]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernStamps.java
[ConcernEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernEncoding.java
[ConcernVectorEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernVectorEncoding.java
[BlindAppendEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/BlindAppendEncoding.java
[TableChange]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/TableChange.java
[PartitionKey]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/PartitionKey.java
[BucketHash]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/BucketHash.java
[ConflictEncodings]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncodings.java
[TestConflictBuckets]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestConflictBuckets.java
[TestFootprints]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestFootprints.java
[ConflictEncodingContract]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/ConflictEncodingContract.java
