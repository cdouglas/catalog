# SetConflictEncoding

**Action 12** · `message SetConflictEncoding` in [catalog.proto][proto] · judged by an empty
catalog · fixes how replay judges table actions

Sets the catalog's conflict encoding: the rule by which replay judges every later table update
and read witness ([the conflict encodings](../conflict/README.md)), and how it buckets refs and
partitions. The writer that creates the catalog sends it, in the catalog's first record. It
applies only to a catalog that has no encoding and has never had a table, so every replica judges
every table record under one encoding, and a record that lost a race to a table action is never
judged under another later.

## At a glance

| | |
|---|---|
| Written by | the writer that creates the catalog ([`CatalogLog#bootstrap`][CatalogLog], from [`LogCatalog#initialize`][LogCatalog]): `fileio.catalog.conflict.encoding` (default `partition-vector`), `.conflict.ref.buckets` (16), `.conflict.partition.buckets` (64), `.conflict.bucket.hash` (`murmur3_x86_32`), in one record with a [SetSnapshotPaging](SetSnapshotPaging.md) |
| Applies where | the catalog has no encoding and has never had a table, and `encoding` is a configuration of the encoding it names |
| Changes | sets the catalog's encoding, which its checkpoints keep (`Checkpoint.conflict_encoding`) |
| Rejections | `encoding: already set`, `encoding: the catalog has had tables`; an encoding this build does not know, or a configuration not of its encoding, fails the read |

### Fields

<!-- generated: fields SetConflictEncoding -->

|   # | Field      | Type             | catalog.proto says |
| --: | ---------- | ---------------- | ------------------ |
|   1 | `encoding` | ConflictEncoding |                    |

<!-- end generated -->

<!-- generated: fields ConflictEncoding -->

|   # | Field               | Type       | catalog.proto says |
| --: | ------------------- | ---------- | ------------------ |
|   1 | `name`              | string     |                    |
|   2 | `bucket_hash`       | BucketHash |                    |
|   3 | `ref_buckets`       | uint32     |                    |
|   4 | `partition_buckets` | uint32     |                    |

<!-- end generated -->

ProtoCodec writes every field of `ConflictEncoding`, zeros included. A configuration names a
bucket hash only for an encoding that buckets something, and buckets only of the kinds its
encoding buckets: refs under every encoding but `lamport` and `lamport-minus-properties`,
partitions under `blind-append` and `partition-vector`. A writer's configuration follows its
encoding: the properties of a kind it does not bucket are not written ([`ConflictEncodings#config`][ConflictEncodings]).

### Verify

```
verify(s, S)                          s: the SetConflictEncoding, S: the state where its record lands
  if this build does not know s.encoding.name:
                                       fail the read                a newer writer's encoding
  if s.encoding is not a configuration of its encoding:
                                       fail the read                no writer sends one
  if S has an encoding:                reject "encoding: already set"
  if S has had a table:                reject "encoding: the catalog has had tables"
                                       its next table id is not 1: ids are never reused
  admit
```

A configuration of an encoding: a bucket hash (`MURMUR3_X86_32`, Iceberg's bucket hash) if the
encoding buckets refs or partitions, `BUCKET_HASH_NONE` if it buckets neither; 1 to 4,096 buckets
of each kind it buckets, and 0 of a kind it does not. A bucket hash this build does not know
fails the read too, as the record decodes.

### Apply

```
apply(s, S)
  S.encoding := s.encoding
```

### Example

The first record's encoding at the defaults: `partition-vector`, which buckets refs, in 16
buckets, and partitions, in 64, by Murmur3:

<!-- generated: dump set-encoding -->

```
offset  bytes                      field                              value
     0  62 1a                      Action.set_conflict_encoding = 12  SetConflictEncoding, 26 bytes
     2  0a 18                        encoding = 1                     ConflictEncoding, 24 bytes
     4  0a 10 70 61 72 74 69 74 …      name = 1                       "partition-vector"
    22  10 01                          bucket_hash = 2                MURMUR3_X86_32
    24  18 10                          ref_buckets = 3                16
    26  20 40                          partition_buckets = 4          64
```

28 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:621a0a180a10706172746974696f6e2d766563746f72100118102040)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeSetConflictEncoding`][ProtoCodec], [`ProtoCodec#decodeConflictEncoding`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.SetConflictEncodingAction#verify`][ProtoCodec], [`ProtoCodec.SetConflictEncodingAction#explain`][ProtoCodec], [`ConflictEncodings#checkKnown`][ConflictEncodings], [`ConflictEncodings#malformed`][ConflictEncodings], [`ProtoCodec.SetConflictEncodingAction#apply`][ProtoCodec] |
| Staged by | [`CatalogLog#bootstrap`][CatalogLog] |
| Tests | [`TestConflictBuckets`][TestConflictBuckets], [`TestProtoActions.Explanations`][TestProtoActions] |

## Full description

### The first record

A writer that opens a catalog whose log does not exist creates it: its first record holds a
SetConflictEncoding, then a [SetSnapshotPaging](SetSnapshotPaging.md) if the writer pages
snapshots. A writer that finds the log already there sends nothing, and judges by the
encoding the log holds, whatever its own properties say. Two writers creating one catalog at once
race: on a log in one object, the second's create finds the object there and gives up, sending
nothing. Should both records land, the second is rejected: `encoding: already set`.

What replay decides when another writer's change lands first:

<!-- generated: judge set-encoding nothing first-record table-first -->

| Lands first                                         | Verdict                                |
| --------------------------------------------------- | -------------------------------------- |
| nothing                                             | ✓                                      |
| another writer's first record: `lamport`, no paging | `encoding: already set`                |
| a table created, with no first record before it     | `encoding: the catalog has had tables` |

<!-- end generated -->

A catalog whose log was created without this record (by a transaction committed on an empty
catalog, as the tests' fixtures do) judges table actions by `lamport`, its table versions alone.
Once it has had a table, no record can set another encoding.

### An encoding this build does not know

An encoding name, or a bucket hash, this build has no code for fails the read: a newer writer's
catalog, which this reader cannot replay as the newer one would, so it stops rather than decide
the catalog's records otherwise. A configuration this build knows to be wrong for its encoding
(no buckets of a kind it buckets, say) fails the read too: no writer sends one, and a later build
could take it (more than 4,096 buckets, say), so a reader that rejected it would judge the
catalog's table updates otherwise than that build.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogLog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogLog.java
[ConflictEncodings]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncodings.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestConflictBuckets]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestConflictBuckets.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
