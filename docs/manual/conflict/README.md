# Conflict encodings

**Catalog-wide** · chosen by `SetConflictEncoding` (Action 12) in the catalog's first record and
kept as `Checkpoint.conflict_encoding` in [catalog.proto][proto] · default `manifest-window`
(`fileio.catalog.conflict.encoding`)

A writer stages a table's record on the version it read. If another writer's record lands first,
the table has moved on when replay reaches it. The catalog's conflict encoding decides whether
the record still applies there: it does where Iceberg's retry of the same operation would have
committed the same thing, and replay then merges it onto what landed first. Every encoding
admits a record on the version its writer read.

## The contract

An encoding is four functions:

| | |
|---|---|
| `witness(record, t)` | what the record depends on, taken from the record alone: the version its writer read, and which of the table's [stamps](stamps.md) it reads; or the version itself, where the encoding cannot see more (the Lamport witness) |
| `admits(W, t, stamps)` | whether the witness holds on table `t` where the record lands: every stamp it reads is at or below the version read |
| `observe(change, stamps)` | after a change applies, stamps what it changed at the table's new version |
| a codec | the stamps' bytes in a checkpoint ([conflict_state](stamps.md)) |

Every encoding is deterministic (S1: every replica decides alike), stable (S2: a record rejected
on one version is rejected on every later one, so a writer may report a rejection as final), and
total (it never throws: what it cannot decode it treats as a change to everything). It admits
only what Iceberg's retry would commit (design.md I12), which `TestRebaseProperties` checks
against Iceberg's own retry.

## The encodings

Each adds to the one it is built on:

```
lamport                       the version read: any change fails a record
lamport-minus-properties      + properties kept apart from everything else
concern-vector                + 7 concerns, and per ref bucket: advanced, reset, dropped manifests, retention
├── blind-append              + per partition bucket: delete files added, data files added, data files removed;
│   │                           a blind commit (an append) lands on any version of its branch
│   └── partition-vector      + a validated commit (overwrite, delete, rewrite, row delta) judged by its checks'
│                               partition buckets
└── manifest-window           + a validated commit judged by reading the manifests its branch's newer
                                snapshots wrote (no partition stamps)
```

[design.md][design]'s matrix "The same table, per conflict encoding" compares them commit by
commit.

## The records it judges

| Record | Kinds | Witness |
|---|---|---|
| [ReadTable](../records/ReadTable.md) | read pin, read witness | the version; a witness: the refs it read |
| [UpdateTableInline](../records/UpdateTableInline.md) | delta, full metadata, metadata location; pinned or not | an unpinned delta: what it changes and reads; everything else: the version |
| `UpdateTableLocation` | a pointer table's commit, an eviction | the version |

Every other record keeps its own check: a create or rename by its namespace's condition
([CreateNamespace](../records/CreateNamespace.md)), a drop by the table's version.

## What each record reads

<a id="what-each-record-reads"></a>

The stamps a witness reads, for the records of this sample; a record lands on a later version
only where each is at or below the version its writer read.

| Record | `lamport` | `lamport-minus-properties` | `concern-vector` and its descendants |
|---|---|---|---|
| read pin | the version | the version | the version |
| read witness of refs `R` | the version | everything but properties | the schema; `ADVANCE` and `RESET` of each ref in `R`'s bucket; the version on a pointer table |
| property change (a delta) | the version | the version (it touches properties) | properties |
| full metadata, metadata location, a pinned update | the version | the version | the version |

Each record's page shows the verdicts of real replays against seven changes under all six
encodings. Data commits, expiries and the rest are in [SPEC.md][SPEC] §"Conflict Encodings"
until their pages are written.

## Rejection reasons

A rejected record says why (`Intention.explain`), and writers count conflicts by these reasons
(`CatalogLog.CommitCounts.conflictReasons`):

| Reason | Meaning |
|---|---|
| `table: gone` | the table was dropped |
| `version: behind its base` | the table is at a version older than the one the record names: a malformed record |
| `whole: <why>` | the witness is the version, and it moved; `<why>` says why the encoding saw no more (`lamport`, `a read pin`, `a pointer table`, `full metadata`, `pinned …`, `commit once: …`, `touches properties`, …) |
| `concern: <concern>` | a concern the witness reads changed: `schema`, `properties`, `partition specs`, … |
| `ref: <kind>` | a ref bucket the witness reads changed: `advanced`, `reset`, `dropped manifests`, `retention`; `(any ref)` for an expiry |
| `partition: <kind>` | a partition bucket the witness reads changed |
| `window: <why>` | `manifest-window`'s walk of the branch found a manifest the record's checks fail, or could not walk |
| `merge: <why>`, `unresolved: <why>` | admitted, but the record cannot merge where it lands, or names parents it does not find |
| `sealed: <why>` | it needs a snapshot the catalog keeps in a page, which it did not bring back |
| `precondition: <action>`, `name: <why>` | a record the encoding does not judge failed its own check |

## Code

| | |
|---|---|
| The contract | [`ConflictEncoding`][ConflictEncoding], [`ConflictEncodings`][ConflictEncodings] |
| Stamped encodings | [`ConcernEncoding`][ConcernEncoding], [`LamportMinusPropertiesEncoding`][LamportMinusPropertiesEncoding], [`ConcernVectorEncoding`][ConcernVectorEncoding], [`BlindAppendEncoding`][BlindAppendEncoding], [`PartitionVectorEncoding`][PartitionVectorEncoding], [`ManifestWindowEncoding`][ManifestWindowEncoding] |
| `lamport` | [`LamportEncoding`][LamportEncoding] |
| Tests | [`ConflictEncodingContract`][ConflictEncodingContract], [`TestRebaseProperties`][TestRebaseProperties], [`TestConflictMatrix`][TestConflictMatrix], [`TestConflictAttribution`][TestConflictAttribution] |

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[SPEC]: ../../SPEC.md
[design]: ../../design.md
[ConflictEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncoding.java
[ConflictEncodings]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncodings.java
[ConcernEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernEncoding.java
[LamportEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LamportEncoding.java
[LamportMinusPropertiesEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LamportMinusPropertiesEncoding.java
[ConcernVectorEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernVectorEncoding.java
[BlindAppendEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/BlindAppendEncoding.java
[PartitionVectorEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/PartitionVectorEncoding.java
[ManifestWindowEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ManifestWindowEncoding.java
[ConflictEncodingContract]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/ConflictEncodingContract.java
[TestRebaseProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestRebaseProperties.java
[TestConflictMatrix]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestConflictMatrix.java
[TestConflictAttribution]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestConflictAttribution.java
