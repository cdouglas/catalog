# Conflict encodings

**Catalog-wide** · chosen, with its bucket counts and hash, by `SetConflictEncoding` (Action 12)
in the catalog's first record and kept as `Checkpoint.conflict_encoding` in [catalog.proto][proto]
· default `partition-vector` (`fileio.catalog.conflict.encoding`)

How replay decides whether a table's record still applies when another writer's record landed
first. This page explains the idea, where a record's witness comes from, and how to read the
figures. [The encodings, one at a time](encodings.md) walks through each of the six with real
replays. [conflict_state](stamps.md) gives the stamps' bytes. The reference (the contract, what
each record reads, the reasons a rejection gives) is at the end of this page.

## The problem

Writers commit optimistically. A writer reads the catalog, stages a record on the version of the
table it read, and appends the record to the log. If another writer's record lands first, the
table has moved on by the time replay reaches this one:

```mermaid
sequenceDiagram
    participant A as Writer A
    participant Log as The catalog's log
    participant B as Writer B
    A->>Log: reads ns.t at version 4
    B->>Log: reads ns.t at version 4
    B->>Log: appends its record
    Note over Log: replay applies B's record: ns.t at version 5
    A->>Log: appends its record, staged on version 4
    Note over Log: replay judges A's record on version 5
    alt admitted
        Note over Log: A's record merged onto version 5: ns.t at version 6
    else rejected
        Log-->>A: a conflict, and its reason
        Note over A: Iceberg retries: reads again, stages again
    end
```

Replay must decide whether A's record still applies on version 5, and every replica must decide
alike from the log alone. The decision must also hold on later versions: a record rejected on one
version stays rejected on every later one, so a writer can report the failure as final.

The simplest rule, `lamport`, rejects A's record if anything changed since version 4, and Iceberg
retries the operation. That is always safe but often needless: if B only set a property, a retry
of A's append commits the same append. The other encodings admit A's record where Iceberg's retry
of A's operation would commit the same thing on version 5 (design.md I12). Replay then merges it
onto version 5.

## The idea: a table's state in pieces, each with a version

Each encoding splits a table's state into pieces and keeps, for each piece, the table version at
which it last changed: a **stamp**. A record's **witness** is the version its writer read (its
base) and the pieces the record depends on. Where the record lands, replay compares the two. If
every piece the witness reads has a stamp at or below the base, nothing the record depends on
changed since its writer read the table, and replay admits it. Otherwise the first piece that
moved is the conflict's reason.

So the six encodings are six ways of partitioning a table's state and versioning the pieces:

| Encoding | The pieces | Admits beyond the encoding above it |
|---|---|---|
| `lamport` | the table, whose version is its only stamp | nothing: any change conflicts |
| `lamport-minus-properties` | everything but properties (a record that touches properties reads the version) | a record that leaves properties alone, after property changes |
| `concern-vector` | 6 concerns (properties, schema, partition specs, sort orders, the table, snapshot removal), and for each of 16 ref buckets, 3 kinds of change to its refs (advanced, reset, dropped manifests) | a data commit after changes to properties, sort orders or other branches; an expiry after data commits |
| `blind-append` | `concern-vector`'s, and for each of 64 partition buckets, delete files added there | an append after other appends to its branch |
| `partition-vector` | `blind-append`'s, and for each partition bucket, data files added and data files removed there | an overwrite, delete, row delta or rewrite after commits in other partitions |
| `manifest-window` | `concern-vector`'s; a data commit also reads the manifests its branch's newer snapshots wrote | what `partition-vector` admits, and also a commit by a range filter, and one after commits on other branches |

Each encoding keeps only the pieces its witnesses read. No witness reads statistics, for one (a
statistics change itself reads the version, or everything but properties under
`lamport-minus-properties`), so no encoding keeps a statistics stamp. A ref's stamps are its
bucket's, shared by every ref whose name hashes to that bucket, and a partition's are its bucket's
likewise ([buckets](stamps.md#buckets): Iceberg's bucket hash, Murmur3, into 16 and 64 buckets by
default; the first record names the counts and the hash). Sharing makes conflicts coarser, never
missed: a commit to one ref moves the stamps a witness of another ref in its bucket reads.

Three things follow from a stamp being a table version:

- **A stamp only grows.** A witness that fails on one version fails on every later one (S2).
- **Every replica keeps the same stamps.** Replay stamps a change as it applies it (`observe`),
  from the log alone, so every replica decides alike (S1). A change the encoding cannot see into
  (a pointer table's commit, a rename, full metadata that changes more than properties and
  statistics) stamps every piece.
- **A record lands on the version it read.** Every encoding admits a record whose writer read
  the version where it lands, whatever its witness reads.

`manifest-window` is the one encoding that reads more than stamps. A data commit's witness there
also reads the manifests its branch's snapshots wrote since the record's parent, as Iceberg's own
validation would. That is a window over the table's history, not a stamp.

### After admission: the merge

A record admitted on a later version than it read is merged onto it ([`Landing`][Landing]). What
the writer computed from the version it read is computed again on the table where the record
lands, as Iceberg's retry computes it there: a new snapshot's parent becomes its branch's head,
and its sequence number, row ids, summary totals and timestamp are recomputed from that head.
Where replay cannot do that (`Landing#unmergeable`), it rejects the record with `merge: <why>`.

## Where a witness comes from

A witness is computed from the record itself, payload included: nothing else is sent for it. Its
payload decides which pieces it reads:

- **The kinds of update a table update carries.** Under `concern-vector`, a property change reads
  properties, a sort-order change reads sort orders and the schema, and a commit that adds
  snapshots reads the table, the schema and the partition specs, and of snapshot removal (if its
  producers' retries validate nothing) only what it builds on: its parent and the snapshots added
  since its base. What an update sets does not matter: which property, to what value.
- **Which refs it moves, and how.** A branch moved to a snapshot the record adds is advanced; a
  ref moved to a snapshot the table already has, or created on one, is reset; a ref whose
  snapshot stays but whose retention changes is retained, which Iceberg commits only once, so
  the record is judged by the version. (A ref's removal is not a delta: it
  goes as full metadata.)
- **What its new snapshots' producers say a retry would check.** The fork's snapshot producers
  attach a footprint to each new snapshot (`CommitFootprint`; [`Footprint`][Footprint] on the
  wire). `BLIND` means the retry checks nothing (an append). `VALIDATED` carries the retry's
  checks: no data files added, no delete files added, or no data files removed, each in a scope
  (every file, a row filter, or a list of partitions). `OPAQUE` says nothing of the retry, and
  the encodings that read footprints judge such a commit as `concern-vector` does.
- **The partitions of the manifests its snapshots wrote**, under the encodings that keep
  partition stamps, in a v3 table.
- **For a read witness, the refs the transaction read** ([ReadTable](../records/ReadTable.md)).

The table where the record lands is consulted only for what the record cannot say by itself:

- whether it is inline: an encoding cannot see into a pointer table's changes, so a record on
  one reads the version;
- its refs: whether a ref the record sets exists, and where, to tell an advance from a reset or a
  retention change ([`TableChange#of`][TableChange]), and whether a snapshot the record removes
  is one a ref names;
- its format version (in v3 a data commit also reads delete files added in its partitions) and
  its partition specs (`partition-vector` projects a check's row filter onto each spec to find
  the partitions it names).

None of this is what changed since the record was staged. Every replica sees the same landing
table, so the witness is deterministic. What changed is in the stamps (and, for
`manifest-window`, the window), which `admits` compares with the witness.

## Reading the figures

Each figure is a real replay, generated from the code and checked by the build. A writer stages a
record on table `ns.t` at version 4, another writer's change lands first as version 5, and replay
judges the record there. `ns.t` is an inline table partitioned by `category`: created (version 1),
an append to main in `books` (2), one in `music` (3), and branch `b` created on main's head (4).

Here the record is `append`, an append to main in `books`, under `concern-vector`, and the change
that lands first is an append to branch `b`:

<!-- generated: grid append concern-vector append-b -->

`append` under `concern-vector`, after an append to branch `b` in `books`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ○      ○     ·    ○     ·

                  0         1
ref bucket        0123456789012345
  ADVANCE         ○··●············
  RESET           ○···············
  DROP            ○···············
                  main 0, b 3

kept              ○  no snapshot removed since 4

○ read   ● changed since 4   ✗ read and changed: a conflict
✓ admitted
```

<!-- end generated -->

A row is a kind of stamp, a column one stamp. `○` marks a stamp the witness reads that has not
moved since version 4, `●` a stamp that moved but that the witness does not read, and `✗` one
that both moved and is read: a conflict. The append reads the table, the schema and the specs,
and three kinds of change to main's bucket, 0; the line `kept` is what it reads of snapshot
removal: once the removal stamp moved, that its parent and the snapshots added since its base are
still in the table. The append to `b` moved
`ADVANCE` in `b`'s bucket, 3, which the record does not read, so replay admits it and merges it
onto version 5. Had the change been an append to main, `ADVANCE` of bucket 0 would read `✗`. A
witness that is the version alone (`lamport`'s, or a record an encoding cannot see into) has one
cell. Encodings with partition stamps add a row of 64 buckets for each kind they keep (one under
`blind-append`, three under `partition-vector`), and `manifest-window` adds a
line for its window.

## Reference

### The contract

An encoding is four functions ([`ConflictEncoding`][ConflictEncoding]):

| | |
|---|---|
| `witness(record, t)` | what the record depends on, computed from the record and, for what the record cannot say by itself, the table `t` where it lands ([above](#where-a-witness-comes-from)): the version its writer read, and which of the table's [stamps](stamps.md) it reads, or the version alone where the encoding cannot see more (the Lamport witness) |
| `admits(W, t, stamps)` | whether the witness holds on table `t` where the record lands: every stamp it reads is at or below the version read, and, for `manifest-window`, its window passes |
| `observe(change, stamps)` | after a change applies, stamps what it changed at the table's new version |
| a codec | the stamps' bytes in a checkpoint ([conflict_state](stamps.md)) |

Every encoding is deterministic (S1: every replica decides alike), stable (S2: a record rejected
on one version is rejected on every later one, so a writer may report a rejection as final), and
total (it never throws: what it cannot decode it treats as a change to everything). It admits
only what Iceberg's retry would commit (design.md I12), which `TestRebaseProperties` checks
against Iceberg's own retry.

### The records it judges

| Record | Kinds | Witness |
|---|---|---|
| [ReadTable](../records/ReadTable.md) | read pin, read witness | the version; a witness: the refs it read |
| [UpdateTableInline](../records/UpdateTableInline.md) | delta, full metadata, metadata location; pinned or not | an unpinned delta: what it changes and reads; everything else: the version |
| `UpdateTableLocation` | a pointer table's commit, an eviction | the version |

Every other record keeps its own check: a create or rename by its namespace's condition
([CreateNamespace](../records/CreateNamespace.md)), a drop by the table's version.

### What each record reads

<a id="what-each-record-reads"></a>

The stamps a witness reads. A record lands on a later version only where each is at or below the
version its writer read.

| Record | `lamport` | `lamport-minus-properties` | `concern-vector` and its descendants |
|---|---|---|---|
| read pin | the version | the version | the version |
| read witness of refs `R` | the version | everything but properties | the schema; `ADVANCE` and `RESET` of each ref in `R`'s bucket; the version on a pointer table |
| property change (a delta) | the version | the version (it touches properties) | properties |
| sort-order change | the version | everything but properties | sort orders and the schema |
| expiry (snapshots removed, none a ref names, nothing else) | the version | everything but properties | the table, the schema, the specs, snapshot removal; `RESET` of every ref bucket |
| schema or spec update, ref reset or retention change, statistics, other removals | the version | everything but properties | the version (Iceberg commits these once, or the encoding does not separate them) |
| full metadata, metadata location, a pinned update | the version | the version | the version |

A data commit (one that adds snapshots) reads, by its footprint:

| Data commit | `concern-vector` | `blind-append` | `partition-vector` | `manifest-window` |
|---|---|---|---|---|
| blind (an append, a merge append) on one branch | the table, the schema, the specs; `kept`; `ADVANCE`, `RESET`, `DROP` of the branch's bucket; `RESET` of main's bucket where its chain lands off the snapshot it was built on (a branch other than main, absent where it lands or moved since) | the table, the specs, `kept` (its guards); `RESET` of the branch's bucket (and of main's, as under `concern-vector`), and `DROP` if it merged manifests; in v3, `DELETES_ADDED` in its files' partition buckets | as `blind-append` | of one snapshot: as `blind-append`, with its window in place of partition stamps (the snapshots since its parent are its branch's, with inline lists; in v3, no delete files added in its files' partitions) |
| validated (an overwrite, a delete, a row delta, a rewrite) on one branch | as a blind commit, with snapshot removal in place of `kept` | as `concern-vector` | `blind-append`'s guards, with snapshot removal in place of `kept`, and the schema; for each check, its kind of stamp in the partition buckets its scope names (every bucket for a range filter); in v3, `DELETES_ADDED` in the partitions it adds or removes files in | of one snapshot: `blind-append`'s guards, with snapshot removal in place of `kept`, and the schema; its window, each check judged on the manifests written since its parent |
| several branches, a staged snapshot, or `OPAQUE` | as above, for each branch it advances (main's for a staged snapshot); snapshot removal in place of `kept` | as `concern-vector` | as `concern-vector` | as `concern-vector` |

`kept` is a read of snapshot removal: where its stamp moved since the version read, the record's
parents (the snapshots its new ones were built on) must still be in the table, inline or sealed,
and so must every snapshot the table numbered after its base's last sequence number, none of
them behind the sealing line ([`ConcernEncoding.Kept`][ConcernEncoding]). An expiry of older
snapshots, the parent kept, changes neither. A snapshot added since its base may be the record's
own retry's (a producer keeps its snapshot id and manifests across retries). Only a blind record
reads `kept`, and only on a v2 or later table (a v1 table numbers no snapshots): any other reads
snapshot removal itself. A validated record's retry validates the history from the snapshot its
caller named, which may be older than its parent (a v3 row delta's deletion vectors, none named,
from the table's first), and fails where an expiry since removed one there, which the record does
not say.

[The encodings, one at a time](encodings.md) shows each with real replays; design.md's matrix
"The same table, per conflict encoding" compares them commit by commit.

### Rejection reasons

A rejected record says why (`Intention.explain`), and writers count conflicts by these reasons
(`CatalogLog.CommitCounts.conflictReasons`):

| Reason | Meaning |
|---|---|
| `table: gone` | the table was dropped |
| `whole: <why>` | the witness is the version, and it moved; `<why>` says why the encoding saw no more (`lamport`, `a read pin`, `a pointer table`, `full metadata`, `pinned …`, `commit once: …`, `touches properties`, …) |
| `concern: <concern>` | a concern the witness reads changed: `schema`, `properties`, `partition specs`, … |
| `ref: <kind>` | a ref bucket the witness reads changed: `advanced`, `reset`, `dropped manifests`; `(any ref)` for an expiry |
| `partition: <kind>` | a partition bucket the witness reads changed; `(any)` for a scope of every bucket |
| `window: <why>` | `manifest-window`'s walk of the branch found a manifest the record's checks fail, or could not walk |
| `removal: <why>` | snapshots were removed since its base, among them what the record builds on (`kept`): `its parent`, or `a snapshot added since its base` |
| `merge: <why>` | admitted, but the record cannot merge where it lands (among the reasons: it names a parent, a list or a prefix the table no longer has) |
| `sealed: <why>` | it needs a snapshot the catalog keeps in a page, which it did not bring back; or, landing past the version it read, the sealing line crossed since then a block of what it built on (`a snapshot added since its base`, `parent <id>, its block sealed since its base`), whatever came back inline since |
| `namespace: <why>`, `table: <why>`, `name: <why>`, `view: <why>` | a record the encoding does not judge failed its own check: the version it read moved (`version`), the entry is `gone`, a name is `taken` or `a name freed since` |

### Code

| | |
|---|---|
| The contract | [`ConflictEncoding`][ConflictEncoding], [`ConflictEncodings`][ConflictEncodings] |
| Stamped encodings | [`ConcernEncoding`][ConcernEncoding], [`LamportMinusPropertiesEncoding`][LamportMinusPropertiesEncoding], [`ConcernVectorEncoding`][ConcernVectorEncoding], [`BlindAppendEncoding`][BlindAppendEncoding], [`PartitionVectorEncoding`][PartitionVectorEncoding], [`ManifestWindowEncoding`][ManifestWindowEncoding] |
| `lamport` | [`LamportEncoding`][LamportEncoding] |
| What a record changes and reads | [`TableChange`][TableChange], [`Footprint`][Footprint] |
| The merge | [`Landing`][Landing], [`Landing#unmergeable`][Landing] |
| Tests | [`ConflictEncodingContract`][ConflictEncodingContract], [`TestRebaseProperties`][TestRebaseProperties], [`TestConflictMatrix`][TestConflictMatrix], [`TestConflictAttribution`][TestConflictAttribution] |

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ConflictEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncoding.java
[ConflictEncodings]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncodings.java
[ConcernEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernEncoding.java
[LamportEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LamportEncoding.java
[LamportMinusPropertiesEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LamportMinusPropertiesEncoding.java
[ConcernVectorEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernVectorEncoding.java
[BlindAppendEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/BlindAppendEncoding.java
[PartitionVectorEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/PartitionVectorEncoding.java
[ManifestWindowEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ManifestWindowEncoding.java
[TableChange]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/TableChange.java
[Footprint]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/Footprint.java
[Landing]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/Landing.java
[ConflictEncodingContract]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/ConflictEncodingContract.java
[TestRebaseProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestRebaseProperties.java
[TestConflictMatrix]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestConflictMatrix.java
[TestConflictAttribution]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestConflictAttribution.java
