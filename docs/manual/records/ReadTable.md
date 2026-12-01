# ReadTable

**Action 8** · `message ReadTable` in [catalog.proto][proto] · judged by the
[conflict encoding](../conflict/README.md) · changes nothing

A table a serializable catalog transaction read and does not write. With `refs` it is a **read
witness**: the branches and tags the transaction read, which hold while nothing it read of them
changes. Without `refs` it is a **read pin**: the table must be at the version read.

## At a glance

| | |
|---|---|
| Written by | a catalog transaction under serializable isolation, once per table it read but did not write ([`CatalogMutation#readRef`][CatalogMutation], [`CatalogMutation#readTable`][CatalogMutation]) |
| Applies where | the table exists and is at `version`; or, for a read witness on an inline table, nothing the witness reads has changed since `version` ([witnesses](../conflict/README.md#what-each-record-reads)) |
| Changes | nothing: not the table, its version or its [stamps](../conflict/stamps.md) |
| Rejections | `table: gone`, `whole: <why>`, `concern: <concern>`, `ref: advanced`, `ref: reset`; a version below 0 or past the table's fails the read |

### Fields

<!-- generated: fields ReadTable -->

|   # | Field     | Type            | catalog.proto says            |
| --: | --------- | --------------- | ----------------------------- |
|   1 | `id`      | int32           |                               |
|   2 | `version` | int32           | version that was read         |
|   3 | `refs`    | repeated string | a read witness, in name order |

<!-- end generated -->

ProtoCodec writes `id` and `version` always, then one `refs` field per ref, in name order.

### Verify

```
verify(r, S)                          r: the ReadTable, S: the state where its record lands
  if r.version < 0:               fail the read                 no writer reads one
  t := S.tables[r.id]
  if t is none:                   reject "table: gone"
  if t.version = r.version:       admit
  if t.version < r.version:       fail the read                 no writer reads one ahead
  W := witness(r, t)                  the catalog's encoding decides (Conflict, below)
  if W is the whole version:      reject "whole: " + why
  for each stamp s that W reads:      concerns first, then refs
    if t.stamps[s] > r.version:   reject reason(s)       "concern: schema", "ref: advanced", ...
  admit
```

### Apply

Nothing. The table's version stays where it is, and the encoding observes no change.

### Example

A read witness of `main`, staged on table `ns.t` (id 1) at version 4:

<!-- generated: dump read-witness -->

```
offset  bytes                      field                              value
     0  42 0a                      Action.read_table = 8              ReadTable, 10 bytes
     2  08 01                        id = 1                           1
     4  10 04                        version = 2                      4
     6  1a 04 6d 61 69 6e            refs = 3                         "main"
```

12 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:420a080110041a046d61696e)

<!-- end generated -->

A read pin of the same table:

<!-- generated: dump read-pin -->

```
offset  bytes                      field                              value
     0  42 04                      Action.read_table = 8              ReadTable, 4 bytes
     2  08 01                        id = 1                           1
     4  10 04                        version = 2                      4
```

6 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:420408011004)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeReadTable`][ProtoCodec] |
| Verify, explain | [`ProtoCodec.ReadTableAction#verify`][ProtoCodec], [`ConflictEncodings#rejection`][ConflictEncodings] |
| Witness | [`ConcernEncoding#witness`][ConcernEncoding], [`ConcernVectorEncoding#readWitness`][ConcernVectorEncoding], [`LamportMinusPropertiesEncoding#readWitness`][LamportMinusPropertiesEncoding] |
| Staged by | [`CatalogMutation#readRef`][CatalogMutation], [`CatalogMutation#readTable`][CatalogMutation], called by the fork's `BaseCatalogTransaction` |
| Tests | [`TestConflictAttribution#aSerializableReadHoldsWhileTheRefsItReadDo`][TestConflictAttribution], [`TestConflictAttribution#aSerializableReadFailsWhenTheSchemaItReadWithChanges`][TestConflictAttribution], [`TestConflictAttribution#aSerializableReadOfAPointerTableHoldsItsVersion`][TestConflictAttribution], [`ConflictEncodingContract#aReadWitnessHoldsOnlyWhileItsRefsDo`][ConflictEncodingContract] |

## Full description

### Witness or pin

A serializable transaction must fail if a table it read changed before it commits. The weakest
record that says so is a pin: the version read. A pin fails on any change, including ones that
leave what the transaction read alone: a property, an expiry, a commit to another branch. A
witness names what the transaction read instead, the refs its scans resolved (the branch, or the
tag, each named at `version` the snapshot the transaction's own check found), so the catalog's
encoding can admit it past changes to the rest of the table. A transaction sends a witness for
each table it scanned through a ref the table had, and a pin for a table it declared read
without a scan, for a scan of a ref the table did not have, and for every read when
`fileio.catalog.txn.read.witness` is off ([`LogCatalog#stageTransaction`][LogCatalog]).

A scan of a branch reads with the table's current schema, so a witness also reads the schema: a
column renamed, dropped and re-added, or promoted fails it although the branch did not move (Bug
120 (schema change escaped read witness)).

### Under each encoding

What replay decides for the read witness above when another writer's change lands first (each
cell is a real replay: [ManualFixtures][ManualFixtures]):

<!-- generated: judge read-witness -->

| Lands first                        | `lamport`        | `lamport-minus-properties`       | `concern-vector`  | `blind-append`    | `partition-vector` | `manifest-window` |
| ---------------------------------- | ---------------- | -------------------------------- | ----------------- | ----------------- | ------------------ | ----------------- |
| nothing                            | ✓                | ✓                                | ✓                 | ✓                 | ✓                  | ✓                 |
| a property set                     | `whole: lamport` | ✓                                | ✓                 | ✓                 | ✓                  | ✓                 |
| an append to main in `books`       | `whole: lamport` | `concern: other than properties` | `ref: advanced`   | `ref: advanced`   | `ref: advanced`    | `ref: advanced`   |
| an append to main in `music`       | `whole: lamport` | `concern: other than properties` | `ref: advanced`   | `ref: advanced`   | `ref: advanced`    | `ref: advanced`   |
| an append to branch `b` in `books` | `whole: lamport` | `concern: other than properties` | ✓                 | ✓                 | ✓                  | ✓                 |
| an expiry of main's first snapshot | `whole: lamport` | `concern: other than properties` | ✓                 | ✓                 | ✓                  | ✓                 |
| main rolled back                   | `whole: lamport` | `concern: other than properties` | `ref: reset`      | `ref: reset`      | `ref: reset`       | `ref: reset`      |
| a column renamed                   | `whole: lamport` | `concern: other than properties` | `concern: schema` | `concern: schema` | `concern: schema`  | `concern: schema` |

<!-- end generated -->

The same for the read pin, which every encoding holds to the version:

<!-- generated: judge read-pin -->

| Lands first                        | `lamport`        | `lamport-minus-properties` | `concern-vector`    | `blind-append`      | `partition-vector`  | `manifest-window`   |
| ---------------------------------- | ---------------- | -------------------------- | ------------------- | ------------------- | ------------------- | ------------------- |
| nothing                            | ✓                | ✓                          | ✓                   | ✓                   | ✓                   | ✓                   |
| a property set                     | `whole: lamport` | `whole: a read pin`        | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` |
| an append to main in `books`       | `whole: lamport` | `whole: a read pin`        | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` |
| an append to main in `music`       | `whole: lamport` | `whole: a read pin`        | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` |
| an append to branch `b` in `books` | `whole: lamport` | `whole: a read pin`        | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` |
| an expiry of main's first snapshot | `whole: lamport` | `whole: a read pin`        | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` |
| main rolled back                   | `whole: lamport` | `whole: a read pin`        | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` |
| a column renamed                   | `whole: lamport` | `whole: a read pin`        | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` | `whole: a read pin` |

<!-- end generated -->

- `lamport` keeps no stamps, so any change fails a read.
- `lamport-minus-properties` stamps properties apart from the rest, and a witness reads the rest.
- `concern-vector` and the encodings built on it read the schema and two stamps of each ref's
  bucket: `ADVANCE` (a commit to the branch) and `RESET` (any other move). A ref shares its bucket
  with the refs whose names hash alike ([buckets](../conflict/stamps.md#buckets)), so a commit to
  another branch in the same bucket fails the witness too: a false conflict, never a missed one.

The read witness of main under `concern-vector`, after an append to branch `b` ([reading the
figure](../conflict/README.md#reading-the-figures)):

<!-- generated: grid read-witness concern-vector append-b -->

`read-witness` under `concern-vector`, after an append to branch `b` in `books`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ○      ·     ·    ·     ·

                  0         1
ref bucket        0123456789012345
  ADVANCE         ○··●············
  RESET           ○···············
  DROP            ················
                  main 0, b 3

○ read   ● changed since 4   ✗ read and changed: a conflict
✓ admitted
```

<!-- end generated -->

### Edge cases

- **A pointer table.** Replay sees no refs of a table kept in a metadata file, so a witness there
  is the version: `whole: a pointer table`.
- **A rename.** A rename stamps every stamp, so a witness of the renamed table fails on its first
  stamp, the schema's: `concern: schema`. The transaction read the table by its old name.
- **A table the transaction drops.** It sends no `ReadTable` for it: the drop holds the table
  to the version it read.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[ConflictEncodings]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncodings.java
[ConcernEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernEncoding.java
[ConcernVectorEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConcernVectorEncoding.java
[LamportMinusPropertiesEncoding]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LamportMinusPropertiesEncoding.java
[TestConflictAttribution]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestConflictAttribution.java
[ConflictEncodingContract]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/ConflictEncodingContract.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[ManualFixtures]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/ManualFixtures.java
