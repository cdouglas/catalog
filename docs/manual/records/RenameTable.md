# RenameTable

**Action 11** · `message RenameTable` in [catalog.proto][proto] · judged by the table's version
and its new name's condition, not the conflict encoding · frees a name and binds one

Moves a table to a new name, in its namespace or another. The table keeps its id, and with it
everything the catalog keeps by id: its metadata or metadata file, its inline lists and its
conflict encoding's stamps. The record gives the version its writer read of the table, and binds
the new name as a [CreateTable](CreateTable.md) binds its name, by the destination's version or by
its removals and the name free.

## At a glance

| | |
|---|---|
| Written by | `renameTable` ([`LogCatalog#renameTable`][LogCatalog]) and a catalog transaction's rename ([`CatalogMutation#renameTable`][CatalogMutation]); the new name's condition by `fileio.catalog.create.condition` |
| Applies where | the table is at `version`, and the new name binds in the destination: by name, the namespace exists, has freed no name since the read, and no table or view there has the name; by version, the namespace is at the version read |
| Changes | moves the table to the new name and bumps its version, every stamp of its encoding with it; bumps the version and removals of the namespace it leaves, and the version of the one it enters if that is another |
| Rejections | the table's: `table: version`, `table: gone` (a version below 0 or past the table's fails the read); then the new name's, as a CreateTable's: by name `name: namespace gone`, `name: a name freed since`, `name: taken`; by version `namespace: version`, `namespace: gone` (a version or removals past the namespace's, a -1 that does not go with a late-bound id, or a name another action of the record binds too, fails the read) |

### Fields

<!-- generated: fields RenameTable -->

|   # | Field                    | Type                                   | catalog.proto says                                  |
| --: | ------------------------ | -------------------------------------- | --------------------------------------------------- |
|   1 | `id`                     | int32                                  |                                                     |
|   2 | `version`                | int32                                  | must match                                          |
|   3 | `new_namespace_id`       | int32                                  | negative if created in this transaction             |
|   4 | `new_namespace_version`  | int32, oneof `new_namespace_condition` | must match; -1 if late-bound                        |
|   6 | `new_namespace_removals` | int32, oneof `new_namespace_condition` | must match, and the new name free; -1 if late-bound |
|   5 | `new_name`               | string                                 |                                                     |

<!-- end generated -->

ProtoCodec writes every field, zeros included, in the order catalog.proto declares them. A
destination the same record creates is named by its late-bound id, with -1 for either condition;
the table itself is never late-bound (a rename of a table its own transaction creates is no rename:
the record creates it under its final name).

### Verify

```
verify(r, S)                          r: the RenameTable, S: the state where its record lands
  if r.version < 0:                    fail the read                 no writer reads one
  v := S.tables[r.id].version          -1 if it is gone
  if v ≠ r.version:
    if v < 0:                          reject "table: gone"
    if v < r.version:                  fail the read                 no writer reads one ahead
    else:                              reject "table: version"
  the new name binds in r.new_namespace_id as a CreateTable's name binds (CreateTable, Verify),
  with r.new_namespace_version or r.new_namespace_removals, and r.new_name
  admit
```

### Apply

```
apply(r, S)
  t := S.tables[r.id]
  o := t.namespace
  m := bind(r.new_namespace_id)
  t.namespace, t.name := m, r.new_name
  t.version := r.version + 1
  every stamp of t's conflict encoding := t.version      the whole table changed
  S.namespaces[o].version += 1
  S.namespaces[o].removals += 1        a name freed in o, even when m = o
  if m ≠ o:  S.namespaces[m].version += 1
```

### Example

`ns.t` (id 1, at version 4) renamed to `ns.v` by name, in `ns` (id 1), which had freed no name:

<!-- generated: dump rename-table-by-name -->

```
offset  bytes                      field                              value
     0  5a 0b                      Action.rename_table = 11           RenameTable, 11 bytes
     2  08 01                        id = 1                           1
     4  10 04                        version = 2                      4
     6  18 01                        new_namespace_id = 3             1
     8  30 00                        new_namespace_removals = 6       0
    10  2a 01 76                     new_name = 5                     "v"
```

13 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:5a0b08011004180130002a0176)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeRenameTable`][ProtoCodec] |
| Verify, bind, apply | [`ProtoCodec.RenameTableAction#verify`][ProtoCodec], [`ProtoCodec.RenameTableAction#explain`][ProtoCodec], [`ProtoCodec#versionProblem`][ProtoCodec], [`ProtoCodec#bindingProblem`][ProtoCodec], [`ProtoCodec.RenameTableAction#bind`][ProtoCodec], [`ProtoCodec.RenameTableAction#apply`][ProtoCodec], [`CatalogState.Builder#renameTable`][CatalogState], [`ConflictEncodings#observe`][ConflictEncodings] |
| Staged by | [`CatalogMutation#renameTable`][CatalogMutation], from [`LogCatalog#renameTable`][LogCatalog] |
| Tests | [`TestProtoActions.RenameTableTests`][TestProtoActions], [`TestCatalogRegressions.RenameRacingTheSameRename`][TestCatalogRegressions], [`TestCatalogRegressions.ARenameIntoANameItsTransactionFrees`][TestCatalogRegressions], [`TestCatalogRegressions.ADropOfANameARenameTook`][TestCatalogRegressions] |

## Full description

### Two checks

The table's version comes first: any commit to the table since the writer's read rejects the
rename, a property set as surely as an append, as it rejects a [DropTable](DropTable.md). The new
name then binds as a create's, so the two create conditions differ here as they do for a create:

<!-- generated: judge rename-table nothing t-property t-append t-dropped ns-property ns-x ns-v old-dropped -->

| Lands first              | `name`                     | `namespace`          |
| ------------------------ | -------------------------- | -------------------- |
| nothing                  | ✓                          | ✓                    |
| a property of `ns.t` set | `table: version`           | `table: version`     |
| an append to `ns.t`      | `table: version`           | `table: version`     |
| `ns.t` dropped           | `table: gone`              | `table: gone`        |
| a property of `ns` set   | ✓                          | ✓                    |
| table `ns.x` created     | ✓                          | `namespace: version` |
| table `ns.v` created     | `name: taken`              | `namespace: version` |
| `ns.old` dropped         | `name: a name freed since` | `namespace: version` |

<!-- end generated -->

A rename into the namespace it leaves frees one name there and takes another: it adds one to the
namespace's removals, so a create by name staged on a read from before it fails (`name: a name
freed since`), as after a drop.

A rejected rename is tried again on a fresh read, up to 5 times, waiting as the commit loop does
after a lost race; after that, `renameTable` throws `ServiceUnavailableException`. Each try stages
on its read, which checks the source first: `NoSuchTableException` if it is gone, then
`NoSuchNamespaceException` if the destination namespace is, and `AlreadyExistsException` if a
table or view has the new name.

### Commits staged before the rename

A rename moves every stamp of the table's encoding, as a change to the whole table: a commit
staged on a read from before it is rejected under every encoding, though the rename changed none
of the table's metadata. A handle to the old name cannot commit to the renamed table.

<!-- generated: judge append nothing t-renamed -->

| Lands first              | `lamport`        | `lamport-minus-properties`       | `concern-vector`  | `blind-append`             | `partition-vector`         | `manifest-window`          |
| ------------------------ | ---------------- | -------------------------------- | ----------------- | -------------------------- | -------------------------- | -------------------------- |
| nothing                  | ✓                | ✓                                | ✓                 | ✓                          | ✓                          | ✓                          |
| `ns.t` renamed to `ns.v` | `whole: lamport` | `concern: other than properties` | `concern: schema` | `concern: partition specs` | `concern: partition specs` | `concern: partition specs` |

<!-- end generated -->

### Edge cases

- **In a catalog transaction.** The record holds renames after drops and updates, each rename out
  of a name before any into it; a cycle of renames (a swap) is refused as it is staged. A rename
  into a name its own record frees, by a drop or a rename out, binds by the destination's version
  whatever the writer's condition: every action verifies on the state before the record, where
  the name is still held.
- **A rename and a drop of one table.** A record that renames a table and drops it fails the
  read; the writer never stages one. A transaction drops a renamed table by its name in the read,
  with no rename.
- **Views.** Tables and views share one set of names: a rename into a view's name is refused as
  it is staged, and fails at replay as `name: taken` by name or `namespace: version` by version,
  the view's create having moved the namespace. A view moves by its own
  [RenameView](RenameView.md).

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[ConflictEncodings]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncodings.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
