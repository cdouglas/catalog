# RenameView

**Action 17** · `message RenameView` in [catalog.proto][proto] · judged by the view's version and
its new name's condition, not the conflict encoding · frees a name and binds one

Moves a view to a new name, in its namespace or another, as a [RenameTable](RenameTable.md)
moves a table. The view keeps its id and metadata. The record gives the version its writer read
of the view, and binds the new name as a create's, across tables and views.

## At a glance

| | |
|---|---|
| Written by | `renameView` ([`LogCatalog#renameView`][LogCatalog]) and a catalog transaction's view rename ([`CatalogMutation#renameView`][CatalogMutation]); the new name's condition by `fileio.catalog.create.condition` |
| Applies where | the view is at `version`, and the new name binds in the destination: by name, the namespace exists, has freed no name since the read, and no table or view there has the name; by version, the namespace is at the version read |
| Changes | moves the view to the new name and bumps its version, which becomes its `identity_version`; bumps the version and removals of the namespace it leaves, and the version of the one it enters if that is another |
| Rejections | the view's: `view: version`, `view: gone` (a version below 0 or past the view's fails the read); then the new name's, as a CreateTable's: by name `name: namespace gone`, `name: a name freed since`, `name: taken`; by version `namespace: version`, `namespace: gone` (a version or removals past the namespace's, a -1 that does not go with a late-bound id, or a name another action of the record binds too, fails the read) |

### Fields

<!-- generated: fields RenameView -->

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
destination the same record creates is named by its late-bound id, with -1 for either condition.

### Verify

```
verify(r, S)                          r: the RenameView, S: the state where its record lands
  if r.version < 0:                    fail the read                 no writer reads one
  v := S.views[r.id].version           -1 if it is gone
  if v ≠ r.version:
    if v < 0:                          reject "view: gone"
    if v < r.version:                  fail the read                 no writer reads one ahead
    else:                              reject "view: version"
  the new name binds in r.new_namespace_id as a CreateTable's name binds (CreateTable, Verify),
  with r.new_namespace_version or r.new_namespace_removals, and r.new_name
  admit
```

### Apply

```
apply(r, S)
  w := S.views[r.id]
  o := w.namespace
  m := bind(r.new_namespace_id)
  w.namespace, w.name := m, r.new_name
  w.version := r.version + 1
  w.identity_version := r.version + 1  a change of its properties read before fails
  S.namespaces[o].version += 1
  S.namespaces[o].removals += 1        a name freed in o, even when m = o
  if m ≠ o:  S.namespaces[m].version += 1
```

### Example

View `ns.w` (id 1, at version 1) renamed to `ns.y` by name, in `ns` (id 1), which had freed no
name:

<!-- generated: dump rename-view-by-name -->

```
offset  bytes                      field                              value
     0  8a 01 0b                   Action.rename_view = 17            RenameView, 11 bytes
     3  08 01                        id = 1                           1
     5  10 01                        version = 2                      1
     7  18 01                        new_namespace_id = 3             1
     9  30 00                        new_namespace_removals = 6       0
    11  2a 01 79                     new_name = 5                     "y"
```

14 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:8a010b08011001180130002a0179)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeRenameView`][ProtoCodec] |
| Verify, bind, apply | [`ProtoCodec.RenameViewAction#verify`][ProtoCodec], [`ProtoCodec.RenameViewAction#explain`][ProtoCodec], [`ProtoCodec#versionProblem`][ProtoCodec], [`ProtoCodec#bindingProblem`][ProtoCodec], [`ProtoCodec.RenameViewAction#bind`][ProtoCodec], [`ProtoCodec.RenameViewAction#apply`][ProtoCodec], [`CatalogState.Builder#renameView`][CatalogState] |
| Staged by | [`CatalogMutation#renameView`][CatalogMutation], from [`LogCatalog#renameView`][LogCatalog] |
| Tests | [`TestViewActions.DropsAndRenames`][TestViewActions], [`TestViewActions.SharedNames`][TestViewActions], [`TestCatalogRegressions.AGoneViewSaysGone`][TestCatalogRegressions], [`TestLocalViewCatalog`][TestLocalViewCatalog] |

## Full description

### Two checks

The view's version comes first: any change to the view since the writer's read rejects the
rename. The new name then binds as a create's, against the destination's tables and views alike:

<!-- generated: judge rename-view nothing w-property w-dropped ns-property ns-x ns-y old-dropped -->

| Lands first                   | `name`                     | `namespace`          |
| ----------------------------- | -------------------------- | -------------------- |
| nothing                       | ✓                          | ✓                    |
| a property of view `ns.w` set | `view: version`            | `view: version`      |
| view `ns.w` dropped           | `view: gone`               | `view: gone`         |
| a property of `ns` set        | ✓                          | ✓                    |
| table `ns.x` created          | ✓                          | `namespace: version` |
| table `ns.y` created          | `name: taken`              | `namespace: version` |
| `ns.old` dropped              | `name: a name freed since` | `namespace: version` |

<!-- end generated -->

A rejected rename is tried again on a fresh read, up to 5 times, waiting as the commit loop does
after a lost race; after that, `renameView` throws `ServiceUnavailableException`. Each try stages
on its read: `NoSuchViewException` if the view is gone, `NoSuchNamespaceException` if the
destination namespace is, and `AlreadyExistsException` if a table or view has the new name.

### Edge cases

- **Within its namespace.** A rename that stays in its namespace frees one name there and takes
  another: it adds one to the namespace's removals, as a drop does.
- **In a catalog transaction.** The record holds renames of tables and views together, after
  drops and updates, each out of a name before any into it; a cycle (a swap) is refused as it is
  staged. A rename into a name its own record frees binds by the destination's version, as a
  table's does ([RenameTable](RenameTable.md#edge-cases)).
- **Updates staged before it.** The view's version moves with the rename, so an
  [UpdateView](UpdateView.md) staged on a read from before it is rejected: `view: version`.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestViewActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestViewActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
[TestLocalViewCatalog]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestLocalViewCatalog.java
