# CreateNamespace

**Action 1** · `message CreateNamespace` in [catalog.proto][proto] · judged by its own
condition, not the conflict encoding · binds a name

Creates a namespace under a parent. The record names the new namespace by a late-bound id, which
replay binds to the catalog's next namespace id, and says what it requires of the parent: its
version as read (`parent_version`), or its removals as read and the name free (`parent_removals`).

## At a glance

| | |
|---|---|
| Written by | `createNamespace`, and a catalog transaction's ([`CatalogMutation#createNamespace`][CatalogMutation]); the writer chooses the condition by `fileio.catalog.create.condition`: `name` (the default) or `namespace` |
| Applies where | by name: the parent exists, has freed no name since the read, and has no child of that name; by version: the parent is at the version read |
| Changes | adds the namespace at version 1; bumps the parent's version (not its removals) |
| Rejections | by name: `name: namespace gone`, `name: a name freed since`, `name: taken`; by version: `namespace: version`, `namespace: gone`. A version or removals past the parent's, a concrete id (the root's included), a -1 that does not go with a late-bound id, a late-bound id without -1, or a name another action of the record binds too, fails the read |

### Fields

<!-- generated: fields CreateNamespace -->

|   # | Field             | Type                            | catalog.proto says                                |
| --: | ----------------- | ------------------------------- | ------------------------------------------------- |
|   1 | `id`              | int32                           | late-bound (negative); any other fails the read   |
|   3 | `parent_id`       | int32                           | 0 = root; negative if created in this transaction |
|   4 | `parent_version`  | int32, oneof `parent_condition` | must match; -1 if the parent is late-bound        |
|   6 | `parent_removals` | int32, oneof `parent_condition` | must match, and the name free; -1 if late-bound   |
|   5 | `name`            | string                          |                                                   |

<!-- end generated -->

ProtoCodec writes every field, zeros included, in the order catalog.proto declares them, so the
condition (field 4 or 6) comes before `name` (field 5). A late-bound id is a negative int32, a
5-byte varint ([wire format](../README.md#wire-format)).

### Verify

```
verify(c, S)                          c: the CreateNamespace, S: the state where its record lands
  if c.id ≥ 0:                         fail the read                 a create's id is late-bound
  p := c.parent_id
  by version (parent_version set):
    if p < 0 or c.parent_version < 0:
      if p < 0 and c.parent_version = -1: admit                     a parent created in this record
      else:                            fail the read                no pairing a writer sends
    if p is gone:                      reject "namespace: gone"
    if c.parent_version > S.namespaces[p].version:
                                       fail the read                 no writer reads one ahead
    if S.namespaces[p].version ≠ c.parent_version:
                                       reject "namespace: version"
  by name (parent_removals set):
    if p < 0 or c.parent_removals < 0:
      if p < 0 and c.parent_removals = -1: admit
      else:                            fail the read
    if S.namespaces[p] is none:        reject "name: namespace gone"
    if c.parent_removals > S.namespaces[p].removals:
                                       fail the read                 no writer reads one ahead
    if S.namespaces[p].removals ≠ c.parent_removals:
                                       reject "name: a name freed since"
    if p has a child named c.name:     reject "name: taken"
  admit
```

### Apply

```
apply(c, S)
  id := bind(c.id)                     the catalog's next namespace id, in the record's order
  S.namespaces[id] := {parent: c.parent_id, name: c.name, version: 1, removals: 0}
  S.namespaces[c.parent_id].version += 1
```

### Example

`ns.new` created by name, under `ns` (id 1), which had freed no name:

<!-- generated: dump namespace-by-name -->

```
offset  bytes                      field                              value
     0  0a 0f                      Action.create_namespace = 1        CreateNamespace, 15 bytes
     2  08 ff ff ff ff 0f            id = 1                           -1
     8  18 01                        parent_id = 3                    1
    10  30 00                        parent_removals = 6              0
    12  2a 03 6e 65 77               name = 5                         "new"
```

17 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:0a0f08ffffffff0f180130002a036e6577)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeCreateNamespace`][ProtoCodec] |
| Verify, bind, apply | [`ProtoCodec.CreateNamespaceAction#verify`][ProtoCodec], [`ProtoCodec#bindingProblem`][ProtoCodec], [`ProtoCodec.CreateNamespaceAction#bind`][ProtoCodec], [`ProtoCodec.CreateNamespaceAction#apply`][ProtoCodec] |
| Staged by | [`CatalogMutation#createNamespace`][CatalogMutation] |
| Tests | [`TestCatalogRegressions.CreatesByName`][TestCatalogRegressions], [`TestProtoActions.ByNameConflictTests`][TestProtoActions], [`TestVerifyStabilityProperties`][TestVerifyStabilityProperties], [`TestMultiWriterProperties#aRejectedBindingStaysRejectedOnceItsNameIsFree`][TestMultiWriterProperties] |

## Full description

### Two conditions

Both conditions are stable: once a record's condition fails, it fails on every later state, so a
copy of a rejected record that lands later is rejected too (S2). That is what lets a writer
report a rejection as a definite failure.

- **By version** fails on any change to the parent's children: a sibling created, dropped or
  renamed. Creates in one namespace land one at a time. A property set or removed moves nothing
  of the parent that a binding reads.
- **By name** fails only when the parent is gone, the name is taken, or the parent has freed a
  name since the read. Creates of different names land together. The removals clause is what
  keeps the condition stable: without it, a name taken and then freed again (a create and a drop
  after the read) would let a late copy of a rejected create bind the name, the ABA. Each drop of
  a table, view or child namespace there, and each rename of a table or view out of it, adds one
  to `removals`, and `removals` only grows.

What replay decides when another writer's change lands first (each cell a real replay):

<!-- generated: judge namespace -->

| Lands first            | `name`                     | `namespace`          |
| ---------------------- | -------------------------- | -------------------- |
| nothing                | ✓                          | ✓                    |
| a property of `ns` set | ✓                          | ✓                    |
| `ns.other` created     | ✓                          | `namespace: version` |
| table `ns.u` created   | ✓                          | `namespace: version` |
| `ns.old` dropped       | `name: a name freed since` | `namespace: version` |
| `ns.new` created       | `name: taken`              | `namespace: version` |

<!-- end generated -->

A writer whose create was rejected reads again and retries, up to 5 times, waiting as the commit
loop does after a lost race, then throws `ServiceUnavailableException`; if the name is taken by
then, it throws `AlreadyExistsException`.

### Edge cases

- **Missing ancestors.** A create of `a.b.c` where `a.b` does not exist creates `a`, `a.b` and
  `a.b.c` in one record, parents first. A parent created in the same record has a late-bound
  (negative) id, and the child's condition is -1 under either setting: replay checks the
  parent's create instead.
- **Properties.** A namespace created with properties is one record: its `CreateNamespace`, then
  a `SetNamespaceProperty` per property.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestVerifyStabilityProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/spec/TestVerifyStabilityProperties.java
[TestMultiWriterProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/spec/TestMultiWriterProperties.java
