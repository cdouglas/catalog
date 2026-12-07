# DropNamespace

**Action 2** · `message DropNamespace` in [catalog.proto][proto] · judged by the namespace's
version (its children's), not the conflict encoding · frees a name

Drops an empty namespace. The record names the namespace by id and gives the version its writer
read, the version of the namespace's children. Replay applies it only where the namespace is
still at that version, whatever its properties' version. Whether the namespace is empty is the
writer's check, made on its read; the version keeps that check true where the record lands.

## At a glance

| | |
|---|---|
| Written by | `dropNamespace` ([`LogCatalog#dropNamespace`][LogCatalog]), and a catalog transaction's ([`CatalogMutation#dropNamespace`][CatalogMutation]); each first checks on its read that the namespace is empty but for what the same transaction drops or renames out |
| Applies where | the namespace is at `version`, whatever its `properties_version` |
| Changes | removes the namespace with its properties; bumps its parent's version and removals |
| Rejections | `namespace: version`, `namespace: gone`; a version below 0 or past the namespace's, or a drop of the root, fails the read |

### Fields

<!-- generated: fields DropNamespace -->

|   # | Field     | Type  | catalog.proto says    |
| --: | --------- | ----- | --------------------- |
|   1 | `id`      | int32 |                       |
|   2 | `version` | int32 | must match for commit |

<!-- end generated -->

ProtoCodec writes both fields always. A transaction never drops a namespace it creates, so `id` is
never late-bound.

### Verify

```
verify(d, S)                          d: the DropNamespace, S: the state where its record lands
  if d.version < 0:                    fail the read                 no writer reads one
  if d.id = 0:                         fail the read                 no writer drops the root
  v := S.namespaces[d.id].version      -1 if it is gone
  if v ≠ d.version:
    if v < 0:                          reject "namespace: gone"
    if v < d.version:                  fail the read                 no writer reads one ahead
    else:                              reject "namespace: version"
  admit
```

### Apply

```
apply(d, S)
  p := S.namespaces[d.id].parent
  remove S.namespaces[d.id] and its properties
  S.namespaces[p].version += 1
  S.namespaces[p].removals += 1        a name freed in p
```

### Example

`ns.old` (id 2), empty, at version 1:

<!-- generated: dump drop-namespace -->

```
offset  bytes                      field                              value
     0  12 04                      Action.drop_namespace = 2          DropNamespace, 4 bytes
     2  08 02                        id = 1                           2
     4  10 01                        version = 2                      1
```

6 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:120408021001)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeDropNamespace`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.DropNamespaceAction#verify`][ProtoCodec], [`ProtoCodec.DropNamespaceAction#explain`][ProtoCodec], [`ProtoCodec.DropNamespaceAction#apply`][ProtoCodec] |
| Staged by | [`CatalogMutation#dropNamespace`][CatalogMutation], from [`LogCatalog#dropNamespace`][LogCatalog] |
| Tests | [`TestProtoActions.DropNamespaceTests`][TestProtoActions], [`TestCatalogRegressions.DropNamespaceAndChild`][TestCatalogRegressions], [`TestCatalogRegressions.ATransactionThatEmptiesANamespaceAndDropsIt`][TestCatalogRegressions], [`TestCatalogRegressions.DropNamespaceWithANewInlineTable`][TestCatalogRegressions] |

## Full description

### Empty, by the version

Replay does not look for children. The writer checks that the namespace is empty on the catalog
it read ([`CatalogMutation#dropNamespace`][CatalogMutation] throws `NamespaceNotEmptyException`).
The version keeps that true where the record lands: every change that gives a namespace a child
bumps its version, whether it creates a table, view or child namespace in it or renames a table
or view into it. A drop that finds the version it read therefore finds the namespace as empty as
it read it. Other changes of its children bump the version too: a table or child dropped or
renamed out. Those fail the drop although the namespace would still be empty, a false conflict
that the writer resolves by reading again. A property set or removed moves the namespace's
`properties_version` alone, which the drop does not read: the drop removes the properties
whatever they are.

The drop holds the namespace to its version, not to the `removals` count by which creates by
name commute ([CreateNamespace](CreateNamespace.md#two-conditions)). Removals move only when a
name in the namespace is freed, so a create there leaves them as they were although the namespace
is no longer empty; and whatever moves them bumps the version too. The namespace's own removals
play no part in its drop. The drop moves its parent's ([Its name](#edge-cases)).

What replay decides when another writer's change lands first (each cell a real replay, run under
every conflict encoding, which must agree):

<!-- generated: judge drop-namespace nothing old-property old-child old-table old-dropped ns-property ns-child -->

| Lands first                | Under every encoding |
| -------------------------- | -------------------- |
| nothing                    | ✓                    |
| a property of `ns.old` set | ✓                    |
| `ns.old.x` created         | `namespace: version` |
| table `ns.old.u` created   | `namespace: version` |
| `ns.old` dropped           | `namespace: gone`    |
| a property of `ns` set     | ✓                    |
| `ns.other` created         | ✓                    |

<!-- end generated -->

A rejected drop is tried again on a fresh read, up to 5 times, waiting as the commit loop does
after a lost race; after that, `dropNamespace` throws `ServiceUnavailableException`. If a fresh
read finds the namespace no longer empty, it throws `NamespaceNotEmptyException`; if it finds the
namespace gone, it returns false.

### In a catalog transaction

A transaction may empty a namespace and then drop it: drop its tables and views or rename them
out, drop its children, then drop it. Its record
puts the namespace drops last, children before parents, each giving the version the transaction
read. Replay verifies every action of a record on the state before the record, where the
namespace is still at that version, and then applies them in order. So the drops of the
namespace's own tables, which bump its version, do not fail the drop that follows them.

A record that drops a namespace and also creates or changes something in it (a create there, a
property, a rename into it) fails the read, naming the record. The writer never stages one.

### Edge cases

- **The root.** Namespace 0 is never dropped: no writer sends its drop, and a record that holds
  one fails the read.
- **A namespace the transaction creates.** It cannot be dropped in the same transaction
  (`IllegalArgumentException`). Dropping it would cancel the create, and the create's condition
  with it, so the empty record would land even after another writer created the same namespace.
- **Its properties.** They go with it. A namespace created later under the same name has a new
  id and no properties.
- **Its name.** The drop adds one to the parent's `removals`, which rejects any create by name in
  the parent staged on a read from before the drop: `name: a name freed since`
  ([CreateNamespace](CreateNamespace.md#two-conditions)).

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
