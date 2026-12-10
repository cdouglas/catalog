# SetNamespaceProperty

**Action 3** · `message SetNamespaceProperty` in [catalog.proto][proto] · judged by the
version of the namespace's properties (versioned) or its existence alone (by key), not the
conflict encoding · changes a namespace's properties

Sets one property of a namespace. A record carries one of these for each property it sets, in its
writer's form (`fileio.catalog.property.merge`, [SPEC.md][SPEC] "Property Changes"). Versioned,
the default, each gives the version of the namespace's properties its writer read, and replay
applies it only where the properties are still at that version. By key, replay applies it
wherever the namespace still exists, after whatever changed of it since its writer's read: two
sets of one key apply in log order, and the later one's value stands.

## At a glance

| | |
|---|---|
| Written by | `setProperties` ([`LogCatalog#setProperties`][LogCatalog]), a namespace's create with properties, and a catalog transaction's property changes ([`CatalogMutation#updateProperties`][CatalogMutation]) |
| Applies where | versioned: the namespace's properties are at `properties_version`, whatever its version (its children's); by key: the namespace exists, whatever changed of it since the writer's read (its children, its other properties, this key); for a namespace the record creates (its late-bound id; versioned, with -1), wherever that create applies |
| Changes | sets the property; bumps the namespace's `properties_version` (not its version or its removals), in either form |
| Rejections | `namespace: properties` (versioned), `namespace: gone`; a version past the namespace's properties', a -1 that does not go with a late-bound id, or a late-bound id with a version, fails the read |

### Fields

<!-- generated: fields SetNamespaceProperty -->

|   # | Field                | Type                          | catalog.proto says                      |
| --: | -------------------- | ----------------------------- | --------------------------------------- |
|   1 | `namespace_id`       | int32                         | negative if created in this transaction |
|   2 | `properties_version` | int32, oneof `condition`      | versioned: must match; -1 if late-bound |
|   5 | `merge`              | MergeByKey, oneof `condition` | by key: the namespace exists            |
|   3 | `key`                | string                        |                                         |
|   4 | `value`              | string                        |                                         |

<!-- end generated -->

ProtoCodec writes the id, the key, the value and the member of `condition` its writer's form
names, even when it is 0 (a `properties_version` of 0; `merge`, an empty message); a set with
neither member reads as versioned at 0. A namespace that the same record creates is named by its
late-bound id, versioned with `properties_version` -1. Replay binds the id when it applies the
create, which comes first in the record. Only a late-bound id comes with -1, and it with nothing
else: replay fails the read on any other pairing.

### Verify

```
verify(s, S)                          s: the SetNamespaceProperty, S: the state where its record lands
  n := s.namespace_id                  n < 0: a namespace this record creates, late-bound
  if s has merge:                      by key
    if n < 0:                          admit                         its create, earlier in the record
    if S has no namespace n:           reject "namespace: gone"
    admit
  if n < 0 or s.properties_version < 0:                              versioned
    if n < 0 and s.properties_version = -1: admit
    else:                              fail the read                 no pairing a writer sends
  v := S.namespaces[n].properties_version   -1 if it is gone
  if v ≠ s.properties_version:
    if v < 0:                          reject "namespace: gone"
    if v < s.properties_version:       fail the read                 no writer reads one ahead
    else:                              reject "namespace: properties"
  admit
```

A namespace's id is never reused and its properties' version only grows, so a set rejected
stays rejected on every later state, however many namespaces of its name are created since.

### Apply

```
apply(s, S)
  n := bind(s.namespace_id)            a late-bound id: the namespace the record created
  S.namespaces[n].properties[s.key] := s.value
  S.namespaces[n].properties_version += 1
```

### Example

`comment` set to `sales` on `ns` (id 1), whose properties no record has changed (version 0),
versioned:

<!-- generated: dump set-property -->

```
offset  bytes                      field                              value
     0  1a 14                      Action.set_namespace_property = 3  SetNamespaceProperty, 20 bytes
     2  08 01                        namespace_id = 1                 1
     4  10 00                        properties_version = 2           0
     6  1a 07 63 6f 6d 6d 65 6e …    key = 3                          "comment"
    15  22 05 73 61 6c 65 73         value = 4                        "sales"
```

22 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:1a14080110001a07636f6d6d656e74220573616c6573)

<!-- end generated -->

The same set by key:

<!-- generated: dump set-property-by-key -->

```
offset  bytes                      field                              value
     0  1a 14                      Action.set_namespace_property = 3  SetNamespaceProperty, 20 bytes
     2  08 01                        namespace_id = 1                 1
     4  2a 00                        merge = 5                        MergeByKey, 0 bytes
     6  1a 07 63 6f 6d 6d 65 6e …    key = 3                          "comment"
    15  22 05 73 61 6c 65 73         value = 4                        "sales"
```

22 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:1a1408012a001a07636f6d6d656e74220573616c6573)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeSetNamespaceProperty`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.SetNamespacePropertyAction#verify`][ProtoCodec], [`ProtoCodec.SetNamespacePropertyAction#explain`][ProtoCodec], [`ProtoCodec.SetNamespacePropertyAction#bind`][ProtoCodec], [`ProtoCodec.SetNamespacePropertyAction#apply`][ProtoCodec] |
| Staged by | [`CatalogMutation#updateProperties`][CatalogMutation] and [`CatalogMutation#createNamespace`][CatalogMutation], from [`LogCatalog#setProperties`][LogCatalog] and [`LogCatalog#createNamespace`][LogCatalog] |
| Tests | [`TestProtoActions.SetNamespacePropertyTests`][TestProtoActions], [`TestProtoActions.VersionedNamespacePropertyTests`][TestProtoActions], [`TestCatalogRegressions.PropertiesOfANamespaceATransactionCreates`][TestCatalogRegressions], [`TestCatalogRegressions.PropertyChangesOfANamespaceRacing`][TestCatalogRegressions], [`TestPropertyMerge`][TestPropertyMerge] |

## Full description

### One action for each property

`setProperties` with several properties writes one record with an action for each, all in its
writer's form, versioned ones all giving the version of the properties the writer read. Replay
verifies every action on the state before the record, where the properties are at that version,
and then applies them in order, each bumping it: a record that sets three properties moves them
three versions on. A property set to the value it already has is still set, and still bumps the
version: the record names every key its caller passed.

### Versioned: judged by the properties' version

A namespace has two versions: its own, of its children, which every table, view or child
namespace created, dropped, or renamed in or out moves, and which its drop and a binding by
version read; and `properties_version`, of its properties, which only property changes move, of
either form, and versioned ones read. A versioned property set conflicts with another property set
or removed since its writer's read, even of a different key: one version covers them all. It does
not conflict with a change of the namespace's children, with commits to its tables, or with
changes to a child namespace's own properties: none moves its properties' version.

What replay decides when another writer's change lands first (each cell a real replay, run under
every conflict encoding, which must agree):

<!-- generated: judge set-property nothing ns-property ns-comment ns-child ns-table old-dropped t-append old-property -->

| Lands first                | Under every encoding    |
| -------------------------- | ----------------------- |
| nothing                    | ✓                       |
| a property of `ns` set     | `namespace: properties` |
| `comment` of `ns` removed  | `namespace: properties` |
| `ns.other` created         | ✓                       |
| table `ns.u` created       | ✓                       |
| `ns.old` dropped           | ✓                       |
| an append to `ns.t`        | ✓                       |
| a property of `ns.old` set | ✓                       |

<!-- end generated -->

A rejected record is tried again on a fresh read, up to 5 times, waiting as the commit loop does
after a lost race; after that, `setProperties` throws `ServiceUnavailableException`. Two writers
setting different properties of one namespace at once land one after the other: the second's
first record is rejected, and its retry, staged on a read that holds the first's change, lands.

### By key: judged by the namespace's existence

A set by key reads nothing of its namespace but that it exists. It conflicts with no other change
of the namespace: not with a property set or removed since its writer's read, of another key or of
its own (which it then follows, in log order: last writer wins), not with a change of the
namespace's children, nor with commits to its tables. That is what `setProperties` asks for, as
Iceberg's `SupportsNamespaces` gives it: the keys it names take the values it gives, whatever other
writers do to other keys; JDBC runs it as one database transaction, tried again on a fresh read,
and a REST server applies it to the namespace as it is. Only the namespace's drop rejects it:

<!-- generated: judge set-property-by-key nothing ns-property ns-comment ns-child ns-table old-dropped t-append old-property -->

| Lands first                | Under every encoding |
| -------------------------- | -------------------- |
| nothing                    | ✓                    |
| a property of `ns` set     | ✓                    |
| `comment` of `ns` removed  | ✓                    |
| `ns.other` created         | ✓                    |
| table `ns.u` created       | ✓                    |
| `ns.old` dropped           | ✓                    |
| an append to `ns.t`        | ✓                    |
| a property of `ns.old` set | ✓                    |

<!-- end generated -->

A record rejected because its namespace is gone is tried again on a fresh read, which finds no
namespace: `setProperties` throws `NoSuchNamespaceException`. A catalog transaction's property
set, in either form a write that reads nothing, binds at its commit, staged on the read the commit
stages on ([CATALOG_TRANSACTIONS.md](../../CATALOG_TRANSACTIONS.md) "One read").

### Edge cases

- **A namespace the record creates.** Its `CreateNamespace` comes first, then one
  `SetNamespaceProperty` for each property, each with the create's late-bound id
  ([CreateNamespace](CreateNamespace.md#edge-cases)).
- **A key changed twice in one transaction.** The transaction keeps one change for each key, the
  last: a set and then a removal sends only a
  [`RemoveNamespaceProperty`](RemoveNamespaceProperty.md).
- **A namespace the transaction drops.** The drop discards the transaction's property changes
  to that namespace. A record that holds both fails the read; the writer never stages one.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
[TestPropertyMerge]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestPropertyMerge.java
[SPEC]: ../../SPEC.md
