# SetNamespaceProperty

**Action 3** · `message SetNamespaceProperty` in [catalog.proto][proto] · judged by the
namespace's existence alone, not the conflict encoding · changes a namespace's properties

Sets one property of a namespace. A record carries one of these for each property it sets. Replay
applies them wherever the namespace still exists, after whatever changed of it since its writer's
read: two sets of one key apply in log order, and the later one's value stands.

## At a glance

| | |
|---|---|
| Written by | `setProperties` ([`LogCatalog#setProperties`][LogCatalog]), a namespace's create with properties, and a catalog transaction's property changes ([`CatalogMutation#updateProperties`][CatalogMutation]) |
| Applies where | the namespace exists, whatever changed of it since the writer's read (its children, its other properties, this key); for a namespace the record creates (its late-bound id), wherever that create applies |
| Changes | sets the property; nothing else of the namespace (not its version or its removals) |
| Rejections | `namespace: gone`; a late-bound id that no earlier create of the record defines fails the read |

### Fields

<!-- generated: fields SetNamespaceProperty -->

|   # | Field                | Type                          | catalog.proto says                      |
| --: | -------------------- | ----------------------------- | --------------------------------------- |
|   1 | `namespace_id`       | int32                         | negative if created in this transaction |
|   2 | `properties_version` | int32, oneof `condition`      |                                         |
|   5 | `merge`              | MergeByKey, oneof `condition` |                                         |
|   3 | `key`                | string                        |                                         |
|   4 | `value`              | string                        |                                         |

<!-- end generated -->

ProtoCodec writes all three fields always. A namespace that the same record creates is named by
its late-bound id. Replay binds the id when it applies the create, which comes first in the
record.

### Verify

```
verify(s, S)                          s: the SetNamespaceProperty, S: the state where its record lands
  n := s.namespace_id                  n < 0: a namespace this record creates, late-bound
  if n < 0:                            admit                         its create, earlier in the record
  if S has no namespace n:             reject "namespace: gone"
  admit
```

A namespace's id is never reused, so a set rejected because its namespace is gone stays rejected
on every later state, however many namespaces of its name are created since.

### Apply

```
apply(s, S)
  n := bind(s.namespace_id)            a late-bound id: the namespace the record created
  S.namespaces[n].properties[s.key] := s.value
```

### Example

`comment` set to `sales` on `ns` (id 1):

<!-- generated: dump set-property -->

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
| Tests | [`TestProtoActions.SetNamespacePropertyTests`][TestProtoActions], [`TestCatalogRegressions.PropertiesOfANamespaceATransactionCreates`][TestCatalogRegressions], [`TestCatalogRegressions.PropertyChangesOfANamespaceRacing`][TestCatalogRegressions] |

## Full description

### One action for each property

`setProperties` with several properties writes one record with an action for each. Replay
verifies every action on the state before the record and then applies them in order. A property
set to the value it already has is still set: the record names every key its caller passed.

### A property change merges by key

A set reads nothing of its namespace but that it exists (docs/SPEC.md "Property Changes"). It
conflicts with no other change of the namespace: not with a property set or removed since its
writer's read, of another key or of its own (which it then follows, in log order: last writer
wins), not with a change of the namespace's children, nor with commits to its tables. That is what
`setProperties` asks for, as Iceberg's `SupportsNamespaces` gives it: the keys it names take the
values it gives, whatever other writers do to other keys; JDBC runs it as one database
transaction, tried again on a fresh read, and a REST server applies it to the namespace as it is.
Only the namespace's drop rejects it.

What replay decides when another writer's change lands first (each cell a real replay, run under
every conflict encoding, which must agree):

<!-- generated: judge set-property nothing ns-property ns-comment ns-child ns-table old-dropped t-append old-property -->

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
set, a write that reads nothing, binds at its commit, staged on the read the commit stages on
([CATALOG_TRANSACTIONS.md](../../CATALOG_TRANSACTIONS.md) "One read").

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
