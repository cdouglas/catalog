# RemoveNamespaceProperty

**Action 4** · `message RemoveNamespaceProperty` in [catalog.proto][proto] · judged by the
namespace's existence alone, not the conflict encoding · changes a namespace's properties

Removes one property of a namespace. It is a [SetNamespaceProperty](SetNamespaceProperty.md)
without a value: a record carries one for each key it removes, and replay applies them wherever
the namespace still exists, after whatever changed of it since its writer's read.

## At a glance

| | |
|---|---|
| Written by | `removeProperties` ([`LogCatalog#removeProperties`][LogCatalog]) and a catalog transaction's property changes ([`CatalogMutation#updateProperties`][CatalogMutation], with a null value) |
| Applies where | the namespace exists, whatever changed of it since the writer's read |
| Changes | removes the key if the namespace has it; nothing else |
| Rejections | `namespace: gone`; a late-bound id that no earlier create of the record defines fails the read |

### Fields

<!-- generated: fields RemoveNamespaceProperty -->

|   # | Field                | Type                          | catalog.proto says                      |
| --: | -------------------- | ----------------------------- | --------------------------------------- |
|   1 | `namespace_id`       | int32                         | negative if created in this transaction |
|   2 | `properties_version` | int32, oneof `condition`      |                                         |
|   5 | `merge`              | MergeByKey, oneof `condition` |                                         |
|   3 | `key`                | string                        |                                         |

<!-- end generated -->

ProtoCodec writes both fields always.

### Verify

```
verify(r, S)                          r: the RemoveNamespaceProperty, S: the state where its record lands
  n := r.namespace_id                  n < 0: a namespace this record creates, late-bound
  if n < 0:                            admit                         its create, earlier in the record
  if S has no namespace n:             reject "namespace: gone"
  admit
```

Replay admits a late-bound id as it does for a property set, but no writer sends one: a namespace
the record creates has no property to remove.

### Apply

```
apply(r, S)
  n := bind(r.namespace_id)
  remove r.key from S.namespaces[n].properties      if it is there
```

### Example

`comment` removed from `ns` (id 1):

<!-- generated: dump remove-property -->

```
offset  bytes                      field                                 value
     0  22 0d                      Action.remove_namespace_property = 4  RemoveNamespaceProperty, 13 bytes
     2  08 01                        namespace_id = 1                    1
     4  2a 00                        merge = 5                           MergeByKey, 0 bytes
     6  1a 07 63 6f 6d 6d 65 6e …    key = 3                             "comment"
```

15 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:220d08012a001a07636f6d6d656e74)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeRemoveNamespaceProperty`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.RemoveNamespacePropertyAction#verify`][ProtoCodec], [`ProtoCodec.RemoveNamespacePropertyAction#explain`][ProtoCodec], [`ProtoCodec.RemoveNamespacePropertyAction#apply`][ProtoCodec] |
| Staged by | [`CatalogMutation#updateProperties`][CatalogMutation], from [`LogCatalog#removeProperties`][LogCatalog] |
| Tests | [`TestProtoActions.RemoveNamespacePropertyTests`][TestProtoActions], [`TestCatalogRegressions.RemoveNamespacePropertyEncoding`][TestCatalogRegressions], [`TestCatalogRegressions.PropertyChangesOfANamespaceRacing`][TestCatalogRegressions] |

## Full description

### A key that is not there

`removeProperties` sends a removal for every key it is given, whether or not the namespace has
it. Replay applies a removal that finds no key as one that changes nothing: a key another writer
set since the read, which the namespace has where the removal lands, it removes.

### A property change merges by key

As with a property set, no change to the namespace since its writer's read rejects a removal
but the namespace's drop: not another writer's change of another key, nor of the same key (the
removal follows it, in log order), nor of its children (a table created in it):

<!-- generated: judge remove-property nothing ns-comment ns-property ns-table -->

| Lands first               | Under every encoding |
| ------------------------- | -------------------- |
| nothing                   | ✓                    |
| `comment` of `ns` removed | ✓                    |
| a property of `ns` set    | ✓                    |
| table `ns.u` created      | ✓                    |

<!-- end generated -->

A record rejected because its namespace is gone is tried again on a fresh read, which finds no
namespace: `removeProperties` throws `NoSuchNamespaceException`.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
