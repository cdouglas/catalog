# RemoveNamespaceProperty

**Action 4** · `message RemoveNamespaceProperty` in [catalog.proto][proto] · judged by the
version of the namespace's properties, not the conflict encoding · changes a namespace's
properties

Removes one property of a namespace. It is a [SetNamespaceProperty](SetNamespaceProperty.md)
without a value: a record carries one for each key it removes, each giving the version of the
namespace's properties its writer read, and replay applies them only where the properties are
still at that version.

## At a glance

| | |
|---|---|
| Written by | `removeProperties` ([`LogCatalog#removeProperties`][LogCatalog]) and a catalog transaction's property changes ([`CatalogMutation#updateProperties`][CatalogMutation], with a null value) |
| Applies where | the namespace's properties are at `properties_version`, whatever its version (its children's) |
| Changes | removes the key if the namespace has it; bumps the namespace's `properties_version` either way |
| Rejections | `namespace: properties`, `namespace: gone`; a version past the namespace's properties', a -1 that does not go with a late-bound id, or a late-bound id without -1, fails the read |

### Fields

<!-- generated: fields RemoveNamespaceProperty -->

|   # | Field                | Type   | catalog.proto says                              |
| --: | -------------------- | ------ | ----------------------------------------------- |
|   1 | `namespace_id`       | int32  |                                                 |
|   2 | `properties_version` | int32  | must match; -1 if namespace created in same txn |
|   3 | `key`                | string |                                                 |

<!-- end generated -->

ProtoCodec writes all three fields always.

### Verify

```
verify(r, S)                          r: the RemoveNamespaceProperty, S: the state where its record lands
  n := r.namespace_id                  n < 0: a namespace this record creates, late-bound
  if n < 0 or r.properties_version < 0:
    if n < 0 and r.properties_version = -1: admit
    else:                              fail the read                no pairing a writer sends
  v := S.namespaces[n].properties_version   -1 if it is gone
  if v ≠ r.properties_version:
    if v < 0:                          reject "namespace: gone"
    if v < r.properties_version:       fail the read                 no writer reads one ahead
    else:                              reject "namespace: properties"
  admit
```

Replay admits a late-bound id with -1 as it does for a property set, but no writer sends one: a
namespace the record creates has no property to remove.

### Apply

```
apply(r, S)
  n := bind(r.namespace_id)
  remove r.key from S.namespaces[n].properties      if it is there
  S.namespaces[n].properties_version += 1
```

### Example

`comment` removed from `ns` (id 1), whose properties a property set had moved to version 1:

<!-- generated: dump remove-property -->

```
offset  bytes                      field                                 value
     0  22 0d                      Action.remove_namespace_property = 4  RemoveNamespaceProperty, 13 bytes
     2  08 01                        namespace_id = 1                    1
     4  10 01                        properties_version = 2              1
     6  1a 07 63 6f 6d 6d 65 6e …    key = 3                             "comment"
```

15 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:220d080110011a07636f6d6d656e74)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeRemoveNamespaceProperty`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.RemoveNamespacePropertyAction#verify`][ProtoCodec], [`ProtoCodec.RemoveNamespacePropertyAction#explain`][ProtoCodec], [`ProtoCodec.RemoveNamespacePropertyAction#apply`][ProtoCodec] |
| Staged by | [`CatalogMutation#updateProperties`][CatalogMutation], from [`LogCatalog#removeProperties`][LogCatalog] |
| Tests | [`TestProtoActions.RemoveNamespacePropertyTests`][TestProtoActions], [`TestCatalogRegressions.RemoveNamespacePropertyEncoding`][TestCatalogRegressions] |

## Full description

### A key that is not there

`removeProperties` sends a removal for every key it is given, whether or not the namespace has
it. Replay applies a removal that finds no key just as it applies one that does: the version
moves either way.

### Judged by the properties' version

As with a property set, any change to the namespace's properties since its writer's read rejects
a removal, including another writer's removal of the same key; a change of its children (a table
created in it) does not:

<!-- generated: judge remove-property nothing ns-comment ns-property ns-table -->

| Lands first               | Under every encoding    |
| ------------------------- | ----------------------- |
| nothing                   | ✓                       |
| `comment` of `ns` removed | `namespace: properties` |
| a property of `ns` set    | `namespace: properties` |
| table `ns.u` created      | ✓                       |

<!-- end generated -->

A rejected record is tried again on a fresh read, up to 5 times, then `removeProperties` throws
`ServiceUnavailableException`. Its retry removes the key again, whether or not the other writer's
change left it there.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
