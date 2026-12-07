# Namespace

**A namespace's row** · `message Namespace`, `message NamespaceProperty` in [catalog.proto][proto]
· in `Checkpoint.namespaces` and `.namespace_properties` · its name, parent, version, removals and
properties' version; its properties apart

A namespace is a row: its id, its parent's id, its own name (one level), its version (of its
children), how many names it has freed, and the version of its properties. Its full name is the
path of names up to the root. Its properties are rows of their own, by namespace and key. The
records that bind a name read the namespace's removals (or its version), its drop reads its
version, and those that change its properties read its properties' version.

## At a glance

| | |
|---|---|
| In | `Checkpoint.namespaces`, by id; `Checkpoint.namespace_properties`, by namespace id, then key |
| Changed by | its version: a create in it (a child [namespace](../records/CreateNamespace.md), a [table](../records/CreateTable.md), an [inline table](../records/CreateTableInline.md), a [view](../records/CreateView.md)), a rename into or out of it, and a drop in it; its removals: a drop in it, and a rename out of a name in it; its properties' version: a change to its properties ([SetNamespaceProperty](../records/SetNamespaceProperty.md), [RemoveNamespaceProperty](../records/RemoveNamespaceProperty.md)) |
| Read by | a create's or a rename's binding of a name in it (its removals, or its version: [CreateNamespace](../records/CreateNamespace.md#two-conditions)); [DropNamespace](../records/DropNamespace.md) (its version); [SetNamespaceProperty](../records/SetNamespaceProperty.md), [RemoveNamespaceProperty](../records/RemoveNamespaceProperty.md) (its properties' version) |
| Fails the read | rows not by ascending id, or not starting with the root's; a namespace whose parent does not come before it; two namespaces of one name under one parent; a negative version, removals or properties' version; an id not below `next_namespace_id`; a property out of order (namespace id, then key), or of a namespace that does not come before it |

### Fields

<!-- generated: fields Namespace -->

|   # | Field                | Type   | catalog.proto says                                                                                                                                                                                                                                                        |
| --: | -------------------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `id`                 | int32  |                                                                                                                                                                                                                                                                           |
|   2 | `version`            | int32  | The version of its children: each create, drop and rename (in or out) of a table, a view or a child namespace in it adds one. Read by its drop and by a binding by version (CreateTable.namespace_version).                                                               |
|   3 | `parent_id`          | int32  | 0 = root                                                                                                                                                                                                                                                                  |
|   4 | `name`               | string | single level name, not full path                                                                                                                                                                                                                                          |
|   5 | `removals`           | int32  | The names the namespace has freed: each drop of a table, a view or a child namespace, and each rename of a table or a view out of its name there, adds one. It only grows, so a create by name (CreateTable.namespace_removals) that failed stays failed. Absent while 0. |
|   6 | `properties_version` | int32  | The version of its properties: each property set or removed adds one. Read by property changes alone, which read nothing else of it. Absent while 0.                                                                                                                      |

<!-- end generated -->

<!-- generated: fields NamespaceProperty -->

|   # | Field          | Type   | catalog.proto says |
| --: | -------------- | ------ | ------------------ |
|   1 | `namespace_id` | int32  |                    |
|   2 | `key`          | string |                    |
|   3 | `value`        | string |                    |

<!-- end generated -->

ProtoCodec writes `id`, `version`, `parent_id` and `name` for every namespace, the root's 0s and
empty name included, and `removals` and `properties_version` when they are not 0; a property's
three fields always.

### Example

Namespace `ns` of the example catalog ([Checkpoint](Checkpoint.md#example)), at version 5: it was
created (1), then its child `ns.old`, tables `ns.t` and `ns.p` and view `ns.w` were created in it.
It was created with a property, so its properties are at version 1. It has freed no name, so its
removals are absent.

<!-- generated: dump catalog Namespace 2 -->

```
offset  bytes                      field                              value
     0  08 01                      Namespace.id = 1                   1
     2  10 05                      Namespace.version = 2              5
     4  18 00                      Namespace.parent_id = 3            0
     6  22 02 6e 73                Namespace.name = 4                 "ns"
    10  30 01                      Namespace.properties_version = 6   1
```

12 bytes. [Open in the explorer](../../format-explorer/index.html#build=Namespace:08011005180022026e733001)

<!-- end generated -->

Its property:

<!-- generated: dump catalog NamespaceProperty -->

```
offset  bytes                      field                               value
     0  08 01                      NamespaceProperty.namespace_id = 1  1
     2  12 05 6f 77 6e 65 72       NamespaceProperty.key = 2           "owner"
     9  1a 09 61 6e 61 6c 79 74 …  NamespaceProperty.value = 3         "analytics"
```

20 bytes. [Open in the explorer](../../format-explorer/index.html#build=NamespaceProperty:080112056f776e65721a09616e616c7974696373)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeNamespace`][ProtoCodec], [`ProtoCodec#decodeNamespace`][ProtoCodec], [`ProtoCodec#encodeNamespaceProperty`][ProtoCodec], [`ProtoCodec#decodeNamespaceProperty`][ProtoCodec] |
| Names | [`CatalogState#rebuildNamespaceLookup`][CatalogState] |
| Tests | [`TestProtoActions`][TestProtoActions], [`TestVerifyStabilityProperties`][TestVerifyStabilityProperties] |

## Full description

### The root

Every checkpoint holds the root as a row: id 0, parent 0, an empty name. It is no namespace a
caller can name, but its version orders top-level creates and drops as any parent's orders its
children's, and its removals count the top-level names freed.

### Version, removals and properties' version

A namespace's version moves whenever its children change: a create, a rename into or out of it, a
drop. A record that drops the namespace applies only on the version it read. Its properties'
version moves whenever a property is set or removed, and a record that changes its properties
applies only on the properties' version it read, whatever became of the children: the two are
apart, as a table's concerns are stamped apart, so a property change and a create in the
namespace never conflict. A record that binds a name in it reads the namespace's removals instead:
how many names it has freed, by drops and renames out. They only grow, so a create that failed
because a name was taken stays failed, even once the name is free again, which keeps a late copy
of a rejected create from binding it (the ABA,
[CreateNamespace](../records/CreateNamespace.md#two-conditions)). A writer with
`fileio.catalog.create.condition` `namespace` binds by the version instead; each record says
which it sent.

### Names

A namespace's full name is its parent's with its own appended. The reader builds every
namespace's full name once the rows are read
([`CatalogState#rebuildNamespaceLookup`][CatalogState]). A namespace's parent was created before
it, so it has a lower id and its row comes first: a reader fails a row whose parent has not come,
which also rules out a cycle of parents. Tables, views and properties name their
namespace by id, and their rows come after the namespaces'.

### Properties

A property is a row of its namespace's id, its key and its value, in the order of id, then key.
A namespace's drop removes its properties with it.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestVerifyStabilityProperties]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/spec/TestVerifyStabilityProperties.java
