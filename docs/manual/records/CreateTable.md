# CreateTable

**Action 5** · `message CreateTable` in [catalog.proto][proto] · judged by its own condition, not
the conflict encoding · binds a name

Creates a table whose metadata is in a file. The record names the table by a late-bound id, which
replay binds to the catalog's next table id, gives the location of the metadata file its writer
wrote first, and says what it requires of the namespace: its version as read
(`namespace_version`), or its removals as read and the name free (`namespace_removals`), of tables
and views alike.

## At a glance

| | |
|---|---|
| Written by | a table's create where the catalog keeps it in a file: `createTable`, a create transaction, `registerTable` and a catalog transaction's create, in a catalog that does not inline, or for metadata larger than `fileio.catalog.inline.max.update.size` ([`CatalogMutation#createTable`][CatalogMutation]); the condition by `fileio.catalog.create.condition` |
| Applies where | by name: the namespace exists, has freed no name since the read, and no table or view there has the name; by version: the namespace is at the version read |
| Changes | adds the table at version 1, at `metadata_location`; bumps the namespace's version (not its removals) |
| Rejections | by name: `name: namespace gone`, `name: a name freed since`, `name: taken`; by version: `namespace: version`, `namespace: gone`. A version or removals past the namespace's, a -1 that does not go with a late-bound id, a late-bound id without -1, or a name another action of the record binds too, fails the read |

### Fields

<!-- generated: fields CreateTable -->

|   # | Field                | Type                               | catalog.proto says                              |
| --: | -------------------- | ---------------------------------- | ----------------------------------------------- |
|   1 | `id`                 | int32                              | late-bound (negative)                           |
|   3 | `namespace_id`       | int32                              | negative if created in this transaction         |
|   4 | `namespace_version`  | int32, oneof `namespace_condition` | must match; -1 if the namespace is late-bound   |
|   7 | `namespace_removals` | int32, oneof `namespace_condition` | must match, and the name free; -1 if late-bound |
|   5 | `name`               | string                             |                                                 |
|   6 | `metadata_location`  | string                             |                                                 |

<!-- end generated -->

ProtoCodec writes every field, zeros included, in the order catalog.proto declares them, so the
condition (field 4 or 7) comes between `namespace_id` and `name`. A namespace the same record
creates is named by its late-bound id, with -1 for either condition.

### Verify

```
verify(c, S)                          c: the CreateTable, S: the state where its record lands
  n := c.namespace_id
  by version (namespace_version set):
    if n < 0 or c.namespace_version < 0:
      if n < 0 and c.namespace_version = -1: admit                  a namespace created in this record
      else:                            fail the read                no pairing a writer sends
    if n is gone:                      reject "namespace: gone"
    if c.namespace_version > S.namespaces[n].version:
                                       fail the read                 no writer reads one ahead
    if S.namespaces[n].version ≠ c.namespace_version:
                                       reject "namespace: version"
  by name (namespace_removals set):
    if n < 0 or c.namespace_removals < 0:
      if n < 0 and c.namespace_removals = -1: admit
      else:                            fail the read
    if S.namespaces[n] is none:        reject "name: namespace gone"
    if c.namespace_removals > S.namespaces[n].removals:
                                       fail the read                 no writer reads one ahead
    if S.namespaces[n].removals ≠ c.namespace_removals:
                                       reject "name: a name freed since"
    if a table or view of n is named c.name:
                                       reject "name: taken"
  admit
```

### Apply

```
apply(c, S)
  id := bind(c.id)                     the catalog's next table id, in the record's order
  n := bind(c.namespace_id)
  S.tables[id] := {namespace: n, name: c.name, version: 1, metadata: c.metadata_location}
  S.namespaces[n].version += 1
```

### Example

`ns.u` created by name, in `ns` (id 1), which had freed no name:

<!-- generated: dump create-table-by-name -->

```
offset  bytes                      field                              value
     0  2a 3b                      Action.create_table = 5            CreateTable, 59 bytes
     2  08 ff ff ff ff 0f            id = 1                           -1
     8  18 01                        namespace_id = 3                 1
    10  38 00                        namespace_removals = 7           0
    12  2a 01 75                     name = 5                         "u"
    15  32 2c 6d 65 6d 3a 2f 2f …    metadata_location = 6            "mem:///w/ns/u/metadata/00000-u.metadata.json"
```

61 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:2a3b08ffffffff0f180138002a0175322c6d656d3a2f2f2f772f6e732f752f6d657461646174612f30303030302d752e6d657461646174612e6a736f6e)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeCreateTable`][ProtoCodec] |
| Verify, bind, apply | [`ProtoCodec.CreateTableAction#verify`][ProtoCodec], [`ProtoCodec#bindingProblem`][ProtoCodec], [`ProtoCodec#namespaceReadProblem`][ProtoCodec], [`ProtoCodec.CreateTableAction#bind`][ProtoCodec], [`ProtoCodec.CreateTableAction#apply`][ProtoCodec], [`CatalogState.Builder#addTable`][CatalogState] |
| Staged by | [`CatalogMutation#createTable`][CatalogMutation], from [`LogCatalog.FileIOTableOperations#stageCreate`][LogCatalog] |
| Tests | [`TestProtoActions.CreateTableTests`][TestProtoActions], [`TestProtoActions.ByNameConflictTests`][TestProtoActions], [`TestCatalogRegressions.CreatesByName`][TestCatalogRegressions], [`TestCatalogRegressions.CreatesThatKeepLosingToSiblings`][TestCatalogRegressions], [`TestCatalogRegressions.ConcurrentCreateIds`][TestCatalogRegressions] |

## Full description

### Two conditions

A table's create binds its name as a namespace's does
([CreateNamespace](CreateNamespace.md#two-conditions)): by version, it fails on any change to the
namespace; by name, only when the namespace is gone, the name is taken, or the namespace has freed
a name since the read. Tables and views share one set of names, so a view of the name takes it as
surely as a table.

What replay decides when another writer's change lands first (each cell a real replay, run under
every conflict encoding, which must agree):

<!-- generated: judge create-table nothing t-append ns-property ns-child ns-x ns-table ns-u-view t-dropped old-dropped -->

| Lands first            | `name`                     | `namespace`          |
| ---------------------- | -------------------------- | -------------------- |
| nothing                | ✓                          | ✓                    |
| an append to `ns.t`    | ✓                          | ✓                    |
| a property of `ns` set | ✓                          | ✓                    |
| `ns.other` created     | ✓                          | `namespace: version` |
| table `ns.x` created   | ✓                          | `namespace: version` |
| table `ns.u` created   | `name: taken`              | `namespace: version` |
| view `ns.u` created    | `name: taken`              | `namespace: version` |
| `ns.t` dropped         | `name: a name freed since` | `namespace: version` |
| `ns.old` dropped       | `name: a name freed since` | `namespace: version` |

<!-- end generated -->

A commit to a table of the namespace changes neither condition: it moves the table's version, not
the namespace's.

A writer whose create was rejected stages it again on a fresh read, up to 5 times, waiting as the
commit loop does after a lost race, with the metadata file it wrote once; then it throws
`ServiceUnavailableException`. If a fresh read finds the name taken, it throws
`AlreadyExistsException`. A create that definitely failed deletes its metadata file; one whose
outcome is unknown keeps it.

### Edge cases

- **Inline or a file.** In a catalog that inlines (`fileio.catalog.inline`), a create sends its
  metadata in the record, a [CreateTableInline](CreateTableInline.md), unless it is larger than
  `fileio.catalog.inline.max.update.size` or the log's bound on a record; then it writes the
  metadata file and sends this record.
- **A namespace the record creates.** A catalog transaction that creates a namespace and a table
  in it sends one record: the namespace's create first, then the table's, whose `namespace_id` is
  the namespace's late-bound id, with -1.
- **A name the record frees.** A record may create a table under a name it frees, by a drop of
  what holds it or a rename out of it. Every action verifies on the state before the record, where
  the name is still held, so such a create goes by the namespace's version whatever the writer's
  condition, and the record frees the name before it binds it: drops, then updates, then renames,
  then creates.
- **The id.** A create names its table by a late-bound id, -1, -2, ... in the record's order of
  table creates. A record whose create names a concrete id, or names a late-bound id twice, fails
  the read, naming the record: no writer sends one.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
