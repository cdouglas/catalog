# CreateView

**Action 14** · `message CreateView` in [catalog.proto][proto] · judged by its own condition, not
the conflict encoding · binds a name

Creates a view with its whole metadata: inline, Iceberg's view metadata JSON gzipped, or the
location of a metadata file its writer wrote first. The record names the view by a late-bound id,
which replay binds to the catalog's next view id, and binds the name as a
[CreateTable](CreateTable.md) does: tables and views share one set of names.

## At a glance

| | |
|---|---|
| Written by | Iceberg's view builder through the catalog (`buildView(…).create()`, [`LogViewOperations`][LogViewOperations]), `registerView` (always a metadata file's location), and a catalog transaction's view create ([`CatalogMutation#createView`][CatalogMutation]); the condition by `fileio.catalog.create.condition` |
| Applies where | the metadata is well formed, and the name binds: by name, the namespace exists, has freed no name since the read, and no table or view there has the name; by version, the namespace is at the version read |
| Changes | adds the view at version 1 with its metadata; bumps the namespace's version (not its removals) |
| Rejections | `view: malformed metadata`; by name: `name: namespace gone`, `name: a name freed since`, `name: taken`; by version: `namespace: version`, `namespace: gone`. A -1 that does not go with a late-bound id, or a late-bound id without -1, fails the read |

### Fields

<!-- generated: fields CreateView -->

|   # | Field                | Type                               | catalog.proto says                              |
| --: | -------------------- | ---------------------------------- | ----------------------------------------------- |
|   1 | `id`                 | int32                              | late-bound (negative)                           |
|   2 | `version`            | int32                              | the new view's version (1)                      |
|   3 | `namespace_id`       | int32                              | negative if created in this transaction         |
|   4 | `namespace_version`  | int32, oneof `namespace_condition` | must match; -1 if late-bound                    |
|   5 | `namespace_removals` | int32, oneof `namespace_condition` | must match, and the name free; -1 if late-bound |
|   6 | `name`               | string                             |                                                 |
|   7 | `inline_metadata`    | bytes, oneof `metadata`            |                                                 |
|   8 | `metadata_location`  | string, oneof `metadata`           |                                                 |
|   9 | `codec`              | InlineMetadataCodec                | with inline_metadata                            |

<!-- end generated -->

ProtoCodec writes fields 1 to 6 always, zeros included, then the metadata, whole: `inline_metadata`
and its `codec`, which must be `CODEC_JSON_GZIP` (the structural codec is a table codec, and a
view refuses it), or `metadata_location`. Inline metadata without its codec does not decode, and
fails the read.

### Verify

```
verify(c, S)                          c: the CreateView, S: the state where its record lands
  if c has neither inline_metadata nor metadata_location,
     or inline_metadata in a codec other than CODEC_JSON_GZIP:
                                       reject "view: malformed metadata"
  the name binds in c.namespace_id as a CreateTable's (CreateTable, Verify), its name checked
  against the namespace's tables and views alike
  admit
```

### Apply

```
apply(c, S)
  id := bind(c.id)                     the catalog's next view id, in the record's order
  n := bind(c.namespace_id)
  S.views[id] := {namespace: n, name: c.name, version: c.version, metadata: c's}
  S.namespaces[n].version += 1
```

A view keeps no conflict state: every later change to it is held to the version its writer read.

### Example

View `ns.u` created by name, in `ns` (id 1), its metadata inline (one version of `select 1`):

<!-- generated: dump create-view-by-name -->

```
offset  bytes                      field                              value
     0  72 bc 02                   Action.create_view = 14            CreateView, 316 bytes
     3  08 ff ff ff ff 0f            id = 1                           -1
     9  10 01                        version = 2                      1
    11  18 01                        namespace_id = 3                 1
    13  28 00                        namespace_removals = 5           0
    15  32 01 75                     name = 6                         "u"
    18  3a a8 02 1f 8b 08 00 00 …    inline_metadata = 7              296 bytes
   317  48 00                        codec = 9                        CODEC_JSON_GZIP
```

319 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:72bc0208ffffffff0f1001180128003201753aa8021f8b08000000000000ff7d904b8ec2300c86af32f23a51698176e855100b93b89d689ab6e40142a877c7a15009a4992c22bf7efbb36f70367491311a0d35144d79dc518eb2526b2d37f47d94b86d5672a773b53e56b4c1b20001cde02c067926e7cdd0439d0be80685e1e180255b675976c97a9f45aef6ea872c7aa8f73708d791b8c40717555872320d5f715f439d9e0b5384dbf668533d7b021c9da271c409569378f5327d8049cc8a6251300db583bbfead6306d3b7301da68300159da37e59493ec73fdd19e923178c251fd08ed2723eafcaaa28b6e52abdcfbd7cb41699a5be4d02343518bb2013a81f5131cb1e78c421918e8e3c733c4ef97eb15397cec53fdbd4910a5f3907b4c164a7e088eef7b9cd8bb41bdab9c77fa86f6bb1fe0e31fc1f25120200004800)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeCreateView`][ProtoCodec] |
| Verify, bind, apply | [`ProtoCodec.CreateViewAction#verify`][ProtoCodec], [`ProtoCodec#bindingProblem`][ProtoCodec], [`ProtoCodec.CreateViewAction#bind`][ProtoCodec], [`ProtoCodec.CreateViewAction#apply`][ProtoCodec], [`CatalogState.ViewMetadataRef#wellFormed`][CatalogState] |
| Staged by | [`CatalogMutation#createView`][CatalogMutation], from [`LogViewOperations#doCommit`][LogViewOperations] |
| Tests | [`TestViewActions.Creates`][TestViewActions], [`TestViewActions.SharedNames`][TestViewActions], [`TestLocalViewCatalog`][TestLocalViewCatalog] |

## Full description

### One set of names

A view's name binds by the same two conditions as a table's
([CreateNamespace](CreateNamespace.md#two-conditions)), and its name check covers tables and views
alike, so a table of the name takes it as surely as a view does, and a view's create bumps the
namespace's version as a table's does, so a namespace drop staged before it fails:

<!-- generated: judge create-view nothing ns-property ns-x ns-table ns-u-view t-dropped -->

| Lands first            | `name`                     | `namespace`          |
| ---------------------- | -------------------------- | -------------------- |
| nothing                | ✓                          | ✓                    |
| a property of `ns` set | ✓                          | `namespace: version` |
| table `ns.x` created   | ✓                          | `namespace: version` |
| table `ns.u` created   | `name: taken`              | `namespace: version` |
| view `ns.u` created    | `name: taken`              | `namespace: version` |
| `ns.t` dropped         | `name: a name freed since` | `namespace: version` |

<!-- end generated -->

A writer whose create was rejected stages it again on a fresh read, up to 5 times, waiting as the
commit loop does after a lost race, with the metadata it staged once; then it throws
`ServiceUnavailableException`. If a fresh read finds the name taken, by a table or a view, the
create fails as Iceberg's view builder reports it (`AlreadyExistsException`).

### Inline or a file

The writer's mode picks the form, as for tables: an inline writer (`fileio.catalog.inline`) sends
the metadata in the record, unless it is larger than `fileio.catalog.inline.max.update.size`, or
the log's bound on a record evicts it; a pointer writer writes a metadata file and sends its
location. `registerView` names a file, so it always sends a location. A view may change form on
any later commit ([UpdateView](UpdateView.md)).

### Edge cases

- **A namespace the record creates.** A catalog transaction that creates a namespace and a view in
  it sends one record: the namespace's create, then the view's, naming its late-bound id with -1.
- **A name the record frees.** A record may create a view under a name it frees, by a drop or a
  rename out of it, of a table or a view; such a create binds by the namespace's version, as a
  table's does ([CreateTable](CreateTable.md#edge-cases)).

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogViewOperations]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogViewOperations.java
[TestViewActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestViewActions.java
[TestLocalViewCatalog]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestLocalViewCatalog.java
