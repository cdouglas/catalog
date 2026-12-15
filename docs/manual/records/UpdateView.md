# UpdateView

**Action 15** · `message UpdateView` in [catalog.proto][proto] · judged by the view's version
(a whole update, or versioned properties) or its existence alone (properties by key), not the
conflict encoding · changes a view

Sets a view's whole next metadata: a replace (a new version of its SQL), a location change, a
property change of a view in a metadata file or by a writer that does not inline. It sends the
whole metadata, inline or as a metadata file's location, so a view may change form on any such
commit; replay applies it only where the view is still at the version its writer read, under
every conflict encoding. Or it changes an inline view's properties alone, by an inline writer:
it sends the keys it sets and removes, in its writer's form (`fileio.catalog.property.merge`,
[SPEC.md][SPEC] "Property Changes"): versioned (`versioned_properties`, the default), which replay
applies only where the view is still at the version read, as a whole update; or by key
(`merged_properties`), which replay applies where the view is as it lands, after any change of
them since, in log order, as Iceberg's own retry of the update does.

## At a glance

| | |
|---|---|
| Written by | a commit to a view through Iceberg's API (`replaceVersion`, `updateProperties`, `updateLocation`; [`LogViewOperations#doCommit`][LogViewOperations]), and a catalog transaction's view replace or property change ([`CatalogMutation#updateView`][CatalogMutation], [`CatalogMutation#changeViewProperties`][CatalogMutation]) |
| Applies where | whole metadata: the view is at `version`. Properties: the view is inline, and at `version` (versioned) or at `version` or later and has had its name and form since `version` (by key: its `identity_version` at most `version`) |
| Changes | whole: sets the view's metadata, its version becomes `version` + 1, and its `identity_version` too if it moves between a metadata file and inline. Properties: sets and removes the keys on the view's metadata where it lands, its version becomes that version + 1 |
| Rejections | `view: version`, `view: gone`; for properties `view: gone`, `view: version` (versioned), `view: in a metadata file`, `view: renamed or moved` (by key); a version below 0 or past the view's, metadata that is missing or inline in a codec other than `CODEC_JSON_GZIP`, or properties no writer sends (none, a key both set and removed, `version.history.num-entries` not a positive integer, a version below 1), fail the read |

### Fields

<!-- generated: fields UpdateView -->

|   # | Field                  | Type                                | catalog.proto says       |
| --: | ---------------------- | ----------------------------------- | ------------------------ |
|   1 | `id`                   | int32                               |                          |
|   2 | `version`              | int32                               | the view's, as read      |
|   3 | `inline_metadata`      | bytes, oneof `metadata`             |                          |
|   4 | `metadata_location`    | string, oneof `metadata`            |                          |
|   6 | `merged_properties`    | SetViewProperties, oneof `metadata` | by key                   |
|   7 | `versioned_properties` | SetViewProperties, oneof `metadata` | only at the version read |
|   5 | `codec`                | InlineMetadataCodec                 | with inline_metadata     |

<!-- end generated -->

<!-- generated: fields SetViewProperties -->

|   # | Field     | Type               | catalog.proto says |
| --: | --------- | ------------------ | ------------------ |
|   1 | `updated` | map<string,string> |                    |
|   2 | `removed` | repeated string    |                    |

<!-- end generated -->

ProtoCodec writes `id` and `version` always, then the metadata: `inline_metadata` and its `codec`
(`CODEC_JSON_GZIP`), or `metadata_location`, or the properties (`versioned_properties` or
`merged_properties`): an entry of `updated` for each key it sets, in the order of its keys, then
each key it removes.

### Verify

```
verify(u, S)                          u: the UpdateView, S: the state where its record lands
  if u.version < 0:                    fail the read                 no writer reads one
  if u has properties p:
    if u.version < 1, p names no key, p sets a key it removes,
       or p sets version.history.num-entries to other than a positive integer:
                                       fail the read                 no writer sends one
    w := S.views[u.id]
    if w is gone:                      reject "view: gone"
    if w.version < u.version:          fail the read                 no writer reads one ahead
    if p is versioned_properties and w.version ≠ u.version:
                                       reject "view: version"        only at the version read
    if w is in a metadata file:        reject "view: in a metadata file"
    if w.identity_version > u.version: reject "view: renamed or moved"
    admit
  if u has neither inline_metadata nor metadata_location,
     or inline_metadata in a codec other than CODEC_JSON_GZIP:
                                       fail the read                 no writer sends one
  v := S.views[u.id].version           -1 if it is gone
  if v ≠ u.version:
    if v < 0:                          reject "view: gone"
    if v < u.version:                  fail the read                 no writer reads one ahead
    else:                              reject "view: version"
  admit
```

### Apply

```
apply(u, S)
  w := S.views[u.id]
  if u has properties p:
    w.metadata := ViewMetadata.buildFrom(w.metadata)          Iceberg's builder, which expires
                    .setProperties(p.updated)                  versions past the history it keeps
                    .removeProperties(p.removed).build()
    w.version := w.version + 1
  else:
    if w is inline ≠ u's metadata is inline:
      w.identity_version := u.version + 1
    w.metadata := u's
    w.version := u.version + 1
```

The namespace's version does not move: an update changes the view, not its namespace's names.
Replay defers the builder: the view keeps the bytes some version had and the property changes
since, and builds them, in order, when a load, a checkpoint or a drop reads the view, or once 64
have gathered (`ViewPropertyChange.DEFERRED`). A JSON round trip changes nothing the builder
reads, so that makes the bytes building each in turn makes, which the replay check
(`fileio.catalog.replay.check`) compares.

### Example

A replace of view `ns.w` (id 1, at version 1): the whole metadata again, with its new SQL:

<!-- generated: dump update-view -->

```
offset  bytes                      field                              value
     0  7a bd 02                   Action.update_view = 15            UpdateView, 317 bytes
     3  08 01                        id = 1                           1
     5  10 01                        version = 2                      1
     7  1a b4 02 1f 8b 08 00 00 …    inline_metadata = 3              308 bytes
   318  28 00                        codec = 5                        CODEC_JSON_GZIP
```

320 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:7abd02080110011ab4021f8b08000000000000ff7d90dd8e823010855f85cc75bb082aacbc8af1a2b683db2c2dd81f8d31bcbb5301134d76b9200c73cecc77e60e178d571ea356d040d956c71d1682d772adf806bf8f5c6cdb15dfa942ae8f356e44550283b67746047e41e7756fa1291874bd14e1598041d3e4797ecdadcfafa4f6f2078df0d0ecef106e0392c407176578f5785abea2b91a3b3509d31f1a6b85497aaa18383c47ed901ae446b6ccd236c0c82647f972100d9e7a77fbdb470cda9e603c8c0706323a87f61589cfebe77242fae8056dd00761066ea85fd4555d96db6a959ecf5c3e1a2388a5b98f0c14b622768127503f08492c7ba01587443a38f4c4f13ce5fbc5ce5d3a17bde91b3b9421d38a654bccac75bdc9acff4a47555a2441520ec2fdce1117fcae3f4d83ffe37fcb4afe075983fdfb270200002800)

<!-- end generated -->

A property set on the same view by an inline writer: the key and its value alone, versioned:

<!-- generated: dump update-view-properties -->

```
offset  bytes                      field                              value
     0  7a 18                      Action.update_view = 15            UpdateView, 24 bytes
     2  08 01                        id = 1                           1
     4  10 01                        version = 2                      1
     6  3a 12                        versioned_properties = 7         SetViewProperties, 18 bytes
     8  0a 10 0a 07 63 6f 6d 6d …      updated = 1                    "comment": "sales"
```

26 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:7a18080110013a120a100a07636f6d6d656e74120573616c6573)

<!-- end generated -->

The same set by key:

<!-- generated: dump update-view-properties-by-key -->

```
offset  bytes                      field                              value
     0  7a 18                      Action.update_view = 15            UpdateView, 24 bytes
     2  08 01                        id = 1                           1
     4  10 01                        version = 2                      1
     6  32 12                        merged_properties = 6            SetViewProperties, 18 bytes
     8  0a 10 0a 07 63 6f 6d 6d …      updated = 1                    "comment": "sales"
```

26 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:7a180801100132120a100a07636f6d6d656e74120573616c6573)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeUpdateView`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.UpdateViewAction#verify`][ProtoCodec], [`ProtoCodec.UpdateViewAction#explain`][ProtoCodec], [`ProtoCodec.UpdateViewAction#apply`][ProtoCodec], [`CatalogState.Builder#updateView`][CatalogState], [`CatalogState.Builder#changeViewProperties`][CatalogState], [`ViewPropertyChange#make`][ViewPropertyChange] |
| Staged by | [`CatalogMutation#updateView`][CatalogMutation], [`CatalogMutation#changeViewProperties`][CatalogMutation], from [`LogViewOperations#doCommit`][LogViewOperations] ([`LogViewOperations#propertyChange`][LogViewOperations]) |
| Tests | [`TestViewActions.Updates`][TestViewActions], [`TestViewActions.PropertyChanges`][TestViewActions], [`TestViewActions.VersionedPropertyChanges`][TestViewActions], [`TestCatalogRegressions.PropertyChangesOfAViewRacing`][TestCatalogRegressions], [`TestCatalogRegressions.AGoneViewSaysGone`][TestCatalogRegressions], [`TestLocalViewCatalog`][TestLocalViewCatalog] |

## Full description

### Judged by the version

A view keeps no conflict state, and the encoding never judges it: an update with whole metadata
holds the view to the version its writer read, so any change to the view since rejects it, a
property set as surely as a replace. Changes to its namespace, or to the namespace's tables, do
not:

<!-- generated: judge update-view nothing w-property w-replaced w-renamed w-dropped ns-property t-append -->

| Lands first                   | Under every encoding |
| ----------------------------- | -------------------- |
| nothing                       | ✓                    |
| a property of view `ns.w` set | `view: version`      |
| view `ns.w` replaced          | `view: version`      |
| view `ns.w` renamed to `ns.z` | `view: version`      |
| view `ns.w` dropped           | `view: gone`         |
| a property of `ns` set        | ✓                    |
| an append to `ns.t`           | ✓                    |

<!-- end generated -->

A rejected update is Iceberg's to retry: its commit loop refreshes the view, applies its change to
the version it finds, and commits again. A pointer view's metadata file the rejected attempt
wrote is deleted; an attempt whose outcome is unknown keeps it.

### A property change, versioned

A versioned change of an inline view's properties alone carries its keys alone, as one by key does,
and applies as a whole update does: only where the view is still at the version its writer read,
so any change of the view since rejects it, a property set of another key as surely as a replace:

<!-- generated: judge update-view-properties nothing w-property w-replaced w-renamed w-to-file w-dropped ns-property t-append -->

| Lands first                          | Under every encoding |
| ------------------------------------ | -------------------- |
| nothing                              | ✓                    |
| a property of view `ns.w` set        | `view: version`      |
| view `ns.w` replaced                 | `view: version`      |
| view `ns.w` renamed to `ns.z`        | `view: version`      |
| view `ns.w` moved to a metadata file | `view: version`      |
| view `ns.w` dropped                  | `view: gone`         |
| a property of `ns` set               | ✓                    |
| an append to `ns.t`                  | ✓                    |

<!-- end generated -->

### A property change by key

A change of an inline view's properties alone is what Iceberg's retry would commit again on any
later version of the view: its `PropertiesUpdate` refreshes and applies its sets and removals to
the view it finds (`ViewMetadata.buildFrom(base).setProperties(...).removeProperties(...)`), and
a REST server applies a `SetProperties` to the view as it is. So replay applies it where it lands,
on a view another writer changed since (a property, a replace), its keys after any change of them
since: two sets of one key apply in log order, the later standing. Iceberg's retry looks the view
up by its old name, so a rename since rejects it; and replay holds no metadata of a view in a
file, so a move there since rejects it, as does a move back, judged as a view that left
(`identity_version`):

<!-- generated: judge update-view-properties-by-key nothing w-property w-replaced w-renamed w-to-file w-dropped ns-property t-append -->

| Lands first                          | Under every encoding       |
| ------------------------------------ | -------------------------- |
| nothing                              | ✓                          |
| a property of view `ns.w` set        | ✓                          |
| view `ns.w` replaced                 | ✓                          |
| view `ns.w` renamed to `ns.z`        | `view: renamed or moved`   |
| view `ns.w` moved to a metadata file | `view: in a metadata file` |
| view `ns.w` dropped                  | `view: gone`               |
| a property of `ns` set               | ✓                          |
| an append to `ns.t`                  | ✓                          |

<!-- end generated -->

A writer sends the keys of Iceberg's update itself (`ViewMetadata.changes()`, as a REST client
sends them: a key set to the value it had is set again) where those are its only changes, and
otherwise, in a catalog transaction that changed the view by several updates, the keys whose
values differ; only if the view it read with them applied is the metadata it commits, else the
whole metadata. A pointer writer, or one whose view is in a metadata file, sends the whole
metadata, as replay cannot change a file.

### Edge cases

- **A change of form.** An inline writer sends the metadata inline, a pointer writer a file's
  location, whatever form the view had: the record replaces the whole. An inline view's metadata
  goes to a file if it is larger than `fileio.catalog.inline.max.update.size`, or the log's bound
  on a record evicts it.
- **A view the transaction creates.** A catalog transaction that creates a view and then replaces
  it sends one [CreateView](CreateView.md), with the final metadata.
- **A view the transaction drops.** The drop discards the transaction's update of the view.
- **A catalog transaction's property change.** It goes as a change of properties alone, read at
  the version the transaction read, if the transaction does not rename the view too: by key,
  judged where the record lands; versioned, only where the view is the one the transaction read
  as its commit stages it, else the commit fails as a whole update's does.
- **The version history.** A change that lowers `version.history.num-entries` expires versions
  where it lands, as Iceberg's builder does.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogViewOperations]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogViewOperations.java
[ViewPropertyChange]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ViewPropertyChange.java
[TestViewActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestViewActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
[TestLocalViewCatalog]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestLocalViewCatalog.java
[SPEC]: ../../SPEC.md
