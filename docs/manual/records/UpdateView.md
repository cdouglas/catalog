# UpdateView

**Action 15** · `message UpdateView` in [catalog.proto][proto] · judged by the view's version,
not the conflict encoding · changes a view

Sets a view's whole next metadata: a replace (a new version of its SQL), a property change, a
location change. There are no deltas: every commit sends the whole metadata, inline or as a
metadata file's location, so a view may change form on any commit. The record gives the version
its writer read, and replay applies it only where the view is still at that version, under every
conflict encoding.

## At a glance

| | |
|---|---|
| Written by | a commit to a view through Iceberg's API (`replaceVersion`, `updateProperties`, `updateLocation`; [`LogViewOperations#doCommit`][LogViewOperations]), and a catalog transaction's view replace or property change ([`CatalogMutation#updateView`][CatalogMutation]) |
| Applies where | the view is at `version` |
| Changes | sets the view's metadata; its version becomes `version` + 1 |
| Rejections | `view: version`, `view: gone`; a version below 0 or past the view's, or metadata that is missing or inline in a codec other than `CODEC_JSON_GZIP`, fails the read |

### Fields

<!-- generated: fields UpdateView -->

|   # | Field               | Type                     | catalog.proto says   |
| --: | ------------------- | ------------------------ | -------------------- |
|   1 | `id`                | int32                    |                      |
|   2 | `version`           | int32                    | must match current   |
|   3 | `inline_metadata`   | bytes, oneof `metadata`  |                      |
|   4 | `metadata_location` | string, oneof `metadata` |                      |
|   5 | `codec`             | InlineMetadataCodec      | with inline_metadata |

<!-- end generated -->

ProtoCodec writes `id` and `version` always, then the metadata: `inline_metadata` and its `codec`
(`CODEC_JSON_GZIP`), or `metadata_location`.

### Verify

```
verify(u, S)                          u: the UpdateView, S: the state where its record lands
  if u.version < 0:                    fail the read                 no writer reads one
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
  S.views[u.id].metadata := u's
  S.views[u.id].version := u.version + 1
```

The namespace's version does not move: an update changes the view, not its namespace's names.

### Example

A property set on view `ns.w` (id 1, at version 1): the whole metadata again, with the property:

<!-- generated: dump update-view -->

```
offset  bytes                      field                              value
     0  7a cd 02                   Action.update_view = 15            UpdateView, 333 bytes
     3  08 01                        id = 1                           1
     5  10 01                        version = 2                      1
     7  1a c4 02 1f 8b 08 00 00 …    inline_metadata = 3              324 bytes
   334  28 00                        codec = 5                        CODEC_JSON_GZIP
```

336 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:7acd02080110011ac4021f8b08000000000000ff7d90dd6ec2300c855f05f93a59698176f4551017217159b4a609f901a1aaef3e87d249206db988621f9ff8b347b86abcf194b48216aaae3eedb114bc911bc5b7f879e262d7adf95e9572736a702bea0a1874d61b11f9157dd07680b664d05b29e2230083a62d8ae2560ca1b851b5f3d6a18f1a03b423486b0c0e91ea82e829353108f20b8d20f53042bc3bcc5af4494658349ee9d6d45863afe6c29ca1be8330b99e22061e2f497b2481dcc896bf34759bd8eca87e1d848b67ebef7ffb88410f67988ed391814cde13f632337fb67f8633d29b16b5c1108571dc905e36755355bb7a9dcffb5c21192388a51d691d0a3b91fac83368704212cb01a8c531933a8f81381ebb7eddd8a5cfeba29bded8a38c2bad569db76635848fbc4aa5454e67dd09fffd1c6c81eeed79feee3fea9709c9ff03f20588d23e0200002800)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeUpdateView`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.UpdateViewAction#verify`][ProtoCodec], [`ProtoCodec.UpdateViewAction#explain`][ProtoCodec], [`ProtoCodec.UpdateViewAction#apply`][ProtoCodec], [`CatalogState.Builder#updateView`][CatalogState] |
| Staged by | [`CatalogMutation#updateView`][CatalogMutation], from [`LogViewOperations#doCommit`][LogViewOperations] |
| Tests | [`TestViewActions.Updates`][TestViewActions], [`TestCatalogRegressions.AGoneViewSaysGone`][TestCatalogRegressions], [`TestLocalViewCatalog`][TestLocalViewCatalog] |

## Full description

### Judged by the version

A view keeps no conflict state, and the encoding never judges it: an update holds the view to the
version its writer read, so any change to the view since rejects it, a property set as surely as
a replace. Changes to its namespace, or to the namespace's tables, do not:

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

### Edge cases

- **A change of form.** An inline writer sends the metadata inline, a pointer writer a file's
  location, whatever form the view had: the record replaces the whole. An inline view's metadata
  goes to a file if it is larger than `fileio.catalog.inline.max.update.size`, or the log's bound
  on a record evicts it.
- **A view the transaction creates.** A catalog transaction that creates a view and then replaces
  it sends one [CreateView](CreateView.md), with the final metadata.
- **A view the transaction drops.** The drop discards the transaction's update of the view.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogViewOperations]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogViewOperations.java
[TestViewActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestViewActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
[TestLocalViewCatalog]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestLocalViewCatalog.java
