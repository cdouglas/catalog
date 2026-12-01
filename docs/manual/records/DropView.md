# DropView

**Action 16** · `message DropView` in [catalog.proto][proto] · judged by the view's version, not
the conflict encoding · frees a name

Drops a view. The record names the view by id and gives the version its writer read; replay
applies it only where the view is still at that version. What happens to a pointer view's
metadata file is up to the writer, after the record lands.

## At a glance

| | |
|---|---|
| Written by | `dropView` ([`LogCatalog#dropView`][LogCatalog]), and a catalog transaction's view drop ([`CatalogMutation#dropView`][CatalogMutation]) |
| Applies where | the view is at `version` |
| Changes | removes the view; bumps its namespace's version and removals |
| Rejections | `view: version`, `view: gone`; a version below 0 or past the view's fails the read |

### Fields

<!-- generated: fields DropView -->

|   # | Field     | Type  | catalog.proto says |
| --: | --------- | ----- | ------------------ |
|   1 | `id`      | int32 |                    |
|   2 | `version` | int32 | must match current |

<!-- end generated -->

ProtoCodec writes both fields always. A transaction drops only views in its read, so `id` is never
late-bound.

### Verify

```
verify(d, S)                          d: the DropView, S: the state where its record lands
  if d.version < 0:                    fail the read                 no writer reads one
  v := S.views[d.id].version           -1 if it is gone
  if v ≠ d.version:
    if v < 0:                          reject "view: gone"
    if v < d.version:                  fail the read                 no writer reads one ahead
    else:                              reject "view: version"
  admit
```

### Apply

```
apply(d, S)
  n := S.views[d.id].namespace
  remove S.views[d.id]
  S.namespaces[n].version += 1
  S.namespaces[n].removals += 1        a name freed in n
```

### Example

View `ns.w` (id 1) at version 1:

<!-- generated: dump drop-view -->

```
offset  bytes                      field                              value
     0  82 01 04                   Action.drop_view = 16              DropView, 4 bytes
     3  08 01                        id = 1                           1
     5  10 01                        version = 2                      1
```

7 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:82010408011001)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeDropView`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.DropViewAction#verify`][ProtoCodec], [`ProtoCodec.DropViewAction#explain`][ProtoCodec], [`ProtoCodec.DropViewAction#apply`][ProtoCodec], [`CatalogState.Builder#removeView`][CatalogState] |
| Staged by | [`CatalogMutation#dropView`][CatalogMutation], from [`LogCatalog#dropView`][LogCatalog] |
| Tests | [`TestViewActions.DropsAndRenames`][TestViewActions], [`TestCatalogRegressions.AGoneViewSaysGone`][TestCatalogRegressions], [`TestLocalViewCatalog`][TestLocalViewCatalog] |

## Full description

### Judged by the version

Any change to the view since its writer's read rejects the drop. Changes to its namespace, or to
the namespace's tables, do not:

<!-- generated: judge drop-view nothing w-property w-replaced w-dropped w-renamed ns-property ns-x -->

| Lands first                   | Under every encoding |
| ----------------------------- | -------------------- |
| nothing                       | ✓                    |
| a property of view `ns.w` set | `view: version`      |
| view `ns.w` replaced          | `view: version`      |
| view `ns.w` dropped           | `view: gone`         |
| view `ns.w` renamed to `ns.z` | `view: version`      |
| a property of `ns` set        | ✓                    |
| table `ns.x` created          | ✓                    |

<!-- end generated -->

A rejected drop is tried again on a fresh read, up to 5 times, waiting as the commit loop does
after a lost race; after that, `dropView` throws `ServiceUnavailableException`. A read that finds
the view gone returns false.

### The metadata, after the drop

| | Before the record | After it lands |
|---|---|---|
| Pointer view | reads its metadata file, to know what to delete | deletes the file as Iceberg's `CatalogUtil.dropViewMetadata` does, where `gc.enabled` |
| Inline view | with `gc.enabled` false, writes the metadata to a file in its metadata directory (`fileio.catalog.drop.materialize`, default true), for `registerView` to bring back | logs the file |

A drop whose outcome is unknown keeps the files. If an inline view's metadata cannot be written
(storage gone or read-only), the drop fails, unless `fileio.catalog.drop.force` is set; a drop
that definitely failed has the file it wrote deleted.

### Edge cases

- **Its name.** The drop adds one to its namespace's `removals`, which rejects any create by name
  in that namespace staged on a read from before the drop: `name: a name freed since`
  ([CreateNamespace](CreateNamespace.md#two-conditions)). A table may then take the name, as a
  view may.
- **In a catalog transaction.** A drop discards the transaction's update of the view. A
  transaction may drop a namespace's views and then the namespace
  ([DropNamespace](DropNamespace.md#in-a-catalog-transaction)); the writer refuses to drop a
  namespace that still holds a view (`NamespaceNotEmptyException`).

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestViewActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestViewActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
[TestLocalViewCatalog]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestLocalViewCatalog.java
