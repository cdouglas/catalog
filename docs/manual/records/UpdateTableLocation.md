# UpdateTableLocation

**Action 7** · `message UpdateTableLocation` in [catalog.proto][proto] · judged by the conflict
encoding, as the table's whole version · moves a table to a metadata file

Commits a table whose new metadata is in a file: a pointer table's commit, or an inline table's
eviction to a file. The record gives the version its writer read and the location of the
metadata file the writer wrote before it. A metadata file replaces the table's whole state, so
every conflict encoding holds the record to the version it read: no other commit to the table may
land between.

## At a glance

| | |
|---|---|
| Written by | a table's commit that goes to a metadata file ([`CatalogMutation#updateTable`][CatalogMutation], from [`LogCatalog.FileIOTableOperations#doCommit`][LogCatalog]): every commit in a catalog that does not inline; in one that does, a commit too large for `fileio.catalog.inline.max.update.size` or for the log's bound on a record (an eviction) |
| Applies where | the table is at `version`, under every conflict encoding |
| Changes | sets the table's metadata to `metadata_location` and drops its inline state (metadata, lists, sealed blocks); bumps its version, and every stamp of its encoding |
| Rejections | `table: gone`, and the encoding's whole-version reason: `whole: lamport` under `lamport`; under every other, `whole: a metadata location`; a version below 0 or past the table's fails the read |

### Fields

<!-- generated: fields UpdateTableLocation -->

|   # | Field               | Type   | catalog.proto says |
| --: | ------------------- | ------ | ------------------ |
|   1 | `id`                | int32  |                    |
|   2 | `version`           | int32  | must match current |
|   3 | `metadata_location` | string |                    |

<!-- end generated -->

ProtoCodec writes all three fields always.

### Verify

```
verify(u, S)                          u: the UpdateTableLocation, S: the state where its record lands
  if u.version < 0:                    fail the read                 no writer reads one
  t := S.tables[u.id]
  if t is none:                        reject "table: gone"
  if t.version < u.version:            fail the read                 no writer reads one ahead
  if t.version ≠ u.version:            the witness is the whole version, under every encoding
    under lamport:                     reject "whole: lamport"
    else:                              reject "whole: a metadata location"
  admit
```

### Apply

```
apply(u, S)
  t := S.tables[u.id]
  drop t's inline state, if it has one: metadata, manifest pool and lists, sealed blocks
                                       (their pages go at the next compaction); a pointer table now
  t.metadata := u.metadata_location
  t.version := t.version + 1
  every stamp of t's conflict encoding := t.version       the whole table changed
```

The namespace's version does not move: a table's commit changes the table, not its namespace's
names.

### Example

A commit to pointer table `ns.t` (id 1), at version 4, whose writer wrote its next metadata file
first (Iceberg names it with a random uuid; the example's name is fixed so its bytes repeat):

<!-- generated: dump location-update -->

```
offset  bytes                      field                              value
     0  3a 32                      Action.update_table_location = 7   UpdateTableLocation, 50 bytes
     2  08 01                        id = 1                           1
     4  10 04                        version = 2                      4
     6  1a 2c 6d 65 6d 3a 2f 2f …    metadata_location = 3            "mem:///w/ns/t/metadata/00005-t.metadata.json"
```

52 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:3a32080110041a2c6d656d3a2f2f2f772f6e732f742f6d657461646174612f30303030352d742e6d657461646174612e6a736f6e)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeUpdateTableLocation`][ProtoCodec] |
| Verify, apply | [`ProtoCodec.UpdateTableLocationAction#verify`][ProtoCodec], [`ProtoCodec.UpdateTableLocationAction#explain`][ProtoCodec], [`ConflictEncodings#rejection`][ConflictEncodings], [`ProtoCodec.UpdateTableLocationAction#apply`][ProtoCodec], [`CatalogState.Builder#updateTableLocation`][CatalogState], [`ConflictEncodings#observe`][ConflictEncodings] |
| Staged by | [`CatalogMutation#updateTable`][CatalogMutation], from [`LogCatalog.FileIOTableOperations#doCommit`][LogCatalog] |
| Tests | [`TestProtoActions.UpdateTableLocationTests`][TestProtoActions], [`TestCatalogRegressions.MetadataFileCommitToAnInlineTable`][TestCatalogRegressions], [`TestCatalogRegressions.MetadataFileForInlineManifestLists`][TestCatalogRegressions], [`TestCatalogRegressions.ARecordOverTheLogsBoundEvictsInlineUpdates`][TestCatalogRegressions] |

## Full description

### The whole version

A metadata file is the table's whole state, written from the version its writer read: applied on
another, it would undo the commits since. So no encoding merges it. Its witness is the table's
version under every encoding, and any commit to the table since the read rejects it, a property
set as surely as an append to another branch:

<!-- generated: judge location-update nothing property append-books append-b expiry rename -->

| Lands first                        | `lamport`        | `lamport-minus-properties`   | `concern-vector`             | `blind-append`               | `partition-vector`           | `manifest-window`            |
| ---------------------------------- | ---------------- | ---------------------------- | ---------------------------- | ---------------------------- | ---------------------------- | ---------------------------- |
| nothing                            | ✓                | ✓                            | ✓                            | ✓                            | ✓                            | ✓                            |
| a property set                     | `whole: lamport` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` |
| an append to main in `books`       | `whole: lamport` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` |
| an append to branch `b` in `books` | `whole: lamport` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` |
| an expiry of main's first snapshot | `whole: lamport` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` |
| a column renamed                   | `whole: lamport` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` | `whole: a metadata location` |

<!-- end generated -->

A rejected commit is Iceberg's to retry: its commit loop refreshes the table, applies its changes
again to the version it finds, and writes another metadata file. The file the rejected attempt
wrote is deleted (the catalog's cleanup deletes it off the operation's thread); an attempt whose
outcome is unknown keeps it.

### Pointer and inline tables

A table is a pointer table or an inline table, never both. In a catalog that does not inline
(`fileio.catalog.inline` false), every commit is an UpdateTableLocation. In one that does, a
commit takes the first form that fits the update size: a delta to an inline table; the full
metadata, inline, which brings a pointer table back in ([UpdateTableInline](UpdateTableInline.md));
else a metadata file, this record, which moves an inline table out (an eviction). Before an
eviction's record, its writer writes a list file for each of the table's inline lists, so the
metadata file it writes names lists that exist; apply then drops the inline state, which the
next checkpoint would otherwise carry.

### Edge cases

- **The log's bound on a record.** On a log that bounds a record (the segmented log on Append
  Blobs), a record over the bound first writes the manifests whose content its inline updates and
  creates hold to their files, largest first, then sends its largest inline update or create to a
  metadata file, until it fits: an update becomes this record.
- **In a catalog transaction.** An update of a pointer table in a catalog transaction is this
  record, holding the table to the version the transaction first read, under every encoding.
- **A dropped table.** A table dropped since the read rejects the record, `table: gone`, and its
  writer's metadata file is deleted.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[ConflictEncodings]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ConflictEncodings.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
