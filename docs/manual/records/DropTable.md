# DropTable

**Action 6** · `message DropTable` in [catalog.proto][proto] · judged by the table's version, not
the conflict encoding · frees a name

Drops a table. The record names the table by id and gives the version its writer read. Replay
applies it only where the table is still at that version, which every commit to the table moves.
What happens to the table's files is up to the writer, before and after the record: a purge and a
drop that keeps the files send the same record.

## At a glance

| | |
|---|---|
| Written by | `dropTable` ([`LogCatalog#dropTable`][LogCatalog]), purging or not, and a catalog transaction's ([`CatalogMutation#dropTable`][CatalogMutation]) |
| Applies where | the table is at `version` |
| Changes | removes the table: its entry, its inline metadata and manifest lists, and its conflict encoding's [stamps](../conflict/stamps.md); bumps its namespace's version and removals |
| Rejections | `table: version`, `table: gone`; a version below 0 or past the table's fails the read |

### Fields

<!-- generated: fields DropTable -->

|   # | Field     | Type  | catalog.proto says |
| --: | --------- | ----- | ------------------ |
|   1 | `id`      | int32 |                    |
|   2 | `version` | int32 |                    |

<!-- end generated -->

ProtoCodec writes both fields always. A transaction drops only tables in its read, so `id` is
never late-bound.

### Verify

```
verify(d, S)                          d: the DropTable, S: the state where its record lands
  if d.version < 0:                    fail the read                 no writer reads one
  v := S.tables[d.id].version          -1 if it is gone
  if v ≠ d.version:
    if v < 0:                          reject "table: gone"
    if v < d.version:                  fail the read                 no writer reads one ahead
    else:                              reject "table: version"
  admit
```

### Apply

```
apply(d, S)
  n := S.tables[d.id].namespace
  remove S.tables[d.id], with its inline metadata, manifest lists and stamps
  S.namespaces[n].version += 1
  S.namespaces[n].removals += 1        a name freed in n
```

### Example

`ns.t` (id 1) at version 4:

<!-- generated: dump drop-table -->

```
offset  bytes                      field                              value
     0  32 04                      Action.drop_table = 6              DropTable, 4 bytes
     2  08 01                        id = 1                           1
     4  10 04                        version = 2                      4
```

6 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:320408011004)

<!-- end generated -->

### Code

|                  |                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Encode, decode   | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeDropTable`][ProtoCodec]                                                                                                                                                                                                                                                                                                                                                  |
| Verify, apply    | [`ProtoCodec.DropTableAction#verify`][ProtoCodec], [`ProtoCodec.DropTableAction#explain`][ProtoCodec], [`ProtoCodec.DropTableAction#apply`][ProtoCodec], [`CatalogState.Builder#removeTable`][CatalogState]                                                                                                                                                                                                                          |
| Staged by        | [`CatalogMutation#dropTable`][CatalogMutation], from [`LogCatalog#dropTable`][LogCatalog]                                                                                                                                                                                                                                                                                                                                            |
| Before and after | [`LogCatalog#keptVersion`][LogCatalog], [`LogCatalog#purgedVersion`][LogCatalog], [`LogCatalog#purge`][LogCatalog]                                                                                                                                                                                                                                                                                                                   |
| Tests            | [`TestProtoActions.DropTableTests`][TestProtoActions], [`TestCatalogRegressions.DropRacingACommit`][TestCatalogRegressions], [`TestCatalogRegressions.DropWithPurge`][TestCatalogRegressions], [`TestCatalogRegressions.DropKeepingItsFiles`][TestCatalogRegressions], [`TestCatalogRegressions.ADropKeepingFilesItCannotWrite`][TestCatalogRegressions], [`TestCatalogRegressions.ADropOfANameARenameTook`][TestCatalogRegressions] |

## Full description

### Judged by the version

The conflict encoding never judges a drop (nor a rename). A drop holds the table to the version
its writer read, so any commit to the table since then rejects it: a property or an expiry as
surely as an append. The writer needs that version. A purge deletes the files of the
version it read, and a drop that keeps the files first writes that version to the table's
metadata directory, for `registerTable` to bring back. If the drop landed on a later version, the
later commit's files would be left out of both.

What replay decides when another writer's change lands first (each cell a real replay, run under
every conflict encoding, which must agree):

<!-- generated: judge drop-table nothing property append-books append-b expiry rename t-dropped t-renamed ns-property ns-table -->

| Lands first                        | Under every encoding |
| ---------------------------------- | -------------------- |
| nothing                            | ✓                    |
| a property set                     | `table: version`     |
| an append to main in `books`       | `table: version`     |
| an append to branch `b` in `books` | `table: version`     |
| an expiry of main's first snapshot | `table: version`     |
| a column renamed                   | `table: version`     |
| `ns.t` dropped                     | `table: gone`        |
| `ns.t` renamed to `ns.v`           | `table: version`     |
| a property of `ns` set             | ✓                    |
| table `ns.u` created               | ✓                    |

<!-- end generated -->

A rejected drop is tried again on a fresh read, up to 5 times, waiting as the commit loop does
after a lost race; after that, `dropTable` throws `ServiceUnavailableException`. Each try loads
the table afresh. A drop that keeps the files writes the new version, and the files the rejected
try wrote are deleted. A read that finds the table gone returns false.

### Purge, or keep the files

|                | Before the record                                                                                                                                                                                                           | After it lands                                                                                                                                                                                    |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Purge          | loads the version it drops, with its sealed history, while the catalog still names that history's pages ([SNAPSHOT_PAGING.md](../../SNAPSHOT_PAGING.md#page-gc)); if a file of it is lost, the drop goes on without purging | deletes the files the version and its history reach, as Iceberg's `CatalogUtil.dropTableData` does: manifests, lists, metadata and statistics files, and data and delete files where `gc.enabled` |
| Keep the files | an inline table: writes the version to the table's metadata directory as a pointer table's is, lists first, then a metadata file (`fileio.catalog.drop.materialize`, default true); a pointer table: nothing                | logs the metadata file to register                                                                                                                                                                |

If an inline table's version cannot be written (storage gone or read-only), the drop fails,
unless `fileio.catalog.drop.force` is set: then the table is dropped anyway and its files stay,
with no metadata file to register.

### Edge cases

- **Snapshot pages.** An inline table's sealed snapshot pages are garbage once the drop lands. A
  compaction drops them from the catalog and deletes them after its checkpoint lands.
- **In a catalog transaction.** A drop replaces whatever else the transaction read or changed of
  the table: the record sends no `ReadTable` or update for it. A record that drops a table and
  also reads, updates or renames it fails the read; the writer never stages one. A transaction may
  drop a namespace's tables and then the namespace
  ([DropNamespace](DropNamespace.md#in-a-catalog-transaction)).
- **A renamed table.** A transaction drops a table by its name in the transaction's read. It
  cannot drop a name that one of its own renames took
  ([CATALOG_TRANSACTIONS.md](../../CATALOG_TRANSACTIONS.md#semantics)).
- **Its name.** The drop adds one to its namespace's `removals`, which rejects any create by name
  in that namespace staged on a read from before the drop: `name: a name freed since`
  ([CreateNamespace](CreateNamespace.md#two-conditions)).

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
