# CreateTableInline

**Action 10** · `message CreateTableInline` in [catalog.proto][proto] · judged by its own
condition, not the conflict encoding · binds a name

Creates a table whose metadata the catalog holds: a [CreateTable](CreateTable.md) that carries
the table's first metadata in the record, encoded by an inline codec, instead of a metadata file's
location. It binds the name by the same two conditions, and a create transaction's snapshots come
with it, their manifest lists in `delta`.

## At a glance

| | |
|---|---|
| Written by | a table's create in a catalog that inlines (`fileio.catalog.inline`), when the metadata and its lists fit `fileio.catalog.inline.max.update.size`: `createTable`, a create transaction, `registerTable` and a catalog transaction's create ([`CatalogMutation#createTableInline`][CatalogMutation], [`CatalogMutation#createTableInlineWithManifests`][CatalogMutation]); the condition by `fileio.catalog.create.condition` |
| Applies where | as a [CreateTable](CreateTable.md#verify): by name, the namespace exists, has freed no name since the read, and no table or view there has the name; by version, the namespace is at the version read; and `delta`'s lists give each manifest one entry |
| Changes | adds an inline table at version 1 holding `metadata`, with the lists of the snapshots `delta` carries; bumps the namespace's version (not its removals) |
| Rejections | as a CreateTable: by name: `name: namespace gone`, `name: a name freed since`, `name: taken`; by version: `namespace: version`, `namespace: gone` (a version or removals past the namespace's, a -1 that does not go with a late-bound id, or a name another action of the record binds too, fails the read); then `pool: restates a pooled manifest` |

### Fields

<!-- generated: fields CreateTableInline -->

|   # | Field                | Type                               | catalog.proto says                                                                                                                                                                                          |
| --: | -------------------- | ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|   1 | `id`                 | int32                              | late-bound (negative)                                                                                                                                                                                       |
|   3 | `namespace_id`       | int32                              | negative if created in this transaction                                                                                                                                                                     |
|   4 | `namespace_version`  | int32, oneof `namespace_condition` | must match; -1 if late-bound                                                                                                                                                                                |
|   9 | `namespace_removals` | int32, oneof `namespace_condition` | must match, and the name free; -1 if late-bound                                                                                                                                                             |
|   5 | `name`               | string                             |                                                                                                                                                                                                             |
|   6 | `metadata`           | bytes                              | encoded TableMetadata bytes; see metadata_codec                                                                                                                                                             |
|   7 | `metadata_codec`     | InlineMetadataCodec                | codec for `metadata`                                                                                                                                                                                        |
|   8 | `delta`              | TableMetadataDelta                 | Optional: the manifest lists of the inline-ML snapshots a create transaction commits with the table, as manifest updates only (each snapshot's list as a delta on its parent's). Applied with the metadata. |

<!-- end generated -->

ProtoCodec writes every field but `delta` always, the condition (field 4 or 9) in its place among
them, and `delta` only for a create transaction with snapshots. `metadata` is Iceberg's
`TableMetadata` in the codec `metadata_codec` names (`fileio.catalog.inline.tm.codec`):
`CODEC_STRUCTURAL` (1), the default, Iceberg's metadata JSON without its snapshots and metadata log,
which follow in columns of their own, all gzipped; or `CODEC_JSON_GZIP` (0), Iceberg's metadata JSON
gzipped ([SPEC_TM.md](../../SPEC_TM.md#inline-tm-codecs)).

### Verify

As a [CreateTable](CreateTable.md#verify)'s: the same function judges both, by the condition the
record sent. Where the name binds, `delta`'s lists must give each manifest they name one entry, as
an [UpdateTableInline](UpdateTableInline.md#verify)'s must where its table is inline: one that
adds a manifest twice with different entries (two snapshots naming it at different sequence
numbers) is rejected as `pool: restates a pooled manifest`. A `metadata_codec` this build does not
know fails the read, naming the record ([LOG.md](../../LOG.md#replay)), as does a `delta` that does
not decode, where the create's name binds.
Nothing else in `metadata` is checked: replay keeps the metadata as it is, so metadata that does
not decode in a codec it knows lands, and the table it makes cannot be loaded.

### Apply

```
apply(c, S)
  id := bind(c.id)                     the catalog's next table id, in the record's order
  n := bind(c.namespace_id)
  S.tables[id] := {namespace: n, name: c.name, version: 1,
                   inline: c.metadata in c.metadata_codec,
                   manifest prefix: the metadata directory of c.metadata's location}
  if c.delta is set:                   a create transaction's snapshots
    apply c.delta's manifest updates: each snapshot's list, as a change of its parent's
  S.namespaces[n].version += 1
```

The manifest prefix is the table's metadata directory (`write.metadata.path`, or the location's
`metadata/`), which the names of its manifests are written relative to while it stays inline; a
metadata that does not decode gets the empty prefix, so replay never throws on it.

### Example

`ns.u` created by name, in `ns` (id 1), with no snapshots: its metadata in the structural codec,
Iceberg's new table with the schema and partition spec of `ns.t`:

<!-- generated: dump create-table-inline-by-name -->

```
offset  bytes                      field                              value
     0  52 ab 03                   Action.create_table_inline = 10    CreateTableInline, 427 bytes
     3  08 ff ff ff ff 0f            id = 1                           -1
     9  18 01                        namespace_id = 3                 1
    11  48 00                        namespace_removals = 9           0
    13  2a 01 75                     name = 5                         "u"
    16  32 99 03 1f 8b 08 00 00 …    metadata = 6                     409 bytes
   428  38 01                        metadata_codec = 7               CODEC_STRUCTURAL
```

430 bytes. [Open in the explorer](../../format-explorer/index.html#build=Action:52ab0308ffffffff0f180148002a01753299031f8b08000000000000ff7592dd6edb300c855b147b115e5b75eca649e757197aa148742ac0923c8a5ad10579df3e4629393fed86fa4ee2d1e1c743dfbdff38c018c96b567f90928b0186be01d6bb0955cecec2001bdb997ef7846a3d3e68b5361daa9fbbad55bd7ec4a771651eecba8306a668345703f0e887b66d5fdb90da5c4a3ab14af83b6330a842f63b241856a7429ead66b4ca2718baed66dbf78f9b55f94e7513a7ec832a2c8266321106b1332fe875bd15e17212835f07e0b719053b3165c3d2fdab727438d945581cbb0682f6452fa70648201da114e4354a108b970b0cc7e6503485e1f442e6c57da4b7efdf09830b7b383e1f9f1bb038ea3c09f98ce6cc3d6b625752abb70bd6e7fa27daff9b32e990caf62abd84e2b8b0a49849623eb156877ae824d285a4eee3dabae650f3be20466215c9229d41d3e56681fc52bc50d639678a33ca5828ca03bc9263bc9766b27dbe37d1cf84a9fc68ca448b46d0ff26b692ee75b341cfe925726dad64418463b1124962f9c5123b532024d2eb0cff56d2d9648afba23ddededcde7c00e0d762c1ef0200003801)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeAction`][ProtoCodec], [`ProtoCodec#decodeCreateTableInline`][ProtoCodec] |
| Verify, bind, apply | [`ProtoCodec.CreateTableInlineAction#verify`][ProtoCodec], [`ProtoCodec#bindingProblem`][ProtoCodec], [`ProtoCodec.CreateTableInlineAction#bind`][ProtoCodec], [`ProtoCodec.CreateTableInlineAction#apply`][ProtoCodec], [`CatalogState.Builder#addInlineTable`][CatalogState], [`InlineDeltaCodec#applyManifestsOnly`][InlineDeltaCodec] |
| Staged by | [`CatalogMutation#createTableInline`][CatalogMutation], [`CatalogMutation#createTableInlineWithManifests`][CatalogMutation], from [`LogCatalog.FileIOTableOperations#stageCreate`][LogCatalog] |
| Tests | [`TestProtoActions.InlineTableTests`][TestProtoActions], [`TestProtoActions.InlineTableCodecTests`][TestProtoActions], [`TestCatalogRegressions.InlineSnapshotWithNoManifestChanges`][TestCatalogRegressions], [`TestInlineManifestEndToEnd`][TestInlineManifestEndToEnd] |

## Full description

### Judged as a CreateTable

The metadata plays no part in the judgment: a create by name holds the namespace to its
removals and the name free, a create by version to its version, as for a table in a file.

<!-- generated: judge create-table-inline nothing ns-property ns-x ns-table t-dropped -->

| Lands first            | `name`                     | `namespace`          |
| ---------------------- | -------------------------- | -------------------- |
| nothing                | ✓                          | ✓                    |
| a property of `ns` set | ✓                          | ✓                    |
| table `ns.x` created   | ✓                          | `namespace: version` |
| table `ns.u` created   | `name: taken`              | `namespace: version` |
| `ns.t` dropped         | `name: a name freed since` | `namespace: version` |

<!-- end generated -->

The [CreateTable](CreateTable.md#two-conditions) page has more of the changes another writer may
land first; each gives this record the same verdict.

### A create transaction's snapshots

Iceberg's create transaction may commit snapshots with the table (a create, then an append, in one
commit). The metadata holds them, each naming its list by an `inline://` location, and `delta`
holds their lists: for each snapshot, the manifests it adds and removes against its parent's list,
the first snapshot's against nothing. Replay applies the lists with the metadata, so the table and
its snapshots' lists land together, as a full-metadata [UpdateTableInline](UpdateTableInline.md)
lands its lists.

### Edge cases

- **Too large.** A create whose metadata and lists do not fit the update size, or that would
  restate a manifest the lists already hold, writes a metadata file and its lists and sends a
  [CreateTable](CreateTable.md). On a log that bounds a record (the segmented log on Append Blobs),
  a record still over the bound sends its largest inline create or update to a metadata file in
  the same way.
- **A registered table.** `registerTable` in a catalog that inlines brings the metadata file's
  table in as an inline table, its snapshots' lists still the files they were.
- **Retries.** As a CreateTable's: staged again on a fresh read, up to 5 times, with the same
  metadata, then `ServiceUnavailableException`; `AlreadyExistsException` if the name is taken by
  then.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[CatalogState]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogState.java
[CatalogMutation]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogMutation.java
[InlineDeltaCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/InlineDeltaCodec.java
[LogCatalog]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalog.java
[TestProtoActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoActions.java
[TestCatalogRegressions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestCatalogRegressions.java
[TestInlineManifestEndToEnd]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestInlineManifestEndToEnd.java
