# Engine integration: Spark first

The goal: an application on a stock engine, Spark first (Spark 4.2 with the fork's Iceberg
runtime), uses `FileIOCatalog` as it would any Iceberg catalog: configured by properties, with no
code of its own, in every storage mode (pointer, inline table metadata, inline manifest lists).
Integration tests in the build keep it working. Stages 0 to 5 are done: Spark runs it in the build,
in the test JVM and on a local cluster of executor processes, and, as an application across JVMs, on
every store on real cloud; Flink runs it in the build, on a MiniCluster and on a cluster of
processes, and on such a cluster on every store on real cloud.

## Where things stand

The catalog can be loaded by name (`TestLoadableByName`), and the runtime jar
(`iceberg-fileio-catalog-runtime`) runs it on Iceberg's Spark runtime in a class loader of their
own, with no Jackson and no other Iceberg modules beside the runtime (`RuntimeCatalogIT`). Spark 4.2
runs it in the build (stage 2, `iceberg-fileio-spark-it`): SQL, the DataFrame API, procedures, views
and streaming, in every storage mode, reading as Iceberg's `JdbcCatalog` does, in the test JVM and
(stage 5) on a local cluster whose executors are processes of their own. Spark runs it as an
application too (stage 3): `spark-submit` with `--jars`, two executor JVMs, on S3 Express, S3
Standard, GCS and ADLS, reading as Iceberg's `JdbcCatalog` does. Flink 2.3 runs it in the build
(stage 4, `iceberg-fileio-flink-it`): SQL and DataStream writes, reads of sealed history, a job
restored from its checkpoint, Flink's table maintenance and its dynamic sink, in every storage mode,
reading as Iceberg's `JdbcCatalog` does; and (stage 5) the same scenarios on a cluster of separate
processes, over an S3 emulator in the build and on S3 Express, S3 Standard, GCS and ADLS.

The fork's `publishToMavenLocal` builds `iceberg-spark-runtime-4.2_2.13` (and the extensions) and
`iceberg-flink-runtime-2.3`, each with the fork's core, its S3, GCS and ADLS FileIOs and the
catalog-transaction API. The cloud SDKs come from `iceberg-{aws,gcp,azure}-bundle`, which it also
publishes. Related notes: errata S1 (the fork's core changes inline tables need), D4 (no
`rewrite_table_path` for inline tables), D40 (Spark's purge writes an inline table out to delete
it).

## How an engine loads the catalog

Beside Iceberg's runtime jar and the cloud bundle for its store, the engine loads the catalog's
runtime jar and names the catalog and its store in the catalog's properties. For Spark:

```
--jars iceberg-spark-runtime-4.2_2.13-<v>.jar,iceberg-aws-bundle-<v>.jar,iceberg-fileio-catalog-runtime-<v>.jar
--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
--conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog
--conf spark.sql.catalog.lake.catalog-impl=org.apache.iceberg.io.FileIOCatalog
--conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO
--conf spark.sql.catalog.lake.warehouse=s3://<bucket>/<path>
--conf spark.sql.catalog.lake.fileio.catalog.inline=true
```

The catalog lives in the object `<warehouse>/catalog`. `io-impl` must name a FileIO with atomic
operations (`S3FileIO`, `GCSFileIO`, `ADLSFileIO`), and every `fileio.catalog.*` property is passed
through to the catalog. Stage 3 runs these settings with `spark-submit` on each store, adding only
the store's credentials.

The runtime jar also holds the catalog's other logs, but not their clients, which the engine adds as
it adds a store's bundle. The log on Azure Append Blobs (`fileio.catalog.log` `azure-append`) needs
the Azure bundle. The log on Kafka (`kafka`) needs Kafka's clients, `kafka-clients` 3.9.2 (Iceberg
1.12.0's, which intentlog-kafka builds on; for Spark, `--jars ...,kafka-clients-3.9.2.jar`), with
its settings under `fileio.catalog.log.kafka.` ([KAFKA_LOG.md](KAFKA_LOG.md) "Configuration"). A
catalog on one object loads neither. kafka-clients stays out of the jar: its settings name plug-ins
by class that implement its own interfaces (MSK IAM's `sasl.client.callback.handler.class`), which a
relocated copy would not take, and an unrelocated copy would clash with an engine's own (a Connect
worker's, Spark's Kafka source's). Its compression codecs (zstd-jni, lz4-java, snappy-java) are
needed only where records are compressed (`compression.type`, a client's or the cluster's setting),
and then by every reader too.

## Problems found

Each was found by reading the code, then confirmed by a failing test before its fix (verify, then
fix, then document).

**E1. The catalog could not be loaded by name** (fixed, fileio 7a551ae). Iceberg loads a
`catalog-impl` through its public no-arg constructor: `CatalogUtil.loadCatalog` uses
`DynConstructors.impl`, which calls `getConstructor`. `FileIOCatalog`'s was package-private, so
every engine failed to initialize the catalog ("Cannot find constructor for interface Catalog"):
Spark's `SparkCatalog`, Flink's `CatalogLoader`, the Kafka Connect sink. `TestLoadableByName`
checks what a loader needs:
- a public concrete class with a public no-arg constructor;
- a catalog loaded with a Hadoop `Configuration`, as Spark passes one, that is a
  `SupportsNamespaces` and a `ViewCatalog` (what `SparkCatalog` needs for namespaces and views);
- in every mode on one object, a catalog built from its properties alone that keeps its tables
  as they ask, while a second catalog built the same way reads what the first committed.

**E2. Jackson is relocated** (fixed by the runtime jar, stage 1). Iceberg's runtime jars (Spark's
and Flink's alike) relocate `com.fasterxml.jackson` to
`org.apache.iceberg.shaded.com.fasterxml.jackson`. The runtime's parsers take the relocated types:
`TableMetadataParser.toJson(TableMetadata, shaded JsonGenerator)`,
`SnapshotRefParser.fromJson(shaded JsonNode)`, and `JsonUtil.mapper()`, which returns a shaded
`ObjectMapper`. The catalog uses Jackson's own types (`StructuralInlineMetadataCodec`,
`InlineDeltaCodec`, `InlineStatisticsParser`, `TableChange`). On the runtime it fails in every
mode, as it initializes: `LogCatalog.initialize` reaches `InlineMetadataCodecs`, whose classes name
Jackson's types, so it fails with `NoClassDefFoundError` whether or not any table is inline.
Jackson is the only library the catalog's main code shares with those relocations: its other
imports are the Azure SDK, Kafka's clients and Iceberg's relocated Guava, and its codecs are
hand-written, so it has no protobuf runtime to clash.

**E3. The FileIO defaulted to GCS and was cast blind** (fixed, fileio 218c779). With no `io-impl`,
the catalog loaded `GCSFileIO`, whatever the warehouse. A FileIO without atomic operations, such as
`HadoopFileIO`, failed with a bare `ClassCastException`. Now a missing `io-impl` fails naming the
property and the FileIOs that qualify, and one without atomic operations is closed and refused,
naming the property, the class and the interface it lacks.

**E4. Spark's `DROP TABLE ... PURGE` failed on an inline table and left its files** (fixed, fileio
fc8a5de). Spark purges a table itself unless its catalog is a REST catalog with `rest-catalog-purge` set
(`SparkCatalog` refuses that option for any other catalog). It notes the table's metadata file
location, drops the table without purge, and then, if that location exists, runs
`deleteReachableFiles` from it. For an inline table the location is
`inline://<table>#<id>.<version>`, which exists (its length is known, for metadata tables) but
cannot be read. The drop has already written the table out to its metadata directory before its
record (`drop.materialize`, the default), but Spark reads the location it noted, not the file the
drop wrote. So the statement failed after the drop had landed, and the table's files stayed.

The fix is the catalog's, and Spark is unchanged. A table's FileIO reads the location of a version
its catalog has dropped as the metadata file the drop wrote, and skips deletes of `inline://`
locations, which name no file. Spark's purge then runs as it does on any catalog it purges itself:
it reads that file and deletes everything reachable from it, the file included, with its own
deletes. Since the catalog maps the location by the table's id, Spark purges the version the drop
removed, even if a writer changed the table after Spark loaded it.

Tests: `TestPurgeFromMetadataLocation`, which follows Spark's steps, and stage 2's
`TableLifecycleIT`, which runs the statement.

Writing the table out only for Spark to delete it is wasteful. An option in the fork's
`SparkCatalog` that purges through the catalog (`dropTable(ident, true)`, as `rest-catalog-purge`
does for REST) would skip the write, but the catalog deletes every file from the driver, where Spark
spreads its deletes. That option is an optimization for later (errata D40), not the fix. A drop that
writes nothing (`drop.materialize` off, or `drop.force` after a failed write) leaves nothing to
purge from: the statement fails, and says why.

**E5. `rewrite_table_path` reads the table from its metadata file** (unsupported on inline tables:
errata D4). `RewriteTablePathSparkAction` opens the table's current metadata file by its location
(`newStaticTable(endVersionName, io)`), and an inline table's, inline table metadata as well as
inline lists, names none: Iceberg's codec check refuses it before the action writes anything. A
pointer table's paths rewrite as the reference's do (`RewriteTablePathIT`). The prototype leaves it
unsupported. The other actions build their static tables from `TableMetadata`, not from a file
(but see E6).

**E6. Spark's `expire_snapshots` failed on an inline-list table and left the expired files**
(fixed, fileio e7bcf2a). Spark's expire action keeps the version it expires from, commits the expiry with no
cleanup, and then lists that version's files through the metadata tables of a static table over
it, with the table's FileIO (`newStaticTable(metadata, table.io())`). Iceberg's metadata tables
that hold their rows in memory (`snapshots`, `history`, `refs`, `metadata_log_entries`,
`partitions`, and `all_manifests` for a snapshot whose manifest list is inline) stand the table's
metadata file in for those rows and ask its length. The table's FileIO knew only the current
version, so the version before the expiry was no file. Spark reads only `all_manifests` there, so
only inline-list tables failed. The expiry had already committed, so the expired snapshots' files
stayed behind as orphans. Any static table over an earlier inline version failed the same way.

The fix is the catalog's, and Spark is unchanged. A table's FileIO reads the versions its
operations held just before the current one (`InlineMetadataFileIO.EARLIER_VERSIONS`, 8, for an
engine's own commit and its retries) as files with their own lengths, as a pointer table's earlier
metadata files stay in the store. A version the table never held is still no file. Tests:
`TestEarlierVersionsAsStaticTables`, and stage 2's `ProceduresIT`. An inline list's null
`manifestListLocation()`, which Iceberg allows (an old v1 snapshot has none), reads in Spark's
`snapshots` table as a null `manifest_list`.

**E7. Spark's purge of an inline table logged an error for each earlier version** (fixed, fileio
93a8e88). `DeleteReachableFiles` walks the metadata log of the file it purges from, reading each
earlier version until one reads (`ReachableFileUtil.findFirstExistentPreviousMetadata`), and logs an
`ERROR` with a stack trace for each one that does not. The file a drop wrote for an inline table
kept the table's metadata log, whose entries for the versions it kept inline are `inline://`
locations, which name no file: a purge logged up to `write.metadata.previous-versions-max` (default
100) such errors, then purged every file as it should. A table evicted from inline storage did the
same while such entries remained in its log.

A metadata file the catalog writes for a table (at a drop, an eviction, a commit through a writer
that does not inline) leaves the table's inline versions out of its log, which names only files:
those the table had before it went inline, if any (`LogCatalog.withoutInlineVersions`). An inline
table's own log keeps its inline versions while the table is inline. Once the catalog has written a
table to a file, its log is therefore shorter than that of a pointer table that took the same
commits, by the inline versions it left out, and never longer; the differential oracle
(`TestInlineDifferentialProperties`) holds it to that, and to the same length while the table is
inline and its log names only inline versions. Two inline catalogs write a table's files at
different steps where one pages and the other does not (paging changes what a record holds, so
when an update is too large to keep inline): either log may then be the shorter, and the
differential's paged property compares the two logs only while neither table is a file or names
one in its log. Tests:
`TestPurgeFromMetadataLocation` (the file a drop writes names exactly the files of the versions
before the table went inline; a purge as Spark runs it, of an inline table and of one written out
by a writer that does not inline, reads every entry of the log it walks),
`InlineCompatAssertions.runRegisterTableAfterDrop`, and in Spark `TableLifecycleIT`'s
`register_table` from the file a drop of an inline table leaves (the table it registers, inline
again, has its own version alone in its log).

**E8. Flink could not read a metadata table that reads manifests** (fixed). Flink's
`IcebergSource` ships every split as JSON (`IcebergSourceSplitSerializer`, through Iceberg's
`ScanTaskParser`). The tasks of the metadata tables that read manifests (`files`, `entries`,
`all_manifests` and their kin) carry the table's FileIO as its class and properties
(`FileIOParser`), and the reader builds it again with `CatalogUtil.loadFileIO`, through a public
no-arg constructor. A FileIOCatalog table's FileIO is the catalog's wrapped in
`InlineMetadataFileIO` (which reads the table's `inline://` metadata location, E6), which had no
such constructor, so `SELECT ... FROM t$files` failed in every mode, pointer tables included
("Cannot find constructor for interface FileIO"). Spark ships tasks by Java or Kryo
serialization, so stage 2 never met it; a JDBC or REST table's FileIO is the configured one, which
loads by name.

The fix is the catalog's. The wrapper loads by name as Iceberg's `ResolvingFileIO` does: a public
no-arg constructor, its properties naming the catalog's FileIO
(`fileio.catalog.table-io.delegate-impl`), and an `initialize` that loads that FileIO with the
rest of them (and the Hadoop configuration it was given). Such a copy is the catalog's FileIO:
those tasks read manifests, never an inline location, which it reads as no file. A table whose
manifests' content the catalog holds (docs/INLINE_MANIFESTS.md) has manifests no file has; its
FileIO's properties then also name the catalog and the table, and the copy reads those manifests
through the catalog, which each worker JVM opens once (MD1, `CatalogReach`). Tests:
`TestMetadataTasksAsJson` (each task of each metadata table, in every mode, shipped through
`ScanTaskParser` reads its rows; and with manifests' content held, pooled and in sealed pages,
some exported to files, after the table has moved on and been renamed), and stage 4's
`WritesIT`, which reads the metadata tables through Flink SQL, with
`-Dfileio.catalog.test.manifest.content=true` from an inline-list catalog that holds its
manifests' content (also on a cluster of processes, stage 5).

**E9. Flink's orphan-file job logged a warning for each inline manifest list** (fixed in the fork:
ICEBERG_ISSUES.md C37). Flink's `DeleteOrphanFiles` lists the files a table reaches
(`ListMetadataFiles`), among them each snapshot's `manifestListLocation()`, which is null for an
inline list (as for an old v1 snapshot without a list, which Iceberg allows). Its key selector
(`FileUriKeySelector`) could not parse the null, and logged a `WARN` with a stack trace ("Uri
convert to FileURI error! Uri is null.") for each inline-list snapshot on each run; the job deleted
exactly the orphans all the same. The listing now skips a snapshot without a manifest list, as
Iceberg's `ReachableFileUtil.manifestListLocations` does: an upstream-style fix on the fork's
`core-fixes`, and `MaintenanceIT` asserts the key selector logs no warning.

**E10. A conditional write to S3 or GCS needed commons-codec** (fixed in the fork, atomicio
9c3a213320). The fork's `S3Checksum` and `GCSChecksum` computed a write's CRC32C with
commons-codec's `PureJavaCrc32C`, which Iceberg's runtime jars and cloud bundles leave to the
engine. Flink's `lib/` has none, so a FileIOCatalog on `S3FileIO` failed its first commit with
`NoClassDefFoundError`, in the Flink client and in every TaskManager; Spark's `jars/` ships
commons-codec, which hid it in stage 3. The checksums now use the JDK's `java.util.zip.CRC32C`.
Found by the Flink scenarios on a cluster of processes over an S3 store (stage 5), whose class path
is a distribution's; the fork's `TestS3Checksum` and `TestGCSChecksum` check that neither class
names commons-codec.

## Stages

**Stage 0: loadable by name (E1, E3). Done.** See E1 and E3. The tests' store is
`NamedInMemoryAtomicFileIO` (intentlog-fileio's test jar), which an engine loads by name
(`io-impl`). Every instance whose `in-memory-atomic.store` names the same store shares it, and a
copy made by Java serialization finds it again by name.

**Stage 1: a runtime jar (E2). Done.** The module `iceberg-fileio-catalog-runtime` (maven-shade)
holds the catalog and intentlog-core, -fileio, -azure and -kafka, with Jackson relocated as
Iceberg's runtime relocates it. It holds nothing of Iceberg, its relocated Guava, the cloud SDKs or
Kafka's clients, and declares no dependencies (what an engine adds: "How an engine loads the
catalog"). Its integration tests run in `mvn verify`, with no Docker and no credentials:
- `RuntimeJarIT` checks the jar against the fork's Spark and Flink runtimes in the local Maven
  repository (README "Build"):
  - it holds exactly the five modules' classes, and none the runtime also has;
  - it refers to Jackson only as the runtime relocates it;
  - a link check (`LinkCheck`, from the class files, nothing loaded) finds that every class,
    field, method and lambda it refers to resolves on the Spark runtime and on the Flink runtime,
    with the Azure bundle, Kafka's clients (`kafka-clients`), SLF4J and the JDK;
  - the check's control: the plain catalog jar does not link there, at the calls that pass Jackson
    types to Iceberg's parsers.
- `RuntimeCatalogIT` runs the catalog from the jar on the Spark runtime, in a class loader holding
  only the jar, the runtime, the store and SLF4J: no Azure SDK and no Kafka clients, since the
  catalog on one object needs neither, though the jar holds the logs that do.
  - The catalog is loaded by name, with the loader as the thread's, as an engine runs a job.
  - In each storage mode (with compactions, and snapshots sealed into pages), `RuntimeScenario`
    drives the API: commits of every kind, refs, an expiry, a second catalog's load, metadata
    tables read row by row, and a table shipped by Java serialization.
  - Its canary runs the same scenario on the plain jars, which must fail with a Jackson linkage
    error in every mode; if one passes, the runtime has stopped relocating Jackson.

Build the module with `-am` (`mvn verify -pl iceberg-fileio-catalog-runtime -am`). Without it, Maven
takes the catalog's modules from the local Maven repository, which may be older than the checkout.

**Stage 2: Spark integration tests in the build (E4, E5, E6, E7). Done.** The module
`iceberg-fileio-spark-it` runs Spark 4.2 `local[2]` in the test JVM, on the fork's
`iceberg-spark-runtime-4.2` and the stage 1 jar, which goes on the class path by its file, as an
application adds it (not the module's classes). Failsafe runs it in every `mvn verify`, in about
three minutes, with no credentials (stage 5 runs it a second time, on a local cluster, with Docker);
`-DskipITs` skips both passes, and `-DskipEngineIT` leaves the module out of the reactor (the
`engine-it` profile, which holds every engine's tests), as the fuzz image's offline builds do, whose
repository holds no Spark. Build it with `-am`, as the runtime module.

One session holds every catalog, each configured only by properties
(`spark.sql.catalog.<name>.catalog-impl`, ...), with Kryo as the serializer: FileIOCatalog in
pointer mode, inline table metadata and inline manifest lists (compacting every few commits, and
paged at block 4, window 8, so old snapshots are sealed and read back), each over a
`NamedInMemoryAtomicFileIO` store of its own, and Iceberg's `JdbcCatalog` on SQLite, its files on
local disk, as the reference. Each FileIOCatalog also has a second name over the same warehouse
(`<name>_b`), a second application's catalog. A scenario runs on every catalog, and each
FileIOCatalog must read as the reference does (`Lakes.describe`): query results, every snapshot by
time travel, and the metadata tables (snapshots, history, refs, files, entries, manifests,
partitions, metadata log), with snapshot ids as sequence numbers and paths left out. Scenarios, in
SQL and the DataFrame API:

- `TableLifecycleIT`: namespaces, `CREATE TABLE`, `INSERT INTO`, static and dynamic `INSERT
  OVERWRITE`, `DataFrameWriterV2`'s append and `overwritePartitions`, schema and partition
  evolution, write order, properties, CTAS, RTAS, rename; `DROP TABLE ... PURGE`, after which the
  store holds nothing of the table (E4); a drop that keeps the files, and `register_table` from the
  metadata file it leaves.
- `RowLevelIT`: `MERGE`, `UPDATE` and `DELETE`, twice over, copy-on-write and merge-on-read
  (position deletes on v2, deletion vectors on v3), under both isolation levels.
- `ReadsIT`: time travel by snapshot id, timestamp, branch and tag, to sealed snapshots included;
  incremental appends; planning on the executors (`read.data-planning-mode=distributed`, tables
  shipped by Kryo); a second catalog seeing every commit.
- `RefsIT`: branches and tags with retention, `spark.wap.branch`, `spark.wap.id`, `fast_forward`,
  `publish_changes`, `cherrypick_snapshot`, `rollback_to_snapshot`, `set_current_snapshot`.
- `ProceduresIT`: `rewrite_position_delete_files`, `rewrite_data_files`, `rewrite_manifests`,
  `expire_snapshots` (E6: an expiry deletes one list file per expired snapshot that has one, none
  for inline lists, and the rest as the reference), `compute_table_stats`,
  `compute_partition_stats`, `create_changelog_view`.
- `OrphanFilesIT`: Iceberg's orphan-file action, listing through the table's FileIO as
  `remove_orphan_files` does, deletes exactly the orphans, the reference's too (the action, as
  stage 3's smoke run calls it: the procedure refuses a cutoff within a day unless the session says
  it is testing, and a real store's orphans are seconds old).
- `RewriteTablePathIT`: a pointer table's paths rewrite as the reference's; an inline table's fail
  before anything is written (E5).
- `ViewsIT`: views created, replaced, altered, renamed, dropped, shown and queried, over a view
  too, with their versions and properties.
- `StreamingIT`: a file source streamed into a table, and the table read as a micro-batch stream
  into another, each run three times from its checkpoint.
- `TwoApplicationsIT`: writers on threads through both of a FileIOCatalog's names: every append
  lands; updates of one row race, a loser surfaces Iceberg's `ValidationException`, and the table
  ends as a serial run of the updates that succeeded, alike through both catalogs once each
  refreshes its cached table (`cache-enabled`, as for any Iceberg catalog).

Not covered: `add_files` and `migrate`/`snapshot`, which read source files from a Hadoop file
system the in-memory store cannot share; stage 3 runs them on GCS.

**Stage 3: Spark as an application, on real cloud. Done.** `iceberg-fileio-spark-it/smoke/`:
`run.sh <outdir> [stores]` builds the runtime jar (unless `SKIP_BUILD=1`) and runs `smoke.py` with
a Spark 4.2 distribution's `spark-submit`, the jars on `--jars` as an application adds them (the
fork's Spark runtime, the store's cloud bundle, the stage 1 jar) and each catalog configured by
`--conf` alone; secrets come from the environment, never the command line. The scenarios run in
`local-cluster[2,1,2048]`, whose two executor JVMs catch what one JVM hides (serialization, static
state, class loaders). Each store (S3 Express, S3 Standard, GCS, ADLS) gets a fresh prefix, which a
cleanup deletes. The catalogs are FileIOCatalog in pointer, inline-TM and inline-ML modes
(compacting every three records, paged at block 4, window 8) and, as the reference, Iceberg's
`JdbcCatalog` on SQLite over the same FileIO (an `InMemoryCatalog` holds nothing another JVM can
read). Each FileIOCatalog must describe as the reference does. What runs:

- stage 2's scenarios, in Python: lifecycle, row-level operations, reads (snapshot pages checked),
  refs, maintenance procedures, statistics, changelog, orphan files (Iceberg's action, listing by
  prefix: the procedure refuses a cutoff within a day), `rewrite_table_path`, views, purge,
  register, streaming;
- two applications: two `spark-submit`s of two threads each, through catalogs of their own,
  append to one table (each lost commit retried by Iceberg, so every append must land) and update
  one row of another under serializable isolation (a loser fails validation); a third application
  reads both tables as a serial run of the writes that succeeded;
- on GCS, `sources`: Parquet that Google's Hadoop connector wrote, brought into each catalog by
  `add_files`, `snapshot` and `migrate` (the session catalog a `SparkSessionCatalog` over the
  catalog under test).

Results (2026-12-01): on all four stores every scenario reads as the reference in all three modes
(`rewrite_table_path` refused on inline tables, E5); in the two applications every append landed, 6
to 11 of each run's 16 updates failed validation, and the row's balance counted exactly the updates
that succeeded; `sources` reads alike on GCS. Nothing in the catalog needed a fix. Two fixes to the
harness: gcs-connector 3.1.23's vectored reads call a Hadoop method that Hadoop 3.5 (Spark 4.2's)
changed, so Parquet reads the Hadoop sources unvectored; and `snapshot`'s target is named with its
catalog (unqualified, it is the source's). This is the paper plan's f1.

**Stage 4: Flink integration tests in the build (E8, E9). Done.** The module
`iceberg-fileio-flink-it` runs one Flink 2.3 MiniCluster in the test JVM, to which every job goes
(installed as the context of every execution environment, as Flink's `TestStreamEnvironment` does:
Flink's local executor would start a cluster for each job), on the fork's
`iceberg-flink-runtime-2.3` and the stage 1 jar (by its file, as for Spark), with Flink as its
distribution's `lib/` holds it: the Table API, the planner behind `flink-table-planner-loader`, the
connectors' base, Hadoop's client (Flink's catalog factory reads a Hadoop configuration for every
Iceberg catalog), and log4j bound to SLF4J 1. The planner itself (`flink-table-planner_2.12`) would
bring the Scala Table API, whose Kryo instantiator copies a data file's metric maps without their
constructors (FLINK-37546: Iceberg's runtime jar overrides it only when ahead of it), so a
streaming job failed in every catalog. Failsafe runs it in every `mvn verify`, in about three
minutes; `-DskipEngineIT` leaves it out with Spark's.

Each catalog is created by `CREATE CATALOG ... WITH (...)` from properties alone, as a Flink SQL
user creates one, and every task of a job opens its own from those properties (Flink ships a
`CatalogLoader`, not a catalog): FileIOCatalog in pointer, inline-TM and inline-ML modes (paged at
block 4, window 8), each over a `NamedInMemoryAtomicFileIO` store. The reference is Iceberg's
`JdbcCatalog` on SQLite with its files on local disk (`HadoopFileIO`, as Iceberg's own Flink tests
keep theirs): Flink's sink closes its `TableLoader`, and with it the catalog and its FileIO, before
it ships the table, and Iceberg's `InMemoryFileIO` stays closed in the copy. Scenarios, each in
every catalog, the FileIOCatalogs held to the reference:

- `WritesIT`: batch and streaming inserts, static and dynamic overwrites, property changes,
  upserts by primary key (equality deletes, which no Spark scenario writes); and, through
  `Flinks.describe`, every snapshot by id and the metadata tables, which Flink reads as JSON
  splits (E8).
- `ReadsIT`: a table deep enough to seal snapshots into pages, read by snapshot, tag, branch
  (written to by SQL), incremental range, time, and as a stream from an old snapshot, which plans
  each snapshot after it as it comes.
- `FailoverIT`: a DataStream job through `FlinkSink`, cancelled after some of its checkpoints
  committed, restarted from its retained checkpoint after a dozen other commits sealed its own:
  the committer's recovery walk (`SinkUtil.getMaxCommittedCheckpointId`, through
  `table.snapshot(parentId)`) reads the sealed snapshots, and each row lands once (in every
  catalog: a job started afresh would append its rows again, in the reference too).
- `MaintenanceIT`: Flink's `TableMaintenance` with Flink's own coordination as its lock:
  `DeleteOrphanFiles` (listing by prefix through the table's FileIO; FileIOCatalog only) deletes
  exactly the orphans, and its listing logs no warning (E9), run on an interval with nothing written
  as it runs (the test store records no creation times, so no minimum age keeps a file a commit has
  written and not yet committed); `RewriteDataFiles`, then `ExpireSnapshots`, each in a
  checkpointing job, end with one data file and the last two snapshots, every data file left
  reachable; and `ConvertEqualityDeletes` on a v3 table commits upserts staged on a branch to main
  as deletion vectors.
- `DynamicSinkIT`: `DynamicIcebergSink` routes a stream to three tables it creates when missing
  and widens halfway through, from two parallel generators, whose creates and schema updates race
  (a loser's commit is refused as a conflict and retried). Its branch creates race too, which
  failed the reference's job on 1.12.0's sink: the fork takes upstream's fix (ICEBERG_ISSUES.md
  "Backports").

**Stage 5: Flink across processes in the build and on real cloud; then Spark across processes in the
build. Done.** Every `mvn verify` runs stage 4's scenarios twice: on the MiniCluster, then on a
Flink cluster of separate processes (`FlinkProcesses`; failsafe's execution `processes`, reported in
`target/failsafe-reports-processes`; `-DskipProcessIT` leaves it out, `-DskipMiniClusterIT` the
first), as `start-cluster.sh` starts a standalone session cluster: a JobManager and two TaskManagers
of four slots, each a JVM started from Flink's entry points (`StandaloneSessionClusterEntrypoint`,
`TaskManagerRunner`) with the memory settings Flink's scripts compute (`BashJavaUtils`), a job's
slots spread over both (`taskmanager.load-balance.mode: SLOTS`). Their class path is the test's, as
a distribution's `lib/` holds Flink, Iceberg's runtime jar, the AWS bundle and the stage 1 jar, and
(as a job's jar would bring its functions) the tests' classes. Jobs go to the cluster over REST, so
every job graph, split, record, commit message and checkpoint crosses a process boundary, and each
process opens its catalogs from their properties alone. The FileIOCatalogs keep their files in one
S3 store the processes share (`S3Emulator`: versitygw in Docker, the S3 suites' emulator at the same
tag, with no appends, so each catalog's log commits by replace) through `S3FileIO`; the reference
keeps its files on local disk, which every process on the host reads. Each process logs to a file of
its own in `target/flink-it-processes/cluster/`, which `Warnings` reads too, so E9's canary holds on
the cluster's TaskManagers; a process halts once the test JVM that started it is gone. Once each
test class has run, the test JVM and each process collect their garbage and run their finalizers (a
process on a line on its standard input), and the class fails if an `S3FileIO` that nothing holds
was left open, but the dynamic sink's serializer cache's (`UnclosedFileIOs`): C38's and C39's canary
across processes, calibrated with a job function that leaves an `S3FileIO` open on a TaskManager,
which it names. Every scenario passes on it, in about four minutes. It found E10 on its first run,
and its TaskManagers' logs Iceberg issues C38 (a metadata-table split leaves the FileIO it loads
open) and C39 (operators leave the catalogs they load open; ICEBERG_ISSUES.md), which a MiniCluster
on in-memory stores cannot show: their finalizers warned of the unclosed `S3FileIO`s, 284 in one
run. The fork fixes both; the same run then warns only of the 11 that the dynamic sink's serializer
cache keeps open, as upstream chose. On the MiniCluster, whose stores are in memory, C39's canary
counts a job's catalogs instead (`CountedAtomicFileIO`, in `DynamicSinkIT` and `MaintenanceIT`).

Its first runs in the build found C40 (Iceberg's v1 sink lost a writer's last rows when a
checkpoint came between its writers' ends; ICEBERG_ISSUES.md) in the reference's restored job,
whose writers ended 60 ms apart around a checkpoint; `WritesIT` holds its canary, a job whose
writers end a second apart, on both passes.

On real cloud, `iceberg-fileio-flink-it/cloud/run.sh <outdir> [stores]` runs the process pass alone
(`-DskipMiniClusterIT`) with the FileIOCatalogs' files on S3 Express, S3 Standard, GCS or ADLS
instead of the emulator (`-Dflink.it.store`, `ProcessStore`), through `S3FileIO`, `GCSFileIO` or
`ADLSFileIO`, under a prefix of the run's own (`flink.it.store.base`); the reference keeps its files
on local disk. The store's SDK bundle is on the cluster's class path as a distribution's `lib/`
would hold it, one store's at a time (a Maven profile by store: the bundles carry their own
unrelocated gRPC, Arrow and Reactor, and do not mix). Credentials come from the environment the
processes inherit, but ADLS's SAS, which the catalogs' properties carry. The script runs the stores
one after another, keeps each one's Maven log, failsafe reports and cluster logs with any SAS
signature redacted, and then deletes the run's prefix in a JVM of its own (a shutdown hook cannot:
the FileIOs' delete pools register hooks of their own). `UnclosedFileIOs` sees only `S3FileIO`s:
`GCSFileIO` and `ADLSFileIO` have no finalizer that warns, so a FileIO left open on GCS or ADLS goes
unseen. Every scenario passes on all four stores (2026-12-03, fork atomicio 2f34c96269), a store's
build included in 11 minutes on ADLS, 14 on S3 Express, 17 on S3 Standard and 27 on GCS. On S3, the
only `S3FileIO`s left open are the 12 the dynamic sink's serializer cache keeps. On GCS and ADLS,
the FileIO warns of each empty data file a writer deletes as it ends (Iceberg's rolling writer
deletes a file it may never have written; the store answers 404 where S3 answers such a delete
silently), 58 and 53 times, with no failure. On S3 Standard, whose reads are the slowest, it found a
race in `MaintenanceIT`'s own check, which reads every snapshot of the table while the expiry job
runs: it read the manifest of a snapshot the job expired after the check loaded the table, which the
job's cleanup had deleted, as a reader of any catalog may; such a check is still waiting. Its first
run found that C38's fix closed a rebuilt task's FileIO only once the task's rows were read: a
maintenance job cancelled as it read two splits left the FileIOs of their unread tasks open (8 on S3
Express, 10 on S3 Standard), which reads on the emulator finish too fast to show. The fork's
follow-up loads a FileIO for each read (ICEBERG_ISSUES.md C38). It also found that `assertSealed`
listed snapshot pages by a prefix that ends part way through a name, which `S3FileIO` on an S3
Express bucket and `ADLSFileIO` list as the directory it names; it lists the warehouse. Flink needs
no smoke test of its own distribution, as stage 3 ran Spark's: the cluster already starts from
Flink's entry points with a distribution's `lib/`, which leaves only Flink's scripts and their
configuration parsing (decided 2026-12-02).

Spark runs stage 2's scenarios across processes too: spark-it's failsafe runs them a second time on
a local cluster (execution `cluster`, reported in `target/failsafe-reports-cluster`;
`-DskipClusterIT` leaves it out, `-DskipLocalIT` the first pass), `local-cluster[2,1,1024]`: a
master and two workers in the test JVM, each worker's executor a JVM of its own, which the worker
starts from a Spark home whose `jars/` is empty (`SPARK_HOME`, in `target/`), its class path the
test's (`spark.executor.extraClassPath`), as flink-it's processes have theirs. Every task, broadcast
and commit message then crosses a process boundary. The FileIOCatalogs keep their files in the S3
emulator the processes share (`S3Emulator`, flink-it's); the reference, in both passes, is Iceberg's
`JdbcCatalog` on SQLite with its files on local disk. Once each class has run, the test JVM and each
executor collect their garbage and run their finalizers (an executor in a task of its own), and the
class fails if an `S3FileIO` that nothing holds was left open, as the driver's log or an executor's
says (`SessionChecks`), calibrated with a class that leaves one open on the driver and one in a
task, which it names with both stacks. A copy of a table's FileIO that came to an executor in a task
does not warn (a deserialized `S3FileIO` holds no stack of its making), so the check sees the
FileIOs a driver or an executor opens itself. The session stops once the last class has run: a
worker the JVM's shutdown kills cannot start the executor its master asks for again. Every scenario
passes on it, with no `S3FileIO` left open, in about four and a half minutes more. Its first run
found that `OrphanFilesIT`'s cutoff in 2000 removed nothing from a store that records when a file
was written (the in-memory stores record no time); it now cuts off ahead of now, through Iceberg's
action.

Trino and PyIceberg are out of scope: neither loads a Java catalog (Trino's Iceberg connector has
its own catalog types; PyIceberg is Python); a REST server over the catalog's log would serve both
(errata D41). Kafka Connect's sink is not one of these engines either (errata T11):
`iceberg-fileio-kafka-connect-it` runs its coordinator, Iceberg's own `Coordinator`, on
FileIOCatalog through Kafka's mock clients in `mvn test` (`TestCoordinatorOnFileIOCatalog`): a
restarted coordinator finds its offsets in a snapshot the catalog has sealed, and a zombie
coordinator, raced by its successor, fails on the successor's offsets.

## Decisions

Items 1 to 4 were settled on 2026-12-01 (item 1 revised on 2026-12-02), 5 to 8 on 2026-12-02 (item
5 revised the same day).

1. Engines also run across several JVMs in the build: a local cluster of processes on an S3 store
   they share (the S3 suites' emulator, versitygw in Docker), so that what an engine sends between
   its processes is checked in every build; real cloud (stage 3) checks the stores themselves. No
   local atomic FileIO is written for it.
2. Spark 4.2 only, not 3.5.
3. E4 is fixed in the catalog, so that Spark's own purge works unchanged (revised 2026-12-01 from
   a fix in the fork's `SparkCatalog`); purging through the catalog, as REST's option does, is a
   later optimization (errata D40).
4. The Spark integration tests run in every `mvn verify`, beside unit tests of each point of the
   integration that a regression could break (as `TestLoadableByName` and `RuntimeJarIT` do).
5. The Kafka Connect sink is not run as an engine: the paper's claims need no run of it, and its
   commits' shape is already in the fuzzers (`TableScript`) and catalog-bench (`kafka_connect`).
6. E7 and E9 are fixed rather than tracked: E7 in the catalog, E9 in the fork's Flink module
   (ICEBERG_ISSUES.md C37).
7. `rewrite_table_path` on inline tables (E5) stays unsupported in the prototype, tracked as errata
   D4; purging through the catalog (E4's optimization) is left for later, tracked as errata D40.
8. Flink runs on real cloud on the build's cluster of processes, with no smoke test of a Flink
   distribution.