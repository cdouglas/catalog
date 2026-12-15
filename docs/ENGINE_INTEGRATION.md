# Engine integration

An application on a stock engine (Spark 4.2 or Flink 2.3, with the fork's Iceberg runtime) uses
`FileIOCatalog` as it would any Iceberg catalog: loaded by name, configured by properties, with no
code of its own, in every storage mode (pointer, inline table metadata, inline manifest lists).
This document describes how an engine loads and runs the catalog, what the integration needs of the
catalog and the fork (E1 to E10), and how the build and the real-cloud runs test it. Related
errata: S1 (fork core changes inline needs), D4 (no rewrite_table_path for inline), D40 (Spark
purge writes table out), D41 (no REST server over log), T11 (Connect sink in no worker).

## How an engine loads the catalog

The engine runs the fork's Iceberg runtime: its `publishToMavenLocal` builds
`iceberg-spark-runtime-4.2_2.13` (and the extensions) and `iceberg-flink-runtime-2.3`, each with
the fork's core, its S3, GCS and ADLS FileIOs and the catalog-transaction API, and the cloud
bundles `iceberg-{aws,gcp,azure}-bundle`. A stock runtime cannot read an inline table (errata S1).
Beside the runtime jar and the bundle of its store, the engine loads the catalog's runtime jar,
`iceberg-fileio-catalog-runtime` ("The runtime jar"), and names the catalog and its store in the
catalog's properties. For Spark, with `<v>` the fork's version (`1.12.0-atomicio-SNAPSHOT`):

```
spark-submit \
  --jars iceberg-spark-runtime-4.2_2.13-<v>.jar,iceberg-aws-bundle-<v>.jar,iceberg-fileio-catalog-runtime-<v>.jar \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.catalog-impl=org.apache.iceberg.io.FileIOCatalog \
  --conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.lake.warehouse=s3://<bucket>/<path> \
  --conf spark.sql.catalog.lake.fileio.catalog.inline=true \
  --conf spark.sql.catalog.lake.fileio.catalog.inline.manifests=true \
  app.py
```

For Flink, the jars go in the distribution's `lib/`, `iceberg-flink-runtime-2.3-<v>.jar` in place of
Spark's runtime, with Hadoop's client (Flink's catalog factory reads a Hadoop configuration for
every Iceberg catalog), and a catalog is created from the same properties:

```sql
CREATE CATALOG lake WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.io.FileIOCatalog',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  'warehouse' = 's3://<bucket>/<path>',
  'fileio.catalog.inline' = 'true'
);
```

These are the settings the tests run: `Lakes` (Spark in the build), `smoke.py` (Spark on real cloud)
and `Flinks` (Flink) configure every catalog by properties alone. The catalog keeps its log in the
object `<warehouse>/catalog` (its pages under `<warehouse>/catalog.committed/`), and a table without
a location of its own under `<warehouse>/<namespace levels>/<table>`; it refuses a top-level
namespace `catalog`, whose location would be the object's. The engine passes every property under
the catalog's name to it (Spark's `spark.sql.catalog.<name>.<key>`, Flink's `WITH` options): the
catalog reads its own settings ([CONFIGURATION.md](CONFIGURATION.md)) and loads its FileIO with all
of them, so the store's properties go beside them. `io-impl` must name a FileIO with atomic
operations (E3):

| Store | `io-impl` | Bundle | Warehouse | Credentials |
|---|---|---|---|---|
| S3 (directory or general-purpose bucket) | `org.apache.iceberg.aws.s3.S3FileIO` | `iceberg-aws-bundle` | `s3://<bucket>/<path>` | the AWS SDK's default chain and `AWS_REGION` |
| GCS (standard or zonal bucket) | `org.apache.iceberg.gcp.gcs.GCSFileIO` | `iceberg-gcp-bundle` | `gs://<bucket>/<path>` | Google's application default credentials |
| ADLS | `org.apache.iceberg.azure.adlsv2.ADLSFileIO` | `iceberg-azure-bundle` | `abfss://<container>@<account>.dfs.core.windows.net/<path>` | a SAS as the property `adls.sas-token.<account>.dfs.core.windows.net` |

The S3 and GCS SDKs find their credentials in the environment of every process; `ADLSFileIO` takes
its SAS only as a property, which the catalog's properties carry (the real-cloud runs read it from
the environment into the configuration, never onto a command line). The store decides how the
catalog commits ([COMPAT.md](COMPAT.md)): by appends to the catalog object on an S3 directory
bucket and on an ADLS account with a hierarchical namespace, by replacing it elsewhere.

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

## How an engine runs it

The driver (Spark's, Flink's client and JobManager) opens the catalog from its properties and
plans, commits and runs DDL through it. Workers reach tables in three ways, each of which the
catalog serves:

- A table shipped with a task. Spark sends a table to its executors as a `SerializableTable`, by
  Java serialization or Kryo, and Flink's sink ships one the same way. Iceberg's `SerializableTable`
  loads a copy's metadata from the table's metadata file, which an inline table does not have; the
  fork's ships a table without one with its metadata as JSON and its inline snapshots' manifests
  (errata S1). The copy's FileIO keeps the length of the metadata the table had, so its metadata
  tables read, and serves the manifests whose content the table held (MD1 in
  [INLINE_MANIFESTS.md](INLINE_MANIFESTS.md)). `TestSerializableInlineTable` holds each copy, and a
  copy of each metadata table, to the table.
- A catalog of its own. Flink ships a `CatalogLoader`, not a catalog: every task that needs a table
  (a committer, the maintenance operators, the dynamic sink's) opens its own catalog from the
  properties alone, which E1 makes possible.
- A task shipped as JSON. Flink's `IcebergSource` ships every split as JSON, and a metadata table's
  task carries its FileIO as a class and properties, which the reader loads by name (E8).

Applications, sessions and jobs that open one warehouse each open a catalog of their own over the
one object, whose conditional writes order their commits: a commit that loses a race is retried by
Iceberg on a fresh read, or fails its validation, as on any Iceberg catalog. An engine that caches
tables (Spark's `cache-enabled`) sees another application's commits once it refreshes.

## What the integration needs

**E1. The catalog loads by name.** Iceberg loads a `catalog-impl` through its public no-arg
constructor: `CatalogUtil.loadCatalog` uses `DynConstructors.impl`, which calls `getConstructor`.
Spark's `SparkCatalog`, Flink's `CatalogLoader` and the Kafka Connect sink all load a catalog so,
and fail without one ("Cannot find constructor for interface Catalog"). `FileIOCatalog` has a
public no-arg constructor, and `initialize` opens the catalog at `<warehouse>/catalog` in the FileIO
`io-impl` names. `TestLoadableByName` checks what a loader needs:
- a public concrete class with a public no-arg constructor;
- a catalog loaded with a Hadoop `Configuration`, as Spark passes one, that is a
  `SupportsNamespaces` and a `ViewCatalog` (what `SparkCatalog` needs for namespaces and views);
- in every mode on one object, a catalog built from its properties alone that keeps its tables
  as they ask, while a second catalog built the same way reads what the first committed;
- on the segmented log (`azure-append`), a FileIO loaded with `adls.atomic.blob-type` `block-blob`
  unless the properties name a type (errata D58 (Block Blob catalog object)).

The tests' store, `NamedInMemoryAtomicFileIO` (intentlog-fileio's test jar), loads by name too
(`io-impl`): every instance whose `in-memory-atomic.store` names the same store shares it, and a
copy made by Java serialization finds it again by name.

**E2. Jackson is relocated.** Iceberg's runtime jars (Spark's and Flink's alike) relocate
`com.fasterxml.jackson` to `org.apache.iceberg.shaded.com.fasterxml.jackson`. The runtime's parsers
take the relocated types: `TableMetadataParser.toJson(TableMetadata, shaded JsonGenerator)`,
`SnapshotRefParser.fromJson(shaded JsonNode)`, and `JsonUtil.mapper()`, which returns a shaded
`ObjectMapper`. The catalog's code uses Jackson's types (`StructuralInlineMetadataCodec`,
`TableChange`, `ViewPropertyChange`, `InlineManifests`, `LogCatalog`), so its plain jars fail on the
runtime in every mode, as the catalog initializes: initializing reaches its inline codecs, whose
classes name Jackson's types, whether or not any table is inline, and fails with a linkage error.
The runtime jar relocates Jackson as the runtime does ("The runtime jar"). Jackson is the only
library the catalog's main code shares with those relocations: its other imports are the Azure SDK,
Kafka's clients and Iceberg's relocated Guava, and its codecs are hand-written, so it has no
protobuf runtime to clash.

**E3. The FileIO is named and must have atomic operations.** The catalog has no default FileIO: a
default would pick a store whatever the warehouse. A missing `io-impl` fails naming the property and
the FileIOs that qualify; a FileIO without atomic operations, such as `HadoopFileIO`, is closed and
refused, naming the property, the class and the interface it lacks (`SupportsAtomicOperations`).

**E4. Spark's `DROP TABLE ... PURGE` purges an inline table.** Spark purges a table itself unless
its catalog is a REST catalog with `rest-catalog-purge` set (`SparkCatalog` refuses that option for
any other catalog). It notes the table's metadata file location, drops the table without purge, and
then, if that location exists, runs `deleteReachableFiles` from it. For an inline table the location
is `inline://<table>#<id>.<version>`, which exists (its length is known, for metadata tables) but
cannot be read, so the statement would fail after the drop had landed and leave the table's files.

The catalog makes Spark's purge work unchanged. A drop that keeps an inline table's files first
writes the version it drops to the table's metadata directory
(`fileio.catalog.drop.materialize`, the default), and a table's FileIO reads the location of a
version its catalog has dropped as the metadata file the drop wrote, and skips deletes of
`inline://` locations, which name no file. Spark's purge then runs as it does on any catalog it
purges itself: it reads that file and deletes everything reachable from it, the file included, with
its own deletes. Since the catalog maps the location by the table's id, Spark purges the version the
drop removed, even if a writer changed the table after Spark loaded it. A drop that writes nothing
(`drop.materialize` off, or `fileio.catalog.drop.force` after a failed write) leaves nothing to
purge from: the statement fails, and says why. Tests: `TestPurgeFromMetadataLocation`, which follows
Spark's steps, and `TableLifecycleIT`, which runs the statement.

Writing the table out only for Spark to delete it is wasteful. An option in the fork's
`SparkCatalog` that purges through the catalog (`dropTable(ident, true)`, as `rest-catalog-purge`
does for REST) would skip the write, but the catalog deletes every file from the driver, where Spark
spreads its deletes: an optimization left for later (errata D40).

**E5. `rewrite_table_path` reads the table from its metadata file** (unsupported on inline tables:
errata D4). `RewriteTablePathSparkAction` opens the table's current metadata file by its location
(`newStaticTable(endVersionName, io)`), and an inline table's, inline table metadata as well as
inline lists, names none: Iceberg's codec check refuses it before the action writes anything. A
pointer table's paths rewrite as the reference's do (`RewriteTablePathIT`). The other actions build
their static tables from `TableMetadata`, not from a file (but see E6).

**E6. Static tables over earlier versions read.** Spark's expire action keeps the version it expires
from, commits the expiry with no cleanup, and then lists that version's files through the metadata
tables of a static table over it, with the table's FileIO (`newStaticTable(metadata, table.io())`).
Iceberg's metadata tables that hold their rows in memory (`snapshots`, `history`, `refs`,
`metadata_log_entries`, `partitions`, and `all_manifests` for a snapshot whose manifest list is
inline) stand the table's metadata file in for those rows and ask its length. A FileIO that knew
only the current version would find no file for the version before the expiry; Spark reads only
`all_manifests` there, so an inline-list table's expiry would fail after it committed and leave the
expired snapshots' files as orphans.

A table's FileIO reads the versions its operations held just before the current one
(`InlineMetadataFileIO.EARLIER_VERSIONS`, 8, for an engine's own commit and its retries) as files
with their own lengths, as a pointer table's earlier metadata files stay in the store. A version the
table never held is still no file. Tests: `TestEarlierVersionsAsStaticTables`, and `ProceduresIT`.
An inline list's null `manifestListLocation()`, which Iceberg allows (an old v1 snapshot has none),
reads in Spark's `snapshots` table as a null `manifest_list`.

**E7. A metadata file the catalog writes names only files in its log.** `DeleteReachableFiles`
walks the metadata log of the file it purges from, reading each earlier version until one reads
(`ReachableFileUtil.findFirstExistentPreviousMetadata`), and logs an `ERROR` with a stack trace for
each one that does not. An inline table's log names its inline versions by `inline://` locations,
which name no file: a purge from a file that kept them would log up to
`write.metadata.previous-versions-max` (default 100) such errors before purging every file as it
should.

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
differential's paged property compares the two logs only while neither table is a file or names one
in its log. Tests: `TestPurgeFromMetadataLocation` (the file a drop writes names exactly the files
of the versions before the table went inline; a purge as Spark runs it, of an inline table and of
one written out by a writer that does not inline, reads every entry of the log it walks),
`InlineCompatAssertions.runRegisterTableAfterDrop`, and in Spark `TableLifecycleIT`'s
`register_table` from the file a drop of an inline table leaves (the table it registers, inline
again, has its own version alone in its log).

**E8. A table's FileIO loads by name.** Flink's `IcebergSource` ships every split as JSON
(`IcebergSourceSplitSerializer`, through Iceberg's `ScanTaskParser`). The tasks of the metadata
tables that read manifests (`files`, `entries`, `all_manifests` and their kin) carry the table's
FileIO as its class and properties (`FileIOParser`), and the reader builds it again with
`CatalogUtil.loadFileIO`, through a public no-arg constructor. A FileIOCatalog table's FileIO is the
catalog's wrapped in `InlineMetadataFileIO` (which reads the table's `inline://` metadata location,
E6), so without a way to build it by name `SELECT ... FROM t$files` would fail in every mode,
pointer tables included ("Cannot find constructor for interface FileIO"). Spark ships tasks by Java
or Kryo serialization, which never meets this; a JDBC or REST table's FileIO is the configured one,
which loads by name.

The wrapper loads by name as Iceberg's `ResolvingFileIO` does: a public no-arg constructor, its
properties naming the catalog's FileIO (`fileio.catalog.table-io.delegate-impl`, CONFIGURATION.md
"Properties the catalog sets"), and an `initialize` that loads that FileIO with the rest of them
(and the Hadoop configuration it was given). Such a copy is the catalog's FileIO: those tasks read
manifests, never an inline location, which it reads as no file. A table whose manifests' content the
catalog holds ([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md)) has manifests no file has; its FileIO's
properties then also name the catalog and the table, and the copy reads those manifests through the
catalog, which each worker JVM opens once (MD1, `CatalogReach`). Tests: `TestMetadataTasksAsJson`
(each task of each metadata table, in every mode, shipped through `ScanTaskParser` reads its rows;
and with manifests' content held, pooled and in sealed pages, some exported to files, after the
table has moved on and been renamed), and Flink's `WritesIT`, which reads the metadata tables
through Flink SQL, with `-Dfileio.catalog.test.manifest.content=true` from an inline-list catalog
that holds its manifests' content (on both passes, "Flink in the build" and "Across processes").

**E9. Flink's orphan-file job skips a snapshot without a manifest list.** Flink's
`DeleteOrphanFiles` lists the files a table reaches (`ListMetadataFiles`), among them each
snapshot's `manifestListLocation()`, which is null for an inline list (as for an old v1 snapshot
without a list, which Iceberg allows). Iceberg 1.12.0's key selector (`FileUriKeySelector`) cannot
parse the null and logs a `WARN` with a stack trace ("Uri convert to FileURI error! Uri is null.")
for each such snapshot on each run, though the job deletes exactly the orphans. The fork's Flink
module skips a snapshot without a manifest list, as Iceberg's
`ReachableFileUtil.manifestListLocations` does (ICEBERG_ISSUES.md C37 (Flink orphan job warns on no
list), an upstream-style fix on `core-fixes`), and `MaintenanceIT` asserts that the key selector
logs no warning.

**E10. A conditional write needs no commons-codec.** Iceberg's runtime jars and cloud bundles leave
commons-codec to the engine, and Flink's `lib/` has none (Spark's `jars/` has it). The fork's
`S3Checksum` and `GCSChecksum` compute a conditional write's CRC32C with the JDK's
`java.util.zip.CRC32C`, so a FileIOCatalog on `S3FileIO` or `GCSFileIO` commits in Flink's client
and every TaskManager; with commons-codec's `PureJavaCrc32C` its first commit would fail with
`NoClassDefFoundError`. The fork's `TestS3Checksum` and `TestGCSChecksum` check that neither class
names commons-codec, and the Flink scenarios on a cluster of processes ("Across processes"), whose
class path is a distribution's, run the write.

## Tests

The engines' tests configure each FileIOCatalog by properties alone and hold it to a reference:
Iceberg's `JdbcCatalog` on SQLite, which runs the same scenario. In the build the FileIOCatalogs run
in pointer mode, inline table metadata and inline manifest lists, compacting every three records and
paged at block 4, window 8, so that old snapshots are sealed into pages and read back. The engines'
modules are in the `engine-it` profile, which every build activates but one that sets
`-DskipEngineIT`, as the fuzz image's offline builds do, whose repository holds no engine. Build
them with `-am` (e.g. `mvn verify -pl iceberg-fileio-spark-it -am`): without it, Maven takes the
catalog's modules from the local Maven repository, which may be older than the checkout.

### The runtime jar

The module `iceberg-fileio-catalog-runtime` (maven-shade) holds the catalog and intentlog-core,
-fileio, -azure and -kafka, with Jackson relocated as Iceberg's runtime relocates it (E2). It holds
nothing of Iceberg, its relocated Guava, the cloud SDKs or Kafka's clients, and declares no
dependencies (what an engine adds: "How an engine loads the catalog"). Its integration tests run in
`mvn verify`, with no Docker and no credentials:
- `RuntimeJarIT` checks the jar against the fork's Spark and Flink runtimes in the local Maven
  repository (README "Building"):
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

### Spark in the build

The module `iceberg-fileio-spark-it` runs Spark 4.2 `local[2]` in the test JVM, on the fork's
`iceberg-spark-runtime-4.2` and the runtime jar, which goes on the class path by its file, as an
application adds it (not the module's classes). Failsafe runs it in every `mvn verify`, in about
three minutes, with no credentials, then a second time on a local cluster ("Across processes");
`-DskipITs` skips both passes, `-DskipLocalIT` this one.

One session holds every catalog, each configured only by properties
(`spark.sql.catalog.<name>.catalog-impl`, ...), with Kryo as the serializer: FileIOCatalog in the
three modes, each over a `NamedInMemoryAtomicFileIO` store of its own, and the reference with its
files on local disk. Each FileIOCatalog also has a second name over the same warehouse (`<name>_b`),
a second application's catalog. A scenario runs on every catalog, and each FileIOCatalog must read
as the reference does (`Lakes.describe`): query results, every snapshot by time travel, and the
metadata tables (snapshots, history, refs, files, entries, manifests, partitions, metadata log),
with snapshot ids as sequence numbers and paths left out. Scenarios, in SQL and the DataFrame API:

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
  `remove_orphan_files` does, deletes exactly the orphans, the reference's too. It calls the action
  with a cutoff ahead of now: the procedure refuses a cutoff within a day unless the session says it
  is testing, and a store that records when a file was written keeps any file younger than the
  cutoff.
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

With `-Dfileio.catalog.test.manifest.content=true` the inline-list catalog also holds its
manifests' content, so that Spark's tasks read manifests no store holds (MD1).

### Flink in the build

The module `iceberg-fileio-flink-it` runs one Flink 2.3 MiniCluster in the test JVM, to which every
job goes (installed as the context of every execution environment, as Flink's
`TestStreamEnvironment` does: Flink's local executor would start a cluster for each job), on the
fork's `iceberg-flink-runtime-2.3` and the runtime jar (by its file, as for Spark), with Flink as
its distribution's `lib/` holds it: the Table API, the planner behind `flink-table-planner-loader`,
the connectors' base, Hadoop's client (Flink's catalog factory reads a Hadoop configuration for
every Iceberg catalog), and log4j bound to SLF4J. The planner itself (`flink-table-planner_2.12`)
would bring the Scala Table API, whose Kryo instantiator copies a data file's metric maps without
their constructors (FLINK-37546: Iceberg's runtime jar overrides it only when ahead of it), so a
streaming job would fail in every catalog. Failsafe runs it in every `mvn verify`, in about three
minutes, then a second time on a cluster of processes ("Across processes"); `-DskipITs` skips both
passes, `-DskipMiniClusterIT` this one.

Each catalog is created by `CREATE CATALOG ... WITH (...)` from properties alone, as a Flink SQL
user creates one, and every task of a job opens its own from those properties: FileIOCatalog in the
three modes, each over a `NamedInMemoryAtomicFileIO` store. The reference keeps its files on local
disk (`HadoopFileIO`, as Iceberg's own Flink tests keep theirs): Flink's sink closes its
`TableLoader`, and with it the catalog and its FileIO, before it ships the table, and Iceberg's
`InMemoryFileIO` stays closed in the copy. Scenarios, each in every catalog, the FileIOCatalogs held
to the reference:

- `WritesIT`: batch and streaming inserts, static and dynamic overwrites, property changes,
  upserts by primary key (equality deletes, which no Spark scenario writes); and, through
  `Flinks.describe`, every snapshot by id and the metadata tables, which Flink reads as JSON
  splits (E8). It also holds the canary of ICEBERG_ISSUES.md C40 (rows lost between writers'
  ends), which the fork fixes: a bounded job whose writers end a second apart, around a checkpoint,
  commits every row.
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
  as deletion vectors. Its check reads every snapshot of the table while the job runs; a check that
  reads a file the job deleted after the check loaded the table (a manifest of a snapshot the
  expiry removed) read a superseded version, as a reader of any catalog may, and counts as still
  waiting.
- `DynamicSinkIT`: `DynamicIcebergSink` routes a stream to three tables it creates when missing
  and widens halfway through, from two parallel generators, whose creates and schema updates race
  (a loser's commit is refused as a conflict and retried). Its branch creates race too, which fail
  a job on 1.12.0's sink: the fork takes upstream's fix (ICEBERG_ISSUES.md "Backports").

On the MiniCluster, whose stores are in memory, `CountedAtomicFileIO` (in `DynamicSinkIT` and
`MaintenanceIT`) counts the catalogs a job loads and checks that it closes each: the canary of
ICEBERG_ISSUES.md C39 (operators leave catalogs open), which the fork fixes.

### Across processes

Every `mvn verify` runs each engine's scenarios a second time with its workers in processes of
their own, so that what an engine sends between its processes (job graphs, tasks, splits, records,
broadcasts, commit messages, checkpoints) crosses a process boundary, and each process opens its
catalogs from their properties alone. The FileIOCatalogs keep their files in one S3 store the
processes share (`S3Emulator`: versitygw in Docker, the S3 suites' emulator at the same tag, which
takes no appends, so each catalog's log commits by replacing its object) through `S3FileIO`; the
reference keeps its files on local disk, which every process on the host reads. These passes need
Docker.

Flink (failsafe's execution `processes`, reported in `target/failsafe-reports-processes`;
`-DskipProcessIT` leaves it out) runs on a cluster as `start-cluster.sh` starts a standalone session
cluster (`FlinkProcesses`): a JobManager and two TaskManagers of four slots, each a JVM started from
Flink's entry points (`StandaloneSessionClusterEntrypoint`, `TaskManagerRunner`) with the memory
settings Flink's scripts compute (`BashJavaUtils`), a job's slots spread over both
(`taskmanager.load-balance.mode: SLOTS`). Their class path is the test's, as a distribution's
`lib/` holds Flink, Iceberg's runtime jar, the AWS bundle and the runtime jar, and (as a job's jar
would bring its functions) the tests' classes. Jobs go to the cluster over REST. Each process logs
to a file of its own in `target/flink-it-processes/cluster/`, which `Warnings` reads too, so E9's
canary holds on the TaskManagers; a process halts once the test JVM that started it is gone. Every
scenario passes on it, in about four minutes more.

Spark (failsafe's execution `cluster`, reported in `target/failsafe-reports-cluster`;
`-DskipClusterIT` leaves it out) runs on `local-cluster[2,1,1024]`: a master and two workers in the
test JVM, each worker's executor a JVM of its own, which the worker starts from a Spark home whose
`jars/` is empty (`SPARK_HOME`, in `target/`), its class path the test's
(`spark.executor.extraClassPath`), as Flink's processes have theirs. The session stops once the last
class has run (`SessionChecks`): a worker the JVM's shutdown kills cannot start the executor its
master asks for again. Every scenario passes on it, in about four and a half minutes more.

Once each test class has run, the test JVM and each process (Flink's on a line on its standard
input, Spark's executors in a task) collect their garbage and run their finalizers, and the class
fails if an `S3FileIO` that nothing holds was left open, which its finalizer reports with the stack
that made it (`UnclosedFileIOs` for Flink, `SessionChecks` for Spark): the canary across processes
of ICEBERG_ISSUES.md C38 (rebuilt task leaves FileIO open) and C39 (operators leave catalogs open),
which a MiniCluster on in-memory stores cannot show. The one exception is the dynamic sink's
serializer cache, which keeps a catalog for as long as its serializer lives (upstream's choice,
apache/iceberg #17437): about a dozen `S3FileIO`s in a run. A copy of a table's FileIO that came to
a Spark executor in a task does not warn (a deserialized `S3FileIO` holds no stack of its making),
so the check sees the FileIOs a driver or an executor opens itself. The checks were calibrated by
hand with a job function that leaves an `S3FileIO` open in a worker (and, for Spark, one on the
driver), which each named with the stack that made it.

### Spark on real cloud

`iceberg-fileio-spark-it/smoke/run.sh <outdir> [stores]` runs Spark as an application: it builds
the runtime jar (unless `SKIP_BUILD=1`) and runs `smoke.py` with a Spark 4.2 distribution's
`spark-submit` (`SPARK_HOME`), the jars on `--jars` as an application adds them (the fork's Spark
runtime, the store's cloud bundle, the runtime jar, from the fork publish `FORK_REPO` names) and
each catalog configured by `--conf` alone ("How an engine loads the catalog"); secrets come from the
environment, never the command line. The scenarios run in `local-cluster[2,1,2048]`, whose two
executor JVMs catch what one JVM hides (serialization, static state, class loaders). Each store (S3
Express, S3 Standard, GCS, ADLS) gets a fresh prefix, which a cleanup deletes (`KEEP=1` keeps it).
The catalogs are FileIOCatalog in the three modes and, as the reference, Iceberg's `JdbcCatalog` on
SQLite over the same FileIO (an `InMemoryCatalog` holds nothing another JVM can read). Each
FileIOCatalog must describe as the reference does. What runs (`PHASES` narrows it):

- the scenarios of "Spark in the build", in Python: lifecycle, row-level operations, reads
  (snapshot pages checked), refs, maintenance procedures, statistics, changelog, orphan files
  (Iceberg's action, listing by prefix), `rewrite_table_path`, views, purge, register, streaming;
- two applications: two `spark-submit`s of two threads each, through catalogs of their own,
  append to one table (each lost commit retried by Iceberg, so every append must land) and update
  one row of another under serializable isolation (a loser fails validation); a third application
  reads both tables as a serial run of the writes that succeeded;
- on GCS, `sources`: Parquet that Google's Hadoop connector wrote (`GCS_CONNECTOR`), brought into
  each catalog by `add_files`, `snapshot` and `migrate` (the session catalog a
  `SparkSessionCatalog` over the catalog under test), which the in-memory stores of the build
  cannot run: they read source files from a Hadoop file system. Parquet reads those sources
  unvectored: gcs-connector 3.1.23's vectored reads call a Hadoop method that Hadoop 3.5 (Spark
  4.2's) changed.

Last run (2026-12-01): on all four stores every scenario read as the reference in all three modes
(`rewrite_table_path` refused on inline tables, E5); in the two applications every append landed,
6 to 11 of each run's 16 updates failed validation, and the row's balance counted exactly the
updates that succeeded; `sources` read alike on GCS.

### Flink on real cloud

`iceberg-fileio-flink-it/cloud/run.sh <outdir> [stores]` runs the process pass alone
(`-DskipMiniClusterIT`) with the FileIOCatalogs' files on S3 Express, S3 Standard, GCS or ADLS
instead of the emulator (`-Dflink.it.store`, `ProcessStore`), through `S3FileIO`, `GCSFileIO` or
`ADLSFileIO`, under a prefix of the run's own (`flink.it.store.base`); the reference keeps its files
on local disk. The store's SDK bundle is on the cluster's class path as a distribution's `lib/`
would hold it, one store's at a time (a Maven profile by store: the bundles carry their own
unrelocated gRPC, Arrow and Reactor, and do not mix). Credentials come from the environment the
processes inherit, but ADLS's SAS, which the catalogs' properties carry. The script runs the stores
one after another, on the fork publish the checkout's `.mvn/maven.config` names; it keeps each one's
Maven log, failsafe reports and cluster logs with any SAS signature redacted, and then deletes the
run's prefix in a JVM of its own (a shutdown hook cannot: the FileIOs' delete pools register hooks
of their own). `ITS` narrows a run to some classes.

`UnclosedFileIOs` sees only `S3FileIO`s: `GCSFileIO` and `ADLSFileIO` have no finalizer that
warns, so a FileIO left open on GCS or ADLS goes unseen. `Flinks.assertSealed` lists the snapshot
pages under the warehouse, not under a prefix that ends part way through a name, which `S3FileIO` on
an S3 Express bucket and `ADLSFileIO` list as the directory it names.

Last run (2026-12-03, fork atomicio 2f34c96269): every scenario passed on all four stores, a store's
build included in 11 minutes on ADLS, 14 on S3 Express, 17 on S3 Standard and 27 on GCS. On S3, the
only `S3FileIO`s left open were the 12 the dynamic sink's serializer cache keeps. On GCS and ADLS,
the FileIO warned of each empty data file a writer deletes as it ends (Iceberg's rolling writer
deletes a file it may never have written; the store answers 404 where S3 answers such a delete
silently), 58 and 53 times, with no failure.

### Kafka Connect

Kafka Connect's sink is not run in a worker (errata T11). `iceberg-fileio-kafka-connect-it` runs
its coordinator, Iceberg's own `Coordinator`, on FileIOCatalog through Kafka's mock clients in
`mvn test` (`TestCoordinatorOnFileIOCatalog`), the commits whose correctness rests on the catalog:
a restarted coordinator finds its offsets in a snapshot the catalog has sealed, and a zombie
coordinator, raced by its successor, fails on the successor's offsets under each encoding the test
runs (`lamport`, `manifest-window`, `blind-append`): the fork's producers give an append with an
ancestry validator an opaque footprint, which no encoding merges.

### Not covered

- Trino and PyIceberg: neither loads a Java catalog (Trino's Iceberg connector has its own catalog
  types; PyIceberg is Python); a REST server over the catalog's log would serve both (errata D41).
- The catalog's other logs under an engine. Spark and Flink run only the log in one object; the
  runtime jar's link check covers the segmented log's and the Kafka log's classes, and the Kafka
  Connect coordinator test runs on a shared log and on the segmented log, both in memory, but no
  engine runs on `azure-append` or `kafka`.
- A FileIO left open on GCS or ADLS ("Flink on real cloud").

## Decisions

1. Engines run across several JVMs in the build, on an S3 store they share (the S3 suites'
   emulator, versitygw in Docker), so that what an engine sends between its processes is checked in
   every build; the real-cloud runs check the stores themselves. No local atomic FileIO is written
   for it.
2. Spark 4.2 only, not 3.5.
3. The engines' integration tests run in every `mvn verify`, beside unit tests of each point of the
   integration that a regression could break (as `TestLoadableByName` and `RuntimeJarIT` do).
4. The catalog, not the engine, adapts where it can: E4, E6, E7 and E8 are met in the catalog, so
   that Spark's and Flink's own code runs unchanged; E9 and E10 are fixes in the fork's Flink module
   and FileIOs. Purging through the catalog (E4's optimization) is left for later (errata D40), and
   `rewrite_table_path` on inline tables (E5) stays unsupported (errata D4).
5. The Kafka Connect sink is not run as an engine: the paper's claims need no run of it, and its
   commits' shape is already in the fuzzers (`TableScript`) and catalog-bench (`kafka_connect`).
6. Flink runs on real cloud on the build's cluster of processes, with no smoke test of a Flink
   distribution: the cluster already starts from Flink's entry points with a distribution's `lib/`,
   which leaves only Flink's scripts and their configuration parsing.
