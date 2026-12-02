# Engine integration: Spark first

A plan, started 2026-12-01; nothing in it is built yet. The goal: an application on a
stock engine, Spark first (Spark 4.2 with the fork's Iceberg runtime), uses `FileIOCatalog` as
it would any Iceberg catalog: configured by properties, with no code of its own, in every storage
mode (pointer, inline table metadata, inline manifest lists). Integration tests in the build keep
it working.

## Where things stand

No engine has loaded the catalog. Every suite, fuzzer and benchmark drives it through Iceberg's
API in one JVM: `CatalogTests`, the fault and race fuzzers, and catalog-bench, whose archetypes
model Spark's and Flink's commits but not the engines themselves. `TestSerializableInlineTable`
ships an inline table the way Spark and Flink ship one (`SerializableTable`, by Java serialization
and by Kryo), but no engine has read the result.

The fork's `publishToMavenLocal` already builds `iceberg-spark-runtime-4.2_2.13` (and the
extensions) with the fork's core, its S3, GCS and ADLS FileIOs, and the catalog-transaction API;
the cloud SDKs come from `iceberg-{aws,gcp,azure}-bundle`, which are also published. Related
notes: errata S1 (the fork's core changes inline tables need), D4 (no `rewrite_table_path` for
inline manifest lists).

## What will break: found by reading the code (2026-12-01)

Each item gets a failing test before its fix (verify, then fix, then document).

**E1. The catalog cannot be loaded by name.** Iceberg loads a `catalog-impl` through its public
no-arg constructor (`CatalogUtil.loadCatalog` uses `DynConstructors.impl`, which calls
`getConstructor`). `FileIOCatalog`'s no-arg constructor is package-private, so every engine fails
when it initializes the catalog: Spark's `SparkCatalog`, Flink's `CatalogLoader`, the Kafka Connect
sink. No test loads the catalog through `CatalogUtil`.

**E2. Jackson is relocated.** Iceberg's runtime jars (Spark's and Flink's alike) relocate
`com.fasterxml.jackson` to `org.apache.iceberg.shaded.com.fasterxml.jackson`, and the runtime's
parsers take the relocated types (`javap` on the published runtime:
`TableMetadataParser.toJson(TableMetadata, shaded JsonGenerator)`,
`SnapshotRefParser.fromJson(shaded JsonNode)`, `JsonUtil.mapper()` returning a shaded
`ObjectMapper`). The catalog calls these with plain Jackson types: `StructuralInlineMetadataCodec`,
`InlineDeltaCodec` (lambdas passed to `JsonUtil.generate`), `InlineStatisticsParser` and
`TableChange`. On the runtime, each call fails with `NoSuchMethodError`, or the lambda fails to
link, in the inline modes and wherever a commit builds a `TableChange`. Jackson is the only library
the catalog's main code shares with those relocations: its other imports are the Azure SDK and
Iceberg's relocated Guava. The codecs are hand-written, so there is no protobuf runtime to clash.

**E3. The FileIO defaults to GCS and is cast blind.** With no `io-impl`, the catalog loads
`GCSFileIO` (a TODO in `openLog`). A FileIO without atomic operations, such as `HadoopFileIO`,
which an engine might pass, fails with a bare `ClassCastException`. Both should fail with a message
that names the property.

**E4. Spark's `DROP TABLE ... PURGE` fails on an inline table and leaves its files.**
`SparkCatalog.purgeTable` reads the table's metadata file location, then drops the table with purge
false. If that location `exists()`, it then runs `deleteReachableFiles` from that location. For an
inline table, the location is `inline://<table>#<id>.<version>`. Its `InlineMetadataFile` reports
that it exists, but its `newStream()` throws `UnsupportedOperationException`. So the drop lands (and
a non-purge drop writes the table's metadata to a file, `drop.materialize`), and then the statement
fails. Every file the table had stays behind. Possible fixes: the fork's `SparkCatalog` purges
through the catalog when the catalog purges itself, as it already does for REST catalogs that set
`rest-catalog-purge`; or the catalog reports a location Spark can read. To decide.

**E5. Spark actions that read a table from its metadata file location.**
`RewriteTablePathSparkAction` (`rewrite_table_path`) opens the table's current metadata file by its
location (`newStaticTable(endVersionName, io)`), so it fails on any inline table, inline table
metadata included, not only on the inline manifest lists errata D4 names. D4 should say so.
`ExpireSnapshotsSparkAction` and `DeleteReachableFiles` from a table build their static table from
`TableMetadata`, not from a file. On the inline-manifests branch, though, D35 found that expired
manifests are missing from what the executors' FileIO serves; on main, manifests are files. To
confirm under Spark.

## Stages

**Stage 0: loadable by name (E1, E3).** Make the no-arg constructor public. A missing or
non-atomic `io-impl` fails with a message that names the property. Test:
`CatalogUtil.buildIcebergCatalog(name, properties, conf)` makes a working catalog from each
`LocalCatalogMode`'s properties, over an in-memory atomic store named by a property (stage 2's
store).

**Stage 1: a runtime jar (E2).** A module `iceberg-fileio-catalog-runtime` (maven-shade): the
catalog with intentlog-core, -fileio and -azure, Jackson relocated as Iceberg's runtime relocates
it, and nothing of Iceberg, its relocated Guava or the cloud SDKs. It is one jar, since Spark's and
Flink's runtimes relocate alike (Flink 2.3's checked 2026-12-01). A link check in the build: every
class, method and field the jar references must resolve in the fork's Spark runtime plus a cloud
bundle (a bytecode pass, no Spark), so a relocation the jar misses fails at build time and not in
an application.

**Stage 2: Spark integration tests in the build.** A module `iceberg-fileio-spark-it`, run by
failsafe, Docker-free: Spark 4.2 `local[2]` in the test JVM, on the fork's
`iceberg-spark-runtime-4.2` and the stage 1 jar (the packaging users get, not the module's
classes). The catalog is configured only by properties (`spark.sql.catalog.<name>.catalog-impl`,
...). Its store is in memory, shared across the JVM's threads by name: tasks are serialized even in
local mode, so the test FileIO serializes as the store's name.

Each scenario runs on the catalog in pointer mode, inline table metadata and inline manifest lists
(paged at block 4, window 8, so sealing happens), and on a reference: Iceberg's `InMemoryCatalog`,
loaded the same way. The catalogs must read the same: query results, and the metadata tables
(history, snapshots, refs, files, manifests, entries, partitions), with locations and ids
normalized as `TableViews.logical` does. Scenarios, in SQL and the DataFrame API:

- namespaces and DDL: create, CTAS and RTAS (replace transactions), schema and partition evolution,
  write order, properties, rename, drop, and drop with purge (E4);
- writes: `INSERT INTO`, static and dynamic `INSERT OVERWRITE`, and `DataFrameWriterV2`'s append
  and `overwritePartitions`;
- row-level operations: `MERGE`, `UPDATE` and `DELETE`, copy-on-write and merge-on-read (position
  deletes on v2, deletion vectors on v3), under both isolation levels;
- reads: time travel by version, timestamp, branch and tag; incremental reads; and planning on the
  executors (`read.data-planning-mode=distributed`, so manifests are read from shipped tables);
- refs and write-audit-publish: branches, tags, `spark.wap.branch`, `cherrypick_snapshot`,
  `fast_forward`, `publish_changes`;
- procedures: `expire_snapshots`, `remove_orphan_files`, `rewrite_data_files`,
  `rewrite_manifests`, `rewrite_position_delete_files`, `rollback_to_snapshot`,
  `set_current_snapshot`, `register_table`, `add_files`, `create_changelog_view`,
  `compute_table_stats`, `compute_partition_stats`, and `rewrite_table_path` (E5: expected to
  fail on inline tables, with a clear error);
- views: create, replace, alter, drop, show and query them (`SparkCatalog` enables views only
  for a `ViewCatalog`);
- streaming: a Structured Streaming sink and a micro-batch source over a few batches;
- two applications: two catalog names over one warehouse in one session, writers on threads, where
  conflicts surface as Iceberg's exceptions and the end state is a serial one.

**Stage 3: the smoke test, as an application.** A script beside `cloud-runs/run.sh`: a Spark 4.2
distribution, `spark-sql` and `spark-submit` with `--jars` (the fork's runtime, a cloud bundle, the
stage 1 jar), in `local-cluster[2,1,2048]`, which runs two executor JVMs and so catches what one JVM
hides (serialization, static state, class loaders). It runs against real cloud (S3 Express, GCS,
ADLS; pointer and both inline modes), replaying stage 2's scenarios from SQL files plus a short
streaming job. Results are kept in `cloud-runs/`. This is the paper plan's f1.

**Stage 4, later: other engines.** Flink (`iceberg-flink-runtime-2.3`), whose committers look up
the last committed checkpoint by walking snapshot summaries, which exercises lazy loads and paging;
and the Kafka Connect sink. Trino and PyIceberg are out of scope: neither loads a Java catalog
(Trino's Iceberg connector has its own catalog types; PyIceberg is Python).

## Decisions open

1. **A store for runs across several JVMs.** Stage 2's in-memory store serves one JVM. Stage 3
   could use real cloud only, or also a local atomic FileIO on a POSIX file system (conditional
   writes by a per-object lock and rename), which would let the smoke test and demos run without
   cloud, at the price of a new FileIO with its own case for atomicity. Proposed: real cloud only
   for now.
2. **Spark versions.** 4.2 only (the fork's default), or 3.5 as well (still widely deployed;
   publishing needs `-DsparkVersions=3.5,4.2`). Proposed: 4.2, and 3.5 in stage 3 only.
3. **E4's fix.** The fork's `SparkCatalog` purging through catalogs that purge themselves (an
   upstreamable change, since REST already has one), or a change in the catalog. Proposed: the
   fork.
4. **When stage 2 runs.** In every `mvn verify` (Spark adds minutes and a large classpath), or
   only under a profile. Proposed: every `verify`, where the cloud suites already run.
