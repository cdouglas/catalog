/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.io.spark;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.NamedInMemoryAtomicFileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.SparkEnv;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * The catalogs the tests run Spark on, in one Spark session, each configured by properties alone,
 * as an application configures a catalog: FileIOCatalog in each storage mode, from the catalog's
 * runtime jar, and Iceberg's JdbcCatalog on SQLite with its files on local disk ({@link
 * HadoopFileIO}) as the reference every scenario must match. Each has a store of its own.
 *
 * <p>The session runs in the test JVM ({@code local[2]}: the driver and two task threads), each
 * FileIOCatalog over a {@link NamedInMemoryAtomicFileIO} store of its own; or on a local cluster
 * ({@code local-cluster[2,1,1024]}: a master and two workers in the test JVM, each worker's
 * executor a process of its own), the FileIOCatalogs' files in an S3 store the processes share
 * ({@link S3Emulator}), so that what Spark sends its executors crosses processes. The build runs
 * both passes, each setting {@code spark.it.master} (the module's pom).
 */
final class Lakes {

  /** A catalog of the session, by the name Spark knows it by. */
  enum Kind {
    REFERENCE("ref", false, false),
    POINTER("pointer", false, false),
    INLINE("inline", true, false),
    INLINE_LISTS("lists", true, true);

    final String catalog;
    final boolean inline;
    final boolean inlineLists;
    final String store;

    Kind(String catalog, boolean inline, boolean inlineLists) {
      this.catalog = catalog;
      this.inline = inline;
      this.inlineLists = inlineLists;
      this.store = "spark-it-" + catalog + "-" + UUID.randomUUID();
    }

    /**
     * The name of a second catalog over this one's warehouse in the session, as a second
     * application has it: a catalog of its own, with its own replica and caches.
     */
    String second() {
      return catalog + "_b";
    }

    boolean isFileIOCatalog() {
      return this != REFERENCE;
    }

    /** Whether this catalog holds its manifests' content ({@link #MANIFEST_CONTENT}). */
    boolean holdsManifests() {
      return inlineLists && MANIFEST_CONTENT;
    }

    String warehouse() {
      if (!isFileIOCatalog()) {
        return "file:" + DIR + "/" + store;
      }
      return CLUSTER ? S3Emulator.location(store) : "mem:///" + store;
    }

    /** {@code namespace.table} in this catalog, as Spark names it. */
    String name(String namespace, String table) {
      return catalog + "." + namespace + "." + table;
    }

    Map<String, String> properties() {
      Map<String, String> properties = new LinkedHashMap<>();
      properties.put("warehouse", warehouse());
      if (this == REFERENCE) {
        properties.put("catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog");
        properties.put("uri", "jdbc:sqlite:" + DIR + "/" + store + ".db");
        properties.put("jdbc.schema-version", "V1"); // views
        properties.put("io-impl", HadoopFileIO.class.getName());
        return properties;
      }
      properties.put("catalog-impl", "org.apache.iceberg.io.FileIOCatalog");
      if (CLUSTER) {
        properties.putAll(S3Emulator.properties());
      } else {
        properties.put("io-impl", NamedInMemoryAtomicFileIO.class.getName());
        properties.put(NamedInMemoryAtomicFileIO.STORE, store);
      }
      properties.put("fileio.catalog.inline", String.valueOf(inline));
      properties.put("fileio.catalog.inline.manifests", String.valueOf(inlineLists));
      if (holdsManifests()) {
        properties.put("fileio.catalog.inline.manifest.content", "true");
      }
      // compactions, and old snapshots sealed into pages that loads read back
      properties.put("fileio.catalog.max.append.count", "3");
      properties.put("fileio.catalog.snapshot.block", "4");
      properties.put("fileio.catalog.snapshot.window", "8");
      properties.put("fileio.catalog.race.retry.min-wait-ms", "0");
      return properties;
    }
  }

  static final List<Kind> FILEIO = List.of(Kind.POINTER, Kind.INLINE, Kind.INLINE_LISTS);

  /** The session's master: {@code local[2]}, or a {@code local-cluster}. */
  static final String MASTER = System.getProperty("spark.it.master", "local[2]");

  /** Whether the session's executors are processes of their own. */
  static final boolean CLUSTER = MASTER.startsWith("local-cluster");

  /** How many executors a local cluster has: one a worker, {@code local-cluster[workers,...]}. */
  static final int EXECUTORS =
      CLUSTER ? Integer.parseInt(MASTER.replaceAll("^local-cluster\\[(\\d+),.*$", "$1")) : 0;

  /** Where the session keeps its files, and the reference its database and tables. */
  static final String DIR = directory(System.getProperty("spark.it.dir", "target/spark-it"));

  /**
   * Whether the inline-list catalog also holds its manifests' content ({@code
   * -Dfileio.catalog.test.manifest.content=true}, as the catalog's suites take it;
   * docs/INLINE_MANIFESTS.md), so that Spark's tasks read manifests no store holds, from the table
   * shipped to them (MD1). Off, the catalog writes each manifest to its file.
   */
  static final boolean MANIFEST_CONTENT =
      Boolean.getBoolean("fileio.catalog.test.manifest.content");

  private static SparkSession spark = null;
  private static HadoopFileIO localFiles = null;

  private Lakes() {}

  /** The session, made on first use with every catalog; it lives until the last class has run. */
  static synchronized SparkSession spark() {
    if (spark == null) {
      SparkSession.Builder builder =
          SparkSession.builder()
              .master(MASTER)
              .appName("fileio-spark-it")
              .config("spark.ui.enabled", "false")
              .config("spark.driver.host", "127.0.0.1")
              .config("spark.driver.bindAddress", "127.0.0.1")
              .config("spark.local.dir", DIR + "/local")
              .config("spark.sql.warehouse.dir", DIR + "/warehouse")
              .config("spark.sql.shuffle.partitions", "4")
              .config("spark.default.parallelism", "4")
              .config("spark.sql.session.timeZone", "UTC")
              // as deployments often do: Iceberg's tables reach the executors by Kryo
              .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
              .config(
                  "spark.sql.extensions",
                  "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions");
      if (CLUSTER) {
        cluster(builder);
      }
      for (Kind kind : Kind.values()) {
        List<String> names =
            kind.isFileIOCatalog() ? List.of(kind.catalog, kind.second()) : List.of(kind.catalog);
        for (String name : names) {
          String prefix = "spark.sql.catalog." + name;
          builder.config(prefix, "org.apache.iceberg.spark.SparkCatalog");
          kind.properties().forEach((key, value) -> builder.config(prefix + "." + key, value));
        }
      }
      spark = builder.getOrCreate();
    }
    return spark;
  }

  /** Stops the session, if it was made (SessionChecks, once the last class has run). */
  static synchronized void stop() {
    if (spark != null) {
      spark.stop();
      spark = null;
    }
  }

  /**
   * Has the test JVM and, on a local cluster, each executor collect its garbage and run its
   * finalizers, so that what a job left open and nothing holds logs what its finalizer logs (an
   * {@code S3FileIO}: that it was not closed, and where it was made). An executor collects in a
   * task: jobs of four tasks an executor run until each executor has run one.
   */
  @SuppressWarnings("removal")
  static synchronized void collectGarbage() {
    System.gc();
    System.runFinalization();
    if (CLUSTER) {
      Set<String> collected = new TreeSet<>();
      for (int job = 0; job < 20 && collected.size() < EXECUTORS; job++) {
        collected.addAll(
            spark()
                .range(0, 4L * EXECUTORS, 1, 4 * EXECUTORS)
                .mapPartitions(new CollectGarbage(), Encoders.STRING())
                .collectAsList());
      }
      assertThat(collected).as("executors that collected their garbage").hasSize(EXECUTORS);
    }
  }

  /** A task that collects its executor's garbage, and names the executor. */
  private static final class CollectGarbage implements MapPartitionsFunction<Long, String> {
    @Override
    @SuppressWarnings("removal")
    public Iterator<String> call(Iterator<Long> rows) {
      System.gc();
      System.runFinalization();
      return List.of(SparkEnv.get().executorId()).iterator();
    }
  }

  /**
   * Configures a local cluster's executors. A worker starts its executor from the Spark home it
   * finds in {@code SPARK_HOME}, as a distribution's, whose {@code jars/} this leaves empty: the
   * executors' class path is the test's (Spark's jars, Iceberg's runtime jar, the catalog's runtime
   * jar and the AWS SDK's bundle), as flink-it's processes have it. The smoke run on real cloud is
   * where an application's jars reach the executors as {@code --jars} sends them.
   */
  private static void cluster(SparkSession.Builder builder) {
    String home = System.getenv("SPARK_HOME");
    assertThat(home).as("SPARK_HOME, for a local cluster's workers (the module's pom)").isNotNull();
    try {
      Files.createDirectories(Path.of(home, "jars"));
      Path log4j = Path.of(DIR, "executor-log4j2.properties");
      Files.write(
          log4j,
          List.of(
              "rootLogger.level = warn",
              "rootLogger.appenderRef.console.ref = console",
              "appender.console.type = Console",
              "appender.console.name = console",
              "appender.console.target = SYSTEM_ERR",
              "appender.console.layout.type = PatternLayout",
              "appender.console.layout.pattern = %d{HH:mm:ss.SSS} %p %c{1} [%t]: %m%n"));
      builder
          .config("spark.executor.memory", "1g")
          .config(
              "spark.executor.extraClassPath",
              System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")))
          .config(
              "spark.executor.extraJavaOptions",
              System.getProperty("spark.it.jvm.opens", "")
                  + " -Dlog4j2.configurationFile="
                  + log4j.toUri());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The absolute path of {@code dir}, made if it is not there. */
  private static String directory(String dir) {
    try {
      return Files.createDirectories(Path.of(dir)).toAbsolutePath().toString();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Something a scenario does that declares checked exceptions, as Spark's writers do. */
  interface Action {
    void run() throws Exception;
  }

  /** Runs {@code action}, rethrowing a checked exception unchecked. */
  static void unchecked(Action action) {
    try {
      action.run();
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  static Dataset<Row> sql(String statement, Object... args) {
    return spark().sql(String.format(statement, args));
  }

  /** The rows of {@code rows}, in their order. */
  static List<String> rows(Dataset<Row> rows) {
    List<String> found = new ArrayList<>();
    for (Row row : rows.collectAsList()) {
      found.add(row.toString());
    }
    return found;
  }

  /** The rows of {@code rows}, sorted: for results whose order the query leaves open. */
  static List<String> sorted(Dataset<Row> rows) {
    List<String> found = rows(rows);
    found.sort(null);
    return found;
  }

  /** Iceberg's table behind {@code name}, as Spark loads it. */
  static Table table(String name) {
    try {
      return Spark3Util.loadIcebergTable(spark(), name);
    } catch (Exception e) {
      throw new IllegalStateException("Cannot load " + name, e);
    }
  }

  static String metadataLocation(Table table) {
    return ((HasTableOperations) table).operations().current().metadataFileLocation();
  }

  /** Each snapshot of {@code table} by its sequence number, which every catalog assigns alike. */
  static Map<Long, Long> sequenceNumbers(Table table) {
    Map<Long, Long> seq = new HashMap<>();
    for (Snapshot snapshot : table.snapshots()) {
      seq.put(snapshot.snapshotId(), snapshot.sequenceNumber());
    }
    return seq;
  }

  /** The snapshots of {@code table}, by sequence number. */
  static TreeMap<Long, Long> snapshotsBySequence(Table table) {
    TreeMap<Long, Long> bySeq = new TreeMap<>();
    for (Snapshot snapshot : table.snapshots()) {
      bySeq.put(snapshot.sequenceNumber(), snapshot.snapshotId());
    }
    return bySeq;
  }

  /** The summary entries two catalogs committing the same changes must agree on. */
  private static final Set<String> SUMMARY =
      Set.of(
          "added-data-files",
          "deleted-data-files",
          "added-delete-files",
          "removed-delete-files",
          "added-records",
          "deleted-records",
          "added-position-deletes",
          "removed-position-deletes",
          "added-equality-deletes",
          "total-records",
          "total-data-files",
          "total-delete-files",
          "total-position-deletes",
          "total-equality-deletes",
          "changed-partition-count");

  /**
   * What a table holds as Spark reads it, in terms every catalog shares: its rows, the rows of
   * each snapshot it keeps (time travel), and its metadata tables with snapshot ids as sequence
   * numbers and file paths left out (data files are named afresh by each write).
   */
  static List<String> describe(String name) {
    Table table = table(name);
    Map<Long, Long> seq = sequenceNumbers(table);
    Function<Object, String> s = id -> id == null ? "-" : "s" + seq.get(((Number) id).longValue());
    List<String> lines = new ArrayList<>();
    lines.add("format v" + ((HasTableOperations) table).operations().current().formatVersion());
    lines.add("schema " + table.schema().asStruct());
    lines.add("spec " + table.spec());
    lines.add("sort " + table.sortOrder());
    lines.add("rows " + sorted(sql("SELECT * FROM %s", name)));
    for (Map.Entry<Long, Long> snapshot : snapshotsBySequence(table).entrySet()) {
      lines.add(
          "s"
              + snapshot.getKey()
              + " rows "
              + sorted(sql("SELECT * FROM %s VERSION AS OF %d", name, snapshot.getValue())));
    }
    for (Row row : sql("SELECT snapshot_id, parent_id, operation, summary FROM %s.snapshots", name)
        .collectAsList()) {
      Map<String, String> summary = new TreeMap<>(row.getJavaMap(3));
      summary.keySet().retainAll(SUMMARY);
      lines.add(
          "snapshot " + s.apply(row.get(0)) + " parent " + s.apply(row.get(1)) + " "
              + row.getString(2) + " " + summary);
    }
    lines.sort(null);
    for (Row row : sql(
            "SELECT snapshot_id, parent_id, is_current_ancestor FROM %s.history "
                + "ORDER BY made_current_at",
            name)
        .collectAsList()) {
      lines.add(
          "history " + s.apply(row.get(0)) + " parent " + s.apply(row.get(1)) + " ancestor "
              + row.get(2));
    }
    for (Row row : sql(
            "SELECT name, type, snapshot_id, max_reference_age_in_ms, min_snapshots_to_keep, "
                + "max_snapshot_age_in_ms FROM %s.refs ORDER BY name",
            name)
        .collectAsList()) {
      lines.add(
          "ref " + row.get(0) + " " + row.get(1) + " " + s.apply(row.get(2)) + " " + row.get(3)
              + " " + row.get(4) + " " + row.get(5));
    }
    // metadata tables have a partition column only if some spec of the table partitions it
    boolean partitioned = !Partitioning.partitionType(table).fields().isEmpty();
    String partition = partitioned ? "partition, " : "";
    sorted(sql("SELECT content, %srecord_count, spec_id FROM %s.files", partition, name))
        .forEach(row -> lines.add("file " + row));
    sorted(sql(
            "SELECT status, sequence_number, file_sequence_number, data_file.content, "
                + "%sdata_file.record_count FROM %s.entries",
            partitioned ? "data_file.partition, " : "",
            name))
        .forEach(row -> lines.add("entry " + row));
    for (Row row : sql(
            "SELECT content, added_snapshot_id, added_data_files_count, "
                + "existing_data_files_count, deleted_data_files_count, "
                + "added_delete_files_count, existing_delete_files_count, "
                + "deleted_delete_files_count, partition_spec_id FROM %s.manifests",
            name)
        .collectAsList()) {
      lines.add(
          "manifest " + row.get(0) + " " + s.apply(row.get(1)) + " " + row.get(2) + "/"
              + row.get(3) + "/" + row.get(4) + " " + row.get(5) + "/" + row.get(6) + "/"
              + row.get(7) + " spec " + row.get(8));
    }
    sorted(sql(
            "SELECT %srecord_count, file_count, position_delete_record_count, "
                + "position_delete_file_count, equality_delete_record_count, "
                + "equality_delete_file_count%s FROM %s.partitions",
            partition,
            partitioned ? ", spec_id" : "",
            name))
        .forEach(row -> lines.add("partition " + row));
    lines.add(
        "metadata log "
            + sql("SELECT * FROM %s.metadata_log_entries", name).count()
            + " entries");
    return lines;
  }

  /** Where {@code name}'s metadata is, by its storage mode in {@code kind}. */
  static void assertStorage(Kind kind, String name) {
    Table table = table(name);
    String location = metadataLocation(table);
    assertThat(location.startsWith("inline://")).as("%s inline", name).isEqualTo(kind.inline);
    if (table.currentSnapshot() != null) {
      // an inline manifest list has no file
      assertThat(table.currentSnapshot().manifestListLocation() == null)
          .as("%s's list inline", name)
          .isEqualTo(kind.inlineLists);
      assertManifestsHeld(kind, table, name);
    }
  }

  /**
   * That the current snapshot of {@code table} reaches a manifest with no file if, and only if,
   * {@code kind}'s catalog holds manifests' content: one it holds may still have a file (an export,
   * MD4), but not every one.
   */
  static void assertManifestsHeld(Kind kind, Table table, String name) {
    List<ManifestFile> manifests = table.currentSnapshot().allManifests(table.io());
    if (kind.isFileIOCatalog() && !manifests.isEmpty()) {
      assertThat(manifests.stream().anyMatch(manifest -> !exists(kind, manifest.path())))
          .as("%s: a manifest the catalog holds, with no file", name)
          .isEqualTo(kind.holdsManifests());
    }
  }

  /**
   * Runs {@code scenario} on every catalog and asserts each FileIOCatalog found what the
   * reference found, line for line.
   */
  static Map<Kind, List<String>> assertAlike(Function<Kind, List<String>> scenario) {
    Map<Kind, List<String>> found = new EnumMap<>(Kind.class);
    for (Kind kind : Kind.values()) {
      found.put(kind, scenario.apply(kind));
    }
    for (Kind kind : FILEIO) {
      assertThat(found.get(kind))
          .as("%s against the reference", kind)
          .containsExactlyElementsOf(found.get(Kind.REFERENCE));
    }
    return found;
  }

  /**
   * Another catalog over {@code kind}'s warehouse, built from the same properties as another
   * application builds it ({@code CatalogUtil.buildIcebergCatalog}, the way {@code SparkCatalog}
   * does), with a replica of its own.
   */
  static Catalog secondCatalog(Kind kind) {
    return CatalogUtil.buildIcebergCatalog(
        kind.catalog + "-second",
        kind.properties(),
        spark().sparkContext().hadoopConfiguration());
  }

  /**
   * {@code kind}'s store: its own in memory (or the S3 store a local cluster's processes share),
   * or the reference's local disk.
   */
  static synchronized SupportsPrefixOperations store(Kind kind) {
    if (!kind.isFileIOCatalog()) {
      if (localFiles == null) {
        localFiles = new HadoopFileIO(new Configuration());
      }
      return localFiles;
    }
    return CLUSTER ? S3Emulator.io() : NamedInMemoryAtomicFileIO.store(kind.store);
  }

  /** The objects of {@code kind}'s store under {@code prefix}. */
  static Set<String> storeFiles(Kind kind, String prefix) {
    Set<String> files = new TreeSet<>();
    for (FileInfo info : store(kind).listPrefix(prefix)) {
      files.add(info.location());
    }
    return files;
  }

  /**
   * Whether {@code table}'s file at {@code location} reads: an object of {@code kind}'s store, or
   * a manifest whose content {@code kind}'s catalog holds, which the table's FileIO serves.
   */
  static boolean readable(Kind kind, Table table, String location) {
    return kind.holdsManifests()
        ? table.io().newInputFile(location).exists()
        : exists(kind, location);
  }

  /** Whether {@code location} is an object of {@code kind}'s store. */
  static boolean exists(Kind kind, String location) {
    return store(kind).newInputFile(location).exists();
  }
}
