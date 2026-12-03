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
package org.apache.iceberg.io.flink;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.NamedInMemoryAtomicFileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;

/**
 * Flink 2.3 in the test JVM: a batch and a streaming table environment, each with every catalog,
 * created by {@code CREATE CATALOG} from properties alone, as a Flink SQL user creates one. Every
 * task of a job opens its own catalog from those properties (Flink ships a {@link CatalogLoader},
 * not a catalog), and a sink ships its table with the FileIO of a catalog it has closed, so the
 * reference is Iceberg's {@code JdbcCatalog} on SQLite with its files on local disk ({@link
 * HadoopFileIO}, as Iceberg's own Flink tests keep theirs; Iceberg's {@code InMemoryFileIO} stays
 * closed in a copy); each FileIOCatalog is over a {@link NamedInMemoryAtomicFileIO} store of its
 * own, which instances naming it share and a close leaves open.
 */
final class Flinks {

  /** A catalog of the environments, by the name Flink knows it by. */
  enum Kind {
    REFERENCE("jdbc", false, false),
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
      this.store = "flink-it-" + catalog + "-" + UUID.randomUUID();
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
      return PROCESSES ? ProcessStore.location(store) : "mem:///" + store;
    }

    /** {@code database.table} in this catalog, as Flink SQL names it. */
    String name(String database, String table) {
      return catalog + "." + database + "." + table;
    }

    /** The catalog's properties, as {@code CREATE CATALOG ... WITH} gives them. */
    Map<String, String> properties() {
      Map<String, String> properties = new LinkedHashMap<>();
      properties.put("type", "iceberg");
      properties.put("warehouse", warehouse());
      if (this == REFERENCE) {
        properties.put("catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog");
        properties.put("uri", "jdbc:sqlite:" + DIR + "/" + store + ".db");
        properties.put("jdbc.schema-version", "V1");
        properties.put("io-impl", HadoopFileIO.class.getName());
        return properties;
      }
      properties.put("catalog-impl", "org.apache.iceberg.io.FileIOCatalog");
      if (PROCESSES) {
        properties.putAll(ProcessStore.properties());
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

    /** What Flink ships to every task that opens this catalog. */
    CatalogLoader loader() {
      Map<String, String> properties = new HashMap<>(properties());
      properties.remove("type");
      return CatalogLoader.custom(
          catalog,
          properties,
          new org.apache.hadoop.conf.Configuration(),
          properties.get("catalog-impl"));
    }

    TableLoader tableLoader(String database, String table) {
      return TableLoader.fromCatalog(loader(), TableIdentifier.of(database, table));
    }

    /**
     * What Flink ships to every task of one job that opens this catalog, for a job whose catalogs
     * a test counts ({@link CountedAtomicFileIO#assertJobClosedItsCatalogs}): on the MiniCluster, a
     * FileIOCatalog's loader whose catalogs keep their files in a {@link CountedAtomicFileIO} of
     * the job; otherwise, {@link #loader()}.
     */
    CatalogLoader jobLoader(String job) {
      if (!isFileIOCatalog() || PROCESSES) {
        return loader();
      }
      Map<String, String> properties = new HashMap<>(properties());
      properties.remove("type");
      properties.put("io-impl", CountedAtomicFileIO.class.getName());
      properties.put(CountedAtomicFileIO.JOB, job);
      return CatalogLoader.custom(
          catalog,
          properties,
          new org.apache.hadoop.conf.Configuration(),
          properties.get("catalog-impl"));
    }

    /** A name of its own for a job on this catalog, for {@link #jobLoader}. */
    String job() {
      return catalog + "-job-" + UUID.randomUUID();
    }
  }

  static final List<Kind> FILEIO = List.of(Kind.POINTER, Kind.INLINE, Kind.INLINE_LISTS);

  static final String DIR = directory(System.getProperty("flink.it.dir", "target/flink-it"));

  /**
   * Whether the jobs run on a cluster of separate processes ({@code flink.it.cluster} {@code
   * processes}, {@link FlinkProcesses}) rather than a MiniCluster in the test JVM ({@code
   * minicluster}, the default); its FileIOCatalogs then keep their files in a store the processes
   * share ({@link ProcessStore}: the S3 emulator, or a store on real cloud), where the
   * MiniCluster's keep theirs in memory. The reference keeps its files on local disk either way.
   * The build runs both passes, each setting it (the module's pom).
   */
  static final boolean PROCESSES = processes(System.getProperty("flink.it.cluster", "minicluster"));

  private static boolean processes(String cluster) {
    switch (cluster) {
      case "minicluster":
        if (!"emulator".equals(ProcessStore.NAME)) {
          throw new IllegalArgumentException(
              "flink.it.store "
                  + ProcessStore.NAME
                  + " is for a cluster of processes: the MiniCluster's stores are in memory"
                  + " (-DskipMiniClusterIT)");
        }
        return false;
      case "processes":
        return true;
      default:
        throw new IllegalArgumentException(
            "flink.it.cluster is minicluster or processes, not " + cluster);
    }
  }

  /**
   * Whether the inline-list catalog also holds its manifests' content ({@code
   * -Dfileio.catalog.test.manifest.content=true}, as the catalog's suites take it;
   * docs/INLINE_MANIFESTS.md), so that the tasks of every job read manifests no store holds: a
   * table shipped to them serves the content it carries, and a metadata table's split, which
   * rebuilds its FileIO by name, reads it through the catalog (MD1). Off, the catalog writes each
   * manifest to its file.
   */
  static final boolean MANIFEST_CONTENT =
      Boolean.getBoolean("fileio.catalog.test.manifest.content");

  private static TableEnvironment batch = null;
  private static StreamTableEnvironment streaming = null;
  private static final Map<Kind, Catalog> CATALOGS = new EnumMap<>(Kind.class);

  private Flinks() {}

  private static String directory(String dir) {
    try {
      return Files.createDirectories(Paths.get(dir)).toAbsolutePath().toString();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Object cluster = null;

  /**
   * The JVM's one Flink cluster, started on first use, to which every job goes: Flink's local
   * executor otherwise starts and stops a MiniCluster for each job, about a second of every
   * statement. Eight slots, so that a test's job may run beside the statements it waits for (a
   * streaming read and the inserts it reads, a maintenance job and the commits it maintains): a
   * MiniCluster's one TaskManager, or two TaskManagers of four in a cluster of processes.
   */
  private static synchronized void cluster() {
    if (cluster == null && PROCESSES) {
      FlinkProcesses started = FlinkProcesses.start(Paths.get(DIR, "cluster"), 2, 4);
      Runtime.getRuntime().addShutdownHook(new Thread(started::close, "flink-cluster-close"));
      OnCluster.install(started.rest());
      cluster = started;
    }
    if (cluster == null) {
      Configuration conf = new Configuration();
      conf.set(RestOptions.BIND_ADDRESS, "127.0.0.1");
      conf.set(RestOptions.ADDRESS, "127.0.0.1");
      conf.set(RestOptions.BIND_PORT, "0");
      conf.set(TaskManagerOptions.MANAGED_MEMORY_SIZE, MemorySize.parse("256m"));
      // jobs load their classes from the test's class path, which outlives any one job
      conf.set(CoreOptions.CHECK_LEAKED_CLASSLOADER, false);
      MiniCluster started =
          new MiniCluster(
              new MiniClusterConfiguration.Builder()
                  .setConfiguration(conf)
                  .setNumTaskManagers(1)
                  .setNumSlotsPerTaskManager(8)
                  .build());
      try {
        started.start();
      } catch (Exception e) {
        throw new IllegalStateException("cannot start the Flink cluster", e);
      }
      Runtime.getRuntime().addShutdownHook(new Thread(started::closeAsync, "flink-cluster-close"));
      try {
        OnCluster.install(started.getRestAddress().get());
      } catch (Exception e) {
        throw new IllegalStateException("the Flink cluster has no REST address", e);
      }
      cluster = started;
    }
  }

  /**
   * Has the test JVM and, on a cluster of processes, each of its processes collect its garbage and
   * run its finalizers, so that what a job left open and nothing holds logs what its finalizer logs
   * (an {@code S3FileIO}: that it was not closed, and where it was made).
   */
  @SuppressWarnings("removal")
  static synchronized void collectGarbage() {
    System.gc();
    System.runFinalization();
    if (cluster instanceof FlinkProcesses processes) {
      processes.collectGarbage(Duration.ofSeconds(30));
    }
  }

  /** The log files of the cluster's processes, once it has started; none for a MiniCluster. */
  static synchronized List<java.nio.file.Path> clusterLogs() {
    return cluster instanceof FlinkProcesses processes ? processes.logs() : List.of();
  }

  /**
   * Every execution environment a test asks for, its table environments' included, as one that
   * submits its jobs to the JVM's cluster: Flink's {@code getExecutionEnvironment} makes a local
   * one, which starts a cluster of its own for each job, unless a context is installed (as Flink's
   * {@code TestStreamEnvironment} installs one).
   */
  private static final class OnCluster extends StreamExecutionEnvironment {
    static void install(URI rest) {
      initializeContextEnvironment(
          conf -> {
            Configuration remote = new Configuration(conf);
            remote.set(DeploymentOptions.TARGET, "remote");
            // as a local environment does: execute() returns when the job has ended
            remote.set(DeploymentOptions.ATTACHED, true);
            remote.set(RestOptions.ADDRESS, rest.getHost());
            remote.set(RestOptions.PORT, rest.getPort());
            return new StreamExecutionEnvironment(remote);
          });
    }
  }

  /**
   * A job's configuration: a parallelism of two, and no restarts unless a test asks for them. Its
   * environment sends the job to the JVM's cluster ({@link #cluster()}).
   */
  static Configuration configuration() {
    cluster();
    Configuration conf = new Configuration();
    conf.setString("parallelism.default", "2");
    conf.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
    return conf;
  }

  /** A batch table environment with every catalog, made on first use. */
  static synchronized TableEnvironment batch() {
    if (batch == null) {
      batch =
          TableEnvironment.create(
              EnvironmentSettings.newInstance()
                  .inBatchMode()
                  .withConfiguration(configuration())
                  .build());
      createCatalogs(batch);
    }
    return batch;
  }

  /**
   * A streaming table environment with every catalog, made on first use: Iceberg's sink commits at
   * each checkpoint, taken every 200 ms, and at the end of a bounded input.
   */
  static synchronized StreamTableEnvironment streaming() {
    if (streaming == null) {
      StreamExecutionEnvironment env =
          StreamExecutionEnvironment.getExecutionEnvironment(configuration());
      env.enableCheckpointing(200);
      streaming = StreamTableEnvironment.create(env);
      createCatalogs(streaming);
    }
    return streaming;
  }

  private static void createCatalogs(TableEnvironment env) {
    for (Kind kind : Kind.values()) {
      String with =
          kind.properties().entrySet().stream()
              .map(e -> "'" + e.getKey() + "'='" + e.getValue() + "'")
              .collect(Collectors.joining(", "));
      env.executeSql("CREATE CATALOG " + kind.catalog + " WITH (" + with + ")");
    }
  }

  /** Runs a statement and waits for its job, if it has one. */
  static void exec(TableEnvironment env, String format, Object... args) {
    TableResult result = env.executeSql(String.format(format, args));
    try {
      result.await();
    } catch (Exception e) {
      throw new IllegalStateException(String.format(format, args), e);
    }
  }

  /** The rows of a query, as text. */
  static List<String> query(TableEnvironment env, String format, Object... args) {
    List<String> rows = new ArrayList<>();
    try (CloseableIterator<Row> it = env.executeSql(String.format(format, args)).collect()) {
      it.forEachRemaining(row -> rows.add(text(row)));
    } catch (Exception e) {
      throw new IllegalStateException(String.format(format, args), e);
    }
    return rows;
  }

  static List<String> sorted(List<String> rows) {
    List<String> copy = new ArrayList<>(rows);
    copy.sort(null);
    return copy;
  }

  /** A value as text: a row's fields in order, a map's entries by key. */
  static String text(Object value) {
    if (value instanceof Row row) {
      List<String> fields = new ArrayList<>();
      for (int i = 0; i < row.getArity(); i++) {
        fields.add(text(row.getField(i)));
      }
      return "[" + String.join(",", fields) + "]";
    }
    if (value instanceof Map<?, ?> map) {
      Map<String, String> entries = new TreeMap<>();
      map.forEach((k, v) -> entries.put(text(k), text(v)));
      return entries.toString();
    }
    return String.valueOf(value);
  }

  /** Every catalog's own instance, outside Flink, for reading what the jobs left. */
  static synchronized Catalog catalog(Kind kind) {
    return CATALOGS.computeIfAbsent(kind, k -> k.loader().loadCatalog());
  }

  /** The table as its catalog loads it now. */
  static Table table(Kind kind, String database, String table) {
    return catalog(kind).loadTable(TableIdentifier.of(database, table));
  }

  static String metadataLocation(Table table) {
    return ((HasTableOperations) table).operations().current().metadataFileLocation();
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
          "removed-equality-deletes",
          "total-records",
          "total-data-files",
          "total-delete-files",
          "total-position-deletes",
          "total-equality-deletes",
          "changed-partition-count");

  /**
   * What a table holds as Flink reads it, in terms every catalog shares: its rows, the rows of each
   * snapshot it keeps (by {@code snapshot-id}), and its metadata tables ({@code t$snapshots},
   * {@code t$files}, {@code t$manifests}, {@code t$partitions}, {@code t$history}), with snapshot
   * ids as sequence numbers and file paths left out (each write names its files afresh).
   */
  static List<String> describe(Kind kind, String database, String name) {
    TableEnvironment env = batch();
    String t = kind.name(database, name);
    String meta = kind.catalog + "." + database + ".`" + name + "$%s`";
    Table table = table(kind, database, name);
    Map<Long, Long> seq = new HashMap<>();
    table.snapshots().forEach(s -> seq.put(s.snapshotId(), s.sequenceNumber()));
    Function<Object, String> s = id -> id == null ? "-" : "s" + seq.get(((Number) id).longValue());
    List<String> lines = new ArrayList<>();
    lines.add("format v" + ((HasTableOperations) table).operations().current().formatVersion());
    lines.add("schema " + table.schema().asStruct());
    lines.add("spec " + table.spec());
    lines.add("sort " + table.sortOrder());
    lines.add("properties " + new TreeMap<>(table.properties()).keySet());
    lines.add("rows " + sorted(query(env, "SELECT * FROM %s", t)));
    for (Map.Entry<Long, Long> snapshot : snapshotsBySequence(table).entrySet()) {
      lines.add(
          "s"
              + snapshot.getKey()
              + " rows "
              + sorted(
                  query(
                      env,
                      "SELECT * FROM %s /*+ OPTIONS('snapshot-id'='%d') */",
                      t,
                      snapshot.getValue())));
    }
    List<String> snapshots = new ArrayList<>();
    try (CloseableIterator<Row> it =
        env.executeSql(
                "SELECT snapshot_id, parent_id, operation, summary FROM "
                    + String.format(meta, "snapshots"))
            .collect()) {
      it.forEachRemaining(
          row -> {
            Map<String, String> summary = new TreeMap<>();
            Map<?, ?> all = (Map<?, ?>) row.getField(3);
            all.forEach(
                (k, v) -> {
                  if (SUMMARY.contains(String.valueOf(k))) {
                    summary.put(String.valueOf(k), String.valueOf(v));
                  }
                });
            snapshots.add(
                "snapshot "
                    + s.apply(row.getField(0))
                    + " parent "
                    + s.apply(row.getField(1))
                    + " "
                    + row.getField(2)
                    + " "
                    + summary);
          });
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    lines.addAll(sorted(snapshots));
    table
        .history()
        .forEach(
            entry ->
                lines.add(
                    "history "
                        + s.apply(entry.snapshotId())
                        + " parent "
                        + s.apply(table.snapshot(entry.snapshotId()).parentId())));
    new TreeMap<>(table.refs())
        .forEach(
            (ref, r) -> lines.add("ref " + ref + " " + r.type() + " " + s.apply(r.snapshotId())));
    // metadata tables have a partition column only if some spec of the table partitions it
    boolean partitioned = !Partitioning.partitionType(table).fields().isEmpty();
    String partition = partitioned ? "`partition`, " : "";
    sorted(
            query(
                env,
                "SELECT content, %srecord_count, spec_id FROM " + String.format(meta, "files"),
                partition))
        .forEach(row -> lines.add("file " + row));
    List<String> manifests = new ArrayList<>();
    try (CloseableIterator<Row> it =
        env.executeSql(
                "SELECT content, added_snapshot_id, added_data_files_count, "
                    + "existing_data_files_count, deleted_data_files_count, "
                    + "added_delete_files_count, existing_delete_files_count, "
                    + "deleted_delete_files_count, partition_spec_id FROM "
                    + String.format(meta, "manifests"))
            .collect()) {
      it.forEachRemaining(
          row ->
              manifests.add(
                  "manifest "
                      + row.getField(0)
                      + " "
                      + s.apply(row.getField(1))
                      + " "
                      + row.getField(2)
                      + "/"
                      + row.getField(3)
                      + "/"
                      + row.getField(4)
                      + " "
                      + row.getField(5)
                      + "/"
                      + row.getField(6)
                      + "/"
                      + row.getField(7)
                      + " spec "
                      + row.getField(8)));
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    lines.addAll(sorted(manifests));
    sorted(
            query(
                env,
                "SELECT %srecord_count, file_count FROM " + String.format(meta, "partitions"),
                partition))
        .forEach(row -> lines.add("partition " + row));
    return lines;
  }

  /**
   * Runs {@code scenario} in every catalog, in order, and requires each FileIOCatalog to read as
   * the reference does.
   */
  static void assertAlike(Function<Kind, List<String>> scenario) {
    Map<Kind, List<String>> lines = new EnumMap<>(Kind.class);
    for (Kind kind : Kind.values()) {
      lines.put(kind, scenario.apply(kind));
    }
    for (Kind kind : FILEIO) {
      assertThat(lines.get(kind))
          .as("%s, as the reference", kind)
          .containsExactlyElementsOf(lines.get(Kind.REFERENCE));
    }
  }

  /** Where the table's metadata is, by its storage mode in {@code kind}. */
  static void assertStorage(Kind kind, String database, String name) {
    if (!kind.isFileIOCatalog()) {
      return;
    }
    Table table = table(kind, database, name);
    assertThat(metadataLocation(table).startsWith("inline://"))
        .as("%s.%s inline", database, name)
        .isEqualTo(kind.inline);
    if (table.currentSnapshot() != null) {
      assertThat(table.currentSnapshot().manifestListLocation() == null)
          .as("%s.%s's list inline", database, name)
          .isEqualTo(kind.inlineLists);
      assertManifestsHeld(kind, table, database + "." + name);
    }
  }

  /**
   * That the current snapshot of {@code table} reaches a manifest with no file if, and only if,
   * {@code kind}'s catalog holds manifests' content: one it holds may still have a file (an export,
   * MD4), but not every one.
   */
  static void assertManifestsHeld(Kind kind, Table table, String name) {
    List<ManifestFile> manifests = table.currentSnapshot().allManifests(table.io());
    if (!manifests.isEmpty()) {
      assertThat(manifests.stream().anyMatch(manifest -> !exists(kind, manifest.path())))
          .as("%s: a manifest the catalog holds, with no file", name)
          .isEqualTo(kind.holdsManifests());
    }
  }

  /**
   * That {@code kind}'s catalog sealed snapshots into pages, if its tables are inline: what a read
   * or a walk of an old snapshot then reads through.
   */
  static void assertSealed(Kind kind) {
    if (kind.inline) {
      // the pages are in the catalog object's page store, <warehouse>/catalog.committed/; a prefix
      // that ends part way through a name is listed as the directory it names by S3FileIO on an
      // S3 Express bucket and by ADLSFileIO, so <warehouse>/catalog would find nothing there
      assertThat(storeFiles(kind, kind.warehouse() + "/"))
          .as("%s: snapshot pages", kind)
          .anyMatch(page -> page.contains("/snap."));
    }
  }

  /** The objects under {@code prefix} in {@code kind}'s store. */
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

  /**
   * {@code kind}'s store: its own in memory (or the store the cluster's processes share, {@link
   * ProcessStore}), or the reference's local disk.
   */
  static SupportsPrefixOperations store(Kind kind) {
    if (kind.isFileIOCatalog() && PROCESSES) {
      return ProcessStore.io();
    }
    if (kind.isFileIOCatalog()) {
      return NamedInMemoryAtomicFileIO.store(kind.store);
    }
    HadoopFileIO local = new HadoopFileIO(new org.apache.hadoop.conf.Configuration());
    local.initialize(Map.of());
    return local;
  }
}
