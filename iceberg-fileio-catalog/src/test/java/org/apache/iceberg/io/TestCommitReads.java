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
package org.apache.iceberg.io;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.InlineSnapshot;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.memory.InMemorySharedLog;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * How often a commit through Iceberg's API reads the catalog object (errata D20): once, for the
 * refresh {@code SnapshotProducer.apply} makes before an attempt, and not at all where its first
 * attempt stages on a table its operations read recently (docs/TAIL_READS.md "A commit's first
 * attempt"). The read through its own write takes the object from the write, and the table's
 * operations take the catalog the commit landed in, in which {@code SnapshotProducer} finds its
 * snapshot. A read through the catalog's API reads it once too.
 */
class TestCommitReads {

  private static final String WAREHOUSE = "mem:///warehouse";
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
  private static final TableIdentifier TABLE = TableIdentifier.of("db", "t");

  private static DataFile file(int i) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(WAREHOUSE + "/db/t/data/file-" + i + ".parquet")
        .withFileSizeInBytes(100)
        .withRecordCount(10)
        .build();
  }

  /**
   * Requests that reach the catalog object while {@code action} runs: a read is one (a GET, which
   * binds the version it reads), and so is a lookup. The suites' check of each tail read against a
   * whole read (AtomicFileLog.CHECK_TAIL_READS) is off meanwhile: its reads are the test's, not
   * the commit's.
   */
  private static int catalogRequests(InMemoryAtomicFileIO io, String catalog, Runnable action) {
    AtomicInteger requests = new AtomicInteger();
    io.injectReadFaults(location -> {
      if (location.equals(catalog)) {
        requests.incrementAndGet();
      }
      return InMemoryAtomicFileIO.ReadFault.NONE;
    });
    String check = System.getProperty(AtomicFileLog.CHECK_TAIL_READS);
    System.setProperty(AtomicFileLog.CHECK_TAIL_READS, "false");
    try {
      action.run();
    } finally {
      io.injectReadFaults(location -> InMemoryAtomicFileIO.ReadFault.NONE);
      if (check == null) {
        System.clearProperty(AtomicFileLog.CHECK_TAIL_READS);
      } else {
        System.setProperty(AtomicFileLog.CHECK_TAIL_READS, check);
      }
    }
    return requests.get();
  }

  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM", "APPEND_ML", "CAS",
      "CAS_TM", "CAS_ML"})
  void aCommitReadsTheCatalogOnce(LocalCatalogMode mode) {
    commitsRead(mode, "always", 1);
  }

  /**
   * A commit's first attempt stages on the table as its operations hold it, where they read it
   * recently (docs/TAIL_READS.md "A commit's first attempt"; here {@code never}, which takes any
   * age): the load's, then the one each commit landed in, so the commits read the catalog not at
   * all. The read through its own write takes the object from the write, as above.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM", "APPEND_ML", "CAS",
      "CAS_TM", "CAS_ML"})
  void aFirstAttemptOnATableReadRecentlyReadsNothing(LocalCatalogMode mode) {
    commitsRead(mode, "never", 0);
  }

  /**
   * A first attempt staged on the table its operations hold, whose manifest list another writer's
   * append and expiry have deleted since, is applied again on a refresh (the fork's {@code
   * SnapshotProducer}) and lands: staging on the table held never fails a commit that a refresh
   * would let land. Where lists are files, the failed apply costs the refresh the first attempt
   * saved, and the commit then reads nothing more; an inline list stays in the catalog, so the
   * attempt applies on the table held and its record is judged where it lands.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM", "APPEND_ML", "CAS",
      "CAS_TM", "CAS_ML"})
  void aFirstAttemptWhoseHeldListIsGoneIsAppliedAgainOnARefresh(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    Map<String, String> properties = Map.of(LogCatalogProperties.COMMIT_REFRESH, "never");
    FileIOCatalog catalog = mode.catalog(io, WAREHOUSE, "c", properties);
    String object = WAREHOUSE + "/catalog-c";
    catalog.createNamespace(Namespace.of("db"));
    catalog.createTable(TABLE, SCHEMA).newFastAppend().appendFile(file(0)).commit();
    Table held = catalog.loadTable(TABLE);
    String heldList = held.currentSnapshot().manifestListLocation();

    // Another writer appends, then expires the snapshot the handle holds, deleting its list
    Table other = mode.<FileIOCatalog>catalog(io, WAREHOUSE, "c", properties).loadTable(TABLE);
    other.newFastAppend().appendFile(file(1)).commit();
    other.expireSnapshots()
        .expireOlderThan(System.currentTimeMillis() + 60_000)
        .retainLast(1)
        .commit();
    if (!mode.inlineML) {
      assertThat(io.newInputFile(heldList).exists()).as("the held version's list").isFalse();
    }

    int reads = catalogRequests(
        io, object, () -> held.newFastAppend().appendFile(file(2)).commit());
    if (!mode.inlineML) {
      // a tail read, and where the other writer's commits replaced the object (CAS) the whole
      // read the tail read then needs, as any refresh after a replace
      assertThat(reads).as("the refresh after the apply on the table held failed")
          .isEqualTo(mode.maxAppendCount == 0 ? 2 : 1);
    }

    Table fresh = mode.<FileIOCatalog>catalog(io, WAREHOUSE, "c", properties).loadTable(TABLE);
    assertThat(fresh.currentSnapshot().snapshotId())
        .isEqualTo(held.currentSnapshot().snapshotId());
    List<String> files = new ArrayList<>();
    try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
        fresh.newScan().planFiles()) {
      tasks.forEach(task -> files.add(task.file().location()));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    assertThat(files).containsExactlyInAnyOrder(
        file(0).location(), file(1).location(), file(2).location());
  }

  /**
   * Three merge appends through one handle, after its load, whose first attempts refresh as {@code
   * refresh} says ({@code fileio.catalog.commit.refresh}): each reads the catalog {@code reads}
   * times.
   */
  private static void commitsRead(LocalCatalogMode mode, String refresh, int reads) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    Map<String, String> properties = Map.of(LogCatalogProperties.COMMIT_REFRESH, refresh);
    FileIOCatalog catalog = mode.catalog(io, WAREHOUSE, "c", properties);
    String object = WAREHOUSE + "/catalog-c";
    catalog.createNamespace(Namespace.of("db"));
    catalog.createTable(TABLE, SCHEMA).newAppend().appendFile(file(0)).commit();

    Table[] table = new Table[1];
    assertThat(catalogRequests(io, object, () -> table[0] = catalog.loadTable(TABLE)))
        .as("a load reads the catalog")
        .isEqualTo(1);
    for (int i = 1; i <= 3; i++) {
      DataFile added = file(i);
      assertThat(catalogRequests(io, object, () -> table[0].newAppend().appendFile(added).commit()))
          .as("merge append %d reads the catalog %d times (%s)", i, reads, refresh)
          .isEqualTo(reads);
      assertThat(table[0].currentSnapshot().addedDataFiles(table[0].io()))
          .extracting(f -> f.location())
          .containsExactly(file(i).location());
    }

    // The appends landed, and a fresh reader sees them
    assertThat(mode.<FileIOCatalog>catalog(io, WAREHOUSE, "c", properties).loadTable(TABLE)
            .currentSnapshot().snapshotId())
        .isEqualTo(table[0].currentSnapshot().snapshotId());
  }

  /**
   * Every read through the Catalog, ViewCatalog and SupportsNamespaces APIs reads the catalog
   * object once: a listing of a namespace's tables checked that the namespace exists on a read of
   * its own before it read the tables (two GETs, catalog-bench's E7). A pointer table's or view's
   * load also reads its metadata file, which is not the catalog's.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM", "APPEND_ML", "CAS",
      "CAS_TM", "CAS_ML"})
  void aReadThroughTheCatalogApiReadsTheCatalogOnce(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    FileIOCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
    String object = WAREHOUSE + "/catalog-c";
    Namespace db = Namespace.of("db");
    TableIdentifier view = TableIdentifier.of("db", "v");
    catalog.createNamespace(db);
    catalog.createTable(TABLE, SCHEMA);
    catalog.buildView(view)
        .withSchema(SCHEMA)
        .withDefaultNamespace(db)
        .withQuery("spark", "SELECT 1")
        .create();

    Map<String, Runnable> reads = new LinkedHashMap<>();
    reads.put("listNamespaces", () -> catalog.listNamespaces(Namespace.empty()));
    reads.put("namespaceExists", () -> catalog.namespaceExists(db));
    reads.put("loadNamespaceMetadata", () -> catalog.loadNamespaceMetadata(db));
    reads.put("listTables", () -> assertThat(catalog.listTables(db)).containsExactly(TABLE));
    reads.put("tableExists", () -> catalog.tableExists(TABLE));
    reads.put("loadTable", () -> catalog.loadTable(TABLE));
    reads.put("listViews", () -> assertThat(catalog.listViews(db)).containsExactly(view));
    reads.put("viewExists", () -> catalog.viewExists(view));
    reads.put("loadView", () -> catalog.loadView(view));
    reads.forEach((name, read) ->
        assertThat(catalogRequests(io, object, read)).as("%s reads the catalog once", name)
            .isEqualTo(1));
  }

  /**
   * Reads of {@code mode}'s catalog log while {@code action} runs: on one object, the requests that
   * reach it ({@link #catalogRequests}); on a shared log, its reads (of the log, through a write,
   * after a tail, and probes).
   */
  private static int logReads(
      LocalCatalogMode mode, InMemoryAtomicFileIO io, String object, Runnable action) {
    if (!mode.sharedLog) {
      return catalogRequests(io, object, action);
    }
    AtomicInteger reads = new AtomicInteger();
    InMemorySharedLog log = LocalCatalogMode.sharedLog(io, object);
    log.intercept(new InMemorySharedLog.Interceptor() {
      @Override
      public InMemorySharedLog.ReadShape beforeRead(InMemorySharedLog.Request request) {
        reads.incrementAndGet();
        return InMemorySharedLog.ReadShape.NORMAL;
      }
    });
    try {
      action.run();
    } finally {
      log.intercept(null);
    }
    return reads.get();
  }

  /**
   * A catalog transaction checks the names it stages against one read of the catalog's names
   * (the fork's {@code CatalogNames}), which the catalog takes from one read of its log
   * ({@link CatalogStateNames}): a copy of Polaris' default tree (width 2 and depth 4: 15
   * namespaces, five tables and three views in each of its 8 leaves), catalog-bench's {@code
   * create_tree}, checks every namespace, table and view name on one read, where it read the
   * catalog for each namespace, and stages each table's create without looking it up ({@code
   * createsAbsentTablesUnread}), where Iceberg's table builder looked each up (a refresh of its
   * operations: a read), in every mode. Its commit stages its record on that read, with no read of
   * its own (docs/CATALOG_TRANSACTIONS.md "One read"; it read the catalog once more), and on a
   * shared log reads through its append. The setup reads the catalog after its commits, so the
   * transaction's read follows on from it.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM", "APPEND_ML", "CAS",
      "CAS_TM", "CAS_ML", "MEMLOG", "MEMLOG_TM", "MEMLOG_ML"})
  void aTreeCopiedInOneTransactionStagesOnOneRead(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
    String object = WAREHOUSE + "/catalog-c";
    catalog.createNamespace(Namespace.of("db"));
    catalog.createTable(TABLE, SCHEMA);
    catalog.listTables(Namespace.of("db"));

    // the tree's namespaces, each after its parent: node n's children are 2n + 1 and 2n + 2
    int width = 2;
    int depth = 4;
    List<Namespace> namespaces = new ArrayList<>();
    for (int n = 0; n < 15; n++) {
      List<String> levels = new ArrayList<>();
      for (int at = n; ; at = (at - 1) / width) {
        levels.add(0, at == 0 ? "tree" : "ns" + at);
        if (at == 0) {
          break;
        }
      }
      namespaces.add(Namespace.of(levels.toArray(new String[0])));
    }
    List<Namespace> leaves = namespaces.stream()
        .filter(namespace -> namespace.length() == depth)
        .toList();
    assertThat(leaves).hasSize(8);

    CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
    List<TableIdentifier> tables = new ArrayList<>();
    List<TableIdentifier> views = new ArrayList<>();
    int staging = logReads(mode, io, object, () -> {
      for (Namespace namespace : namespaces) {
        ((SupportsNamespaces) txn.asCatalog()).createNamespace(namespace);
      }
      for (Namespace leaf : leaves) {
        for (int t = 0; t < 5; t++) {
          TableIdentifier table = TableIdentifier.of(leaf, "t" + t);
          txn.asCatalog().buildTable(table, SCHEMA).withProperty("k", "v").create();
          tables.add(table);
        }
      }
      for (Namespace leaf : leaves) {
        for (int v = 0; v < 3; v++) {
          TableIdentifier view = TableIdentifier.of(leaf, "v" + v);
          txn.asViewCatalog().buildView(view)
              .withSchema(SCHEMA)
              .withDefaultNamespace(leaf)
              .withQuery("spark", "SELECT * FROM t" + v)
              .create();
          views.add(view);
        }
      }
    });
    int committing = logReads(mode, io, object, txn::commitTransaction);

    assertThat(staging).as("staging reads the catalog once").isEqualTo(1);
    assertThat(committing).as("the commit stages on the transaction's read")
        .isEqualTo(mode.sharedLog ? 1 : 0);
    LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
    for (Namespace namespace : namespaces) {
      assertThat(reader.namespaceExists(namespace)).as("%s", namespace).isTrue();
    }
    for (Namespace leaf : leaves) {
      assertThat(reader.listTables(leaf)).hasSize(5);
      assertThat(reader.listViews(leaf)).hasSize(3);
    }
    tables.forEach(table ->
        assertThat(reader.loadTable(table).properties()).containsEntry("k", "v"));
    views.forEach(view -> assertThat(reader.loadView(view).sqlFor("spark").sql())
        .startsWith("SELECT * FROM t"));
  }

  /** GETs of metadata files while {@code action} runs. */
  private static int metadataReads(InMemoryAtomicFileIO io, Runnable action) {
    AtomicInteger reads = new AtomicInteger();
    io.injectReadFaults(location -> {
      if (location.endsWith(".metadata.json")) {
        reads.incrementAndGet();
      }
      return InMemoryAtomicFileIO.ReadFault.NONE;
    });
    try {
      action.run();
    } finally {
      io.injectReadFaults(location -> InMemoryAtomicFileIO.ReadFault.NONE);
    }
    return reads.get();
  }

  /**
   * A pointer table's operations hold the metadata file their commit wrote, as JDBC's on core-perf
   * do and REST's hold a commit's response (errata D26): a commit reads no metadata file back, nor
   * does a look at the table after it, and a create's table is the file it wrote.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "CAS"})
  void aPointerCommitReadsNoMetadataFileBack(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    FileIOCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
    catalog.createNamespace(Namespace.of("db"));
    Table[] table = new Table[1];
    assertThat(metadataReads(io, () -> {
      table[0] = catalog.createTable(TABLE, SCHEMA);
      table[0].currentSnapshot();
    })).as("a create holds the file it wrote").isZero();
    for (int i = 0; i < 3; i++) {
      DataFile added = file(i);
      assertThat(metadataReads(io, () -> {
        table[0].newAppend().appendFile(added).commit();
        table[0].currentSnapshot();
      })).as("merge append %d reads no metadata file", i).isZero();
      assertThat(table[0].currentSnapshot().addedDataFiles(table[0].io()))
          .extracting(f -> f.location())
          .containsExactly(added.location());
    }

    assertHoldsWhatAFreshReaderParses(table[0], mode.catalog(io, WAREHOUSE, "c", Map.of()));
  }

  /**
   * What {@code table} holds is the file the catalog names, exactly as a fresh reader parses it:
   * the same location, the same metadata, as JSON, and no changes.
   */
  private static void assertHoldsWhatAFreshReaderParses(Table table, LogCatalog reader) {
    TableMetadata held = ((HasTableOperations) table).operations().current();
    TableMetadata parsed = ((HasTableOperations) reader.loadTable(TABLE)).operations().current();
    assertThat(held.metadataFileLocation()).isEqualTo(parsed.metadataFileLocation());
    assertThat(TableMetadataParser.toJson(held)).isEqualTo(TableMetadataParser.toJson(parsed));
    assertThat(held.changes()).isEmpty();
  }

  /**
   * A commit that writes an inline-ML table to a metadata file writes its snapshots' lists to
   * files first, and the table's operations hold what the metadata file holds, which names those
   * files, not the lists the commit staged (errata D26): here the table leaves inline storage, an
   * update too large for it.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND_ML", "CAS_ML", "MEMLOG_ML"})
  void aTableLeavingInlineStorageHoldsItsFile(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    Map<String, String> small = Map.of(FileIOCatalog.INLINE_MAX_UPDATE_SIZE, "2048");
    LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", small);
    catalog.createNamespace(Namespace.of("db"));
    Table table = catalog.createTable(TABLE, SCHEMA);
    for (int i = 0; i < 2; i++) {
      table.newFastAppend().appendFile(file(i)).commit();
    }
    LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", small);
    assertThat(reader.loadTable(TABLE).currentSnapshot())
        .as("the table is inline").isInstanceOf(InlineSnapshot.class);

    // an update too large to inline, compressed as updates are: random hex, ~4 KB
    StringBuilder big = new StringBuilder();
    java.util.Random random = new java.util.Random(0);
    while (big.length() < 8192) {
      big.append(Long.toHexString(random.nextLong()));
    }
    table.updateProperties().set("big", big.toString()).commit();

    assertThat(reader.loadTable(TABLE).snapshots())
        .as("the table left inline storage: its metadata file names list files")
        .allSatisfy(s -> assertThat(s.manifestListLocation()).isNotNull());
    assertHoldsWhatAFreshReaderParses(table, reader);
  }

  /** As above, a writer that does not inline committing to an inline-ML table. */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "CAS", "MEMLOG"})
  void aWriterThatDoesNotInlineHoldsTheFileItWrote(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LocalCatalogMode inlining = LocalCatalogMode.valueOf(mode.name() + "_ML");
    LogCatalog creator = inlining.catalog(io, WAREHOUSE, "c", Map.of());
    creator.createNamespace(Namespace.of("db"));
    Table created = creator.createTable(TABLE, SCHEMA);
    for (int i = 0; i < 2; i++) {
      created.newFastAppend().appendFile(file(i)).commit();
    }

    LogCatalog writer = mode.catalog(io, WAREHOUSE, "c", Map.of());
    Table table = writer.loadTable(TABLE);
    assertThat(table.currentSnapshot()).as("the table is inline")
        .isInstanceOf(InlineSnapshot.class);
    table.newFastAppend().appendFile(file(2)).commit();

    LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
    assertThat(reader.loadTable(TABLE).snapshots())
        .as("the metadata file names list files")
        .allSatisfy(s -> assertThat(s.manifestListLocation()).isNotNull());
    assertHoldsWhatAFreshReaderParses(table, reader);
  }

  /**
   * A commit's read through its own write may read on past its record: on a shared log, another
   * writer's update of the table that lands just after it. The table's operations then hold the
   * table as that writer left it, reading the file it names, not the one this commit wrote
   * (errata D26: they hold the written file's metadata only where the catalog names that file),
   * and a commit on the handle after keeps the other writer's update. Holding this commit's
   * metadata under the other's file would hide that update from refreshes (Iceberg reads a
   * metadata file again only when the location changes), and the next commit, made on it and
   * checked against the version the handle read, would drop it.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"MEMLOG", "MEMLOG_TM"})
  void anUpdateLandingJustAfterACommitIsHeldAndKept(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
    catalog.createNamespace(Namespace.of("db"));
    catalog.createTable(TABLE, SCHEMA);
    Table table = catalog.loadTable(TABLE);
    // a pointer table's writer, whose update names a metadata file
    LogCatalog other = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of());
    InMemorySharedLog log = LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-c");
    boolean[] raced = {false};
    log.intercept(new InMemorySharedLog.Interceptor() {
      @Override
      public InMemorySharedLog.ReadShape beforeRead(InMemorySharedLog.Request request) {
        if (request == InMemorySharedLog.Request.READ_THROUGH && !raced[0]) {
          raced[0] = true;
          other.loadTable(TABLE).updateProperties().set("k", "other").commit();
        }
        return InMemorySharedLog.ReadShape.NORMAL;
      }
    });
    try {
      table.newFastAppend().appendFile(file(0)).commit();
    } finally {
      log.intercept(null);
    }
    assertThat(raced[0]).as("the other writer's update landed just after the append").isTrue();
    LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
    assertThat(reader.loadTable(TABLE).properties()).containsEntry("k", "other");
    assertThat(table.properties()).as("the handle holds the other writer's update")
        .containsEntry("k", "other");

    table.newFastAppend().appendFile(file(1)).commit();

    Table now = reader.loadTable(TABLE);
    assertThat(now.properties()).as("the next commit kept it").containsEntry("k", "other");
    java.util.Set<String> files = new java.util.TreeSet<>();
    try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
        now.newScan().planFiles()) {
      tasks.forEach(task -> files.add(task.file().location()));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    assertThat(files).containsExactlyInAnyOrder(file(0).location(), file(1).location());
    assertHoldsWhatAFreshReaderParses(table, reader);
  }

  /**
   * An update staged on the table a commit left, which another writer's commit raced, conflicts
   * as one staged on a read does (CatalogTests.testUpdateTableSchemaConflict, which failed on GCS
   * when the table's operations first took the replica the create landed in: the tail the write
   * returned named a generation that GCS no longer found, and the commit took the log for absent).
   * Strict versions look a replaced generation up as GCS does.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM", "CAS", "CAS_TM",
      "CAS_ML"})
  void anUpdateOnTheTableACommitLeftConflictsWhenRaced(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    io.failSupersededReads(true);
    FileIOCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
    catalog.createNamespace(Namespace.of("db"));
    Table table = catalog.buildTable(TABLE, SCHEMA).create();
    org.apache.iceberg.UpdateSchema update =
        table.updateSchema().addColumn("new_col", Types.LongType.get());

    catalog.loadTable(TABLE).updateSchema().addColumn("another_col", Types.StringType.get())
        .commit();

    org.assertj.core.api.Assertions.assertThatThrownBy(update::commit)
        .isInstanceOf(org.apache.iceberg.exceptions.CommitFailedException.class)
        .hasMessageContaining("Cannot commit");
  }
}
