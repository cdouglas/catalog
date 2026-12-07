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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.intentlog.azure.AppendBlobStore;
import org.intentlog.azure.InMemoryAppendBlobStore;
import org.intentlog.fileio.AtomicFileLog;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The requests an operation through Iceberg's API makes of the catalog's log, as catalog-bench's
 * jobs run them (a load, then the operation), on the segmented log, where a read of the log is a
 * GET of the open segment from where the reader's replica ends (docs/LOG_SEGMENTS.md "Reading"),
 * and on one object, where it is a GET of the catalog object from where its replica ends
 * (docs/TAIL_READS.md): {@link TestCommitReads}'s counts, for the operations catalog-bench times,
 * with other writers' records landing around them. Other writers' requests are not counted.
 */
class TestSegmentedCommitRequests {

  private static final String WAREHOUSE = "mem:///warehouse";
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
  private static final AtomicInteger FILES = new AtomicInteger();
  private static final Namespace DB = Namespace.of("db");
  private static final TableIdentifier T0 = TableIdentifier.of("db", "t0");
  private static final TableIdentifier T1 = TableIdentifier.of("db", "t1");
  private static final TableIdentifier T2 = TableIdentifier.of("db", "t2");
  private static final TableIdentifier T3 = TableIdentifier.of("db", "t3");
  private static final TableIdentifier LATE = TableIdentifier.of("db", "late");

  private static DataFile file(TableIdentifier t) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(WAREHOUSE + "/" + t.name() + "/data/file-" + FILES.incrementAndGet() + ".parquet")
        .withFileSizeInBytes(100)
        .withRecordCount(10)
        .build();
  }

  /** The logs measured: the segmented log on Append Blobs, and one object. */
  enum Log {
    SEGMENTED,
    ONE_OBJECT
  }

  /** One request of the log: a read (a GET), a lookup (a HEAD), or a write; and what of. */
  record Request(String kind, String object) {}

  /** Requests counted while on, from threads not muted (other writers'). */
  static final class Recorder {
    volatile boolean on = false;
    final ThreadLocal<Boolean> muted = ThreadLocal.withInitial(() -> false);
    final List<Request> requests = Collections.synchronizedList(new ArrayList<>());
    // run once, muted, just before the next write of the log by an unmuted thread
    volatile Runnable beforeWrite = null;

    void add(String kind, String object) {
      if (on && !muted.get()) {
        requests.add(new Request(kind, object));
      }
    }

    void beforeWrite() {
      Runnable hook = beforeWrite;
      if (hook != null && on && !muted.get()) {
        beforeWrite = null;
        muted(hook);
      }
    }

    void muted(Runnable r) {
      boolean was = muted.get();
      muted.set(true);
      try {
        r.run();
      } finally {
        muted.set(was);
      }
    }
  }

  /** The Append Blob store, its requests recorded. */
  static final class CountingBlobs implements AppendBlobStore {
    private final AppendBlobStore store;
    private final Recorder rec;

    CountingBlobs(AppendBlobStore store, Recorder rec) {
      this.store = store;
      this.rec = rec;
    }

    @Override
    public boolean createAppendBlob(String name, Map<String, String> metadata) {
      rec.add("PUT", "segment");
      return store.createAppendBlob(name, metadata);
    }

    @Override
    public long appendBlock(String name, byte[] block, long maxSize, long appendPosition) {
      rec.beforeWrite();
      rec.add("APPEND", "segment");
      return store.appendBlock(name, block, maxSize, appendPosition);
    }

    @Override
    public Landed appendBlockCounted(String name, byte[] block) {
      rec.beforeWrite();
      rec.add("APPEND", "segment");
      return store.appendBlockCounted(name, block);
    }

    @Override
    public Blob read(String name, long from) {
      rec.add("GET", "segment");
      return store.read(name, from);
    }

    @Override
    public Props properties(String name) {
      rec.add("HEAD", "segment");
      return store.properties(name);
    }

    @Override
    public boolean putIfAbsent(String name, byte[] bytes) {
      rec.add("PUT", "segment");
      return store.putIfAbsent(name, bytes);
    }

    @Override
    public void put(String name, byte[] bytes) {
      rec.add("PUT", "segment");
      store.put(name, bytes);
    }

    @Override
    public String putIfMatch(String name, byte[] bytes, String etag) {
      rec.add("PUT", "segment");
      return store.putIfMatch(name, bytes, etag);
    }

    @Override
    public void delete(String name) {
      rec.add("DELETE", "segment");
      store.delete(name);
    }

    @Override
    public List<Entry> list(String prefix) {
      rec.add("LIST", "segment");
      return store.list(prefix);
    }

    @Override
    public String location(String name) {
      return store.location(name);
    }

    @Override
    public String nameAt(String location) {
      return store.nameAt(location);
    }

    @Override
    public int maxBlocks() {
      return store.maxBlocks();
    }

    @Override
    public long maxBlobBytes() {
      return store.maxBlobBytes();
    }

    @Override
    public long maxBlockBytes() {
      return store.maxBlockBytes();
    }
  }

  /** A catalog's storage, its log's requests recorded, and its writers. */
  static final class World {
    final Log log;
    final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    final Recorder rec = new Recorder();
    final AppendBlobStore blobs = new CountingBlobs(new InMemoryAppendBlobStore(50_000), rec);
    final String object = WAREHOUSE + "/catalog-c";
    final Map<String, String> extra;

    World(Log log, Map<String, String> more) {
      this.log = log;
      Map<String, String> e = Maps.newHashMap();
      // no compaction during the measurement
      e.put(LogCatalogProperties.LOG_CHECKPOINT_RECORDS, "1000000");
      e.put(LogCatalogProperties.MAX_APPEND_COUNT, "1000000");
      e.putAll(more);
      this.extra = e;
      // the catalog object's requests: a lookup binds a version (a HEAD), a GET reads one
      io.injectReadFaults(location -> {
        if (location.equals(object)) {
          rec.add(isGet() ? "GET" : "HEAD", "catalog object");
        }
        return InMemoryAtomicFileIO.ReadFault.NONE;
      });
      io.injectFaults((location, strategy) -> {
        if (location.equals(object)) {
          rec.beforeWrite();
          rec.add(strategy.toString(), "catalog object");
        }
        return InMemoryAtomicFileIO.Fault.NONE;
      });
    }

    private static boolean isGet() {
      for (StackTraceElement frame : new Throwable().getStackTrace()) {
        if (frame.getClassName().contains("InMemoryAtomicFileIO")
            && frame.getMethodName().equals("get")) {
          return true;
        }
      }
      return false;
    }

    /** A writer of the catalog: a catalog of its own on the world's storage. */
    LogCatalog writer(String name) {
      LogCatalog catalog;
      if (log == Log.SEGMENTED) {
        Map<String, String> properties = LocalCatalogMode.AZLOG_ML.properties(WAREHOUSE, extra);
        catalog = new LogCatalog(name,
            AzureLogs.open(io, object, blobs, object, properties), io, Maps.newHashMap());
        catalog.initialize(name, properties);
      } else {
        catalog = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", extra);
      }
      return catalog;
    }

    /**
     * The requests {@code action} makes of the log. The suites' check of each tail read against a
     * whole read (AtomicFileLog.CHECK_TAIL_READS) is off meanwhile: its reads are the test's.
     */
    Requests measure(Runnable action) {
      rec.requests.clear();
      String check = System.getProperty(AtomicFileLog.CHECK_TAIL_READS);
      System.setProperty(AtomicFileLog.CHECK_TAIL_READS, "false");
      rec.on = true;
      try {
        action.run();
      } finally {
        rec.on = false;
        rec.beforeWrite = null;
        if (check == null) {
          System.clearProperty(AtomicFileLog.CHECK_TAIL_READS);
        } else {
          System.setProperty(AtomicFileLog.CHECK_TAIL_READS, check);
        }
      }
      return new Requests(new ArrayList<>(rec.requests));
    }
  }

  /** The requests an action made. */
  record Requests(List<Request> all) {
    /** Its reads of the log: GETs, of segments and of the catalog object. */
    long reads() {
      return all.stream().filter(r -> r.kind().equals("GET")).count();
    }

    long lookups() {
      return all.stream().filter(r -> r.kind().equals("HEAD")).count();
    }

    @Override
    public String toString() {
      return all.toString();
    }
  }

  /** Two writers, each warm (it has read the log and committed), on four tables with a file each. */
  private static World setUp(Log log, LogCatalog[] writers, Map<String, String> extra) {
    World w = new World(log, extra);
    LogCatalog a = w.writer("a");
    LogCatalog b = w.writer("b");
    a.createNamespace(DB);
    for (TableIdentifier t : List.of(T0, T1, T2, T3)) {
      a.createTable(t, SCHEMA).newFastAppend().appendFile(file(t)).commit();
    }
    a.loadTable(T0).newFastAppend().appendFile(file(T0)).commit();
    b.loadTable(T1).newFastAppend().appendFile(file(T1)).commit();
    writers[0] = a;
    writers[1] = b;
    return w;
  }

  /** Writer {@code b}'s fast append to {@code t}: another writer's, uncounted. */
  private static void racer(World w, LogCatalog b, TableIdentifier t) {
    w.rec.muted(() -> b.loadTable(t).newFastAppend().appendFile(file(t)).commit());
  }

  /**
   * catalog-bench's {@code catalog_txn}: a transaction that loads two tables and merge-appends a
   * file to each, then commits.
   */
  private static void catalogTxn(LogCatalog a, CatalogTransaction.IsolationLevel level,
      TableIdentifier first, TableIdentifier second, Runnable between) {
    CatalogTransaction txn = a.createTransaction(level);
    Table one = txn.asCatalog().loadTable(first);
    one.newAppend().appendFile(file(first)).commit();
    between.run();
    Table two = txn.asCatalog().loadTable(second);
    two.newAppend().appendFile(file(second)).commit();
    txn.commitTransaction();
  }

  private static int snapshots(LogCatalog catalog, TableIdentifier t) {
    return Lists.newArrayList(catalog.loadTable(t).snapshots()).size();
  }

  /**
   * A catalog transaction reads the log once, when it first needs the catalog, and loads every
   * table it touches from that read; its commit stages on it, and, with nothing landed since,
   * reads nothing through its append (docs/CATALOG_TRANSACTIONS.md "One read"). It read the log
   * for each table it loaded, and again for its commit.
   */
  @ParameterizedTest
  @EnumSource(Log.class)
  void aCatalogTransactionReadsTheLogOnce(Log log) {
    for (CatalogTransaction.IsolationLevel level : CatalogTransaction.IsolationLevel.values()) {
      LogCatalog[] ws = new LogCatalog[2];
      World w = setUp(log, ws, Map.of());
      LogCatalog a = ws[0];
      catalogTxn(a, level, T0, T1, () -> { });
      Requests requests = w.measure(() -> catalogTxn(a, level, T0, T1, () -> { }));
      assertThat(requests.reads()).as("%s: %s", level, requests).isEqualTo(1);
      assertThat(requests.lookups()).as("%s: %s", level, requests).isZero();
      assertThat(snapshots(ws[1], T0)).isEqualTo(4);
      assertThat(snapshots(ws[1], T1)).isEqualTo(4);
    }
  }

  /**
   * Another writer's records landing before a catalog transaction, between its loads, before its
   * commit and before its append: the transaction still reads the log once, and its commit reads
   * through its append, to the records that landed first, where it then lands (it read the log
   * four times: a load each, the commit's read, and the read through).
   */
  @ParameterizedTest
  @EnumSource(Log.class)
  void aRacedCatalogTransactionReadsTheLogTwice(Log log) {
    LogCatalog[] ws = new LogCatalog[2];
    World w = setUp(log, ws, Map.of());
    LogCatalog a = ws[0];
    LogCatalog b = ws[1];
    racer(w, b, T2);
    Requests requests = w.measure(() -> {
      CatalogTransaction txn = a.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(T0).newAppend().appendFile(file(T0)).commit();
      racer(w, b, T2);
      txn.asCatalog().loadTable(T1).newAppend().appendFile(file(T1)).commit();
      racer(w, b, T3);
      w.rec.beforeWrite = () -> racer(w, b, T2);
      txn.commitTransaction();
    });
    assertThat(requests.reads()).as("%s", requests).isEqualTo(2);
    assertThat(snapshots(b, T0)).isEqualTo(3);
    assertThat(snapshots(b, T1)).isEqualTo(3);
  }

  /**
   * The tables of a catalog transaction are one state of the catalog: one another writer appended
   * to after the transaction first read the catalog loads at the version that read has, and the
   * transaction's own append to it lands beside the other writer's, judged where its record lands.
   */
  @ParameterizedTest
  @EnumSource(Log.class)
  void aCatalogTransactionsTablesAreOneStateOfTheCatalog(Log log) {
    LogCatalog[] ws = new LogCatalog[2];
    World w = setUp(log, ws, Map.of());
    LogCatalog a = ws[0];
    LogCatalog b = ws[1];
    CatalogTransaction txn = a.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
    Table one = txn.asCatalog().loadTable(T0);
    long t1Before = b.loadTable(T1).currentSnapshot().snapshotId();
    racer(w, b, T1);
    Table two = txn.asCatalog().loadTable(T1);
    assertThat(two.currentSnapshot().snapshotId())
        .as("the table as the transaction's read has it")
        .isEqualTo(t1Before);
    one.newAppend().appendFile(file(T0)).commit();
    two.newAppend().appendFile(file(T1)).commit();
    txn.commitTransaction();
    assertThat(snapshots(b, T1)).as("the other writer's append and the transaction's").isEqualTo(4);
  }

  /**
   * A table the transaction's read lacks is asked of the catalog as it is now (a read): one another
   * writer created since loads in the transaction, as any other, and its changes commit with it.
   */
  @ParameterizedTest
  @EnumSource(Log.class)
  void aTableCreatedSinceTheTransactionsReadLoadsInTheTransaction(Log log) {
    LogCatalog[] ws = new LogCatalog[2];
    World w = setUp(log, ws, Map.of());
    LogCatalog a = ws[0];
    LogCatalog b = ws[1];
    Requests requests = w.measure(() -> {
      CatalogTransaction txn = a.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(T0).newAppend().appendFile(file(T0)).commit();
      w.rec.muted(() -> b.createTable(LATE, SCHEMA));
      Table late = txn.asCatalog().loadTable(LATE);
      late.newAppend().appendFile(file(LATE)).commit();
      w.rec.muted(() -> assertThat(snapshots(b, LATE)).as("staged in the transaction").isZero());
      txn.commitTransaction();
    });
    assertThat(requests.reads()).as("its read, and the catalog's now: %s", requests).isEqualTo(2);
    assertThat(snapshots(b, LATE)).isEqualTo(1);
    assertThat(snapshots(b, T0)).isEqualTo(3);
  }

  /**
   * A read-only serializable transaction checks its reads on a fresh read at its commit, where
   * they must hold, and writes nothing: two reads.
   */
  @ParameterizedTest
  @EnumSource(Log.class)
  void aReadOnlyTransactionChecksItsReadsOnAFreshRead(Log log) {
    LogCatalog[] ws = new LogCatalog[2];
    World w = setUp(log, ws, Map.of());
    LogCatalog a = ws[0];
    Requests requests = w.measure(() -> {
      CatalogTransaction txn =
          a.createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
      for (TableIdentifier t : List.of(T0, T1)) {
        txn.asCatalog().loadTable(t).newScan().planFiles().forEach(task -> { });
      }
      txn.commitTransaction();
    });
    assertThat(requests.reads()).as("%s", requests).isEqualTo(2);
    assertThat(requests.all()).as("nothing written: %s", requests)
        .allMatch(r -> r.kind().equals("GET"));
  }
}
