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

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.io.AtomicOutputFile.Strategy;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.intentlog.azure.InMemoryAppendBlobStore;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.fileio.StreamLog;
import org.intentlog.memory.InMemoryRecordStreams;
import org.intentlog.fileio.SegmentedLogHistory;
import org.intentlog.memory.InMemorySharedLog;

/**
 * Commit policy and inline mode for the local contract-suite drivers ({@link TestLocalCatalog},
 * {@link TestLocalCatalogTransaction}). Each mode runs the full suite over an {@link
 * InMemoryAtomicFileIO}.
 *
 * <ul>
 *   <li>{@code APPEND*}: every commit after the first appends (max.append.count = 10000).
 *   <li>{@code CAS*}: every commit rewrites the file (max.append.count = 0).
 *   <li>{@code COMPACT*}: a compaction after the commit that takes the log to 3 records (max.append.count
 *       = 3: the creation's record counts toward the limit, and the writer's drawn point is the
 *       limit itself unless a test draws others), so compaction interleaves with the append log
 *       throughout each test.
 *   <li>{@code MEMLOG*}: a {@link LogCatalog} whose log is an {@link InMemorySharedLog} (the data
 *       stays in the store): every commit appends, and the writer whose commit takes the log to 3
 *       records past its checkpoint compacts it (a GC record, a checkpoint, a trim).
 *   <li>{@code AZLOG*}: a {@link LogCatalog} whose log is a segmented log (docs/LOG_SEGMENTS.md):
 *       its catalog object at the catalog's location in the store, in format 4, its segments in
 *       an {@link InMemoryAppendBlobStore} (the data stays in the store), each catalog an instance
 *       of its own: every commit appends blind, the writer whose commit takes the log to 3 records
 *       past its checkpoint compacts it, and a segment holds at most {@link #AZURE_BLOCKS}
 *       records, so the log moves to a new segment every few commits. Given {@code
 *       fileio.catalog.log.location} and an account key, the catalog is instead a {@link
 *       FileIOCatalog} that opens its log on that account from its properties, as a deployment's
 *       does ({@link AzureLogCatalogIT}).
 *   <li>{@code KAFLOG*}: a {@link LogCatalog} whose log is a stream log (docs/KAFKA_LOG.md): its
 *       catalog object at the catalog's location in the store, in format 5, its records in an
 *       {@link InMemoryRecordStreams} (the data stays in the store), each catalog an instance of
 *       its own: every commit appends blind, and the writer whose commit takes the log to 3
 *       records past its checkpoint compacts it; the trim deletes nothing, as by default.
 * </ul>
 *
 * <p>The suffix selects table metadata storage: none for metadata.json pointers, {@code _TM} for
 * inline TableMetadata, {@code _ML} for inline TableMetadata and manifest lists.
 */
enum LocalCatalogMode {
  APPEND(10_000, false, false, false),
  APPEND_TM(10_000, true, false, false),
  APPEND_ML(10_000, true, true, false),
  CAS(0, false, false, false),
  CAS_TM(0, true, false, false),
  CAS_ML(0, true, true, false),
  COMPACT(3, false, false, false),
  COMPACT_TM(3, true, false, false),
  COMPACT_ML(3, true, true, false),
  MEMLOG(3, false, false, true),
  MEMLOG_TM(3, true, false, true),
  MEMLOG_ML(3, true, true, true),
  AZLOG(3, false, false, false, true),
  AZLOG_TM(3, true, false, false, true),
  AZLOG_ML(3, true, true, false, true),
  KAFLOG(3, false, false, false, false, true),
  KAFLOG_TM(3, true, false, false, false, true),
  KAFLOG_ML(3, true, true, false, false, true);

  final int maxAppendCount;
  final boolean inlineTM;
  final boolean inlineML;
  /** The catalog's log is an {@link InMemorySharedLog}. */
  final boolean sharedLog;
  /** The catalog's log is a segmented log, its segments on Append Blobs in memory. */
  final boolean azureLog;
  /** The catalog's log is a stream log, its records in a stream in memory. */
  final boolean streamLog;

  LocalCatalogMode(int maxAppendCount, boolean inlineTM, boolean inlineML, boolean sharedLog) {
    this(maxAppendCount, inlineTM, inlineML, sharedLog, false);
  }

  LocalCatalogMode(int maxAppendCount, boolean inlineTM, boolean inlineML, boolean sharedLog,
      boolean azureLog) {
    this(maxAppendCount, inlineTM, inlineML, sharedLog, azureLog, false);
  }

  LocalCatalogMode(int maxAppendCount, boolean inlineTM, boolean inlineML, boolean sharedLog,
      boolean azureLog, boolean streamLog) {
    this.maxAppendCount = maxAppendCount;
    this.inlineTM = inlineTM;
    this.inlineML = inlineML;
    this.sharedLog = sharedLog;
    this.azureLog = azureLog;
    this.streamLog = streamLog;
  }

  /**
   * The store a suite runs this mode's catalogs on. An {@code AZLOG*} mode's takes no append, as
   * the catalog object of a segmented log's {@link FileIOCatalog} on Azure takes none (a Block
   * Blob: the fork's {@code adls.atomic.blob-type} {@code block-blob}, which such a catalog gives
   * its FileIO), so its segments' Installs are replaces; with {@code
   * -Dfileio.catalog.test.azure.block-blobs=false} it appends, as an Append Blob would (errata D58
   * (Block Blob catalog object)). The fuzzers draw both.
   */
  InMemoryAtomicFileIO store() {
    return new InMemoryAtomicFileIO(!(azureLog && Boolean.parseBoolean(
        System.getProperty("fileio.catalog.test.azure.block-blobs", "true"))));
  }

  /** The blocks a segment of the {@code AZLOG*} modes' store holds. */
  static final int AZURE_BLOCKS = 8;

  /**
   * The log a catalog keeps, which the fuzzers draw: one object of the store ({@code
   * AtomicFileLog}), a shared log in memory, Append Blobs in memory, or a stream in memory.
   */
  enum Log {
    OBJECT,
    SHARED,
    AZURE,
    STREAM
  }

  /** The log this mode's catalog keeps. */
  Log log() {
    return sharedLog ? Log.SHARED : azureLog ? Log.AZURE : streamLog ? Log.STREAM : Log.OBJECT;
  }

  /** The mode a fuzzer's setup creates a catalog on {@code log} with: appends, pointer tables. */
  static LocalCatalogMode base(Log log) {
    switch (log) {
      case SHARED:
        return MEMLOG;
      case AZURE:
        return AZLOG;
      case STREAM:
        return KAFLOG;
      default:
        return APPEND;
    }
  }

  /** This mode's table metadata storage on {@code log}; on one object, this mode itself. */
  LocalCatalogMode on(Log log) {
    switch (log) {
      case SHARED:
        return onSharedLog();
      case AZURE:
        return inlineML ? AZLOG_ML : inlineTM ? AZLOG_TM : AZLOG;
      case STREAM:
        return inlineML ? KAFLOG_ML : inlineTM ? KAFLOG_TM : KAFLOG;
      default:
        return this;
    }
  }

  /** The conflict encodings a catalog can be created with, which fuzzers draw from. */
  static final List<String> ENCODINGS =
      List.of(
          LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME, ConcernVectorEncoding.NAME,
          BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME, ManifestWindowEncoding.NAME);

  /** The modes whose catalog is one object of the store. */
  static List<LocalCatalogMode> fileModes() {
    return Arrays.stream(values()).filter(m -> !m.sharedLog && !m.azureLog && !m.streamLog)
        .toList();
  }

  /** The modes whose catalog is a log on Append Blobs. */
  static List<LocalCatalogMode> azureLogModes() {
    return Arrays.stream(values()).filter(m -> m.azureLog).toList();
  }

  /** The modes whose catalog is a stream log. */
  static List<LocalCatalogMode> streamLogModes() {
    return Arrays.stream(values()).filter(m -> m.streamLog).toList();
  }

  /** The modes whose catalog is a shared log. */
  static List<LocalCatalogMode> sharedLogModes() {
    return Arrays.stream(values()).filter(m -> m.sharedLog).toList();
  }

  /**
   * The key of the shared log of the catalog at a location over a store, kept beside the store
   * ({@link InMemoryAtomicFileIO#attachment}) for as long as it lives: catalogs there share one.
   */
  private static final String SHARED_LOG = "shared log ";

  /** The shared log of the catalog at {@code location} over {@code io}. */
  static InMemorySharedLog sharedLog(InMemoryAtomicFileIO io, String location) {
    return io.attachment(SHARED_LOG + location, key -> new InMemorySharedLog(location));
  }

  /** The key of the Append Blob store of the catalog at a location over a store, as above. */
  private static final String AZURE_STORE = "azure store ";

  /** A catalog's Append Blob store, with the location that is its log's root. */
  record AzureStore(String location, InMemoryAppendBlobStore store) {}

  /**
   * The Append Blob store of the catalog at {@code location} over {@code io}, which keeps its
   * history for the checks ({@link #azureHistory}); its segments' names start with the location.
   */
  static InMemoryAppendBlobStore azureStore(InMemoryAtomicFileIO io, String location) {
    return azureStore(io, location, AZURE_BLOCKS);
  }

  /**
   * As {@link #azureStore(InMemoryAtomicFileIO, String)}, its blobs holding at most {@code
   * maxBlocks} blocks if this call makes it: a fuzzer draws the block limit before its catalogs
   * open the log.
   */
  static InMemoryAppendBlobStore azureStore(
      InMemoryAtomicFileIO io, String location, int maxBlocks) {
    return io.<AzureStore>attachment(AZURE_STORE + location,
        key -> new AzureStore(location, new InMemoryAppendBlobStore(maxBlocks))).store();
  }

  /** The Append Blob stores of catalogs over {@code io}. */
  static List<AzureStore> azureStores(InMemoryAtomicFileIO io) {
    return io.attachments(AZURE_STORE, AzureStore.class);
  }

  /** The key of the stream store of the catalog at a location over a store, as above. */
  private static final String STREAM_STORE = "stream store ";

  /** A catalog's stream store, with the location of its catalog object. */
  record StreamStore(String location, InMemoryRecordStreams store) {}

  /** The stream store of the catalog at {@code location} over {@code io}. */
  static InMemoryRecordStreams streamStore(InMemoryAtomicFileIO io, String location) {
    return io.<StreamStore>attachment(STREAM_STORE + location,
        key -> new StreamStore(location, new InMemoryRecordStreams(4L << 20, location.hashCode())))
        .store();
  }

  /** The stream stores of catalogs over {@code io}. */
  static List<StreamStore> streamStores(InMemoryAtomicFileIO io) {
    return io.attachments(STREAM_STORE, StreamStore.class);
  }

  /** The stream log of the catalog at {@code location} over {@code io}, a new instance. */
  static StreamLog streamLog(InMemoryAtomicFileIO io, String location,
      Map<String, String> properties) {
    return new StreamLog(
        AtomicFileLog.streamed(io, location, () -> java.util.concurrent.ThreadLocalRandom.current()
            .nextLong(), LogCatalogProperties.readLookup(properties)),
        streamStore(io, location), KafkaLogs.options(properties));
  }

  /**
   * The segmented log of the catalog at {@code a}'s location over {@code io}, as its stores held
   * it: every version of its catalog object, every append to its segments, and its pages.
   */
  static SegmentedLogHistory azureHistory(InMemoryAtomicFileIO io, AzureStore a) {
    List<byte[]> versions = new java.util.ArrayList<>();
    for (InMemoryAtomicFileIO.Write w : io.history()) {
      if (w.location().equals(a.location())) {
        versions.add(w.after());
      }
    }
    List<SegmentedLogHistory.Append> appends = new java.util.ArrayList<>();
    a.store().appends().forEach(
        x -> appends.add(new SegmentedLogHistory.Append(x.name(), x.offset(), x.block())));
    Map<String, byte[]> pages = new java.util.TreeMap<>();
    String prefix = a.location() + ".committed/";
    for (FileInfo f : io.listPrefix(prefix)) {
      byte[] page = io.bytes(f.location());
      if (page != null) {
        pages.put(f.location().substring(prefix.length()), page);
      }
    }
    return new SegmentedLogHistory(versions, appends, a.location(), pages);
  }

  /**
   * With {@code -Dintentlog.test.paging=true}, every catalog pages its committed set at an
   * admission window and threshold of 0 (docs/COMMITTED_PAGING.md): with the suites' blocks of 16
   * ids, a compaction seals every block below its own id but the newest, so the suites run their
   * catalogs paged and {@code CheckpointRoundTrip} checks the writes that page.
   */
  static final boolean PAGING = Boolean.getBoolean("intentlog.test.paging");

  /**
   * The snapshot paging every catalog the modes make is created with (docs/SNAPSHOT_PAGING.md):
   * {@code fileio.catalog.test.snapshot.block} and {@code .window} (blocks of 4 and a window of
   * 8 seal a table's blocks every few commits); 0 pages no snapshot; unset, the catalog's
   * default.
   */
  static final Integer SNAPSHOT_BLOCK = Integer.getInteger("fileio.catalog.test.snapshot.block");

  static final int SNAPSHOT_WINDOW = Integer.getInteger("fileio.catalog.test.snapshot.window", 8);

  /**
   * {@code properties}, a catalog's, with the snapshot paging the modes create catalogs with where
   * they set none: what a catalog made from them would create its log with.
   */
  static Map<String, String> withTestPaging(Map<String, String> properties) {
    Map<String, String> paged = Maps.newHashMap();
    if (SNAPSHOT_BLOCK != null) {
      paged.put(LogCatalogProperties.SNAPSHOT_BLOCK, String.valueOf(SNAPSHOT_BLOCK));
      paged.put(LogCatalogProperties.SNAPSHOT_WINDOW, String.valueOf(SNAPSHOT_WINDOW));
    }
    paged.putAll(properties);
    return paged;
  }

  /**
   * Whether every catalog of an inline-ML mode inlines manifests' content
   * (docs/INLINE_MANIFESTS.md), {@code fileio.catalog.test.manifest.content}, with bodies up to
   * {@code fileio.catalog.test.manifest.content.max.bytes} (unset: the catalog's default).
   */
  static final boolean MANIFEST_CONTENT = Boolean.getBoolean("fileio.catalog.test.manifest.content");

  static final Integer MANIFEST_CONTENT_MAX_BYTES =
      Integer.getInteger("fileio.catalog.test.manifest.content.max.bytes");

  /** This mode's table metadata storage, on a shared log. */
  LocalCatalogMode onSharedLog() {
    return inlineML ? MEMLOG_ML : inlineTM ? MEMLOG_TM : MEMLOG;
  }

  /** A mode to read the catalog at {@code location} over {@code io} with, whichever log it has. */
  static LocalCatalogMode readerFor(InMemoryAtomicFileIO io, String location) {
    return io.hasAttachment(SHARED_LOG + location) ? MEMLOG
        : io.hasAttachment(AZURE_STORE + location) ? AZLOG
        : io.hasAttachment(STREAM_STORE + location) ? KAFLOG : APPEND;
  }

  /** The shared logs of catalogs over {@code io}. */
  static List<InMemorySharedLog> sharedLogs(InMemoryAtomicFileIO io) {
    return io.attachments(SHARED_LOG, InMemorySharedLog.class);
  }

  /**
   * Builds a catalog over {@code io} rooted at {@code warehouse + "/catalog-" + name}: a {@link
   * FileIOCatalog} in the modes on one object, a {@link LogCatalog} in the shared-log modes (as
   * the caller types it). The table-default / table-override properties are the ones {@code
   * CatalogTests} expects of {@code catalog()}; {@code extra} is applied last.
   */
  <C extends LogCatalog> C catalog(
      InMemoryAtomicFileIO io, String warehouse, String name, Map<String, String> extra) {
    return catalog(io, warehouse, name, extra, null);
  }

  /**
   * As {@link #catalog(InMemoryAtomicFileIO, String, String, Map)}, with the catalog's commits
   * minting their ids from {@code clockMs} (null for the system's clock).
   */
  <C extends LogCatalog> C catalog(InMemoryAtomicFileIO io, String warehouse, String name,
      Map<String, String> extra, LongSupplier clockMs) {
    return catalog(io, warehouse, name, extra, clockMs, () -> 0.0);
  }

  /**
   * As {@link #catalog(InMemoryAtomicFileIO, String, String, Map, LongSupplier)}, with the
   * writer's points past the limits at which it compacts after its commits drawn from {@code
   * draws} (each in [0, 1); otherwise 0: at the limits, so that suites repeat).
   */
  @SuppressWarnings("unchecked")
  <C extends LogCatalog> C catalog(InMemoryAtomicFileIO io, String warehouse, String name,
      Map<String, String> extra, LongSupplier clockMs, DoubleSupplier draws) {
    Map<String, String> properties = properties(warehouse, extra);
    String location = warehouse + "/catalog-" + name;
    // On a real account, the catalog opens its log from its properties, as a deployment's does
    boolean onAccount = azureLog && properties.containsKey(LogCatalogProperties.LOG_LOCATION);
    LogCatalog catalog = sharedLog
        ? new LogCatalog(name, sharedLog(io, location), io, Maps.newHashMap())
        : streamLog
        ? new LogCatalog(name, streamLog(io, location, properties), io, Maps.newHashMap())
        : azureLog && !onAccount
            ? new LogCatalog(name,
                AzureLogs.open(io, location, azureStore(io, location), location, properties), io,
                Maps.newHashMap())
            : new FileIOCatalog(name, location, io, Maps.newHashMap());
    if (clockMs != null) {
      catalog.clock(clockMs);
    }
    catalog.compactionDraws(draws);
    // What a commit that failed wrote is deleted on its thread once its outcome is known, not on
    // the shared pool, so that suites and fuzz runs repeat (their stores' faults are drawn in order)
    catalog.cleanupExecutor(Runnable::run);
    catalog.initialize(name, properties);
    return (C) catalog;
  }

  /**
   * This mode's catalog properties over {@code warehouse}, {@code extra} applied last: what {@link
   * #catalog} initializes its catalog with, and what an engine passes a catalog it loads by name.
   */
  Map<String, String> properties(String warehouse, Map<String, String> extra) {
    Map<String, String> properties = Maps.newHashMap();
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse);
    properties.put(LogCatalogProperties.MAX_APPEND_COUNT, String.valueOf(maxAppendCount));
    properties.put(LogCatalogProperties.RACE_MIN_WAIT_MS, "0"); // resend a lost race at once
    properties.put("fileio.catalog.inline", String.valueOf(inlineTM));
    properties.put("fileio.catalog.inline.manifests", String.valueOf(inlineML));
    properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX + "default-key1", "catalog-default-key1");
    properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX + "default-key2", "catalog-default-key2");
    properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX + "override-key3", "catalog-default-key3");
    properties.put(CatalogProperties.TABLE_OVERRIDE_PREFIX + "override-key3", "catalog-override-key3");
    properties.put(CatalogProperties.TABLE_OVERRIDE_PREFIX + "override-key4", "catalog-override-key4");
    if (PAGING) {
      // Page the committed set whenever a block below the writer's own id can be sealed
      properties.put(LogCatalogProperties.COMMITTED_ADMISSION_MS, "0");
      properties.put(LogCatalogProperties.COMMITTED_PAGE_THRESHOLD, "0");
    }
    if (SNAPSHOT_BLOCK != null) {
      properties.put(LogCatalogProperties.SNAPSHOT_BLOCK, String.valueOf(SNAPSHOT_BLOCK));
      properties.put(LogCatalogProperties.SNAPSHOT_WINDOW, String.valueOf(SNAPSHOT_WINDOW));
    }
    if (azureLog) {
      properties.put(LogCatalogProperties.LOG, LogCatalogProperties.LOG_AZURE_APPEND);
      properties.put(LogCatalogProperties.LOG_CHECKPOINT_RECORDS, String.valueOf(maxAppendCount));
    }
    if (streamLog) {
      properties.put(LogCatalogProperties.LOG, LogCatalogProperties.LOG_KAFKA);
      properties.put(LogCatalogProperties.LOG_CHECKPOINT_RECORDS, String.valueOf(maxAppendCount));
    }
    properties.putAll(extra);
    // where the catalog inlines manifest lists, as the mode and the test's properties have it
    if (MANIFEST_CONTENT
        && Boolean.parseBoolean(properties.get("fileio.catalog.inline.manifests"))
        && !extra.containsKey(LogCatalog.INLINE_MANIFEST_CONTENT)) {
      properties.put(LogCatalog.INLINE_MANIFEST_CONTENT, "true");
      if (MANIFEST_CONTENT_MAX_BYTES != null) {
        properties.put(
            LogCatalog.INLINE_MANIFEST_CONTENT_MAX_BYTES, String.valueOf(MANIFEST_CONTENT_MAX_BYTES));
      }
    }
    return properties;
  }

  /**
   * Asserts that every catalog file in {@code io} was written under this mode's commit policy, so
   * a misspelled property cannot silently run the default policy. The first write creates the
   * file by CAS, leaving its record in the log, and each append adds one. A later CAS is a
   * compaction after a commit, which leaves no record, or in CAS-only mode a commit's, which
   * leaves its own; a compaction is legal only once the log holds {@code maxAppendCount} records:
   * the writer decided from the record count of the version its commit landed in, and the CAS
   * took effect only because that version was still live. The limit is soft for appends: a writer
   * past it appends, so the log may run past it.
   */
  void assertCommitPolicy(InMemoryAtomicFileIO io) {
    if (sharedLog) {
      // The catalog wrote no object; its shared logs' checkpoints must be replays of them.
      assertThat(io.conditionalWrites()).as("conditional writes to the store").isEmpty();
      sharedLogs(io).forEach(CheckpointRoundTrip::assertEveryCheckpoint);
      return;
    }
    if (azureLog) {
      // The store took conditional writes only of the catalogs' objects, in format 4 (a
      // catalog on a real account has its segments there, and no store in memory)
      io.conditionalWrites().keySet().forEach(location ->
          assertThat(CheckpointRoundTrip.segmented(io.bytes(location)))
              .as("%s, a conditional write's object, is a segmented log's", location).isTrue());
      azureStores(io).forEach(a -> CheckpointRoundTrip.assertEveryCheckpoint(
          azureHistory(io, a), "the segmented log at " + a.location()));
      return;
    }
    if (streamLog) {
      // The store took conditional writes only of the catalogs' objects, in format 5
      io.conditionalWrites().keySet().forEach(location ->
          assertThat(CheckpointRoundTrip.streamed(io.bytes(location)))
              .as("%s, a conditional write's object, is a stream log's", location).isTrue());
      streamStores(io).forEach(st -> CheckpointRoundTrip.assertEveryStreamCheckpoint(
          io, st.location(), st.store()));
      return;
    }
    io.conditionalWrites()
        .forEach(
            (location, writes) -> {
              assertThat(writes).as("writes to %s", location).first().isEqualTo(Strategy.CAS);
              int records = 1;
              for (int i = 1; i < writes.size(); i++) {
                if (writes.get(i) == Strategy.APPEND) {
                  assertThat(maxAppendCount).as("append to %s in CAS-only mode", location).isPositive();
                  records += 1;
                } else {
                  assertThat(records)
                      .as("records before compaction #%d of %s: %s", i, location, writes)
                      .isGreaterThanOrEqualTo(maxAppendCount);
                  records = maxAppendCount == 0 ? 1 : 0;
                }
              }
            });
  }
}
