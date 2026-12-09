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
package org.apache.iceberg.io.contention;

import java.io.BufferedWriter;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.AtomicOutputFile;
import org.apache.iceberg.io.CatalogLog;
import org.apache.iceberg.io.ContentionAccess;
import org.apache.iceberg.io.FileIOCatalog;
import org.apache.iceberg.io.LogCatalogProperties;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.apache.iceberg.io.SeekableInputStream;
import org.intentlog.LogView;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.ProtoWire;

/**
 * One run of the contention driver ({@link ContentionBench}): writers commit operations to tables
 * of one catalog over a store with a provider's latencies, for a warmup and then the measured
 * duration, and every operation is recorded.
 *
 * <p>Writers are the catalog's clients, each with its own {@link FileIOCatalog} instance, as each
 * would be a process of its own. Under a closed load, each of {@code writers} threads runs one
 * operation after another, with an exponential think time of mean {@code think_ms} between them.
 * Under an open load ({@code arrival_rate} above 0), operations arrive as a Poisson process and
 * wait for one of {@code max_inflight} writers. An operation records when it arrived, started and
 * ended, how it ended, the attempts its catalog made to commit it (each conflict replay reported
 * is one more attempt by Iceberg's retry), and the requests it made of the store.
 */
final class ContentionRun {
  private static final java.lang.management.ThreadMXBean CPU =
      java.lang.management.ManagementFactory.getThreadMXBean();
  private static final String WAREHOUSE = "mem:///wh";
  private static final String CATALOG = WAREHOUSE + "/catalog";

  /** Every key of a contention run's configuration ({@link BenchConfig}), with its default. */
  static final String DEFAULTS =
      "{"
          + "\"label\": \"run\","
          + "\"seed\": 1,"
          + "\"repetition\": 0,"
          // the store: an endive profile (StoreProfile), its time scaled (1: as measured)
          + "\"store\": \"s3x\","
          + "\"time_scale\": 1.0,"
          // the catalog
          + "\"encoding\": \"lamport\","
          + "\"mode\": \"ml\","
          + "\"max_append_count\": 100,"
          + "\"max_append_size\": 16777216,"
          // snapshot paging (fileio.catalog.snapshot.block, .window; docs/SNAPSHOT_PAGING.md),
          // fixed by the catalog's first record: a block of snapshot_block sequence numbers seals
          // into a page snapshot_window behind a table's last; block 0 pages nothing. The
          // defaults are the catalog's
          + "\"snapshot_block\": 256,"
          + "\"snapshot_window\": 1024,"
          // the tables: partitioned by identity on an int column, each created with
          // table_properties (as Iceberg's TableProperties: commit.manifest-merge.enabled,
          // commit.manifest.min-count-to-merge, ...); an operation's table is uniform or Zipf
          + "\"tables\": 1,"
          + "\"table_dist\": \"uniform\","
          + "\"table_zipf_alpha\": 1.5,"
          + "\"table_properties\": {},"
          + "\"partitions\": 32,"
          + "\"format_version\": 2,"
          + "\"preload_commits\": 50,"
          // the load: closed (writers, each thinking between operations) or open (arrivals/s)
          + "\"writers\": 4,"
          + "\"think_ms\": 0,"
          + "\"arrival_rate\": 0,"
          // exponential gaps of mean 1/rate, or lognormal of median 1/rate (endive's "exponential")
          + "\"arrival_dist\": \"exponential\","
          + "\"arrival_sigma\": 0.5,"
          + "\"max_inflight\": 64,"
          + "\"duration_s\": 60,"
          + "\"warmup_s\": 10,"
          + "\"drain_s\": 30,"
          // the operations: weights (fast_append, merge_append, wap, validated_overwrite,
          // compaction, property, schema, catalog_txn), partitions each touches in a table and
          // their Zipf exponent, files per partition, job runtime
          + "\"mix\": {\"fast_append\": 1.0},"
          + "\"partitions_per_txn\": 1,"
          + "\"partition_dist\": \"uniform\","
          + "\"zipf_alpha\": 1.5,"
          // a catalog transaction's tables (as table_dist chooses them): txn_tables, or with
          // txn_tables_dist exponential a draw of that mean, rounded down, from 1 to
          // txn_tables_max; each a fast append, or a merge append with txn_merge; serializable
          // (its tables' reads checked at commit) or snapshot isolation
          + "\"txn_tables\": 2,"
          + "\"txn_tables_dist\": \"fixed\","
          + "\"txn_tables_max\": 8,"
          + "\"txn_merge\": false,"
          + "\"txn_isolation\": \"serializable\","
          + "\"files_per_partition\": 1,"
          // a job's runtime, lognormal about its median: by kind (runtime_ms), else the default
          + "\"runtime_median_ms\": 0,"
          + "\"runtime_sigma\": 0,"
          + "\"runtime_ms\": {},"
          // Iceberg's commit retry (TableProperties commit.retry.*)
          + "\"retry_num\": 4,"
          + "\"retry_min_wait_ms\": 100,"
          + "\"retry_max_wait_ms\": 60000,"
          // maintenance: every `expire_every_s`, expire the snapshots older than
          // `expire_older_than_s` (0: every one) but the last `expire_retain`; a validated
          // operation whose starting snapshot expires fails (Iceberg cannot tell its history)
          + "\"expire_every_s\": 5,"
          + "\"expire_retain\": 50,"
          + "\"expire_older_than_s\": 0,"
          // the catalog's backoff after a lost race: by its writes' observed latency, or (fixed)
          // from race_min_wait_ms (fileio.catalog.race.retry.basis, .min-wait-ms; errata D14)
          + "\"race_basis\": \"latency\","
          + "\"race_min_wait_ms\": 100,"
          // sampling of the catalog object
          + "\"sample_every_ms\": 1000,"
          // the maintenance client's retries (-1: retry_num), so expiry can keep up with appends
          + "\"expire_retry_num\": -1,"
          // an expiry lands on a table changed since its read, removing what it chose on its base
          // (fileio.catalog.expiry.merge; false pins it to the version it read, as replay held
          // every expiry before errata D17's fix)
          + "\"expiry_merge\": true,"
          // write every record the catalog's writes landed, in order, to log.bin (IngestBench)
          + "\"capture_log\": false,"
          // with capture_log, end the run (as at duration_s) once the log holds this many records,
          // so that a capture's size does not depend on how fast the machine commits (0: none)
          + "\"max_records\": 0,"
          // the format of the records a captured log holds (IngestBench sets the current one), so
          // a change of format captures anew: 1 before RemoveManifestDelta.parent_indices and
          // CompactSummary.inherits_parent_extra (2026-10-29), 2 before snapshot ids implied and
          // manifests named by UUID and number, 4 before a compaction's copies of the records
          // that beat it were captured once (IngestBench.CAPTURE_FORMAT)
          + "\"capture_format\": 1"
          + "}";

  /**
   * Keys added after the first campaign (p5, 2026-10-27), with the value the runs that recorded no
   * such key ran (race_min_wait_ms: p6's, the catalog's default then; race_basis: fixed, the only
   * basis before 2026-11-13; expiry_merge: false, as no expiry merged before 2026-11-17, errata
   * D17's fix; snapshot_block and snapshot_window: the catalog's defaults since 2026-11-06, which
   * every capture in format 4 ran (runs before 2026-11-06 paged no snapshots, and hash alike, as
   * they did before these keys); max_records: none; snapshot_paging: the ingest benchmark's
   * log's, its only paging before 2026-12-08; generator: the log generator's turns, its only way
   * before 2026-12-09; expire_every_unit and sim_*: its expiries by entries and ids by the system
   * clock, before 2026-12-09): one at that value is left
   * out of the hash, so a configuration keeps the hash its earlier runs recorded. Every driver of
   * this package's configurations hashes with them.
   */
  static final Map<String, String> LATER_KEYS =
      Map.ofEntries(Map.entry("expire_older_than_s", "0"), Map.entry("race_min_wait_ms", "20"),
          Map.entry("expire_retry_num", "-1"), Map.entry("capture_log", "false"),
          Map.entry("capture_format", "1"), Map.entry("txn_isolation", "serializable"),
          Map.entry("generate", ""), Map.entry("race_basis", "fixed"),
          Map.entry("expiry_merge", "false"), Map.entry("snapshot_block", "256"),
          Map.entry("snapshot_window", "1024"), Map.entry("max_records", "0"),
          Map.entry("snapshot_paging", "log"), Map.entry("generator", "turns"),
          Map.entry("expire_every_unit", "entries"), Map.entry("sim_rate", "0"),
          Map.entry("sim_rate_per", "trace"), Map.entry("sim_arrivals", "poisson"),
          Map.entry("sim_lateness_p50_ms", "0"), Map.entry("sim_lateness_p99_ms", "0"),
          Map.entry("sim_clocks", "1"), Map.entry("sim_clock_skew_ms", "0"),
          Map.entry("sim_start_ms", "1767225600000"), Map.entry("compact_at", ""),
          Map.entry("rewrite", ""));

  private final BenchConfig config;
  private final Path dir;
  private final InMemoryAtomicFileIO store;
  private final LatencyFileIO io;
  private final AtomicBoolean measuring = new AtomicBoolean(false);
  private final AtomicBoolean stopping = new AtomicBoolean(false);
  private final AtomicLong opIds = new AtomicLong();
  private final Workload workload;
  private long startNanos;
  private BufferedWriter ops;
  // With capture_log: the checkpoint the catalog object was created with, and every record its
  // writes landed after it, in the order they landed
  private byte[] firstCheckpoint = null;
  private final Capture captured = new Capture();
  // captured's size, for the run's thread to read (max_records)
  private final AtomicLong capturedRecords = new AtomicLong();

  ContentionRun(BenchConfig config, Path dir) {
    this.config = config;
    this.dir = dir;
    StoreProfile profile = StoreProfile.named(config.string("store"));
    this.store = new InMemoryAtomicFileIO(profile.supportsAppend);
    store.setReadsRecordVersion(profile.readsRecordVersion);
    store.recordHistory(false);
    if (config.bool("capture_log")) {
      store.onWrite(this::capture);
    }
    this.io =
        new LatencyFileIO(store, profile, CATALOG, config.number("time_scale"),
            config.longValue("seed") * 7919 + config.integer("repetition"));
    this.workload = new Workload(config);
  }

  /** The catalog properties of every client. */
  private Map<String, String> catalogProperties() {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE);
    String mode = config.string("mode");
    props.put("fileio.catalog.inline", String.valueOf(!mode.equals("pointer")));
    props.put("fileio.catalog.inline.manifests", String.valueOf(mode.equals("ml")));
    props.put("fileio.catalog.max.append.count", config.string("max_append_count"));
    props.put("fileio.catalog.max.append.size", config.string("max_append_size"));
    props.put("fileio.catalog.conflict.encoding", config.string("encoding"));
    props.put("fileio.catalog.race.retry.min-wait-ms", config.string("race_min_wait_ms"));
    props.put(LogCatalogProperties.RACE_BASIS, config.string("race_basis"));
    props.put(LogCatalogProperties.EXPIRY_MERGE, config.string("expiry_merge"));
    // Every client's, as the encoding: the first commit (the admin's) fixes the catalog's paging
    props.put(LogCatalogProperties.SNAPSHOT_BLOCK, config.string("snapshot_block"));
    props.put(LogCatalogProperties.SNAPSHOT_WINDOW, config.string("snapshot_window"));
    String prefix = CatalogProperties.TABLE_DEFAULT_PREFIX;
    props.put(prefix + TableProperties.COMMIT_NUM_RETRIES, config.string("retry_num"));
    props.put(prefix + TableProperties.COMMIT_MIN_RETRY_WAIT_MS, config.string("retry_min_wait_ms"));
    props.put(prefix + TableProperties.COMMIT_MAX_RETRY_WAIT_MS, config.string("retry_max_wait_ms"));
    props.put(prefix + TableProperties.FORMAT_VERSION, config.string("format_version"));
    return props;
  }

  private FileIOCatalog client(String name) {
    return client(name, catalogProperties());
  }

  private FileIOCatalog client(String name, Map<String, String> properties) {
    FileIOCatalog catalog = new FileIOCatalog(name, CATALOG, io, new HashMap<>());
    catalog.initialize(name, properties);
    return catalog;
  }

  /** Keeps the records a write to the catalog object landed (capture_log), under the store's lock. */
  private void capture(String location, AtomicOutputFile.Strategy strategy, byte[] data) {
    if (!location.equals(CATALOG)) {
      return;
    }
    List<byte[]> records;
    if (strategy == AtomicOutputFile.Strategy.APPEND) {
      try {
        records = List.of(ProtoWire.readLengthDelimitedBytes(new ByteArrayInputStream(data)));
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
    } else {
      LogView view = AtomicFileLog.decode(data);
      if (firstCheckpoint == null) {
        firstCheckpoint = view.checkpoint().orElseThrow();
      }
      records = view.records();
    }
    captured.landed(strategy != AtomicOutputFile.Strategy.APPEND, records);
    capturedRecords.set(captured.records().size());
  }

  /**
   * The records the catalog object's writes landed after its first checkpoint, each once, in the
   * order they landed. A replace's checkpoint is the replay of the records before it (I11), so of a
   * replace only its records are kept, and of those only the ones the log did not hold already: a
   * compaction sent again after it lost to appends carries the records that beat it in front of its
   * own, as they were written, and those landed (and were kept) as the appends they were. An
   * append is kept whatever it holds: a copy it lands (a resend of a write whose outcome was
   * unknown) is in the log, and replay skips it there.
   */
  static final class Capture {
    private final List<byte[]> records = new ArrayList<>();
    private long bytes = 0;
    private long copies = 0;

    /** Keeps the records a write landed: an append's record, or a replace's records. */
    void landed(boolean replace, List<byte[]> written) {
      int copied = replace ? copiedTail(written) : 0;
      copies += copied;
      for (byte[] record : written.subList(copied, written.size())) {
        records.add(record);
        bytes += record.length;
      }
    }

    /**
     * The number of a replace's first records that are the log's last, byte for byte: the records
     * a compaction sent again copied in front of its own (the appends that beat it, which are the
     * log's tail where it lands, as it is conditioned on the version they made).
     */
    private int copiedTail(List<byte[]> written) {
      for (int k = Math.min(written.size(), records.size()); k > 0; k--) {
        int from = records.size() - k;
        boolean same = true;
        for (int i = 0; i < k && same; i++) {
          same = Arrays.equals(written.get(i), records.get(from + i));
        }
        if (same) {
          return k;
        }
      }
      return 0;
    }

    List<byte[]> records() {
      return records;
    }

    long bytes() {
      return bytes;
    }

    /** The records replaces copied from the log's tail, which {@link #records} holds once. */
    long copies() {
      return copies;
    }
  }

  /** Whether the captured log holds the records the run stops at ({@code max_records}). */
  private boolean capturedEnough() {
    long max = config.longValue("max_records");
    return max > 0 && config.bool("capture_log") && capturedRecords.get() >= max;
  }

  private static TableIdentifier table(int t) {
    return TableIdentifier.of("ns", "t" + t);
  }

  /** Runs, writes ops.jsonl and samples.jsonl into the run's directory; returns the summary. */
  Map<String, Object> run() throws Exception {
    Files.createDirectories(dir);
    setUp();
    ops = Files.newBufferedWriter(dir.resolve("ops.jsonl"), StandardCharsets.UTF_8);
    List<Thread> threads = new ArrayList<>();
    startNanos = System.nanoTime();
    long warmupNanos = TimeUnit.SECONDS.toNanos(config.integer("warmup_s"));
    long endNanos = startNanos + warmupNanos + TimeUnit.SECONDS.toNanos(config.integer("duration_s"));

    Thread sampler = new Thread(() -> sample(endNanos), "sampler");
    sampler.start();
    if (config.integer("expire_every_s") > 0) {
      Thread maintenance = new Thread(() -> maintain(endNanos), "maintenance");
      maintenance.start();
      threads.add(maintenance);
    }
    if (config.number("arrival_rate") > 0) {
      threads.addAll(openLoad(endNanos));
    } else {
      for (int w = 0; w < config.integer("writers"); w++) {
        int writer = w;
        Thread thread = new Thread(() -> closedWriter(writer, endNanos), "writer-" + w);
        thread.start();
        threads.add(thread);
      }
    }
    LockSupport.parkNanos(warmupNanos);
    measuring.set(true);
    Requests requestsAtStart = Requests.total();
    long cpuAtStart = processCpuNanos();
    while (System.nanoTime() < endNanos && !capturedEnough()) {
      LockSupport.parkNanos(Math.min(endNanos - System.nanoTime(), 100_000_000L));
    }
    stopping.set(true);
    Requests requestsMeasured = Requests.total().minus(requestsAtStart);
    long cpuMeasured = processCpuNanos() - cpuAtStart;
    long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(config.integer("drain_s"));
    int stragglers = 0;
    for (Thread thread : threads) {
      long left = drainDeadline - System.nanoTime();
      thread.join(Math.max(1, TimeUnit.NANOSECONDS.toMillis(left)));
      if (thread.isAlive()) {
        stragglers++;
        thread.interrupt();
      }
    }
    sampler.join();
    synchronized (this) {
      ops.close();
    }
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("stragglers", stragglers);
    if (config.bool("capture_log")) {
      // The log as one catalog object that was never compacted: the first checkpoint and every
      // record after it
      store.onWrite(null);
      Files.write(dir.resolve("log.bin"),
          AtomicFileLog.encode(0L, firstCheckpoint, captured.records()));
      summary.put("captured_records", captured.records().size());
      summary.put("captured_record_bytes", captured.bytes());
      // records compactions sent again copied from the log, captured once
      summary.put("captured_copies", captured.copies());
      if (config.longValue("max_records") > 0) {
        // else duration_s ended it first
        summary.put("reached_max_records", capturedEnough());
      }
    }
    summary.put("catalog_bytes", catalogBytes().length);
    // every thread's requests and the process's CPU over the measured duration
    summary.put("requests", requestsMeasured.fields());
    summary.put("process_cpu_s", cpuMeasured / 1e9);
    return summary;
  }

  private static long processCpuNanos() {
    java.lang.management.OperatingSystemMXBean os =
        java.lang.management.ManagementFactory.getOperatingSystemMXBean();
    return os instanceof com.sun.management.OperatingSystemMXBean
        ? ((com.sun.management.OperatingSystemMXBean) os).getProcessCpuTime()
        : -1L;
  }

  private void setUp() {
    FileIOCatalog admin = client("admin");
    admin.createNamespace(Namespace.of("ns"));
    for (int t = 0; t < config.integer("tables"); t++) {
      Table table =
          admin.buildTable(table(t), Operations.SCHEMA).withPartitionSpec(Operations.SPEC)
              .withProperties(config.stringMap("table_properties"))
              .create();
      for (int i = 0; i < config.integer("preload_commits"); i++) {
        table.newFastAppend()
            .appendFile(Operations.newFile(table, i % config.integer("partitions"), 100))
            .commit();
      }
      if (config.mix().getOrDefault("wap", 0.0) > 0) {
        int branches = Math.max(config.integer("writers"), config.integer("max_inflight"));
        for (int b = 0; b < branches; b++) {
          table.manageSnapshots().createBranch("wap-" + b).commit();
        }
      }
    }
  }

  private byte[] catalogBytes() {
    try (SeekableInputStream in = store.newInputFile(CATALOG).newStream()) {
      return in.readAllBytes();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // ============================================================
  // Load
  // ============================================================

  private void closedWriter(int writer, long endNanos) {
    FileIOCatalog catalog = client("w" + writer);
    SplittableRandom random = new SplittableRandom(seed(writer));
    double think = config.number("think_ms");
    while (!stopping.get() && System.nanoTime() < endNanos) {
      operate(catalog, writer, random, System.nanoTime());
      if (think > 0 && !stopping.get()) {
        LockSupport.parkNanos((long) (Workload.exponential(random, think) * 1e6));
      }
    }
  }

  private List<Thread> openLoad(long endNanos) {
    int slots = config.integer("max_inflight");
    BlockingQueue<Long> arrivals = new ArrayBlockingQueue<>(100_000);
    List<Thread> threads = new ArrayList<>();
    for (int w = 0; w < slots; w++) {
      int writer = w;
      Thread thread =
          new Thread(
              () -> {
                FileIOCatalog catalog = client("w" + writer);
                SplittableRandom random = new SplittableRandom(seed(writer));
                try {
                  while (true) {
                    Long arrived = arrivals.poll(100, TimeUnit.MILLISECONDS);
                    if (arrived == null) {
                      if (stopping.get()) {
                        return;
                      }
                      continue;
                    }
                    if (arrived < 0) {
                      return;
                    }
                    operate(catalog, writer, random, arrived);
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              },
              "writer-" + w);
      thread.start();
      threads.add(thread);
    }
    Thread arrival =
        new Thread(
            () -> {
              SplittableRandom random = new SplittableRandom(seed(-1));
              double meanMs = 1000.0 / config.number("arrival_rate");
              boolean lognormal = config.string("arrival_dist").equals("lognormal");
              double sigma = config.number("arrival_sigma");
              long next = System.nanoTime();
              while (next < endNanos && !stopping.get()) {
                double gapMs =
                    lognormal
                        ? meanMs * Math.exp(sigma * Workload.gaussian(random))
                        : Workload.exponential(random, meanMs);
                next += (long) (gapMs * 1e6);
                LockSupport.parkNanos(Math.max(0, next - System.nanoTime()));
                if (!arrivals.offer(next)) {
                  record(dropped(next));
                }
              }
              for (int w = 0; w < slots; w++) {
                arrivals.offer(-1L);
              }
            },
            "arrivals");
    arrival.start();
    threads.add(arrival);
    return threads;
  }

  private long seed(int writer) {
    return config.longValue("seed") * 1_000_003L + config.integer("repetition") * 7_919L + writer;
  }

  // ============================================================
  // Operations
  // ============================================================

  private void operate(FileIOCatalog catalog, int writer, SplittableRandom random, long arrived) {
    String kind = workload.pick(random);
    Map<Integer, List<Integer>> partitions = workload.targets(random, kind);
    com.fasterxml.jackson.databind.JsonNode byKind = config.node().get("runtime_ms").get(kind);
    double median = byKind != null ? byKind.asDouble() : config.number("runtime_median_ms");
    double runtimeMs =
        median > 0
            ? median * Math.exp(config.number("runtime_sigma") * Workload.gaussian(random))
            : 0;
    run(catalog, kind, partitions, runtimeMs, writer, random, arrived);
  }

  private void run(
      FileIOCatalog catalog, String kind, Map<Integer, List<Integer>> tablePartitions,
      double runtimeMs, int writer, SplittableRandom random, long arrived) {
    List<Integer> tables = new ArrayList<>(tablePartitions.keySet());
    int tableIndex = tables.get(0);
    List<Integer> partitions = tablePartitions.get(tableIndex);
    boolean measured = measuring.get() && !stopping.get();
    CatalogLog.CommitCounts counts = ContentionAccess.counts(catalog);
    long committed0 = counts.committed();
    long conflicts0 = counts.conflicts();
    long rejected0 = counts.rejected();
    long unknown0 = counts.unknown();
    Map<String, Long> reasons0 = counts.conflictReasons();
    Map<String, Long> txnFailures = new TreeMap<>();
    Requests requests0 = Requests.mine().copy();
    long cpu0 = CPU.getCurrentThreadCpuTime();
    long started = System.nanoTime();
    long[] commitStart = {started};
    Runnable runtime =
        () -> {
          if (runtimeMs > 0) {
            LockSupport.parkNanos((long) (runtimeMs * 1e6));
          }
          commitStart[0] = System.nanoTime();
        };
    String outcome = "committed";
    String error = null;
    try {
      Operations.Skip skip;
      Table table = kind.equals("catalog_txn") ? null : catalog.loadTable(table(tableIndex));
      switch (kind) {
        case "fast_append":
          skip = Operations.fastAppend(table, partitions, config.integer("files_per_partition"),
              false, null, ignored -> runtime.run());
          break;
        case "merge_append":
          skip = Operations.fastAppend(table, partitions, config.integer("files_per_partition"),
              true, null, ignored -> runtime.run());
          break;
        case "wap":
          skip = Operations.fastAppend(table, partitions, config.integer("files_per_partition"),
              false, "wap-" + writer, ignored -> runtime.run());
          break;
        case "validated_overwrite":
          skip = Operations.validatedOverwrite(table, partitions,
              config.integer("files_per_partition"), ignored -> runtime.run());
          break;
        case "compaction":
          skip = Operations.compaction(table, partitions.get(0), ignored -> runtime.run());
          break;
        case "property":
          skip = Operations.property(table, partitions.get(0) % 8, ignored -> runtime.run());
          break;
        case "schema":
          skip = Operations.schema(table, ignored -> runtime.run());
          break;
        case "catalog_txn":
          List<TableIdentifier> ids = new ArrayList<>();
          Map<TableIdentifier, List<Integer>> byId = new HashMap<>();
          for (int t : tables) {
            ids.add(table(t));
            byId.put(table(t), tablePartitions.get(t));
          }
          skip = Operations.catalogTransaction(CatalogTxns.of(catalog), ids, byId::get,
              config.integer("files_per_partition"), config.bool("txn_merge"),
              config.string("txn_isolation"),
              new Operations.Retry(config.integer("retry_num"),
                  config.longValue("retry_min_wait_ms"), config.longValue("retry_max_wait_ms")),
              random, failedAttempt(counts, txnFailures), ignored -> runtime.run());
          break;
        default:
          throw new IllegalArgumentException("Unknown operation: " + kind);
      }
      if (skip == Operations.Skip.NOTHING_TO_DO) {
        outcome = "nothing_to_do";
      }
    } catch (ValidationException e) {
      outcome = "validation_failed";
      error = e.getMessage();
    } catch (CommitStateUnknownException e) {
      outcome = "unknown";
      error = e.getMessage();
    } catch (CommitFailedException e) {
      outcome = "retries_exhausted";
      error = e.getMessage();
    } catch (RuntimeException e) {
      outcome = "error";
      error = e.toString();
    }
    long ended = System.nanoTime();
    long cpu = CPU.getCurrentThreadCpuTime() - cpu0;
    Map<String, Object> op = new LinkedHashMap<>();
    op.put("op_id", opIds.incrementAndGet());
    op.put("writer", writer);
    op.put("kind", kind);
    op.put("table", tableIndex);
    op.put("partitions", partitions);
    if (kind.equals("catalog_txn")) {
      op.put("tables", tables);
    }
    op.put("measured", measured);
    op.put("arrived_ms", (arrived - startNanos) / 1e6);
    op.put("started_ms", (started - startNanos) / 1e6);
    op.put("ended_ms", (ended - startNanos) / 1e6);
    op.put("queue_ms", (started - arrived) / 1e6);
    op.put("runtime_ms", (commitStart[0] - started) / 1e6);
    op.put("commit_ms", (ended - commitStart[0]) / 1e6);
    op.put("latency_ms", (ended - arrived) / 1e6);
    op.put("outcome", outcome);
    op.put("catalog_commits", counts.committed() - committed0);
    op.put("conflicts", counts.conflicts() - conflicts0);
    op.put("rejected", counts.rejected() - rejected0);
    op.put("unknown", counts.unknown() - unknown0);
    op.put("attempts",
        counts.committed() - committed0 + counts.conflicts() - conflicts0
            + counts.rejected() - rejected0 + counts.unknown() - unknown0);
    op.put("conflict_reasons", since(reasons0, counts.conflictReasons()));
    if (kind.equals("catalog_txn")) {
      op.put("txn_failures", txnFailures);
    }
    op.put("cpu_ms", cpu / 1e6);
    op.putAll(Requests.mine().minus(requests0).fields());
    if (error != null) {
      op.put("error", error.length() > 300 ? error.substring(0, 300) : error);
    }
    record(op);
  }

  private Map<String, Object> dropped(long arrived) {
    Map<String, Object> op = new LinkedHashMap<>();
    op.put("op_id", opIds.incrementAndGet());
    op.put("kind", "arrival");
    op.put("measured", measuring.get() && !stopping.get());
    op.put("arrived_ms", (arrived - startNanos) / 1e6);
    op.put("outcome", "dropped");
    return op;
  }

  private synchronized void record(Map<String, Object> op) {
    try {
      ops.write(BenchConfig.MAPPER.writeValueAsString(op));
      ops.newLine();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void maintain(long endNanos) {
    Map<String, String> props = catalogProperties();
    if (config.integer("expire_retry_num") >= 0) {
      props.put(CatalogProperties.TABLE_DEFAULT_PREFIX + TableProperties.COMMIT_NUM_RETRIES,
          config.string("expire_retry_num"));
    }
    FileIOCatalog catalog = client("maintenance", props);
    long every = TimeUnit.SECONDS.toNanos(config.integer("expire_every_s"));
    long next = System.nanoTime() + every;
    while (!stopping.get() && next < endNanos) {
      LockSupport.parkNanos(Math.max(0, next - System.nanoTime()));
      next += every;
      for (int t = 0; t < config.integer("tables"); t++) {
        expire(catalog, t);
      }
    }
  }

  private void expire(FileIOCatalog catalog, int tableIndex) {
    boolean measured = measuring.get() && !stopping.get();
    CatalogLog.CommitCounts counts = ContentionAccess.counts(catalog);
    long conflicts0 = counts.conflicts();
    long committed0 = counts.committed();
    Map<String, Long> reasons0 = counts.conflictReasons();
    long started = System.nanoTime();
    String outcome = "committed";
    String error = null;
    try {
      catalog.loadTable(table(tableIndex)).expireSnapshots()
          .retainLast(config.integer("expire_retain"))
          .expireOlderThan(
              System.currentTimeMillis() - 1000L * config.integer("expire_older_than_s"))
          .cleanExpiredFiles(false)
          .commit();
    } catch (RuntimeException e) {
      outcome = e instanceof CommitFailedException ? "retries_exhausted" : "error";
      error = e.toString();
    }
    long ended = System.nanoTime();
    Map<String, Object> op = new LinkedHashMap<>();
    op.put("op_id", opIds.incrementAndGet());
    op.put("writer", -1);
    op.put("kind", "expire");
    op.put("table", tableIndex);
    op.put("measured", measured);
    op.put("arrived_ms", (started - startNanos) / 1e6);
    op.put("started_ms", (started - startNanos) / 1e6);
    op.put("ended_ms", (ended - startNanos) / 1e6);
    op.put("latency_ms", (ended - started) / 1e6);
    op.put("outcome", outcome);
    op.put("catalog_commits", counts.committed() - committed0);
    op.put("conflicts", counts.conflicts() - conflicts0);
    op.put("conflict_reasons", since(reasons0, counts.conflictReasons()));
    if (error != null) {
      op.put("error", error.length() > 300 ? error.substring(0, 300) : error);
    }
    record(op);
  }

  /** The conflicts by reason from {@code before} to {@code after}, a catalog's counts. */
  static Map<String, Long> since(Map<String, Long> before, Map<String, Long> after) {
    Map<String, Long> since = new TreeMap<>();
    after.forEach((reason, count) -> {
      long more = count - before.getOrDefault(reason, 0L);
      if (more > 0) {
        since.put(reason, more);
      }
    });
    return since;
  }

  /**
   * Counts into {@code failures} why each attempt of a catalog transaction failed: its record
   * conflicted where it landed (the reason is the op's {@code conflict_reasons}), or a check before
   * the catalog wrote it failed: a table the transaction read changed (also a conflict, by its
   * reason, {@code read: ...}), or the commits' requirements; or, in a log generator's oracle trace
   * ({@link LogTrace}), its entry was refused as one that would not apply.
   */
  static java.util.function.Consumer<RuntimeException> failedAttempt(
      CatalogLog.CommitCounts counts, Map<String, Long> failures) {
    long[] conflicts = {counts.conflicts()};
    return e -> {
      long now = counts.conflicts();
      String cause;
      String message = String.valueOf(e.getMessage());
      if (message.contains("changed since the transaction read it")) {
        // the read check, before any record: a conflict too, by its reason (read: ...)
        cause = "read: a table it read changed";
      } else if (now > conflicts[0]) {
        cause = "catalog: its record conflicted";
      } else {
        if (message.contains(LogTrace.REFUSED)) {
          cause = "oracle: its entry would not apply where it landed";
        } else if (message.startsWith("Requirement failed")) {
          cause = "requirement: " + normalized(message);
        } else {
          cause = e.getClass().getSimpleName() + ": " + normalized(message);
        }
      }
      conflicts[0] = now;
      failures.merge(cause, 1L, Long::sum);
    };
  }

  /** {@code message} without its ids and names, so that causes count together. */
  private static String normalized(String message) {
    String text = message.replaceAll("'[^']*'", "'…'").replaceAll("[0-9]+", "#");
    int expected = text.indexOf(": expected");
    if (expected > 0) {
      text = text.substring(0, expected);
    }
    return text.length() > 120 ? text.substring(0, 120) : text;
  }

  /** Samples the catalog object (size, records since its checkpoint) until the run ends. */
  private void sample(long endNanos) {
    long every = TimeUnit.MILLISECONDS.toNanos(config.integer("sample_every_ms"));
    try (BufferedWriter out =
        Files.newBufferedWriter(dir.resolve("samples.jsonl"), StandardCharsets.UTF_8)) {
      while (System.nanoTime() < endNanos && !stopping.get()) {
        LockSupport.parkNanos(every);
        byte[] bytes = catalogBytes();
        Map<String, Object> sample = new LinkedHashMap<>();
        sample.put("t_ms", (System.nanoTime() - startNanos) / 1e6);
        sample.put("measured", measuring.get());
        sample.put("catalog_bytes", bytes.length);
        sample.put("checkpoint_bytes", ContentionAccess.checkpointBytes(bytes));
        sample.put("records", ContentionAccess.records(bytes));
        sample.put("objects", store.size());
        Runtime rt = Runtime.getRuntime();
        sample.put("heap_used", rt.totalMemory() - rt.freeMemory());
        out.write(BenchConfig.MAPPER.writeValueAsString(sample));
        out.newLine();
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
