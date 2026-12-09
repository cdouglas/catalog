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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CatalogLog;
import org.apache.iceberg.io.ContentionAccess;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.apache.iceberg.io.LogCatalog;
import org.apache.iceberg.io.LogCatalogProperties;
import org.intentlog.Capabilities;
import org.intentlog.CommittedSet;
import org.intentlog.Intention;
import org.intentlog.LogNotSentException;
import org.intentlog.LogTail;
import org.intentlog.LogView;
import org.intentlog.Receipt;
import org.intentlog.Replay;
import org.intentlog.Replica;
import org.intentlog.SharedLog;
import org.intentlog.StateMachine;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.memory.InMemorySharedLog;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.UuidV7;

/**
 * The log benchmark's generator: the entries writers' commits insert in the catalog's log, made
 * with no storage and no clock, so that the log's contents depend on the workload, the encoding
 * and a seed alone. What it measures is the log, not the storage under it (a catalog benchmark
 * measures that).
 *
 * <p>Writers are threads, each a {@link LogCatalog} of its own over one {@link InMemorySharedLog},
 * whose appends land unconditionally. They take turns as a {@link Scheduler} picks them, one at a
 * time, at each read and append of the log and at a job's work. An entry is stale by the entries
 * other writers landed between its writer's read of the log and its append (its window): the more
 * writers in flight ({@code writers}), the longer a job works between its read of a table and its
 * commit ({@code runtime_steps}), and the longer a commit takes from its read to its append
 * ({@code commit_steps}), the wider. Replay judges each entry where it lands: a rejected entry
 * stays in the log, and Iceberg's retry (or a catalog transaction's job) adds another.
 *
 * <p>With {@code oracle}, an entry lands only if it applies where it lands: the generator judges
 * it on the log's tail first and refuses it otherwise, before it is sent, and Iceberg's retry
 * restages it on a fresh read, still stale by the window it then waits. The oracle trace holds
 * only entries that apply, each judged by the encoding as the contended trace's are; ingested, its
 * rate bounds the encoding's goodput.
 *
 * <p>Writes log.bin (the checkpoint after setup and every entry after it, as a catalog object
 * that was never compacted: what {@link IngestRun} reads) and ops.jsonl (an operation per row:
 * its entries, their windows, its conflicts by reason, its refusals), and returns the summary.
 */
final class LogTrace {

  /** What a refused append's failure says, ahead of the reason its entry would not apply. */
  static final String REFUSED = "refused by the oracle: ";

  static final String DEFAULTS =
      "{"
          + "\"label\": \"trace\","
          + "\"repetition\": 0,"
          + "\"seed\": 1,"
          // the catalog: its conflict encoding, and inline TM+ML (ml), TM (tm) or pointer tables
          + "\"encoding\": \"manifest-window\","
          + "\"mode\": \"ml\","
          // snapshot paging (fileio.catalog.snapshot.block, .window), as the contention driver's:
          // fixed by the catalog's first record; block 0 pages nothing. The defaults are the
          // catalog's, which every trace before these keys ran (ContentionRun.LATER_KEYS)
          + "\"snapshot_block\": 256,"
          + "\"snapshot_window\": 1024,"
          // the tables, as the contention driver's
          + "\"tables\": 16,"
          + "\"table_dist\": \"uniform\","
          + "\"table_zipf_alpha\": 1.5,"
          + "\"table_properties\": {},"
          + "\"partitions\": 32,"
          + "\"format_version\": 2,"
          + "\"preload_commits\": 50,"
          // writers in flight, each running one operation after another
          + "\"writers\": 16,"
          // the trace: entries landed after setup, and a bound on the scheduler's steps
          + "\"entries\": 20000,"
          + "\"max_steps\": 10000000,"
          // only entries that apply where they land are appended (the oracle trace)
          + "\"oracle\": false,"
          // how the entries are made: turns (writers taking the scheduler's turns, the tail judging
          // each append) or single (one writer on one thread staging each commit on the state it
          // holds, the log's tail, so every entry applies: an oracle trace of one writer, writers 1
          // and oracle true; no scheduler, no tail, and one replay of the whole trace at the end
          // must reach the writer's state)
          + "\"generator\": \"turns\","
          // the operations, as the contention driver's
          + "\"mix\": {\"fast_append\": 1.0},"
          + "\"partitions_per_txn\": 1,"
          + "\"partition_dist\": \"uniform\","
          + "\"zipf_alpha\": 1.5,"
          + "\"txn_tables\": 2,"
          + "\"txn_tables_dist\": \"fixed\","
          + "\"txn_tables_max\": 8,"
          + "\"txn_merge\": false,"
          + "\"txn_isolation\": \"serializable\","
          + "\"files_per_partition\": 1,"
          // a job's work between its read of a table and its commit, in the scheduler's steps
          // (logical time), by kind; and a commit's steps between its read and its append
          + "\"runtime_steps\": {},"
          + "\"commit_steps\": 0,"
          // Iceberg's commit retries, with no waits: the log has no clock
          + "\"retry_num\": 4,"
          // maintenance: every expire_every (0: never) of expire_every_unit, each table's snapshots
          // older than expire_older_than_s (0: any age) but the last expire_retain expire, with
          // expire_retry_num retries. Units: entries (the trace's entries, every table at once, the
          // only unit before 2026-12-09), commits (a table's own commits, that table) or sim_s
          // (seconds of the simulated clock, each table on its own phase, drawn in the first
          // period). All but entries, and an age, are the single writer's, an age and sim_s on the
          // simulated clock
          + "\"expire_every\": 0,"
          + "\"expire_every_unit\": \"entries\","
          + "\"expire_retain\": 50,"
          + "\"expire_older_than_s\": 0,"
          + "\"expire_retry_num\": 4,"
          // the single writer's simulated clock, which its ids' times are drawn from as the ingest
          // benchmark draws them (IngestRun.Ids): records land at sim_rate a simulated second (0:
          // no simulated clock, ids from the system clock as before), per trace or per table
          // (sim_rate_per: trace or table, the trace's rate then sim_rate x tables), evenly or as a
          // Poisson process (sim_arrivals: uniform or poisson), and an id's time is its landing
          // less a lognormal lateness (sim_lateness_p50_ms, sim_lateness_p99_ms; 0: none) plus the
          // offset of one of sim_clocks writers' clocks (a normal of standard deviation
          // sim_clock_skew_ms), from sim_start_ms (the setup's commits just before it). Ingest
          // such a trace at rate 0, its ids as drawn
          + "\"sim_rate\": 0,"
          + "\"sim_rate_per\": \"trace\","
          + "\"sim_arrivals\": \"poisson\","
          + "\"sim_lateness_p50_ms\": 0,"
          + "\"sim_lateness_p99_ms\": 0,"
          + "\"sim_clocks\": 1,"
          + "\"sim_clock_skew_ms\": 0,"
          + "\"sim_start_ms\": 1767225600000,"
          // a rewrite of the trace this configuration less the key generates (TraceRewrite):
          // strip-expiries, the trace without its expiries, as its single writer would have written
          // it expiring nothing; none generates the trace
          + "\"rewrite\": \"\","
          // the format of the entries (IngestBench.CAPTURE_FORMAT)
          + "\"capture_format\": 1"
          + "}";

  private static final String WAREHOUSE = "mem:///warehouse";

  private final BenchConfig config;
  private final Path dir;
  private final Workload workload;
  private final InMemoryAtomicFileIO store = new InMemoryAtomicFileIO();
  private final InMemorySharedLog log = new InMemorySharedLog("catalog");
  private final Scheduler scheduler;
  private final List<byte[]> entries = new ArrayList<>();
  private final long target;
  private final long maxSteps;
  private Tail<?, ?, ?> tail;
  private BufferedWriter ops;
  // the single writer's simulated clock, or null (the system's)
  private SimClock sim;
  private long opIds = 0;

  LogTrace(BenchConfig config, Path dir) {
    this.config = config;
    this.dir = dir;
    this.workload = new Workload(config);
    this.scheduler = new Scheduler(seed(-1));
    this.target = config.longValue("entries");
    this.maxSteps = config.longValue("max_steps");
    store.recordHistory(false);
  }

  private long seed(int writer) {
    return config.longValue("seed") * 1_000_003L + config.integer("repetition") * 7_919L + writer;
  }

  private static TableIdentifier table(int t) {
    return TableIdentifier.of("ns", "t" + t);
  }

  /** The catalog properties of every client; {@code retries} of each table commit. */
  private Map<String, String> catalogProperties(int retries) {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE);
    String mode = config.string("mode");
    props.put("fileio.catalog.inline", String.valueOf(!mode.equals("pointer")));
    props.put("fileio.catalog.inline.manifests", String.valueOf(mode.equals("ml")));
    // never compacted: the trace is every entry, and the ingest benchmark models compaction
    props.put(LogCatalogProperties.MAX_APPEND_COUNT, String.valueOf(Integer.MAX_VALUE));
    props.put(LogCatalogProperties.MAX_APPEND_SIZE, String.valueOf(Long.MAX_VALUE));
    props.put(LogCatalogProperties.CONFLICT_ENCODING, config.string("encoding"));
    // Every client's, as the encoding: the first record (the admin's) fixes the catalog's paging
    props.put(LogCatalogProperties.SNAPSHOT_BLOCK, config.string("snapshot_block"));
    props.put(LogCatalogProperties.SNAPSHOT_WINDOW, config.string("snapshot_window"));
    props.put(LogCatalogProperties.RACE_MIN_WAIT_MS, "0");
    props.put(LogCatalogProperties.THROTTLE_MIN_WAIT_MS, "0");
    String prefix = CatalogProperties.TABLE_DEFAULT_PREFIX;
    props.put(prefix + TableProperties.COMMIT_NUM_RETRIES, String.valueOf(retries));
    props.put(prefix + TableProperties.COMMIT_MIN_RETRY_WAIT_MS, "0");
    props.put(prefix + TableProperties.COMMIT_MAX_RETRY_WAIT_MS, "0");
    props.put(prefix + TableProperties.FORMAT_VERSION, config.string("format_version"));
    return props;
  }

  private LogCatalog client(String name, SharedLog sharedLog, int retries) {
    return client(name, sharedLog, retries, null);
  }

  /** A client minting its ids from {@code clockMs} (null: the system clock). */
  private LogCatalog client(String name, SharedLog sharedLog, int retries, LongSupplier clockMs) {
    LogCatalog catalog = new LogCatalog(name, sharedLog, store, new HashMap<>());
    if (clockMs != null) {
      ContentionAccess.clocked(catalog, clockMs);
    }
    catalog.initialize(name, catalogProperties(retries));
    return catalog;
  }

  /** Generates the trace; writes log.bin and ops.jsonl; returns the summary. */
  Map<String, Object> run() throws Exception {
    if (!config.string("rewrite").isEmpty()) {
      throw new IllegalArgumentException("a rewrite (" + config.string("rewrite") + ") is made from"
          + " the trace it rewrites (IngestBench, TraceRewrite), not generated");
    }
    String generator = config.string("generator");
    if (generator.equals("single")) {
      return runSingle();
    } else if (!generator.equals("turns")) {
      throw new IllegalArgumentException("generator is turns or single, not " + generator);
    }
    if (config.number("sim_rate") != 0 || config.number("expire_older_than_s") != 0
        || !config.string("expire_every_unit").equals("entries")) {
      throw new IllegalArgumentException("A simulated clock, an expiry by age and expiries by"
          + " commits or simulated seconds are generator single's");
    }
    Files.createDirectories(dir);
    long started = System.nanoTime();
    byte[] checkpoint = setUp();
    ops = Files.newBufferedWriter(dir.resolve("ops.jsonl"), StandardCharsets.UTF_8);
    List<Thread> threads = new ArrayList<>();
    int writers = config.integer("writers");
    for (int w = 0; w < writers; w++) {
      int id = w;
      threads.add(participant(id, () -> write(id)));
    }
    if (config.integer("expire_every") > 0) {
      threads.add(participant(writers, () -> maintain(writers)));
    }
    threads.forEach(Thread::start);
    try {
      scheduler.run();
    } finally {
      for (Thread thread : threads) {
        thread.join();
      }
      ops.close();
    }
    // incarnation 0: a trace's bytes depend on its configuration and seed alone
    Files.write(dir.resolve("log.bin"), AtomicFileLog.encode(0L, checkpoint, entries));

    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("entries", entries.size());
    summary.put("entry_bytes", entries.stream().mapToLong(e -> e.length).sum());
    summary.put("rejected", tail.rejected);
    summary.put("rejection_reasons", tail.rejections);
    summary.put("refused", refusals.values().stream().mapToLong(Long::longValue).sum());
    summary.put("refusal_reasons", refusals);
    summary.put("outcomes", outcomes);
    summary.put("steps", scheduler.steps());
    summary.put("mean_window", windows == 0 ? 0 : (double) windowSum / windows);
    summary.put("elapsed_s", (System.nanoTime() - started) / 1e9);
    return summary;
  }

  /**
   * Creates the namespace, the tables (with their preloaded commits and the writers' branches),
   * and returns the log's checkpoint after them, where the trace starts.
   */
  private byte[] setUp() {
    // with a simulated clock, the setup's commits are the millisecond before it starts
    LogCatalog admin = client("admin", log, config.integer("retry_num"),
        sim != null ? () -> sim.startMs - 1 : null);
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
        for (int b = 0; b < config.integer("writers"); b++) {
          table.manageSnapshots().createBranch("wap-" + b).commit();
        }
      }
    }
    this.tail = Tail.of(ContentionAccess.machine(), ContentionAccess.read(admin), seed(-1));
    return tail.checkpoint();
  }

  // ============================================================
  // The single writer (generator single)
  // ============================================================

  /**
   * One writer's oracle trace: the writer, on this thread, runs one operation after another, each
   * staged on the replica and the table versions it holds, which are the log's tail (a commit's
   * first attempt stages on its handle's table: fileio.catalog.commit.refresh auto never refreshes
   * on a log whose appends are blind), so every record it appends applies where it lands. Nothing
   * else reads the log: the writer folds its own records alone, and never compacts. Its expiries
   * ({@code expire_every}) run between its operations, on its handles; with a simulated clock
   * ({@code sim_rate}) its ids' times are drawn ({@link SimClock}) and its expiries' ages are
   * simulated ({@link SimulatedExpiry}). At the end, one replay of the whole trace (its checkpoint
   * and every entry) must reach the writer's state, byte for byte, with no entry rejected. Writes
   * log.bin, ops.jsonl and timeline.jsonl (per 1,000 entries and at the last: the seconds since
   * the generator started, the heap, and the simulated seconds and live snapshots where it keeps
   * them), and returns the summary.
   */
  private Map<String, Object> runSingle() throws Exception {
    if (config.integer("writers") != 1 || !config.bool("oracle")) {
      throw new IllegalArgumentException(
          "generator single is one writer's oracle trace: writers 1 and oracle true");
    }
    if (config.node().get("runtime_steps").size() > 0 || config.longValue("commit_steps") != 0) {
      throw new IllegalArgumentException(
          "generator single has no scheduler: runtime_steps and commit_steps are the turns'");
    }
    if (config.number("sim_rate") < 0) {
      throw new IllegalArgumentException("sim_rate is a rate, 0 for none");
    }
    if (config.number("sim_rate") > 0) {
      this.sim = SimClock.of(config, seed(-2));
    }
    Files.createDirectories(dir);
    long started = System.nanoTime();
    byte[] checkpoint = setUp();
    Operations.MANIFESTS.set(
        org.apache.iceberg.relocated.com.google.common.util.concurrent.MoreExecutors
            .newDirectExecutorService());
    LogCatalog catalog = client("w0", new Own(), config.integer("retry_num"), sim);
    Single writer = new Single(catalog);
    SplittableRandom random = new SplittableRandom(seed(0));
    long nextMark = 1000;
    long generated;
    try (BufferedWriter timeline =
        Files.newBufferedWriter(dir.resolve("timeline.jsonl"), StandardCharsets.UTF_8)) {
      ops = Files.newBufferedWriter(dir.resolve("ops.jsonl"), StandardCharsets.UTF_8);
      while (entries.size() < target) {
        String kind = workload.pick(random);
        Map<Integer, List<Integer>> targets = workload.targets(random, kind);
        writer.operate(kind, targets, random);
        while (entries.size() >= nextMark) {
          writer.mark(timeline, nextMark, started);
          nextMark += 1000;
        }
      }
      generated = System.nanoTime();
      writer.mark(timeline, entries.size(), started);
    } finally {
      if (ops != null) {
        ops.close();
      }
    }
    Files.write(dir.resolve("log.bin"), AtomicFileLog.encode(0L, checkpoint, entries));

    // One replay of the whole trace, which must reach the writer's state, every entry applied
    Map<String, Long> rejections = new TreeMap<>();
    boolean verified = replaysTo(ContentionAccess.machine(), checkpoint,
        ContentionAccess.newest(catalog).state(), rejections);
    long rejected = rejections.values().stream().mapToLong(Long::longValue).sum();
    if (!verified || rejected > 0) {
      throw new IllegalStateException("The single writer's trace replays to another state"
          + " (verified " + verified + ") or rejects entries: " + rejections);
    }

    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("entries", entries.size());
    summary.put("entry_bytes", entries.stream().mapToLong(e -> e.length).sum());
    summary.put("rejected", rejected);
    summary.put("rejection_reasons", rejections);
    summary.put("refused", 0L);
    summary.put("refusal_reasons", refusals);
    summary.put("outcomes", outcomes);
    summary.put("steps", 0L);
    summary.put("mean_window", 0);
    summary.put("verified", verified);
    summary.put("expired", writer.expired);
    if (sim != null) {
      summary.put("sim_s", (sim.nowMs() - sim.startMs) / 1e3);
    }
    summary.put("generate_s", (generated - started) / 1e9);
    summary.put("verify_s", (System.nanoTime() - generated) / 1e9);
    summary.put("elapsed_s", (System.nanoTime() - started) / 1e9);
    return summary;
  }

  /** Whether a replay of {@code checkpoint} and every entry reaches {@code held}, byte for byte. */
  private <S, B extends StateMachine.Builder<S>, I extends Intention<B>> boolean replaysTo(
      StateMachine<S, B, I> machine, byte[] checkpoint, S held, Map<String, Long> rejections) {
    S whole = Replay.replay(machine, checkpoint, entries, null,
            (id, why) -> rejections.merge(why != null ? why : "unexplained", 1L, Long::sum))
        .builder().build();
    return Arrays.equals(machine.encodeCheckpoint(whole), machine.encodeCheckpoint(held));
  }

  /**
   * The single writer: its catalog, a handle per table (loaded once; a catalog transaction's
   * tables are loaded again after it, as it commits through handles of its own), and, with
   * expiries, each live snapshot's time on the simulated clock (the landing of the commit that
   * added it; the setup's, the clock's start) and the expiries' schedule.
   */
  private final class Single {
    private final LogCatalog catalog;
    private final int tables = config.integer("tables");
    private final Map<Integer, Table> handles = new HashMap<>();
    private final long every = config.longValue("expire_every");
    private final String unit = config.string("expire_every_unit");
    private final int retain = config.integer("expire_retain");
    private final long olderThanMs = (long) (1000 * config.number("expire_older_than_s"));
    // per table, its live snapshots' simulated times (0 without a simulated clock)
    private final List<Map<Long, Long>> born = new ArrayList<>();
    // unit entries: the trace's entries at which every table next expires
    private long nextExpiry;
    // unit commits: each table's commits since its last expiry
    private final long[] commits;
    // unit sim_s: when each table next expires, on the simulated clock
    private final long[] due;
    private long expired = 0;

    Single(LogCatalog catalog) {
      this.catalog = catalog;
      if (every < 0 || olderThanMs < 0 || retain < 1) {
        throw new IllegalArgumentException(
            "expire_every and expire_older_than_s are at least 0, expire_retain at least 1");
      }
      if (!unit.equals("entries") && !unit.equals("commits") && !unit.equals("sim_s")) {
        throw new IllegalArgumentException(
            "expire_every_unit is entries, commits or sim_s, not " + unit);
      }
      if (sim == null && (olderThanMs > 0 || unit.equals("sim_s"))) {
        throw new IllegalArgumentException("An expiry by age or by simulated seconds runs on the"
            + " simulated clock: sim_rate above 0");
      }
      this.nextExpiry = every;
      this.commits = new long[tables];
      this.due = new long[tables];
      if (every > 0) {
        SplittableRandom phases = new SplittableRandom(seed(-3));
        for (int t = 0; t < tables; t++) {
          Map<Long, Long> times = new HashMap<>();
          born.add(times);
          // the setup's snapshots: at the clock's start, the oldest
          long at = sim != null ? sim.startMs - 1 : 0;
          for (Snapshot snapshot : metadata(handle(t)).snapshots()) {
            times.put(snapshot.snapshotId(), at);
          }
          if (unit.equals("sim_s")) {
            due[t] = sim.startMs + (long) (phases.nextDouble() * every * 1000);
          }
        }
      }
    }

    private Table handle(int t) {
      return handles.computeIfAbsent(t, i -> catalog.loadTable(table(i)));
    }

    private TableMetadata metadata(Table table) {
      return ((HasTableOperations) table).operations().current();
    }

    /** One operation, then the expiries it makes due. */
    void operate(String kind, Map<Integer, List<Integer>> targets, SplittableRandom random) {
      List<Integer> tables = new ArrayList<>(targets.keySet());
      CatalogLog.CommitCounts counts = ContentionAccess.counts(catalog);
      long conflicts0 = counts.conflicts();
      Map<String, Long> reasons0 = counts.conflictReasons();
      int landed0 = entries.size();
      Map<String, Long> txnFailures = new TreeMap<>();
      String outcome = "committed";
      String error = null;
      if (sim != null) {
        sim.arm();
      }
      try {
        Table table = kind.equals("catalog_txn") ? null : handle(tables.get(0));
        Operations.Skip skip = perform(catalog, table, kind, "wap-0", targets, random,
            ignored -> { }, counts, txnFailures);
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
      List<Integer> touched = kind.equals("catalog_txn") ? tables : tables.subList(0, 1);
      if (kind.equals("catalog_txn")) {
        touched.forEach(handles::remove);
      }
      Map<String, Object> op = new LinkedHashMap<>();
      op.put("op_id", ++opIds);
      op.put("writer", 0);
      op.put("kind", kind);
      op.put("table", tables.get(0));
      op.put("partitions", targets.get(tables.get(0)));
      if (kind.equals("catalog_txn")) {
        op.put("tables", tables);
        op.put("txn_failures", txnFailures);
      }
      op.put("outcome", outcome);
      op.put("entries", entries.size() - landed0);
      op.put("conflicts", counts.conflicts() - conflicts0);
      op.put("conflict_reasons", ContentionRun.since(reasons0, counts.conflictReasons()));
      if (sim != null) {
        op.put("sim_ms", sim.nowMs());
      }
      if (error != null) {
        op.put("error", error.length() > 300 ? error.substring(0, 300) : error);
      }
      record(kind, outcome, op);

      if (every == 0) {
        return;
      }
      boolean committed = entries.size() > landed0;
      if (committed) {
        touched.forEach(this::stamp);
      }
      switch (unit) {
        case "entries":
          if (entries.size() >= nextExpiry) {
            nextExpiry = entries.size() + every;
            for (int t = 0; t < this.tables; t++) {
              expire(t);
            }
          }
          break;
        case "commits":
          if (committed) {
            for (int t : touched) {
              if (++commits[t] >= every) {
                commits[t] = 0;
                expire(t);
              }
            }
          }
          break;
        default: // sim_s
          long now = sim.nowMs();
          long period = every * 1000;
          for (int t = 0; t < this.tables; t++) {
            if (due[t] <= now) {
              due[t] += period * ((now - due[t]) / period + 1);
              expire(t);
            }
          }
      }
    }

    /** Times the snapshots of table {@code t} it has no time for: the last commit added them. */
    private void stamp(int t) {
      TableMetadata metadata = metadata(handle(t));
      Map<Long, Long> times = born.get(t);
      long at = sim != null ? sim.nowMs() : 0;
      for (SnapshotRef ref : metadata.refs().values()) {
        Snapshot snapshot = metadata.snapshot(ref.snapshotId());
        while (snapshot != null && !times.containsKey(snapshot.snapshotId())) {
          times.put(snapshot.snapshotId(), at);
          Long parent = snapshot.parentId();
          snapshot = parent != null && !times.containsKey(parent) ? metadata.snapshot(parent) : null;
        }
      }
    }

    /**
     * Expires table {@code t}'s snapshots older than {@code expire_older_than_s} on the simulated
     * clock (any, with none) but the last {@code expire_retain}, as Iceberg's ExpireSnapshots
     * would by their simulated times: Iceberg's expiry of exactly the ids SimulatedExpiry chose.
     */
    private void expire(int t) {
      Table table = handle(t);
      TableMetadata metadata = metadata(table);
      Map<Long, Long> times = born.get(t);
      long now = sim != null ? sim.nowMs() : 0;
      long cutoff = olderThanMs > 0 ? now - olderThanMs : Long.MAX_VALUE;
      Set<Long> chosen = SimulatedExpiry.expired(metadata,
          id -> times.getOrDefault(id, Long.MIN_VALUE), now, cutoff, retain);
      int landed0 = entries.size();
      String outcome = chosen.isEmpty() ? "nothing_to_do" : "committed";
      String error = null;
      if (!chosen.isEmpty()) {
        // every snapshot is younger than the epoch's start: Iceberg expires the ids alone
        ExpireSnapshots expiry = table.expireSnapshots().expireOlderThan(0).cleanExpiredFiles(false);
        chosen.forEach(expiry::expireSnapshotId);
        if (sim != null) {
          sim.arm();
        }
        try {
          expiry.commit();
          chosen.forEach(times::remove);
          expired += chosen.size();
        } catch (RuntimeException e) {
          outcome = e instanceof CommitFailedException ? "retries_exhausted" : "error";
          error = e.toString();
        }
      }
      Map<String, Object> op = new LinkedHashMap<>();
      op.put("op_id", ++opIds);
      op.put("writer", 0);
      op.put("kind", "expire");
      op.put("table", t);
      op.put("outcome", outcome);
      op.put("entries", entries.size() - landed0);
      op.put("expired", chosen.size());
      if (olderThanMs > 0) {
        op.put("cutoff_ms", cutoff);
      }
      if (sim != null) {
        op.put("sim_ms", sim.nowMs());
      }
      if (error != null) {
        op.put("error", error.length() > 300 ? error.substring(0, 300) : error);
      }
      record("expire", outcome, op);
    }

    /** A timeline row at {@code entries} entries. */
    void mark(BufferedWriter timeline, long at, long started) throws java.io.IOException {
      Map<String, Object> row = new LinkedHashMap<>();
      row.put("entries", at);
      row.put("elapsed_s", (System.nanoTime() - started) / 1e9);
      row.put("heap_used",
          Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory());
      if (sim != null) {
        row.put("sim_s", (sim.nowMs() - sim.startMs) / 1e3);
      }
      if (every > 0) {
        row.put("snapshots", born.stream().mapToLong(Map::size).sum());
      }
      timeline.write(BenchConfig.MAPPER.writeValueAsString(row));
      timeline.newLine();
      timeline.flush();
    }
  }

  /**
   * The single writer's simulated clock ({@code sim_*}): an operation's commit, at its first read
   * of the clock after {@link #arm}, draws its landing and its id's time as the ingest benchmark
   * draws a record's ({@link IngestRun.Clock}: its landing at the rate, less its lateness, plus
   * its writer clock's offset); later reads in the operation return the same time, and an
   * operation that commits nothing draws nothing. Now is the latest landing.
   */
  static final class SimClock implements LongSupplier {
    final long startMs;
    private final IngestRun.Clock clock;
    private boolean armed = false;
    private double landing = 0;
    private long stamp;

    private SimClock(long startMs, IngestRun.Clock clock) {
      this.startMs = startMs;
      this.clock = clock;
      this.stamp = startMs;
    }

    static SimClock of(BenchConfig config, long seed) {
      String per = config.string("sim_rate_per");
      if (!per.equals("trace") && !per.equals("table")) {
        throw new IllegalArgumentException("sim_rate_per is trace or table, not " + per);
      }
      String arrivals = config.string("sim_arrivals");
      if (!arrivals.equals("uniform") && !arrivals.equals("poisson")) {
        throw new IllegalArgumentException("sim_arrivals is uniform or poisson, not " + arrivals);
      }
      double rate = config.number("sim_rate") * (per.equals("table") ? config.integer("tables") : 1);
      IngestRun.Ids ids = new IngestRun.Ids(rate, arrivals.equals("poisson"),
          config.number("sim_lateness_p50_ms"), config.number("sim_lateness_p99_ms"),
          config.integer("sim_clocks"), config.number("sim_clock_skew_ms"));
      return new SimClock(config.longValue("sim_start_ms"), ids.clock(seed));
    }

    void arm() {
      armed = true;
    }

    /** The latest landing: the simulated time. */
    long nowMs() {
      return startMs + (long) Math.floor(landing);
    }

    @Override
    public long getAsLong() {
      if (armed) {
        landing = clock.land();
        stamp = Math.max(1L, startMs + (long) Math.floor(landing + clock.jitter()));
        armed = false;
      }
      return stamp;
    }
  }

  /**
   * The log as the single writer reaches it: the shared log, read by position (as {@link Turns}
   * reads it), its appends the trace's entries.
   */
  private final class Own implements SharedLog {
    @Override
    public Capabilities capabilities() {
      Capabilities log = LogTrace.this.log.capabilities();
      return new Capabilities(log.append(), log.conditionalAppend(), log.fusedReplace(),
          log.separateCheckpoints(), log.maxRecordBytes(), true);
    }

    @Override
    public LogView read() {
      return log.read();
    }

    @Override
    public LogView readAfter(LogTail since) {
      return log.readAfter(since);
    }

    @Override
    public LogView readThrough(Receipt receipt, Duration wait) {
      return log.readThrough(receipt, wait);
    }

    @Override
    public LogView readThrough(Receipt receipt, LogTail since, Duration wait) {
      return log.readAfter(since);
    }

    @Override
    public LogTail probe() {
      return log.probe();
    }

    @Override
    public Receipt append(byte[] record, LogTail expected) {
      Receipt receipt = log.append(record, expected);
      entries.add(record);
      return receipt;
    }

    @Override
    public Receipt replace(LogTail expected, byte[] checkpoint, List<byte[]> records) {
      throw new UnsupportedOperationException("the trace's log is never compacted");
    }

    @Override
    public void putCheckpoint(LogTail through, byte[] checkpoint) {
      throw new UnsupportedOperationException("the trace's log is never compacted");
    }
  }

  private boolean stopping() {
    return scheduler.entries() >= target || scheduler.steps() >= maxSteps;
  }

  private Thread participant(int id, Runnable body) {
    scheduler.join(id);
    return new Thread(
        () -> {
          // manifests written inline: nothing in the log waits on a pool
          Operations.MANIFESTS.set(
              org.apache.iceberg.relocated.com.google.common.util.concurrent.MoreExecutors
                  .newDirectExecutorService());
          try {
            body.run();
          } catch (Scheduler.Stopped e) {
            // another writer failed, and the scheduler reports it
          } catch (Throwable e) {
            scheduler.fail(e);
          } finally {
            scheduler.leave(id);
          }
        },
        "writer-" + id);
  }

  // ============================================================
  // Writers
  // ============================================================

  private void write(int id) {
    Turns turns = new Turns(id);
    LogCatalog catalog = client("w" + id, turns, config.integer("retry_num"));
    SplittableRandom random = new SplittableRandom(seed(id));
    while (!stopping()) {
      String kind = workload.pick(random);
      Map<Integer, List<Integer>> targets = workload.targets(random, kind);
      com.fasterxml.jackson.databind.JsonNode byKind =
          config.node().get("runtime_steps").get(kind);
      long runtime = byKind != null ? byKind.asLong() : 0;
      operate(id, catalog, turns, kind, targets, runtime, random);
    }
  }

  private void operate(
      int id, LogCatalog catalog, Turns turns, String kind, Map<Integer, List<Integer>> targets,
      long runtime, SplittableRandom random) {
    List<Integer> tables = new ArrayList<>(targets.keySet());
    List<Integer> partitions = targets.get(tables.get(0));
    CatalogLog.CommitCounts counts = ContentionAccess.counts(catalog);
    long committed0 = counts.committed();
    long conflicts0 = counts.conflicts();
    long rejected0 = counts.rejected();
    Map<String, Long> reasons0 = counts.conflictReasons();
    Map<String, Long> refused0 = new TreeMap<>(turns.refused);
    long landed0 = turns.landed;
    turns.windows.clear();
    Map<String, Long> txnFailures = new TreeMap<>();
    long started = scheduler.steps();
    LongConsumer work =
        ignored -> {
          if (runtime > 0) {
            scheduler.await(id, Scheduler.Step.WORK, runtime, 0);
          }
        };
    String outcome = "committed";
    String error = null;
    try {
      Table table = kind.equals("catalog_txn") ? null : catalog.loadTable(table(tables.get(0)));
      Operations.Skip skip = perform(catalog, table, kind, "wap-" + id, targets, random, work,
          counts, txnFailures);
      if (skip == Operations.Skip.NOTHING_TO_DO) {
        outcome = "nothing_to_do";
      }
    } catch (Scheduler.Stopped e) {
      throw e;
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
    Map<String, Object> op = new LinkedHashMap<>();
    op.put("op_id", ++opIds);
    op.put("writer", id);
    op.put("kind", kind);
    op.put("table", tables.get(0));
    op.put("partitions", partitions);
    if (kind.equals("catalog_txn")) {
      op.put("tables", tables);
      op.put("txn_failures", txnFailures);
    }
    op.put("outcome", outcome);
    op.put("started_step", started);
    op.put("ended_step", scheduler.steps());
    op.put("runtime_steps", runtime);
    op.put("entries", turns.landed - landed0);
    op.put("windows", new ArrayList<>(turns.windows));
    op.put("catalog_commits", counts.committed() - committed0);
    op.put("conflicts", counts.conflicts() - conflicts0);
    op.put("refused", counts.rejected() - rejected0);
    op.put("conflict_reasons", ContentionRun.since(reasons0, counts.conflictReasons()));
    op.put("refusal_reasons", ContentionRun.since(refused0, turns.refused));
    if (error != null) {
      op.put("error", error.length() > 300 ? error.substring(0, 300) : error);
    }
    record(kind, outcome, op);
  }

  /**
   * Runs one operation of {@code kind} on its targets (the first table's handle {@code table}, null
   * for a catalog transaction, which loads its own), a write-audit-publish append on {@code
   * branch}: Operations' verdict.
   */
  private Operations.Skip perform(
      LogCatalog catalog, Table table, String kind, String branch,
      Map<Integer, List<Integer>> targets, SplittableRandom random, LongConsumer work,
      CatalogLog.CommitCounts counts, Map<String, Long> txnFailures) {
    List<Integer> tables = new ArrayList<>(targets.keySet());
    List<Integer> partitions = targets.get(tables.get(0));
    int filesPerPartition = config.integer("files_per_partition");
    Operations.Skip skip;
    switch (kind) {
      case "fast_append":
        skip = Operations.fastAppend(table, partitions, filesPerPartition, false, null, work);
        break;
      case "merge_append":
        skip = Operations.fastAppend(table, partitions, filesPerPartition, true, null, work);
        break;
      case "wap":
        skip = Operations.fastAppend(
            table, partitions, filesPerPartition, false, branch, work);
        break;
      case "validated_overwrite":
        skip = Operations.validatedOverwrite(table, partitions, filesPerPartition, work);
        break;
      case "compaction":
        skip = Operations.compaction(table, partitions.get(0), work);
        break;
      case "property":
        skip = Operations.property(table, partitions.get(0) % 8, work);
        break;
      case "schema":
        skip = Operations.schema(table, work);
        break;
      case "catalog_txn":
        List<TableIdentifier> ids = new ArrayList<>();
        Map<TableIdentifier, List<Integer>> byId = new HashMap<>();
        for (int t : tables) {
          ids.add(table(t));
          byId.put(table(t), targets.get(t));
        }
        skip = Operations.catalogTransaction(CatalogTxns.of(catalog), ids, byId::get,
            filesPerPartition, config.bool("txn_merge"), config.string("txn_isolation"),
            new Operations.Retry(config.integer("retry_num"), 0, 0), random,
            ContentionRun.failedAttempt(counts, txnFailures), work);
        break;
      default:
        throw new IllegalArgumentException("Unknown operation: " + kind);
    }
    return skip;
  }

  /**
   * The maintenance client: every {@code expire_every} entries, expires all but the last {@code
   * expire_retain} snapshots of each table, with {@code expire_retry_num} retries.
   */
  private void maintain(int id) {
    Turns turns = new Turns(id);
    LogCatalog catalog = client("maintenance", turns, config.integer("expire_retry_num"));
    long every = config.longValue("expire_every");
    long next = every;
    while (true) {
      scheduler.await(id, Scheduler.Step.WORK, 0, Math.min(next, target));
      if (stopping()) {
        return;
      }
      next = scheduler.entries() + every;
      for (int t = 0; t < config.integer("tables"); t++) {
        expire(catalog, turns, id, t);
      }
    }
  }

  private void expire(LogCatalog catalog, Turns turns, int id, int t) {
    CatalogLog.CommitCounts counts = ContentionAccess.counts(catalog);
    long conflicts0 = counts.conflicts();
    long refused0 = counts.rejected();
    Map<String, Long> reasons0 = counts.conflictReasons();
    long landed0 = turns.landed;
    turns.windows.clear();
    long started = scheduler.steps();
    String outcome = "committed";
    String error = null;
    try {
      catalog.loadTable(table(t)).expireSnapshots()
          .retainLast(config.integer("expire_retain"))
          .expireOlderThan(Long.MAX_VALUE)
          .cleanExpiredFiles(false)
          .commit();
    } catch (Scheduler.Stopped e) {
      throw e;
    } catch (RuntimeException e) {
      outcome = e instanceof CommitFailedException ? "retries_exhausted" : "error";
      error = e.toString();
    }
    Map<String, Object> op = new LinkedHashMap<>();
    op.put("op_id", ++opIds);
    op.put("writer", id);
    op.put("kind", "expire");
    op.put("table", t);
    op.put("outcome", outcome);
    op.put("started_step", started);
    op.put("ended_step", scheduler.steps());
    op.put("entries", turns.landed - landed0);
    op.put("windows", new ArrayList<>(turns.windows));
    op.put("conflicts", counts.conflicts() - conflicts0);
    op.put("refused", counts.rejected() - refused0);
    op.put("conflict_reasons", ContentionRun.since(reasons0, counts.conflictReasons()));
    if (error != null) {
      op.put("error", error.length() > 300 ? error.substring(0, 300) : error);
    }
    record("expire", outcome, op);
  }

  // Written by the running writer only (one at a time), read once every writer is done
  private final Map<String, Map<String, Long>> outcomes = new TreeMap<>();
  private final Map<String, Long> refusals = new TreeMap<>();
  private long windowSum = 0;
  private long windows = 0;

  private void record(String kind, String outcome, Map<String, Object> op) {
    outcomes.computeIfAbsent(kind, k -> new TreeMap<>()).merge(outcome, 1L, Long::sum);
    try {
      ops.write(BenchConfig.MAPPER.writeValueAsString(op));
      ops.newLine();
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  // ============================================================
  // The log, as one writer sees it
  // ============================================================

  /**
   * The shared log as writer {@code id} reaches it: it takes a turn before each read and append;
   * an append lands at the log's tail, where the generator's own replay ({@link Tail}) judges it
   * (and, with {@code oracle}, refuses it first if it would not apply). Reads through a write and
   * probes take no turn: they are the same request's.
   */
  private final class Turns implements SharedLog {
    private final int id;
    private final boolean oracle = config.bool("oracle");
    private long entriesAtRead = 0;
    private long landed = 0;
    private final List<Long> windows = new ArrayList<>();
    private final Map<String, Long> refused = new TreeMap<>();

    Turns(int id) {
      this.id = id;
    }

    private void read(Scheduler.Step step) {
      scheduler.await(id, step);
      entriesAtRead = scheduler.entries();
    }

    /**
     * The shared log's, reading by position: its reads after a tail are the records after it
     * alone, saying where they start, and so are its reads through a write (below). The runtime
     * then folds them onto the replica it holds, where with the log's own capabilities a replica
     * a read after its tail made keeps no view, and the next read through a write, a view of the
     * whole log, replays the trace from its checkpoint: every commit's work grew with the trace.
     */
    @Override
    public Capabilities capabilities() {
      Capabilities log = LogTrace.this.log.capabilities();
      return new Capabilities(log.append(), log.conditionalAppend(), log.fusedReplace(),
          log.separateCheckpoints(), log.maxRecordBytes(), true);
    }

    @Override
    public LogView read() {
      read(Scheduler.Step.READ);
      return log.read();
    }

    @Override
    public LogView readAfter(LogTail since) {
      read(Scheduler.Step.READ);
      return log.readAfter(since);
    }

    @Override
    public LogView readThrough(Receipt receipt, Duration wait) {
      return log.readThrough(receipt, wait);
    }

    /**
     * The records after {@code since}, by position: they end with {@code receipt}'s, since an
     * append lands at once and no other writer takes a turn before its read through. Replay is a
     * deterministic fold, so the trace is what a replay of the whole log would make it.
     */
    @Override
    public LogView readThrough(Receipt receipt, LogTail since, Duration wait) {
      return log.readAfter(since);
    }

    @Override
    public LogTail probe() {
      return log.probe();
    }

    @Override
    public Receipt append(byte[] record, LogTail expected) {
      scheduler.await(id, Scheduler.Step.APPEND, config.longValue("commit_steps"), 0);
      if (oracle) {
        String why = tail.rejection(record);
        if (why != null) {
          refused.merge(why, 1L, Long::sum);
          refusals.merge(why, 1L, Long::sum);
          throw new LogNotSentException(REFUSED + why, null);
        }
      }
      Receipt receipt = log.append(record, expected);
      long window = scheduler.entries() - entriesAtRead;
      windows.add(window);
      windowSum += window;
      LogTrace.this.windows++;
      landed++;
      entries.add(record);
      tail.fold(record);
      scheduler.landed();
      return receipt;
    }

    @Override
    public Receipt replace(LogTail expected, byte[] checkpoint, List<byte[]> records) {
      throw new UnsupportedOperationException("the trace's log is never compacted");
    }

    @Override
    public void putCheckpoint(LogTail through, byte[] checkpoint) {
      throw new UnsupportedOperationException("the trace's log is never compacted");
    }
  }

  /**
   * The log's state at its tail, folded entry by entry as replay folds it: why an entry would not
   * apply there, and the entries replay rejected, by reason.
   */
  private static final class Tail<S, B extends StateMachine.Builder<S>, I extends Intention<B>> {
    private final StateMachine<S, B, I> machine;
    private final UUID logId;
    private final S start;
    private final CommittedSet startCommitted;
    private B builder;
    private CommittedSet.Builder committed;
    private long intentionRecords;
    private long rejected = 0;
    private final Map<String, Long> rejections = new TreeMap<>();

    private Tail(StateMachine<S, B, I> machine, Replica<S> replica, long seed) {
      this.machine = machine;
      // a log that names no id gets one, as a checkpoint must
      this.logId = replica.logId() != null ? replica.logId() : new UUID(0x7ace, seed);
      this.start = replica.state();
      this.startCommitted = replica.committed();
      this.builder = machine.toBuilder(replica.state());
      this.committed = replica.committed().toBuilder();
      this.intentionRecords = replica.intentionRecords();
    }

    static <S, B extends StateMachine.Builder<S>, I extends Intention<B>> Tail<S, B, I> of(
        StateMachine<S, B, I> machine, Replica<S> replica, long seed) {
      return new Tail<>(machine, replica, seed);
    }

    /** The log's checkpoint where the trace starts: the state read after setup. */
    byte[] checkpoint() {
      return LogEnvelope.encodeCheckpoint(
          logId, startCommitted.bytes(), machine.encodeCheckpoint(start));
    }

    /** Why {@code record} would not apply at the tail; null if it would. */
    String rejection(byte[] record) {
      LogEnvelope.Record decoded = LogEnvelope.decodeRecord(record);
      if (!decoded.isIntention()) {
        return null;
      } else if (!UuidV7.isV7(decoded.id())) {
        throw new IllegalStateException("A record whose id is not a UUIDv7: " + decoded.id());
      } else if (!committed.mayApply(decoded.id())) {
        return "log: a copy of an entry that applied";
      }
      I intention = machine.decodeIntention(decoded.intention());
      if (intention.verify(builder)) {
        return null;
      }
      String why = intention.explain(builder);
      return why != null ? why : "unexplained";
    }

    /** Folds {@code record}, landed at the tail. */
    void fold(byte[] record) {
      Replay.Result<B> result = Replay.replayOnto(machine, builder, committed, logId,
          intentionRecords, List.of(record), null,
          (id, why) -> {
            rejected++;
            rejections.merge(why != null ? why : "unexplained", 1L, Long::sum);
          });
      builder = result.builder();
      committed = result.committed();
      intentionRecords = result.intentionRecords();
    }
  }
}
