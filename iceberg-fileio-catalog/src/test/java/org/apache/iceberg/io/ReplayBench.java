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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.types.Types;
import org.intentlog.CommittedSet;
import org.intentlog.LogView;
import org.intentlog.Replay;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.UuidV7;
import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * How fast replay tests and applies a catalog's records, from a log held in memory.
 *
 * <p>The log is a captured workload's, by path ({@code log}: a {@code log.bin} the contention
 * driver's {@code capture_log} wrote, as {@code IngestFoldBench} reads one), or ReplayBench's own,
 * which it captures once per parameter set and caches under {@code target/replay-bench}: one
 * writer commits {@code commits} appends ({@code op}: {@code fast} appends, which never merge
 * manifests, or {@code merge} appends, which merge them as Iceberg's defaults say; each of {@code
 * files} files in as many of {@code partitions} partitions, round robin over {@code tables} tables;
 * every {@code expire} commits, when above 0, an expiry of all but the last {@code expire}
 * snapshots) to a catalog that appends to its object and never compacts it, and the log is a
 * checkpoint of the catalog after the tables were created and every record after it. That capture
 * commits through a catalog on an in-memory object that every append copies whole, never
 * compacted, so its cost is quadratic in the log's length (20,000 commits over 1,000 tables
 * exhausted an 8 GB heap): it suits a few thousand commits, and a larger log is captured by the
 * contention driver ({@code bench/configs/u1-capture-w4.json}, paper u1's captures: 4 writers, as
 * at 16 a compaction rarely lands and a capture stalls; {@link
 * org.apache.iceberg.io.contention.CaptureCheck} checks one) and given as {@code log}. With {@code
 * log}, the parameters that shape a capture ({@code commits}, {@code op}, {@code expire}, {@code
 * last}, {@code files}, {@code partitions}, {@code block}, {@code window}) are unused (the log's
 * first records fix its encoding and paging); {@code tables} and {@code encoding} must be the
 * log's (setup checks them), so that they label its results; and {@code mode} must be the
 * capture's, as setup loads table {@code ns.t0} with it. The benchmarks then work
 * from arrays: {@link #decodeRecords} decodes the records alone, {@link #replay} decodes, tests and
 * applies them onto the checkpoint the log started from, {@link #encodeCheckpoint} and {@link
 * #decodeCheckpoint} code the final state, and {@link #decodeTable} decodes its first table's
 * inline metadata, as a table load does. Each {@code records} counter is records per second.
 *
 * <p>The others work on the log as a catalog's object holds it: a checkpoint, the {@code tail}
 * records after it that a reader has read, and the {@code fresh} records appended since. {@link
 * #read} reads the object as it was (decodes the checkpoint, replays the tail and builds the
 * state), as each commit attempt does twice; {@link #reread} reads it as it is, the fresh records
 * too, as a reader that reads afresh brings itself up to date; {@link #fold} folds the fresh
 * records onto the state the reader holds instead, as {@link org.intentlog.LogRuntime#refresh}
 * does where the log reads them apart. {@link #load} loads the first table through a {@link
 * FileIOCatalog} on the object as it was, as a client's refresh that finds a new version does (the
 * read, then the table's metadata and manifest lists made). Setup prints the sizes of the
 * checkpoint, the tail and the fresh records.
 *
 * <p>The stage benchmarks say where a record's replay goes, by subtraction: each works on the same
 * records, the last {@code stageRecords} of the log (the window), and does one stage more than the
 * one before it. {@link #stageDecode} decodes each record: its envelope, the runtime's checks of
 * its id (the committed set, the id's version), its intention, and a delta's payload (which replay
 * decodes at its first use, in the check or the apply); {@link #stageWitness} also extracts each
 * table action's conflict witness ({@link ConflictEncoding#witness}) on the state where the record
 * lands; {@link #stageCheck} instead judges the record there ({@link
 * ProtoCodec.CatalogIntention#verify}: its well-formedness, then each action's checks, the
 * encoding's witness and judgment among them), applying nothing; {@link #stageReplay} replays the
 * window as replay does ({@link Replay#replayOnto}): decode, judge, apply (which lets the encoding
 * observe the change), and the id added to the committed set. So witness = stageWitness less
 * stageDecode, check (without the witness) = stageCheck less stageWitness, apply = stageReplay
 * less stageCheck; each stage's {@code records} counter is records per second. A record replay
 * rejects (a captured log's conflicts) is in every stage as it is in replay: decoded, its witness
 * extracted and judged, and not applied. Judging a record
 * without applying the ones before it needs the state each lands on: setup folds the window one
 * record at a time and keeps every state, which share what a record leaves unchanged but copy, in
 * each catalog-wide map it changes (a few per record), the array of buckets and a bucket of at most
 * about 32 entries ({@link SharedMap}), so the window's states hold a few times {@code
 * stageRecords} x (32 entries and an array of at most 256 or tables / 16 buckets); {@code
 * stageRecords}
 * 0 takes 1,000,000 / tables records (the tables the log ends with), or the whole log if shorter
 * (but its first record). Setup prints the window's records applied and rejected, and the heap
 * in use once it is built. {@link #stageReplay} replays onto a
 * replica that has folded the record before the window, made before each invocation and not
 * timed, so that it owns the maps a record changes, as a replay past its first record does (a fold
 * onto a shared state copies each map's array of buckets the first time it changes the map, and a
 * bucket the first time it changes the bucket). That record must apply for the replica to own
 * them: where it does not (a rejected record, or one of the committed set), the window starts after
 * the first record in it that applies.
 *
 * <p>The stage benchmarks run 3 forks of 10 warmup and 10 measured iterations of 5 s each (their
 * annotations): after 3 warmup iterations of 2 s the cumulative stages were not steady ({@link
 * #stageCheck} went from 130,000 to 200,000 records/s over its 5 measured iterations). The others
 * run 1 fork of 3 and 5 iterations of 2 s.
 *
 * <p>Run with the test classpath (after {@code mvn test-compile}):
 *
 * <pre>{@code
 * java -Xmx2g -cp <test classpath> org.openjdk.jmh.Main ReplayBench -p mode=ml,tm -prof gc
 * java -Xmx1g -cp <test classpath> org.openjdk.jmh.Main 'ReplayBench.stage' \
 *     -jvmArgsAppend '-Xmx12g -Dorg.slf4j.simpleLogger.defaultLogLevel=warn' \
 *     -p log=bench/results/captures/u1-capture-<hash>/<UTC start>-r0/log.bin \
 *     -p tables=10000 -p encoding=manifest-window -p mode=ml -p stageRecords=1000 \
 *     -rf json -rff u1-t10000.json
 * }</pre>
 *
 * <p>Paper u1 is these stage benchmarks on u1-capture-w4's captures at 100, 1,000 and 10,000
 * tables, each run recorded by labbook's {@code lab run}: {@code bench/havoc/run.sh u1} captures,
 * checks and runs them in a container on a host of its own (bench/havoc/README.md).
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = {"-Xmx2g", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"})
public class ReplayBench {
  private static final String CATALOG = "mem:///wh/catalog";

  /**
   * A captured log to work on: a {@code log.bin} the contention driver's {@code capture_log}
   * wrote ({@code AtomicFileLog.encode(0L, firstCheckpoint, captured)}); empty, ReplayBench
   * captures its own from the parameters below.
   */
  @Param({""})
  public String log;

  /** Table metadata storage: {@code ml} (inline TM and manifest lists), {@code tm}, {@code pointer}. */
  @Param({"ml"})
  public String mode;

  @Param({"300"})
  public int commits;

  /** The appends committed: {@code fast} or {@code merge}. */
  @Param({"fast"})
  public String op;

  @Param({"0"})
  public int expire;

  /**
   * One more commit after the appends, to t0, whose record ends the log (with {@code fresh} 1,
   * {@link #fold} replays it): {@code none}; {@code expire}, of its oldest snapshot; {@code
   * schema}, a column added; {@code stats}, a statistics file for its current snapshot. Replay
   * built the whole table for the last three before native replay (SNAPSHOT_PAGING.md, "Native
   * replay"). {@code reinline} (with {@code mode} pointer): an inline catalog's {@link
   * LogCatalog#reinline}, which brings t0 back in full, or with {@code block} above 0, its history
   * behind the line in import pages ("Re-inlining"); its tables delete old metadata files, so a
   * deep capture fits in the heap.
   */
  @Param({"none"})
  public String last;

  @Param({"1"})
  public int tables;

  @Param({"1"})
  public int files;

  @Param({"32"})
  public int partitions;

  @Param({LamportEncoding.NAME})
  public String encoding;

  /** Records after the checkpoint that the reader has read. */
  @Param({"100"})
  public int tail;

  /** Records appended after the tail, for {@link #reread} and {@link #fold}. */
  @Param({"1"})
  public int fresh;

  /** {@code fileio.catalog.load.lazy} for {@link #load}: false makes everything a load holds. */
  @Param({"true"})
  public boolean lazy;

  /** The catalog's snapshot blocks ({@code fileio.catalog.snapshot.block}): 0 pages nothing. */
  @Param({"0"})
  public int block;

  /** The window behind a table's last sequence number a block seals at. */
  @Param({"1024"})
  public int window;

  /**
   * The records the stage benchmarks work on, the log's last: at most all but its first (the
   * replica {@link #stageReplay} starts from folds that one); 0 takes 1,000,000 / the tables the
   * log ends with, which bounds the heap the states they land on hold ({@link Stages}).
   */
  @Param({"0"})
  public int stageRecords;

  private byte[] checkpoint;
  private List<byte[]> records;
  private CatalogState finalState;
  private byte[] finalCheckpoint;
  private byte[] tailCheckpoint;
  private List<byte[]> tailRecords;
  private List<byte[]> allRecords;
  private List<byte[]> freshRecords;
  private CatalogState tailState;
  private CommittedSet tailCommitted;
  private long tailIntentions;
  private InMemoryAtomicFileIO tailIO;

  /** Records processed, reported as a rate. */
  @State(Scope.Thread)
  @AuxCounters(AuxCounters.Type.OPERATIONS)
  public static class Records {
    public long records;
  }

  @Setup(Level.Trial)
  public void setup() {
    LogView view = AtomicFileLog.decode(capturedLog());
    checkpoint = view.checkpoint().orElseThrow();
    records = new ArrayList<>(view.records());
    finalState = replayAll().builder().build();
    finalCheckpoint = CatalogStateMachine.INSTANCE.encodeCheckpoint(finalState);

    // The log as an object holds it: a checkpoint, the `tail` records a reader read, and the
    // `fresh` records appended since
    int end = Math.max(0, records.size() - fresh);
    int at = Math.max(0, end - tail);
    LogEnvelope.Checkpoint envelope = LogEnvelope.decodeCheckpoint(checkpoint);
    Replay.Result<CatalogState.Builder> before =
        Replay.replayOnto(
            CatalogStateMachine.INSTANCE,
            CatalogStateMachine.INSTANCE.decodeCheckpoint(envelope.state()),
            CommittedSet.of(envelope.committed()).toBuilder(), envelope.logId(), 0,
            records.subList(0, at), null);
    CatalogState beforeState = before.builder().build();
    tailCheckpoint =
        LogEnvelope.encodeCheckpoint(
            envelope.logId(), before.committed().build().bytes(),
            CatalogStateMachine.INSTANCE.encodeCheckpoint(beforeState));
    tailRecords = new ArrayList<>(records.subList(at, end));
    freshRecords = new ArrayList<>(records.subList(end, records.size()));
    allRecords = new ArrayList<>(records.subList(at, records.size()));
    Replay.Result<CatalogState.Builder> held =
        Replay.replay(CatalogStateMachine.INSTANCE, tailCheckpoint, tailRecords, null);
    tailState = held.builder().build();
    tailCommitted = held.committed().build();
    tailIntentions = held.intentionRecords();
    tailIO = new InMemoryAtomicFileIO();
    tailIO.recordHistory(false);
    tailIO.seed(CATALOG, AtomicFileLog.encode(tailCheckpoint, tailRecords));
    // The checkpoint here is encoded, not written by a compactor: store the pages it names, as
    // one would have before writing it
    CatalogStateMachine.INSTANCE.pages(beforeState).forEach(
        (name, page) -> tailIO.seed(CATALOG + ".committed/" + name, page));

    // A pointer table's metadata file was in the capture's store, which is gone
    Table table = mode.equals("pointer")
        ? null
        : catalog().loadTable(TableIdentifier.of("ns", "t0"));
    Integer t0 = finalState.tableId(TableIdentifier.of("ns", "t0"));
    int logTables = finalState.tables().size();
    String logEncoding = finalState.conflictEncoding().name();
    if (!log.isEmpty() && (tables != logTables || !encoding.equals(logEncoding))) {
      // A captured log's results are labelled by these parameters, which must then say what it is
      throw new IllegalArgumentException(String.format(
          "tables and encoding must be the log's, which label its results: -p tables=%d"
              + " -p encoding=%s",
          logTables, logEncoding));
    }
    // What the log holds, which a captured log's, not the parameters, says
    System.out.printf("ReplayBench log: %s, %d records, %d tables, encoding %s,"
            + " snapshot block %d window %d%n",
        log.isEmpty() ? "captured here" : log, records.size(), logTables, logEncoding,
        finalState.snapshotBlock(), finalState.snapshotWindow());
    System.out.printf(
        "ReplayBench sizes: checkpoint %d B, tail %d records %d B, fresh %d records %d B;"
            + " final checkpoint %d B, t0 %d sealed blocks;"
            + " t0 %d snapshots, %d manifests in its current list%n",
        tailCheckpoint.length, tailRecords.size(), bytes(tailRecords), freshRecords.size(),
        bytes(freshRecords), finalCheckpoint.length, finalState.sealedBlocks(t0).size(),
        table != null ? Iterables.size(table.snapshots()) : -1,
        // Only inline lists are at hand: the capture's store, which held the files, is gone
        mode.equals("ml") && table.currentSnapshot() != null
            ? table.currentSnapshot().allManifests(table.io()).size()
            : -1);
  }

  private static long bytes(List<byte[]> records) {
    return records.stream().mapToLong(r -> r.length).sum();
  }

  @Benchmark
  public CatalogState read() {
    return Replay.replay(CatalogStateMachine.INSTANCE, tailCheckpoint, tailRecords, null)
        .builder()
        .build();
  }

  @Benchmark
  public CatalogState reread() {
    return Replay.replay(CatalogStateMachine.INSTANCE, tailCheckpoint, allRecords, null)
        .builder()
        .build();
  }

  @Benchmark
  public CatalogState fold() {
    return Replay.replayOnto(
            CatalogStateMachine.INSTANCE, CatalogStateMachine.INSTANCE.toBuilder(tailState),
            tailCommitted.toBuilder(), null, tailIntentions, freshRecords, null)
        .builder()
        .build();
  }

  @Benchmark
  public TableMetadata load() {
    return ((org.apache.iceberg.HasTableOperations) catalog().loadTable(
            TableIdentifier.of("ns", "t0")))
        .operations()
        .current();
  }

  /** A catalog on the object as the reader read it. */
  private FileIOCatalog catalog() {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogProperties.WAREHOUSE_LOCATION, "mem:///wh");
    props.put("fileio.catalog.inline", String.valueOf(!mode.equals("pointer")));
    props.put("fileio.catalog.inline.manifests", String.valueOf(mode.equals("ml")));
    props.put(LogCatalog.LOAD_LAZY, String.valueOf(lazy));
    FileIOCatalog catalog = new FileIOCatalog("c", CATALOG, tailIO, new HashMap<>());
    catalog.initialize("c", props);
    return catalog;
  }

  @Benchmark
  public void decodeRecords(Records counter, Blackhole bh) {
    for (byte[] bytes : records) {
      LogEnvelope.Record record = LogEnvelope.decodeRecord(bytes);
      if (record.isIntention()) {
        bh.consume(CatalogStateMachine.INSTANCE.decodeIntention(record.intention()));
      }
    }
    counter.records += records.size();
  }

  @Benchmark
  public Replay.Result<CatalogState.Builder> replay(Records counter) {
    counter.records += records.size();
    return replayAll();
  }

  @Benchmark
  public byte[] encodeCheckpoint() {
    return CatalogStateMachine.INSTANCE.encodeCheckpoint(finalState);
  }

  @Benchmark
  public CatalogState.Builder decodeCheckpoint() {
    return CatalogStateMachine.INSTANCE.decodeCheckpoint(finalCheckpoint);
  }

  @Benchmark
  public TableMetadata decodeTable() {
    return CatalogTestSupport.inlineMetadata(finalState, TableIdentifier.of("ns", "t0"));
  }

  // ============================================================
  // Replay by stage
  // ============================================================

  /** Most map entries the stage window's states may hold, when stageRecords is 0. */
  private static final long STAGE_ENTRIES = 1_000_000L;

  /**
   * The stage benchmarks' window: the last records of the log, each with the state it lands on,
   * which replay judges it on; and what {@link Replica} folds before each invocation of {@link
   * #stageReplay}.
   */
  @State(Scope.Benchmark)
  public static class Stages {
    private List<byte[]> records;
    // landing[i]: a builder sharing the state records[i] lands on, which the benchmarks only read
    private CatalogState.Builder[] landing;
    // The committed set where the window starts, which the benchmarks only read
    private CommittedSet.Builder committed;
    // The record before the window, the state and committed set it lands on, and the intention
    // records before it: what a Replica folds
    private byte[] previous;
    private CatalogState beforePrevious;
    private CommittedSet committedBeforePrevious;
    private long intentionsBeforePrevious;
    private java.util.UUID logId;

    @Setup(Level.Trial)
    public void setup(ReplayBench bench) {
      int all = bench.records.size();
      if (all < 2) {
        throw new IllegalStateException("The stage benchmarks need a log of two records or more");
      }
      // The log's tables, not the parameter's: a captured log's are its capture's
      int tables = bench.finalState.tables().size();
      int size = bench.stageRecords > 0
          ? Math.min(bench.stageRecords, all - 1)
          : (int) Math.max(1, Math.min(all - 1, STAGE_ENTRIES / Math.max(1, tables)));
      int at = all - size;
      CatalogStateMachine machine = CatalogStateMachine.INSTANCE;
      LogEnvelope.Checkpoint envelope = LogEnvelope.decodeCheckpoint(bench.checkpoint);
      logId = envelope.logId();
      Replay.Result<CatalogState.Builder> before =
          Replay.replayOnto(machine, machine.decodeCheckpoint(envelope.state()),
              CommittedSet.of(envelope.committed()).toBuilder(), logId, 0,
              bench.records.subList(0, at - 1), null);
      beforePrevious = before.builder().build();
      committedBeforePrevious = before.committed().build();
      intentionsBeforePrevious = before.intentionRecords();
      previous = bench.records.get(at - 1);

      // One record at a time, keeping the state each lands on. The replica stageReplay starts
      // from owns the maps the record before the window changed only if that record applied: if
      // it did not (a captured log's rejected record, or a record of the committed set), the
      // window starts after the first record in it that applies, which becomes `previous`
      records = new ArrayList<>(bench.records.subList(at, all));
      landing = new CatalogState.Builder[size];
      CatalogState state = beforePrevious;
      CommittedSet set = committedBeforePrevious;
      long intentions = intentionsBeforePrevious;
      boolean owned = false; // whether `previous` applied
      int skip = 0; // records dropped from the window's start: `previous` and those before it
      int applied = 0;
      int rejected = 0;
      for (int i = -1; i < size; i++) {
        byte[] record = i < 0 ? previous : records.get(i);
        if (i >= 0) {
          landing[i] = machine.toBuilder(state);
          if (i == skip) {
            committed = set.toBuilder();
          }
        }
        java.util.UUID id = LogEnvelope.decodeRecord(record).id();
        Replay.Result<CatalogState.Builder> folded =
            Replay.replayOnto(machine, machine.toBuilder(state), set.toBuilder(), logId,
                intentions, List.of(record), id);
        if (id != null && folded.outcome() == Replay.Outcome.NOT_SEEN) {
          // A record replay skips unjudged (a retry, or an id at or below the floor) is only
          // decoded by replay, and the stages would judge it
          throw new IllegalStateException(
              "Record " + (at + i) + " of the log is not judged: a retry, or below the floor");
        }
        boolean applies = id != null && folded.outcome() == Replay.Outcome.APPLIED;
        if (owned && id != null) {
          // A rejected record (a captured log's conflict) is judged and not applied, in replay
          // as in the stages
          if (applies) {
            applied++;
          } else {
            rejected++;
          }
        } else if (!owned && applies) {
          owned = true;
          if (i >= 0) {
            previous = record;
            beforePrevious = state;
            committedBeforePrevious = set;
            intentionsBeforePrevious = intentions;
            skip = i + 1;
          }
        }
        state = folded.builder().build();
        set = folded.committed().build();
        intentions = folded.intentionRecords();
      }
      if (!owned || skip >= size) {
        throw new IllegalStateException(
            "No record of the window but its last applies: take a larger stageRecords");
      }
      if (skip > 0) {
        records = new ArrayList<>(records.subList(skip, size));
        landing = java.util.Arrays.copyOfRange(landing, skip, size);
        size -= skip;
      }
      if (!java.util.Arrays.equals(
          machine.encodeCheckpoint(state), machine.encodeCheckpoint(bench.finalState))) {
        throw new IllegalStateException("The window's folds end on another state than replay");
      }
      Runtime runtime = Runtime.getRuntime();
      System.gc();
      System.out.printf(
          "ReplayBench stages: the last %d of %d records (%d B) over %d tables: %d applied,"
              + " %d rejected, %d of the committed set; heap in use %d MB of %d MB%n",
          size, all, bytes(records), tables, applied, rejected, size - applied - rejected,
          (runtime.totalMemory() - runtime.freeMemory()) >> 20, runtime.maxMemory() >> 20);
    }
  }

  /**
   * The replica {@link #stageReplay} replays the window onto: the state before the window's
   * previous record with that record folded, so that it owns the maps a record changes. Made
   * before each invocation, untimed.
   */
  @State(Scope.Thread)
  public static class Replica {
    private CatalogState.Builder builder;
    private CommittedSet.Builder committed;
    private long intentions;

    @Setup(Level.Invocation)
    public void fold(Stages stages) {
      Replay.Result<CatalogState.Builder> folded =
          Replay.replayOnto(CatalogStateMachine.INSTANCE, stages.beforePrevious.toBuilder(),
              stages.committedBeforePrevious.toBuilder(), stages.logId,
              stages.intentionsBeforePrevious, List.of(stages.previous), null);
      builder = folded.builder();
      committed = folded.committed();
      intentions = folded.intentionRecords();
    }
  }

  // The stage benchmarks' runs: forks, warmup and measured iterations of STAGE_SECONDS each
  private static final int STAGE_FORKS = 3;
  private static final int STAGE_WARMUP = 10;
  private static final int STAGE_ITERATIONS = 10;
  private static final int STAGE_SECONDS = 5;

  private static final int DECODE = 1;
  private static final int WITNESS = 2;
  private static final int CHECK = 3;

  /** Decodes the window's records. */
  @Benchmark
  @Warmup(iterations = STAGE_WARMUP, time = STAGE_SECONDS)
  @Measurement(iterations = STAGE_ITERATIONS, time = STAGE_SECONDS)
  @Fork(value = STAGE_FORKS,
      jvmArgsAppend = {"-Xmx2g", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"})
  public void stageDecode(Stages stages, Records counter, Blackhole bh) {
    stages(stages, DECODE, bh);
    counter.records += stages.records.size();
  }

  /** Decodes the window's records, and extracts each table action's witness where it lands. */
  @Benchmark
  @Warmup(iterations = STAGE_WARMUP, time = STAGE_SECONDS)
  @Measurement(iterations = STAGE_ITERATIONS, time = STAGE_SECONDS)
  @Fork(value = STAGE_FORKS,
      jvmArgsAppend = {"-Xmx2g", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"})
  public void stageWitness(Stages stages, Records counter, Blackhole bh) {
    stages(stages, WITNESS, bh);
    counter.records += stages.records.size();
  }

  /** Decodes the window's records, and judges each where it lands, applying none. */
  @Benchmark
  @Warmup(iterations = STAGE_WARMUP, time = STAGE_SECONDS)
  @Measurement(iterations = STAGE_ITERATIONS, time = STAGE_SECONDS)
  @Fork(value = STAGE_FORKS,
      jvmArgsAppend = {"-Xmx2g", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"})
  public void stageCheck(Stages stages, Records counter, Blackhole bh) {
    stages(stages, CHECK, bh);
    counter.records += stages.records.size();
  }

  /** Replays the window: decodes, judges and applies each record, as replay does. */
  @Benchmark
  @Warmup(iterations = STAGE_WARMUP, time = STAGE_SECONDS)
  @Measurement(iterations = STAGE_ITERATIONS, time = STAGE_SECONDS)
  @Fork(value = STAGE_FORKS,
      jvmArgsAppend = {"-Xmx2g", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"})
  public Replay.Result<CatalogState.Builder> stageReplay(
      Stages stages, Replica replica, Records counter) {
    counter.records += stages.records.size();
    return Replay.replayOnto(CatalogStateMachine.INSTANCE, replica.builder, replica.committed,
        stages.logId, replica.intentions, stages.records, null);
  }

  /**
   * Replay's loop ({@link Replay#replayOnto}) over the window, up to stage {@code upTo}: each
   * record judged on the state it lands on, which nothing changes.
   */
  private static void stages(Stages stages, int upTo, Blackhole bh) {
    CatalogStateMachine machine = CatalogStateMachine.INSTANCE;
    List<byte[]> records = stages.records;
    for (int i = 0; i < records.size(); i++) {
      LogEnvelope.Record record = LogEnvelope.decodeRecord(records.get(i));
      if (!record.isIntention()) {
        bh.consume(record); // GC and PageOut records change only the committed set
        continue;
      }
      java.util.UUID id = record.id();
      if (!stages.committed.mayApply(id) || machine.skips(id) || !UuidV7.isV7(id)) {
        throw new IllegalStateException("A window record replay would not judge: " + id);
      }
      ProtoCodec.CatalogIntention intention = machine.decodeIntention(record.intention());
      for (ProtoCodec.Action action : intention.actions()) {
        if (action instanceof ProtoCodec.UpdateTableInlineAction) {
          ProtoCodec.UpdateTableInlineAction update = (ProtoCodec.UpdateTableInlineAction) action;
          if (update.deltaBytes != null) {
            bh.consume(update.table().delta()); // decoded once, for the check and the apply
          }
        }
      }
      CatalogState.Builder landing = stages.landing[i];
      if (upTo == WITNESS) {
        for (ProtoCodec.Action action : intention.actions()) {
          TableAction table = tableAction(action);
          if (table != null) {
            ReplayView view = ReplayView.of(landing, table.tableId());
            if (view.exists()) {
              bh.consume(landing.conflictEncoding().witness(table, view));
            }
          }
        }
      } else if (upTo == CHECK) {
        bh.consume(intention.verify(landing));
      }
      bh.consume(intention);
    }
  }

  /** The action as a conflict encoding sees it, if it is a table action the encoding judges. */
  private static TableAction tableAction(ProtoCodec.Action action) {
    if (action instanceof ProtoCodec.UpdateTableInlineAction) {
      return ((ProtoCodec.UpdateTableInlineAction) action).table();
    } else if (action instanceof ProtoCodec.UpdateTableLocationAction) {
      return ((ProtoCodec.UpdateTableLocationAction) action).table();
    } else if (action instanceof ProtoCodec.ReadTableAction) {
      return ((ProtoCodec.ReadTableAction) action).table();
    }
    return null;
  }

  private Replay.Result<CatalogState.Builder> replayAll() {
    LogEnvelope.Checkpoint envelope = LogEnvelope.decodeCheckpoint(checkpoint);
    return Replay.replayOnto(
        CatalogStateMachine.INSTANCE,
        CatalogStateMachine.INSTANCE.decodeCheckpoint(envelope.state()),
        CommittedSet.of(envelope.committed()).toBuilder(), envelope.logId(), 0, records, null);
  }

  /** The log: the one {@code log} names, or the one for these parameters, cached or captured. */
  private byte[] capturedLog() {
    if (!log.isEmpty()) {
      try {
        return Files.readAllBytes(Path.of(log));
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    Path cache =
        Path.of("target", "replay-bench",
            String.format("%s-%s-%s-c%d-e%d-t%d-f%d-p%d%s%s.log", mode, encoding, op, commits,
                expire, tables, files, partitions, last.equals("none") ? "" : "-" + last,
                block > 0 ? "-b" + block + "w" + window : ""));
    try {
      if (Files.exists(cache)) {
        return Files.readAllBytes(cache);
      }
      byte[] log = capture();
      Files.createDirectories(cache.getParent());
      Path tmp = Files.createTempFile(cache.getParent(), "capture", ".tmp");
      Files.write(tmp, log);
      Files.move(tmp, cache, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
      return log;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Commits the workload and returns the log: a checkpoint after setup, then every record. One
   * catalog that appends to its object and never compacts it creates the tables and then commits
   * the workload; the log's checkpoint is the replay of the object through the last create (a
   * catalog that replaced its object on every create would write a checkpoint of every table so
   * far each time, quadratic in {@code tables}).
   */
  private byte[] capture() {
    if (!op.equals("fast") && !op.equals("merge")) {
      throw new IllegalArgumentException("Unknown op: " + op);
    }
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    io.recordHistory(false);
    Map<String, String> props = new HashMap<>();
    props.put(CatalogProperties.WAREHOUSE_LOCATION, "mem:///wh");
    props.put("fileio.catalog.inline", String.valueOf(!mode.equals("pointer")));
    props.put("fileio.catalog.inline.manifests", String.valueOf(mode.equals("ml")));
    props.put(LogCatalog.LOAD_LAZY, String.valueOf(lazy));
    props.put(LogCatalogProperties.MAX_APPEND_COUNT, String.valueOf(Integer.MAX_VALUE));
    props.put(LogCatalogProperties.MAX_APPEND_SIZE, String.valueOf(Long.MAX_VALUE));
    props.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
    props.put(LogCatalogProperties.RACE_MIN_WAIT_MS, "0");
    props.put(LogCatalogProperties.SNAPSHOT_BLOCK, String.valueOf(block));
    props.put(LogCatalogProperties.SNAPSHOT_WINDOW, String.valueOf(window));
    FileIOCatalog setup = new FileIOCatalog("c", CATALOG, io, new HashMap<>());
    setup.initialize("c", props);
    setup.createNamespace(Namespace.of("ns"));
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "cat", Types.IntegerType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("cat").build();
    for (int t = 0; t < tables; t++) {
      org.apache.iceberg.catalog.Catalog.TableBuilder builder =
          setup.buildTable(TableIdentifier.of("ns", "t" + t), schema).withPartitionSpec(spec);
      if (last.equals("reinline")) {
        builder.withProperty(
            org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true");
      }
      builder.create();
    }
    int created = AtomicFileLog.decode(read(io)).records().size();

    FileIOCatalog catalog = new FileIOCatalog("c", CATALOG, io, new HashMap<>());
    catalog.initialize("c", props);
    List<Table> handles = new ArrayList<>();
    for (int t = 0; t < tables; t++) {
      handles.add(catalog.loadTable(TableIdentifier.of("ns", "t" + t)));
    }
    for (int i = 0; i < commits; i++) {
      Table table = handles.get(i % tables);
      org.apache.iceberg.AppendFiles append =
          op.equals("fast") ? table.newFastAppend() : table.newAppend();
      for (int f = 0; f < files; f++) {
        append.appendFile(
            DataFiles.builder(spec)
                .withPath("mem:///data/f" + i + "-" + f + ".parquet")
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .withPartitionPath("cat=" + ((i * files + f) % partitions))
                .build());
      }
      append.commit();
      if (expire > 0 && (i + 1) % expire == 0) {
        table.expireSnapshots().retainLast(expire).expireOlderThan(System.currentTimeMillis())
            .commit();
      }
    }
    Table t0 = handles.get(0);
    switch (last) {
      case "none":
        break;
      case "expire":
        t0.expireSnapshots()
            .expireSnapshotId(Iterables.getFirst(t0.snapshots(), null).snapshotId())
            .cleanExpiredFiles(false)
            .commit();
        break;
      case "schema":
        t0.updateSchema().addColumn("added", Types.IntegerType.get()).commit();
        break;
      case "stats":
        long current = t0.currentSnapshot().snapshotId();
        t0.updateStatistics()
            .setStatistics(new org.apache.iceberg.GenericStatisticsFile(
                current, "mem:///stats/" + current + ".puffin", 100, 10, List.of()))
            .commit();
        break;
      case "reinline":
        Map<String, String> inlineProps = new HashMap<>(props);
        inlineProps.put("fileio.catalog.inline", "true");
        inlineProps.put("fileio.catalog.inline.manifests", "true");
        FileIOCatalog inline = new FileIOCatalog("c", CATALOG, io, new HashMap<>());
        inline.initialize("c", inlineProps);
        if (!inline.reinline(TableIdentifier.of("ns", "t0"))) {
          throw new IllegalStateException("t0 does not fit inline");
        }
        break;
      default:
        throw new IllegalArgumentException("Unknown last: " + last);
    }
    // The setup's records folded into the checkpoint, as a compaction after the last create
    // would write it
    LogView object = AtomicFileLog.decode(read(io));
    List<byte[]> all = object.records();
    LogEnvelope.Checkpoint envelope =
        LogEnvelope.decodeCheckpoint(object.checkpoint().orElseThrow());
    Replay.Result<CatalogState.Builder> setupState =
        Replay.replayOnto(CatalogStateMachine.INSTANCE,
            CatalogStateMachine.INSTANCE.decodeCheckpoint(envelope.state()),
            CommittedSet.of(envelope.committed()).toBuilder(), envelope.logId(), 0,
            all.subList(0, created), null);
    CatalogState afterSetup = setupState.builder().build();
    if (!CatalogStateMachine.INSTANCE.pages(afterSetup).isEmpty()) {
      throw new IllegalStateException("The setup's checkpoint names pages");
    }
    byte[] checkpoint =
        LogEnvelope.encodeCheckpoint(envelope.logId(), setupState.committed().build().bytes(),
            CatalogStateMachine.INSTANCE.encodeCheckpoint(afterSetup));
    return AtomicFileLog.encode(checkpoint, new ArrayList<>(all.subList(created, all.size())));
  }

  private static byte[] read(InMemoryAtomicFileIO io) {
    try (SeekableInputStream in = io.newInputFile(CATALOG).newStream()) {
      return in.readAllBytes();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
