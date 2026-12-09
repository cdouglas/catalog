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
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.iceberg.io.ContentionAccess;
import org.intentlog.CommittedSet;
import org.intentlog.Intention;
import org.intentlog.LogView;
import org.intentlog.Replay;
import org.intentlog.StateMachine;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.PageRef;
import org.intentlog.wire.UuidV7;

/**
 * One run of the ingest benchmark: a log the contention driver captured ({@code capture_log}: every
 * record real writers' commits landed, in order) replayed by one thread as fast as it can, as an
 * ingest service that tails the log would replay it, with no storage at all. It answers how fast a
 * reader can consume the log as the catalog grows, and how fast the catalog grows in bytes.
 *
 * <p>The log's ids are retimed to {@code rate} records/s (0: as captured): a production rate sets
 * how many ids the committed set holds within its retention. A trace whose ids' times the log
 * generator's simulated clock drew (its {@code sim_rate}, the same model) is ingested at rate 0,
 * as drawn (IngestBench refuses another rate, and a prefill). Records land at the rate, evenly or as
 * a Poisson process ({@code arrivals}), and an id's time is when its commit began, by its writer's
 * clock: its landing less a lognormal lateness ({@code lateness_p50_ms}, {@code lateness_p99_ms}),
 * plus the offset of one of {@code clocks} writer clocks ({@code clock_skew_ms}, the offsets'
 * standard deviation). So ids reach the committed set out of order, as they do in production. The captured GC records are dropped;
 * the run writes its own. Each {@code batch} records are folded onto the state, which is then built
 * (published, as a tailing reader would after each read; a batch ends where a compaction is due).
 * Every {@code compact_every} records (or at each position {@code compact_at} lists) a
 * compaction, as a compacting writer's: a GC record at the last record's time less {@code
 * retention_s}, then the checkpoint encoded, measured (its bytes, their parts and digest) and
 * discarded; every {@code decode_every}-th one is also decoded, as a reader that starts from it
 * would (timed apart from the ingest).
 *
 * <p>With {@code committed} = {@code page}, each compaction also pages the committed set, after its
 * GC record, as the runtime does (docs/COMMITTED_PAGING.md): the oldest blocks older than {@code
 * admission_s} before its last record, while the inline set is larger than {@code
 * page_threshold_bytes}; their pages are encoded and discarded (no store), and replay rejects ids
 * at or below the floor they raise. A GC record drops the pages wholly at or below its watermark,
 * which the compactor deletes; each compaction's row says how many pages it sealed and dropped, and
 * how many its checkpoint names and their bytes: those at rest in the store.
 *
 * <p>Snapshot paging is the capture's ({@code snapshot_block}, {@code snapshot_window}: its first
 * record fixes it), or the run's {@code snapshot_paging}: {@code off}, or {@code <block>/<window>},
 * which replays the same records onto the log's checkpoint with that paging, as a catalog created
 * with it would hold them (a log whose checkpoint has sealed no block; its writers' records must not depend on their
 * paging, as on a branch's head they do not). Where the log pages snapshots, replay seals each table's old snapshots into
 * blocks, and each compaction puts the pages its checkpoint names that no compaction has put, and
 * deletes the pages the records since dropped, as a compactor does; the pages are encoded and
 * discarded, and each compaction's row says how many and how large (and those in the store).
 *
 * <p>With {@code prefill}, the committed set starts as it is at steady state for the rate: {@code
 * rate} x {@code retention_s} ids, spread over the retention window before the log's first record,
 * which the run's GC records then age out. The measured pass stops after {@code max_ingest_s} of
 * ingest time.
 *
 * <p>The first {@code warmup_records} are replayed once first (without the prefill), for the JIT.
 * A run writes
 * windows.jsonl (per {@code window} records: the time folding and compacting them took) and
 * compactions.jsonl (per compaction: the checkpoint's size and where its bytes go, the tail it
 * replaced, the time to encode and to decode it), and checks that its final state is the one a
 * replay of the log as captured reaches.
 */
final class IngestRun {

  /** Every key, with its default. */
  static final String DEFAULTS =
      "{"
          + "\"label\": \"ingest\","
          + "\"repetition\": 0,"
          // the workload: a contention configuration, run with store none and capture_log; or a
          // log generator's (LogTrace), whose trace is ingested instead
          + "\"capture\": {},"
          + "\"generate\": {},"
          // the log's production rate, records/s, its ids retimed to it (0: as captured)
          + "\"rate\": 1000,"
          // the committed set's GC window (fileio.catalog.committed.retention.ms: 30 min)
          + "\"retention_s\": 1800,"
          // when records land: uniform (one every 1/rate s) or poisson (a Poisson process)
          + "\"arrivals\": \"poisson\","
          // how long before landing a record's commit minted its id: a lognormal of this median
          // and 99th percentile (0: none). The default is the latency of a fast append with 16
          // writers on S3 Express under manifest-window (campaign c8-fold at 56facd8): an
          // operation's latency, which bounds its last commit's from above
          + "\"lateness_p50_ms\": 585,"
          + "\"lateness_p99_ms\": 2980,"
          // the writers' clocks, each offset by a normal of this standard deviation
          + "\"clocks\": 16,"
          + "\"clock_skew_ms\": 10,"
          // records between compactions (fileio.catalog.max.append.count); 0: none
          + "\"compact_every\": 100,"
          // or compactions only at these positions (records ingested, ascending, comma-separated:
          // "1000,3000,10000"), compact_every ignored: a run that reads its checkpoints only there
          + "\"compact_at\": \"\","
          // records folded before the state is built, as one read of a tailing reader returns
          + "\"batch\": 1,"
          + "\"window\": 2000,"
          + "\"warmup_records\": 20000,"
          // compactions between decodes of the checkpoint (a cold reader); 0: none
          + "\"decode_every\": 10,"
          // start with the committed set the rate holds at steady state: rate x retention ids,
          // spread over the retention window before the log's first record
          + "\"prefill\": false,"
          // keep: the committed set as the catalog keeps it; discard: no ids kept (replay dedups
          // within a batch only) and checkpoints carry none, what the set costs: a bound for
          // keeping it out of the checkpoint and the replica; page: as kept, each compaction
          // paging its oldest blocks older than admission_s while the inline set is larger than
          // page_threshold_bytes (docs/COMMITTED_PAGING.md), the pages encoded and discarded
          + "\"committed\": \"keep\","
          // the admission window A (fileio.catalog.committed.admission.ms: 5 min) and threshold T
          // (fileio.catalog.committed.page.threshold: 1 MiB) of committed = page
          + "\"admission_s\": 300,"
          + "\"page_threshold_bytes\": 1048576,"
          // snapshot paging: the log's (log), as its checkpoint or first record fixed it; none
          // (off): the log's checkpoint with block 0, as a catalog created without paging holds
          // it, so the same records seal nothing; or <block>/<window> (256/1024, the catalog's
          // defaults), as a catalog created with that paging holds it (a log whose checkpoint has
          // sealed no block)
          + "\"snapshot_paging\": \"log\","
          // stop the measured pass after this much ingest time (the windows say how far it got)
          + "\"max_ingest_s\": 300"
          + "}";

  private final BenchConfig config;
  private final Path dir;
  private final Path log;

  IngestRun(BenchConfig config, Path dir, Path log) {
    this.config = config;
    this.dir = dir;
    this.log = log;
  }

  Map<String, Object> run() throws IOException {
    LogView captured = AtomicFileLog.decode(Files.readAllBytes(log));
    byte[] checkpoint = captured.checkpoint().orElseThrow();
    String snapshotPaging = config.string("snapshot_paging");
    if (snapshotPaging.equals("off")) {
      checkpoint = ContentionAccess.withoutSnapshotPaging(checkpoint);
    } else if (snapshotPaging.matches("[0-9]+/[0-9]+")) {
      String[] paging = snapshotPaging.split("/");
      checkpoint = ContentionAccess.withSnapshotPaging(
          checkpoint, Integer.parseInt(paging[0]), Integer.parseInt(paging[1]));
    } else if (!snapshotPaging.equals("log")) {
      throw new IllegalArgumentException(
          "snapshot_paging is log, off or <block>/<window>, not " + snapshotPaging);
    }
    List<byte[]> records = retimed(captured.records(), Ids.of(config));
    return ingest(ContentionAccess.machine(), checkpoint, captured.records(), records);
  }

  private <S, B extends StateMachine.Builder<S>, I extends Intention<B>> Map<String, Object> ingest(
      StateMachine<S, B, I> machine, byte[] checkpoint, List<byte[]> original, List<byte[]> records)
      throws IOException {
    int warmup = Math.min(records.size(), config.integer("warmup_records"));
    pass(machine, checkpoint, records.subList(0, warmup), null, null, null, Long.MAX_VALUE);
    System.gc();

    CommittedSet prefill = config.bool("prefill") && !discard()
        ? prefill(UuidV7.timestampMs(LogEnvelope.decodeRecord(records.get(0)).id()),
            Ids.of(config), config.number("retention_s"), config.longValue("repetition"))
        : null;
    Pass<S> measured;
    try (BufferedWriter windows = writer("windows.jsonl");
        BufferedWriter compactions = writer("compactions.jsonl")) {
      measured = pass(machine, checkpoint, records, prefill, windows, compactions,
          (long) (config.number("max_ingest_s") * 1e9));
    }

    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("records", records.size());
    summary.put("record_bytes", records.stream().mapToLong(r -> r.length).sum());
    summary.put("ingested", measured.records);
    summary.put("ingest_s", measured.nanos / 1e9);
    summary.put("records_s", measured.records / (measured.nanos / 1e9));
    summary.put("compactions", measured.compactions);
    summary.put("prefill_ids", prefill != null ? prefill.ids().size() : 0);
    summary.put("committed", config.string("committed"));
    // The log as captured, replayed once more to say why each record its writers' commits landed
    // but replay rejected did not apply (a conflict their retry, if any, followed): the trace's
    // conflicts by reason, whatever the run's timing
    Map<String, Long> reasons = new TreeMap<>();
    S whole = Replay.replay(machine, checkpoint, original, null,
            (id, reason) -> reasons.merge(reason != null ? reason : "unexplained", 1L, Long::sum))
        .builder().build();
    long rejected = reasons.values().stream().mapToLong(Long::longValue).sum();
    summary.put("rejected", rejected);
    summary.put("rejection_reasons", reasons);
    // the entries that applied, per second of ingest: committed operations (goodput), where every
    // operation is one entry
    summary.put("goodput_s",
        measured.records / (measured.nanos / 1e9) * (records.size() - rejected) / records.size());
    if (measured.records == records.size()) {
      // The same state as a replay of the log as captured: retiming and the run's own GC records
      // change the committed set, not what applies
      summary.put("verified",
          Arrays.equals(machine.encodeCheckpoint(whole), machine.encodeCheckpoint(measured.state)));
    }
    return summary;
  }

  private boolean discard() {
    String committed = config.string("committed");
    if (!committed.equals("keep") && !committed.equals("discard") && !committed.equals("page")) {
      throw new IllegalArgumentException("committed is keep, discard or page, not " + committed);
    }
    return committed.equals("discard");
  }

  private boolean paging() {
    return !discard() && config.string("committed").equals("page");
  }

  /**
   * How a run times its ids: records land at {@code rate} records/s, evenly or as a Poisson
   * process, and an id's time is its landing less its commit's lateness (lognormal, from its median
   * and 99th percentile; none if the median is 0), plus the offset of its writer's clock (one of
   * {@code clocks}, each a normal of standard deviation {@code skewMs}), in ms.
   */
  record Ids(double rate, boolean poisson, double latenessP50Ms, double latenessP99Ms, int clocks,
      double skewMs) {
    /** One every 1/rate s, minted as it lands: the ids in order, evenly spaced. */
    static Ids uniform(double rate) {
      return new Ids(rate, false, 0, 0, 1, 0);
    }

    static Ids of(BenchConfig config) {
      String arrivals = config.string("arrivals");
      if (!arrivals.equals("uniform") && !arrivals.equals("poisson")) {
        throw new IllegalArgumentException("arrivals is uniform or poisson, not " + arrivals);
      }
      return new Ids(config.number("rate"), arrivals.equals("poisson"),
          config.number("lateness_p50_ms"), config.number("lateness_p99_ms"),
          config.integer("clocks"), config.number("clock_skew_ms"));
    }

    /** Each record's time, relative to the first's landing, as {@link #next} draws them. */
    Clock clock(long seed) {
      return new Clock(this, new java.util.Random(seed));
    }
  }

  /** Draws the times of successive records' ids: see {@link Ids}. */
  static final class Clock {
    // Standard normal quantile of 0.99, to fit a lognormal to a median and 99th percentile
    private static final double Z99 = 2.3263478740408408;

    private final Ids ids;
    private final java.util.Random random;
    private final double[] offsets;
    private final double mu;
    private final double sigma;
    private long count = 0;
    private double landing = 0;

    private Clock(Ids ids, java.util.Random random) {
      this.ids = ids;
      this.random = random;
      this.offsets = new double[Math.max(1, ids.clocks())];
      for (int i = 0; i < offsets.length && ids.skewMs() > 0; i++) {
        offsets[i] = random.nextGaussian() * ids.skewMs();
      }
      this.mu = ids.latenessP50Ms() > 0 ? Math.log(ids.latenessP50Ms()) : 0;
      this.sigma = ids.latenessP50Ms() > 0
          ? Math.max(0, Math.log(ids.latenessP99Ms() / ids.latenessP50Ms())) / Z99
          : 0;
    }

    /** The landing time of the next record, ms after the first's. */
    double land() {
      if (ids.poisson()) {
        if (count > 0) {
          landing += -Math.log(1 - random.nextDouble()) * 1000.0 / ids.rate();
        }
      } else {
        landing = count * 1000.0 / ids.rate();
      }
      count++;
      return landing;
    }

    /** The next record's id time, ms after the first's landing. */
    double next() {
      return land() + jitter();
    }

    /** How far an id's time is from its record's landing: less its lateness, plus its skew. */
    double jitter() {
      double by = 0;
      if (ids.latenessP50Ms() > 0) {
        by -= Math.exp(mu + sigma * random.nextGaussian());
      }
      if (ids.skewMs() > 0) {
        by += offsets[random.nextInt(offsets.length)];
      }
      return by;
    }
  }

  /**
   * The committed set at steady state: the ids of the records that landed in the retention window
   * before the first record, timed by {@code ids} (seeded, so every run of a configuration has the
   * same).
   */
  static CommittedSet prefill(long first, Ids ids, double retentionS, long repetition) {
    long retentionMs = (long) (1000 * retentionS);
    java.util.Random random = new java.util.Random(repetition * 31 + 7);
    Clock clock = ids.clock(repetition * 31 + 11);
    CommittedSet set = CommittedSet.EMPTY;
    boolean more = true;
    while (more) {
      CommittedSet.Builder chunk = set.toBuilder();
      for (int i = 0; i < 1_000_000; i++) {
        double landing = clock.land();
        if (landing >= retentionMs) {
          more = false;
          break;
        }
        long at = first - retentionMs + (long) Math.floor(landing + clock.jitter());
        chunk.add(UuidV7.newUuidV7(Math.max(1L, at), random));
      }
      set = chunk.build();
    }
    return set;
  }

  private static final class Pass<S> {
    private final S state;
    private final int records;
    private final long nanos;
    private final int compactions;

    Pass(S state, int records, long nanos, int compactions) {
      this.state = state;
      this.records = records;
      this.nanos = nanos;
      this.compactions = compactions;
    }
  }

  /**
   * Replays {@code records} onto the checkpoint (its committed set merged with {@code prefill} if
   * given), writing windows and compactions if given, until {@code maxNanos} of ingest time.
   */
  private <S, B extends StateMachine.Builder<S>, I extends Intention<B>> Pass<S> pass(
      StateMachine<S, B, I> machine, byte[] checkpoint, List<byte[]> records,
      CommittedSet prefill, BufferedWriter windows, BufferedWriter compactions, long maxNanos)
      throws IOException {
    int batch = config.integer("batch");
    int compactEvery = config.integer("compact_every");
    int[] compactAt = compactAt(config);
    int window = config.integer("window");
    int decodeEvery = config.integer("decode_every");
    long retentionMs = 1000L * config.longValue("retention_s");
    boolean paging = paging();
    long admissionMs = (long) (1000 * config.number("admission_s"));
    long threshold = config.longValue("page_threshold_bytes");

    LogEnvelope.Checkpoint envelope = LogEnvelope.decodeCheckpoint(checkpoint);
    UUID logId = envelope.logId();
    S state = machine.decodeCheckpoint(envelope.state()).build();
    boolean discard = discard();
    CommittedSet committed = discard ? CommittedSet.EMPTY : CommittedSet.of(envelope.committed());
    if (prefill != null) {
      CommittedSet.Builder merged = prefill.toBuilder();
      committed.ids().forEach(merged::add);
      committed = merged.build();
    }
    long intentions = 0;
    // The snapshot pages stored, by name: put by a compaction, deleted after one once dropped
    Map<String, Integer> livePages = new HashMap<>();
    // The committed set's pages stored, by name: put by the compaction that sealed the block,
    // deleted by the one whose GC record dropped it (a page the log's checkpoint names, put before
    // the run, is not counted)
    Map<String, Integer> liveCommittedPages = new HashMap<>();

    long totalNanos = 0;
    int compactionCount = 0;
    int sinceCompaction = 0;
    long tailBytes = 0;
    long foldNanos = 0;
    long compactNanos = 0;
    int windowRecords = 0;
    long windowBytes = 0;
    int at = 0;
    int nextAt = 0; // compactAt's first position past at
    while (at < records.size() && totalNanos < maxNanos) {
      // A batch ends where a compaction is due, so compactions come every compact_every records
      // (or at compact_at's positions) whatever the batch
      while (nextAt < compactAt.length && compactAt[nextAt] <= at) {
        nextAt++;
      }
      long due = compactAt.length > 0
          ? (nextAt < compactAt.length ? compactAt[nextAt] - at : Long.MAX_VALUE)
          : (compactEvery > 0 ? compactEvery - sinceCompaction : Long.MAX_VALUE);
      int end = (int) Math.min(records.size(), at + Math.min(batch, due));
      List<byte[]> chunk = records.subList(at, end);
      long t0 = System.nanoTime();
      Replay.Result<B> result =
          Replay.replayOnto(machine, machine.toBuilder(state), committed.toBuilder(), logId,
              intentions, chunk, null);
      state = result.builder().build();
      committed = discard ? CommittedSet.EMPTY : result.committed().build();
      intentions = result.intentionRecords();
      foldNanos += System.nanoTime() - t0;

      long bytes = 0;
      for (byte[] record : chunk) {
        bytes += record.length;
      }
      windowRecords += chunk.size();
      windowBytes += bytes;
      tailBytes += bytes;
      sinceCompaction += chunk.size();
      at = end;

      boolean compact = compactAt.length > 0
          ? nextAt < compactAt.length && end == compactAt[nextAt]
          : compactEvery > 0 && sinceCompaction >= compactEvery;
      if (compact) {
        long c0 = System.nanoTime();
        long last = UuidV7.timestampMs(LogEnvelope.decodeRecord(records.get(end - 1)).id());
        long watermark = last - retentionMs;
        // the committed set's pages the GC record drops, which the compactor then deletes
        List<PageRef> droppedCommitted = List.of();
        if (watermark > 0 && !discard) {
          CommittedSet.Builder gc = committed.toBuilder().advanceHorizon(watermark);
          droppedCommitted = gc.droppedPages();
          committed = gc.build();
        }
        for (PageRef page : droppedCommitted) {
          liveCommittedPages.remove(page.name());
        }
        // As a compactor pages after its GC: the oldest blocks older than A, while the inline set
        // is larger than T, each page's body encoded (a compactor puts it) and discarded
        int sealed = 0;
        long pageBytes = 0;
        while (paging && committed.inlineBytes() > threshold) {
          CommittedSet.Seal seal = committed.sealable(last - admissionMs);
          if (seal == null) {
            break;
          }
          int length = seal.page(logId).length;
          pageBytes += length;
          liveCommittedPages.put(seal.name(), length);
          committed = committed.pagedOut(seal.record());
          sealed++;
        }
        // As a compactor puts the pages of the snapshot blocks the state's records sealed before
        // its checkpoint, which names them (StateMachine#pages), encoded and discarded; and once
        // its checkpoint has landed, deletes those they dropped. Either way the state then holds
        // no page's bytes and no dropped page, as a compacting writer's replica does after.
        Map<String, byte[]> snapshotPages = machine.pages(state);
        long snapshotPageBytes = 0;
        for (Map.Entry<String, byte[]> page : snapshotPages.entrySet()) {
          snapshotPageBytes += page.getValue().length;
          livePages.put(page.getKey(), page.getValue().length);
        }
        byte[] stateBytes = machine.encodeCheckpoint(state);
        byte[] encoded = LogEnvelope.encodeCheckpoint(logId, committed.bytes(), stateBytes);
        machine.pagesPut(state, snapshotPages.keySet());
        java.util.Collection<String> droppedPages = machine.droppedPages(state);
        for (String name : droppedPages) {
          livePages.remove(name);
        }
        machine.pagesDeleted(state, droppedPages);
        long encodeNanos = System.nanoTime() - c0;
        compactNanos += encodeNanos;
        compactionCount++;
        if (compactions != null) {
          Map<String, Object> row = new LinkedHashMap<>();
          row.put("position", end);
          row.put("checkpoint_bytes", encoded.length);
          row.put("committed_bytes", committed.encodedSize());
          if (paging) {
            // the committed set's pages: those this compaction sealed and the bytes it put, those
            // its GC record dropped, and those its checkpoint names, in the store, and their bytes
            row.put("pages_sealed", sealed);
            row.put("page_bytes", pageBytes);
            row.put("pages_dropped", droppedCommitted.size());
            row.put("pages", committed.pages().size());
            row.put("committed_page_bytes",
                liveCommittedPages.values().stream().mapToLong(Integer::longValue).sum());
            row.put("inline_ids_bytes", committed.inlineBytes());
          }
          row.put("state_bytes", stateBytes.length);
          ContentionAccess.checkpointSizes(stateBytes).forEach(row::put);
          // Snapshot paging's pages (docs/SNAPSHOT_PAGING.md): those this compaction put, those
          // its records dropped, and those its checkpoint names, live in the store
          row.put("snapshot_pages_put", snapshotPages.size());
          row.put("snapshot_page_bytes_put", snapshotPageBytes);
          row.put("snapshot_pages_dropped", droppedPages.size());
          row.put("snapshot_pages", livePages.size());
          row.put("snapshot_page_bytes",
              livePages.values().stream().mapToLong(Integer::longValue).sum());
          row.put("tail_records", sinceCompaction);
          row.put("tail_bytes", tailBytes);
          row.put("encode_ms", encodeNanos / 1e6);
          // the checkpoint's SHA-256 (hex), so that two runs' checkpoints at a position compare
          // byte for byte
          row.put("checkpoint_sha256", sha256(encoded));
          if (decodeEvery > 0 && compactionCount % decodeEvery == 0) {
            long d0 = System.nanoTime();
            Replay.replay(machine, encoded, List.of(), null).builder().build();
            row.put("decode_ms", (System.nanoTime() - d0) / 1e6);
          }
          write(compactions, row);
        }
        sinceCompaction = 0;
        tailBytes = 0;
        intentions = 0;
      }

      // A window also ends when the pass's time is up, so a slow pass stops within a batch of it
      boolean timeUp = totalNanos + foldNanos + compactNanos >= maxNanos;
      if (windowRecords >= window || at == records.size() || timeUp) {
        totalNanos += foldNanos + compactNanos;
        if (windows != null) {
          Map<String, Object> row = new LinkedHashMap<>();
          row.put("position", at);
          row.put("records", windowRecords);
          row.put("record_bytes", windowBytes);
          row.put("fold_ms", foldNanos / 1e6);
          row.put("compact_ms", compactNanos / 1e6);
          row.put("elapsed_s", totalNanos / 1e9);
          row.put("records_s", windowRecords / ((foldNanos + compactNanos) / 1e9));
          row.put("committed_bytes", committed.encodedSize());
          row.put("heap_used",
              Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory());
          write(windows, row);
        }
        foldNanos = 0;
        compactNanos = 0;
        windowRecords = 0;
        windowBytes = 0;
      }
    }
    return new Pass<>(state, at, totalNanos, compactionCount);
  }

  /**
   * The intention records, their ids retimed by {@code ids} from the first one's time (keeping
   * each id's random bits; a copy of a record keeps its copy's id), without the GC records.
   */
  static List<byte[]> retimed(List<byte[]> original, Ids ids) {
    double rate = ids.rate();
    Clock clock = ids.clock(17);
    List<byte[]> records = new ArrayList<>(original.size());
    Map<UUID, UUID> retimed = new HashMap<>();
    long start = -1;
    for (byte[] bytes : original) {
      LogEnvelope.Record record = LogEnvelope.decodeRecord(bytes);
      if (!record.isIntention()) {
        continue;
      }
      if (rate <= 0) {
        records.add(bytes);
        continue;
      }
      if (start < 0) {
        start = UuidV7.timestampMs(record.id());
      }
      UUID id = retimed.get(record.id());
      if (id == null) {
        long at = Math.max(1L, start + (long) Math.floor(clock.next()));
        id = UuidV7.fromTimestampAndRandom(at, UuidV7.packRandomBits(record.id()), 0);
        retimed.put(record.id(), id);
      }
      records.add(LogEnvelope.encodeRecord(id, record.intention()));
    }
    return records;
  }

  /**
   * The positions {@code compact_at} lists (records ingested, ascending), or none: a compaction
   * every {@code compact_every} records.
   */
  static int[] compactAt(BenchConfig config) {
    String listed = config.string("compact_at").trim();
    if (listed.isEmpty()) {
      return new int[0];
    }
    int[] positions =
        Arrays.stream(listed.split(",")).map(String::trim).mapToInt(Integer::parseInt).toArray();
    for (int i = 0; i < positions.length; i++) {
      if (positions[i] <= 0 || (i > 0 && positions[i] <= positions[i - 1])) {
        throw new IllegalArgumentException(
            "compact_at lists positive positions in ascending order, not " + listed);
      }
    }
    return positions;
  }

  private static String sha256(byte[] bytes) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private BufferedWriter writer(String name) throws IOException {
    return Files.newBufferedWriter(dir.resolve(name), StandardCharsets.UTF_8);
  }

  private static void write(BufferedWriter out, Map<String, Object> row) throws IOException {
    out.write(BenchConfig.MAPPER.writeValueAsString(row));
    out.newLine();
  }
}
