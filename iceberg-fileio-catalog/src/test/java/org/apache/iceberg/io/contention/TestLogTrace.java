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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.io.ContentionAccess;
import org.intentlog.Intention;
import org.intentlog.LogView;
import org.intentlog.Replay;
import org.intentlog.StateMachine;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.UuidV7;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The log generator: a trace depends on its configuration and seed alone (the scheduler's turns,
 * not the host's threads, order the writers), the oracle trace holds only entries that apply, and
 * a trace pages its tables' snapshots as its configuration says; and one writer's trace (generator
 * single) is what its writer committed, every entry applied.
 */
class TestLogTrace {

  private static final String WORKLOAD =
      "{\"writers\": 4, \"tables\": 2, \"entries\": 60, \"preload_commits\": 5,"
          + " \"mix\": {\"fast_append\": 0.6, \"property\": 0.2, \"validated_overwrite\": 0.2},"
          + " \"runtime_steps\": {\"validated_overwrite\": 6}, \"expire_every\": 20,"
          + " \"expire_retain\": 5, \"encoding\": \"manifest-window\", \"oracle\": %s}";

  private static Map<String, Object> trace(Path dir, boolean oracle) throws Exception {
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse(String.format(WORKLOAD, oracle)), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0);
    return new LogTrace(config, dir).run();
  }

  @Test
  void aTraceIsItsSeeds(@TempDir Path dir) throws Exception {
    Map<String, Object> first = trace(dir.resolve("a"), false);
    Map<String, Object> second = trace(dir.resolve("b"), false);

    for (String key : new String[] {"entries", "rejected", "rejection_reasons", "outcomes",
        "steps", "mean_window"}) {
      assertThat(second.get(key)).as(key).isEqualTo(first.get(key));
    }
    assertThat(Files.size(dir.resolve("a/log.bin"))).isPositive();
    assertThat(Files.readAllLines(dir.resolve("b/ops.jsonl")))
        .hasSameSizeAs(Files.readAllLines(dir.resolve("a/ops.jsonl")));
  }

  @Test
  void theOracleTraceHoldsOnlyEntriesThatApply(@TempDir Path dir) throws Exception {
    Map<String, Object> oracle = trace(dir, true);

    assertThat(oracle.get("rejected")).isEqualTo(0L);
    assertThat((Integer) oracle.get("entries")).isGreaterThanOrEqualTo(60);
  }

  private static final String PAGING =
      "{\"writers\": 1, \"tables\": 1, \"entries\": 40, \"preload_commits\": 0,"
          + " \"mix\": {\"fast_append\": 1.0}, \"snapshot_block\": %d, \"snapshot_window\": 1}";

  /** The snapshot pages a replay of the trace's log.bin seals, by name. */
  private static Map<String, byte[]> sealedPages(Path dir, int block) throws Exception {
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse(String.format(PAGING, block)), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0);
    new LogTrace(config, dir).run();
    LogView log = AtomicFileLog.decode(Files.readAllBytes(dir.resolve("log.bin")));
    return pages(ContentionAccess.machine(), log);
  }

  private static <S, B extends StateMachine.Builder<S>, I extends Intention<B>>
      Map<String, byte[]> pages(StateMachine<S, B, I> machine, LogView log) {
    S state = Replay.replay(machine, log.checkpoint().orElseThrow(), log.records(), null)
        .builder().build();
    return machine.pages(state);
  }

  @Test
  void aTracePagesSnapshotsAsItsConfigurationSays(@TempDir Path dir) throws Exception {
    assertThat(sealedPages(dir.resolve("paged"), 2)).isNotEmpty();
    assertThat(sealedPages(dir.resolve("unpaged"), 0)).isEmpty();
  }

  @Test
  void theCatalogsPagingHashesAsATraceWithoutTheKeys() {
    String without = "{\"entries\": 10}";
    String with = "{\"entries\": 10, \"snapshot_block\": 256, \"snapshot_window\": 1024}";
    String hash = BenchConfig.expand(BenchConfig.parse(without), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0).hash();

    assertThat(BenchConfig.expand(BenchConfig.parse(with), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0).hash()).isEqualTo(hash);
  }

  private static final String SINGLE =
      "{\"generator\": \"single\", \"writers\": %d, \"oracle\": true, \"tables\": 3,"
          + " \"entries\": 300, \"preload_commits\": 0, \"snapshot_block\": 0,"
          + " \"txn_tables\": 2, \"expire_every\": 100, \"expire_retain\": 20,"
          + " \"mix\": {\"merge_append\": 0.4, \"fast_append\": 0.1, \"validated_overwrite\": 0.1,"
          + " \"compaction\": 0.1, \"property\": 0.1, \"wap\": 0.1, \"catalog_txn\": 0.1}}";

  private static Map<String, Object> single(Path dir, int writers) throws Exception {
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse(String.format(SINGLE, writers)), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0);
    return new LogTrace(config, dir).run();
  }

  @Test
  @SuppressWarnings("unchecked")
  void aSingleWritersTraceReplaysToItsStateEveryEntryApplied(@TempDir Path dir) throws Exception {
    Map<String, Object> summary = single(dir, 1);

    assertThat(summary.get("verified")).isEqualTo(true);
    assertThat(summary.get("rejected")).isEqualTo(0L);
    assertThat((Integer) summary.get("entries")).isGreaterThanOrEqualTo(300);
    Map<String, Map<String, Long>> outcomes =
        (Map<String, Map<String, Long>>) summary.get("outcomes");
    assertThat(outcomes).containsKeys("merge_append", "catalog_txn", "expire");
    outcomes.forEach((kind, byOutcome) -> assertThat(byOutcome.keySet()).as(kind)
        .isSubsetOf("committed", "nothing_to_do"));
    assertThat(Files.readAllLines(dir.resolve("timeline.jsonl"))).isNotEmpty();
  }

  @Test
  void aSingleWriterIsOneOraclesWriter(@TempDir Path dir) {
    assertThatThrownBy(() -> single(dir, 4))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("writers 1");
  }

  @Test
  void theTurnsGeneratorHashesAsATraceWithoutTheKey() {
    String hash = BenchConfig.expand(BenchConfig.parse("{\"entries\": 10}"), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0).hash();

    assertThat(BenchConfig.expand(BenchConfig.parse("{\"entries\": 10, \"generator\": \"turns\"}"),
        LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0).hash()).isEqualTo(hash);
  }

  private static final String CLOCKED =
      "{\"generator\": \"single\", \"writers\": 1, \"oracle\": true, \"tables\": 2,"
          + " \"entries\": %d, \"preload_commits\": 2, \"snapshot_block\": %d, %s,"
          + " \"mix\": {\"merge_append\": 0.7, \"fast_append\": 0.1,"
          + " \"validated_overwrite\": 0.1, \"compaction\": 0.1}}";

  private static Map<String, Object> clocked(Path dir, int entries, String keys) throws Exception {
    return clocked(dir, entries, 0, keys);
  }

  private static Map<String, Object> clocked(Path dir, int entries, int block, String keys)
      throws Exception {
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse(String.format(CLOCKED, entries, block, keys)), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0);
    return new LogTrace(config, dir).run();
  }

  private static List<Map<String, Object>> rows(Path file) throws Exception {
    List<Map<String, Object>> rows = new ArrayList<>();
    for (String line : Files.readAllLines(file)) {
      rows.add(BenchConfig.MAPPER.readValue(line, LinkedHashMap.class));
    }
    return rows;
  }

  @Test
  @SuppressWarnings("unchecked")
  void aSingleWritersSimulatedClockStampsItsIdsAndAgesItsSnapshots(@TempDir Path dir)
      throws Exception {
    // 20 records a simulated second over 2 tables, late by ~50 ms, on 3 clocks 20 ms apart;
    // every 5 simulated seconds each table expires what is older than 5 s but its last 3
    Map<String, Object> summary = clocked(dir, 600, "\"sim_rate\": 10,"
        + " \"sim_rate_per\": \"table\", \"sim_lateness_p50_ms\": 50,"
        + " \"sim_lateness_p99_ms\": 200, \"sim_clocks\": 3, \"sim_clock_skew_ms\": 20,"
        + " \"expire_every\": 5, \"expire_every_unit\": \"sim_s\","
        + " \"expire_older_than_s\": 5, \"expire_retain\": 3");

    assertThat(summary.get("verified")).isEqualTo(true);
    assertThat(summary.get("rejected")).isEqualTo(0L);
    assertThat((Long) summary.get("expired")).isPositive();
    double simS = ((Number) summary.get("sim_s")).doubleValue();
    assertThat(simS).isBetween(20.0, 40.0);
    // The ids' times: from the clock's start, spread over the simulated run
    long start = 1767225600000L;
    List<Long> times = new ArrayList<>();
    for (byte[] record : AtomicFileLog.decode(Files.readAllBytes(dir.resolve("log.bin")))
        .records()) {
      times.add(UuidV7.timestampMs(LogEnvelope.decodeRecord(record).id()));
    }
    assertThat(times.stream().mapToLong(Long::longValue).min().getAsLong())
        .isBetween(start - 5_000, start + 1_000);
    assertThat(times.stream().mapToLong(Long::longValue).max().getAsLong())
        .isBetween(start + (long) (simS * 1000) - 5_000, start + (long) (simS * 1000) + 1_000);
    // Each expiry left only what is younger than its cutoff, or among the last 3: at most 10
    // simulated seconds of 10 commits a second, and 3, a table
    List<Map<String, Object>> expiries = rows(dir.resolve("ops.jsonl")).stream()
        .filter(op -> op.get("kind").equals("expire")).toList();
    assertThat(expiries).hasSizeGreaterThan(8);
    List<Map<String, Object>> timeline = rows(dir.resolve("timeline.jsonl"));
    assertThat(((Number) timeline.get(timeline.size() - 1).get("snapshots")).longValue())
        .isLessThan(2 * (10 * 10 + 3 + 10));
  }

  @Test
  void aSingleWritersExpiriesByCountKeepItsTablesShort(@TempDir Path dir) throws Exception {
    Map<String, Object> summary = clocked(dir, 400, "\"expire_every\": 20,"
        + " \"expire_every_unit\": \"commits\", \"expire_retain\": 10");

    assertThat(summary.get("verified")).isEqualTo(true);
    assertThat(summary.get("rejected")).isEqualTo(0L);
    assertThat((Long) summary.get("expired")).isGreaterThan(300L);
    List<Map<String, Object>> timeline = rows(dir.resolve("timeline.jsonl"));
    // each table: its last 10, and at most 19 commits since
    assertThat(((Number) timeline.get(timeline.size() - 1).get("snapshots")).longValue())
        .isLessThanOrEqualTo(2 * (10 + 19));
  }

  @Test
  void aPagingSingleWriterExpiresItsSealedSnapshots(@TempDir Path dir) throws Exception {
    // the writer seals blocks of 4 behind a window of 8, and expires what is older than 5
    // simulated seconds but its last 3: its expiries read sealed snapshots, from pages no
    // compaction has put
    Map<String, Object> summary = clocked(dir, 300, 4, "\"snapshot_window\": 8,"
        + " \"sim_rate\": 10, \"expire_every\": 10, \"expire_every_unit\": \"sim_s\","
        + " \"expire_older_than_s\": 5, \"expire_retain\": 3");

    assertThat(summary.get("verified")).isEqualTo(true);
    assertThat(summary.get("rejected")).isEqualTo(0L);
    assertThat((Long) summary.get("expired")).isPositive();
  }

  @Test
  void anAgeOrASimulatedPeriodNeedsTheSimulatedClock(@TempDir Path dir) {
    assertThatThrownBy(() -> clocked(dir, 10, "\"expire_every\": 5,"
        + " \"expire_older_than_s\": 60"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("simulated clock");
    assertThatThrownBy(() -> clocked(dir.resolve("b"), 10, "\"expire_every\": 5,"
        + " \"expire_every_unit\": \"sim_s\""))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("simulated clock");
  }

  @Test
  void theTurnsGeneratorRefusesTheSingleWritersClockAndExpiries(@TempDir Path dir) {
    for (String keys : List.of("\"sim_rate\": 10", "\"expire_every_unit\": \"commits\"",
        "\"expire_older_than_s\": 60")) {
      BenchConfig config = BenchConfig.expand(
          BenchConfig.parse("{\"writers\": 2, \"entries\": 10, " + keys + "}"),
          LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
      assertThatThrownBy(() -> new LogTrace(config, dir).run()).as(keys)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("generator single's");
    }
  }

  @Test
  void aTraceWithDrawnTimesIsIngestedAsDrawn() {
    BenchConfig workload = BenchConfig.expand(
        BenchConfig.parse("{\"generator\": \"single\", \"writers\": 1, \"oracle\": true,"
            + " \"sim_rate\": 100}"), LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
    BenchConfig retimed = BenchConfig.expand(
        BenchConfig.parse("{\"generate\": {\"sim_rate\": 100}, \"rate\": 1000}"),
        IngestRun.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
    BenchConfig asDrawn = BenchConfig.expand(
        BenchConfig.parse("{\"generate\": {\"sim_rate\": 100}, \"rate\": 0}"),
        IngestRun.DEFAULTS, ContentionRun.LATER_KEYS).get(0);

    assertThatThrownBy(() -> IngestBench.drawnAsIngested(retimed, workload))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("as drawn");
    IngestBench.drawnAsIngested(asDrawn, workload);
  }

  @Test
  void theNewKeysAtTheirDefaultsHashAsATraceWithoutThem() {
    String hash = BenchConfig.expand(BenchConfig.parse("{\"entries\": 10}"), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0).hash();

    assertThat(BenchConfig.expand(BenchConfig.parse("{\"entries\": 10, \"sim_rate\": 0,"
            + " \"expire_every_unit\": \"entries\", \"expire_older_than_s\": 0,"
            + " \"sim_start_ms\": 1767225600000}"),
        LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0).hash()).isEqualTo(hash);
  }
}
