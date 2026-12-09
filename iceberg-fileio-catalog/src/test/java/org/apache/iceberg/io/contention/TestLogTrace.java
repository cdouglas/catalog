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
import java.util.Map;
import org.apache.iceberg.io.ContentionAccess;
import org.intentlog.Intention;
import org.intentlog.LogView;
import org.intentlog.Replay;
import org.intentlog.StateMachine;
import org.intentlog.fileio.AtomicFileLog;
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
}
