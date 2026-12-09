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

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The ingest benchmark's compactions at given positions ({@code compact_at}) instead of every
 * {@code compact_every} records: an unpaged run that reads its checkpoints only there writes, at
 * each, the checkpoint a compaction every {@code compact_every} records writes.
 */
class TestIngestCompactAt {

  private static final String AT = "10,30,70,150,200";

  // Two tables of u4's operation mix, an expiry every 50 entries keeping each table's last 5
  // snapshots, nothing paged: the unpaged arm of Figure 6b's expiry trace, small
  private static Path trace(Path dir) throws Exception {
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse("{\"writers\": 1, \"tables\": 2, \"entries\": 200,"
            + " \"mix\": {\"merge_append\": 0.85, \"fast_append\": 0.05,"
            + " \"validated_overwrite\": 0.05, \"compaction\": 0.05},"
            + " \"expire_every\": 50, \"expire_retain\": 5, \"snapshot_block\": 0}"),
        LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
    new LogTrace(config, dir).run();
    return dir.resolve("log.bin");
  }

  // Ids at 10/s in order (no lateness or skew: no record falls below a floor a GC raised) kept
  // 3 s, so that the GC records drop ids from the 30th record on
  private static BenchConfig config(String compactions) {
    return BenchConfig.expand(
        BenchConfig.parse("{\"warmup_records\": 0, \"rate\": 10, \"retention_s\": 3,"
            + " \"arrivals\": \"uniform\", \"lateness_p50_ms\": 0, \"clock_skew_ms\": 0,"
            + " \"batch\": 4, \"committed\": \"keep\", " + compactions + "}"),
        IngestRun.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
  }

  private static Map<Long, JsonNode> ingest(Path log, Path dir, BenchConfig config)
      throws Exception {
    Files.createDirectories(dir);
    Map<String, Object> summary = new IngestRun(config, dir, log).run();
    assertThat(summary.get("rejected")).isEqualTo(0L);
    assertThat(summary.get("verified")).isEqualTo(true);
    Map<Long, JsonNode> rows = new LinkedHashMap<>();
    for (String line : Files.readAllLines(dir.resolve("compactions.jsonl"))) {
      JsonNode row = BenchConfig.MAPPER.readTree(line);
      rows.put(row.get("position").asLong(), row);
    }
    return rows;
  }

  @Test
  void compactionsAtTheListedPositionsWriteTheCheckpointsOfACompactionEveryTenRecords(
      @TempDir Path dir) throws Exception {
    Path log = trace(dir.resolve("trace"));
    Map<Long, JsonNode> every = ingest(log, dir.resolve("every"), config("\"compact_every\": 10"));
    Map<Long, JsonNode> at = ingest(log, dir.resolve("at"),
        config("\"compact_every\": 10, \"compact_at\": \"" + AT + "\""));

    assertThat(new ArrayList<>(at.keySet())).containsExactly(10L, 30L, 70L, 150L, 200L);
    assertThat(every).hasSize(20);
    for (Map.Entry<Long, JsonNode> row : at.entrySet()) {
      JsonNode same = every.get(row.getKey());
      assertThat(row.getValue().get("checkpoint_sha256").asText())
          .as("the checkpoint at %d", row.getKey())
          .isEqualTo(same.get("checkpoint_sha256").asText());
      assertThat(row.getValue().get("checkpoint_bytes").asLong())
          .isEqualTo(same.get("checkpoint_bytes").asLong());
    }
    // the GC records dropped ids: the committed set at 200 is not every id since the first
    assertThat(at.get(200L).get("committed_bytes").asLong())
        .isLessThan(at.get(30L).get("committed_bytes").asLong() * 200 / 30);
  }

  @Test
  void compactAtListsPositivePositionsInAscendingOrder() {
    assertThat(IngestRun.compactAt(config("\"compact_at\": \"\""))).isEmpty();
    assertThat(IngestRun.compactAt(config("\"compact_at\": \" 10, 30 \"")))
        .containsExactly(10, 30);
    assertThatThrownBy(() -> IngestRun.compactAt(config("\"compact_at\": \"30,10\"")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("ascending");
    assertThatThrownBy(() -> IngestRun.compactAt(config("\"compact_at\": \"0,10\"")))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void anIngestWithoutPositionsHashesAsOneWithoutTheKey() {
    String hash = config("\"compact_every\": 10").hash();

    assertThat(config("\"compact_every\": 10, \"compact_at\": \"\"").hash()).isEqualTo(hash);
    assertThat(config("\"compact_every\": 10, \"compact_at\": \"" + AT + "\"").hash())
        .isNotEqualTo(hash);
  }
}
