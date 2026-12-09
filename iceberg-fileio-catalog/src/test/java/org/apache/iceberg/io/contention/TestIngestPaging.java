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
import java.util.List;
import java.util.Map;
import org.apache.iceberg.io.ContentionAccess;
import org.intentlog.fileio.AtomicFileLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The ingest benchmark's snapshot paging: the log's own, none ({@code snapshot_paging} off), or a
 * block and window ({@code 2/1}), which replay the same records onto the log's checkpoint with that
 * paging.
 */
class TestIngestPaging {

  // One table, its snapshots sealing two at a time one behind its last
  private static final String TRACE =
      "{\"writers\": 1, \"tables\": 1, \"entries\": 40, \"preload_commits\": %d,"
          + " \"mix\": {\"fast_append\": 1.0}, \"snapshot_block\": 2, \"snapshot_window\": 1}";

  private static Path trace(Path dir, int preload) throws Exception {
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse(String.format(TRACE, preload)), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0);
    new LogTrace(config, dir).run();
    return dir.resolve("log.bin");
  }

  private static BenchConfig ingestConfig(String paging) {
    return BenchConfig.expand(
        BenchConfig.parse("{\"compact_every\": 10, \"warmup_records\": 0,"
            + " \"snapshot_paging\": \"" + paging + "\"}"),
        IngestRun.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
  }

  private static Map<String, Object> ingest(Path log, Path dir, String paging) throws Exception {
    Files.createDirectories(dir);
    return new IngestRun(ingestConfig(paging), dir, log).run();
  }

  private static List<JsonNode> compactions(Path dir) throws Exception {
    List<JsonNode> rows = new ArrayList<>();
    for (String line : Files.readAllLines(dir.resolve("compactions.jsonl"))) {
      rows.add(BenchConfig.MAPPER.readTree(line));
    }
    return rows;
  }

  private static long sum(List<JsonNode> rows, String field) {
    return rows.stream().mapToLong(row -> row.get(field).asLong()).sum();
  }

  @Test
  void aLogIngestedWithoutPagingSealsNothingAndAppliesEveryRecord(@TempDir Path dir)
      throws Exception {
    Path log = trace(dir.resolve("trace"), 0);
    Map<String, Object> paged = ingest(log, dir.resolve("log"), "log");
    Map<String, Object> unpaged = ingest(log, dir.resolve("off"), "off");

    for (Map<String, Object> summary : List.of(paged, unpaged)) {
      assertThat(summary.get("rejected")).isEqualTo(0L);
      assertThat(summary.get("verified")).isEqualTo(true);
    }
    List<JsonNode> pagedRows = compactions(dir.resolve("log"));
    List<JsonNode> unpagedRows = compactions(dir.resolve("off"));
    assertThat(sum(pagedRows, "snapshot_pages_put")).isPositive();
    assertThat(sum(unpagedRows, "snapshot_pages_put")).isZero();
    assertThat(sum(unpagedRows, "sealed_blocks")).isZero();
    // the whole history inline, where the paged checkpoint holds the window and the sealed ids
    assertThat(unpagedRows.get(unpagedRows.size() - 1).get("state_bytes").asLong())
        .isGreaterThan(pagedRows.get(pagedRows.size() - 1).get("state_bytes").asLong());
  }

  @Test
  void aLogWithoutPagingIngestedWithABlockAndWindowSealsAsAPagedCatalog(@TempDir Path dir)
      throws Exception {
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse(String.format(TRACE, 0).replace("\"snapshot_block\": 2", "\"snapshot_block\": 0")),
        LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
    new LogTrace(config, dir.resolve("trace")).run();
    Path log = dir.resolve("trace").resolve("log.bin");
    Map<String, Object> unpaged = ingest(log, dir.resolve("log"), "log");
    Map<String, Object> paged = ingest(log, dir.resolve("paged"), "2/1");

    for (Map<String, Object> summary : List.of(paged, unpaged)) {
      assertThat(summary.get("rejected")).isEqualTo(0L);
      assertThat(summary.get("verified")).isEqualTo(true);
    }
    assertThat(sum(compactions(dir.resolve("log")), "snapshot_pages_put")).isZero();
    assertThat(sum(compactions(dir.resolve("paged")), "snapshot_pages_put")).isPositive();
  }

  @Test
  void aCheckpointWhoseTablesSealedABlockKeepsItsPaging(@TempDir Path dir) throws Exception {
    byte[] checkpoint = AtomicFileLog.decode(Files.readAllBytes(trace(dir, 10)))
        .checkpoint().orElseThrow();

    assertThatThrownBy(() -> ContentionAccess.withoutSnapshotPaging(checkpoint))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("sealed");
  }

  @Test
  void theLogsPagingHashesAsAnIngestWithoutTheKey() {
    String hash = BenchConfig.expand(BenchConfig.parse("{\"compact_every\": 10}"),
        IngestRun.DEFAULTS, ContentionRun.LATER_KEYS).get(0).hash();

    assertThat(ingestConfig("log").hash()).isNotEqualTo(ingestConfig("off").hash());
    assertThat(BenchConfig.expand(
            BenchConfig.parse("{\"compact_every\": 10, \"snapshot_paging\": \"log\"}"),
            IngestRun.DEFAULTS, ContentionRun.LATER_KEYS).get(0).hash())
        .isEqualTo(hash);
  }
}
