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

  // Two tables' fast appends, 200 of them: ids at 10/s span 20 s, so that the committed set
  // (blocks of 4 ids in the catalog module's tests) pages and a GC drops its pages
  private static Path longTrace(Path dir) throws Exception {
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse("{\"writers\": 1, \"tables\": 2, \"entries\": 200,"
            + " \"mix\": {\"fast_append\": 1.0}, \"snapshot_block\": 0}"),
        LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
    new LogTrace(config, dir).run();
    return dir.resolve("log.bin");
  }

  // Ids at 10/s in order (no lateness or skew), so a run's GC and paging see the same times
  private static BenchConfig timed(String more) {
    return BenchConfig.expand(
        BenchConfig.parse("{\"warmup_records\": 0, \"rate\": 10, \"arrivals\": \"uniform\","
            + " \"lateness_p50_ms\": 0, \"clocks\": 1, \"clock_skew_ms\": 0, " + more + "}"),
        IngestRun.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
  }

  private static List<JsonNode> ingest(Path log, Path dir, BenchConfig config) throws Exception {
    Files.createDirectories(dir);
    Map<String, Object> summary = new IngestRun(config, dir, log).run();
    assertThat(summary.get("rejected")).isEqualTo(0L);
    assertThat(summary.get("verified")).isEqualTo(true);
    return compactions(dir);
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
  void aCompactionSaysTheCommittedSetsPagesAtRest(@TempDir Path dir) throws Exception {
    Path log = longTrace(dir.resolve("trace"));
    String paging = "\"compact_every\": 10, \"committed\": \"page\", \"admission_s\": 1,"
        + " \"page_threshold_bytes\": 0, \"retention_s\": ";
    List<JsonNode> kept = ingest(log, dir.resolve("kept"), timed(paging + "3600"));
    List<JsonNode> dropped = ingest(log, dir.resolve("dropped"), timed(paging + "3"));

    // Kept for an hour, no page is dropped: the pages at rest are every page put so far
    long sealed = 0;
    long put = 0;
    for (JsonNode row : kept) {
      sealed += row.get("pages_sealed").asLong();
      put += row.get("page_bytes").asLong();
      assertThat(row.get("pages_dropped").asLong()).isZero();
      assertThat(row.get("pages").asLong()).isEqualTo(sealed);
      assertThat(row.get("committed_page_bytes").asLong()).isEqualTo(put);
    }
    assertThat(sealed).isGreaterThan(1);

    // Kept for 3 s, the GC records drop pages, whose bytes leave the store: what is at rest is
    // what the checkpoint names, less than every page put once one was dropped
    sealed = 0;
    put = 0;
    long gone = 0;
    for (JsonNode row : dropped) {
      sealed += row.get("pages_sealed").asLong();
      put += row.get("page_bytes").asLong();
      gone += row.get("pages_dropped").asLong();
      long pages = row.get("pages").asLong();
      long atRest = row.get("committed_page_bytes").asLong();
      assertThat(pages).isEqualTo(sealed - gone);
      assertThat(atRest == 0).isEqualTo(pages == 0);
      if (gone == 0) {
        assertThat(atRest).isEqualTo(put);
      } else {
        assertThat(atRest).isLessThan(put);
      }
    }
    assertThat(gone).isPositive();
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
