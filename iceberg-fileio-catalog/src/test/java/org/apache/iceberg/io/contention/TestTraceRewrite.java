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
import org.intentlog.LogView;
import org.intentlog.fileio.AtomicFileLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The trace rewrite strip-expiries (TraceRewrite): a single writer's trace less its expiries is the
 * trace the writer generates expiring nothing, record for record (renumbered), but for what the
 * system clock and Iceberg's random ids put in its records.
 */
class TestTraceRewrite {

  // A single writer's oracle trace of u4's operation mix on two inline-ML tables, each expiring
  // all but its last 5 snapshots every 20 of its commits
  private static final String TRACE = "{\"generator\": \"single\", \"writers\": 1,"
      + " \"oracle\": true, \"tables\": 2, \"partitions\": 8, \"preload_commits\": 0,"
      + " \"entries\": %d, \"encoding\": \"partition-vector\", \"snapshot_block\": 0,"
      + " \"mix\": {\"merge_append\": 0.85, \"fast_append\": 0.05,"
      + " \"validated_overwrite\": 0.05, \"compaction\": 0.05},"
      + " \"expire_every\": %d, \"expire_every_unit\": \"commits\", \"expire_retain\": 5}";

  private static Map<String, Object> generate(Path dir, int entries, int expireEvery)
      throws Exception {
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse(String.format(TRACE, entries, expireEvery)), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0);
    return new LogTrace(config, dir).run();
  }

  private static LogView log(Path dir) throws Exception {
    return AtomicFileLog.decode(Files.readAllBytes(dir.resolve("log.bin")));
  }

  @Test
  void aTraceLessItsExpiriesReplaysToItsTablesWithEverySnapshotTheyRemoved(@TempDir Path dir)
      throws Exception {
    Map<String, Object> generated = generate(dir.resolve("source"), 300, 20);
    Map<String, Object> summary =
        TraceRewrite.rewrite(TraceRewrite.STRIP_EXPIRIES, dir.resolve("source"), dir.resolve("s"));

    int stripped = (Integer) summary.get("stripped");
    assertThat(stripped).isGreaterThan(10);
    assertThat(summary.get("stripped_snapshots")).isEqualTo(((Number) generated.get("expired"))
        .intValue());
    assertThat(summary.get("entries")).isEqualTo(300 - stripped);
    assertThat(summary.get("verified")).isEqualTo(true);
    assertThat((Integer) summary.get("renumbered")).isGreaterThan(200);
    LogView rewritten = log(dir.resolve("s"));
    assertThat(rewritten.records()).hasSize(300 - stripped);
    assertThat(rewritten.checkpoint().orElseThrow())
        .isEqualTo(log(dir.resolve("source")).checkpoint().orElseThrow());
  }

  @Test
  void aTraceLessItsExpiriesIsTheTraceItsWriterGeneratesExpiringNothing(@TempDir Path dir)
      throws Exception {
    generate(dir.resolve("source"), 300, 20);
    LogView source = log(dir.resolve("source"));
    TraceRewrite.Stripped stripped = TraceRewrite.stripExpiries(source.records());
    int kept = stripped.records().size();
    // the same writer, seed and operations, expiring nothing, as far as the rewrite's entries
    generate(dir.resolve("plain"), kept, 0);
    LogView plain = log(dir.resolve("plain"));

    assertThat(plain.records()).hasSize(kept);
    List<String> differences = new ArrayList<>();
    for (int i = 0; i < kept; i++) {
      String a = TraceRewrite.shape(stripped.records().get(i));
      String b = TraceRewrite.shape(plain.records().get(i));
      if (!a.equals(b)) {
        differences.add(i + ": " + a + " / " + b);
      }
    }
    assertThat(differences).isEmpty();
    // and their checkpoints alike, compaction by compaction, but for the clock's and ids' bytes
    Path rewritten = dir.resolve("rewritten");
    Files.createDirectories(rewritten);
    Files.write(rewritten.resolve("log.bin"),
        AtomicFileLog.encode(0L, source.checkpoint().orElseThrow(), stripped.records()));
    List<JsonNode> a = ingest(rewritten.resolve("log.bin"), dir.resolve("ia"));
    List<JsonNode> b = ingest(dir.resolve("plain").resolve("log.bin"), dir.resolve("ib"));
    assertThat(a).hasSameSizeAs(b);
    for (int i = 0; i < a.size(); i++) {
      double x = a.get(i).get("checkpoint_bytes").asDouble();
      double y = b.get(i).get("checkpoint_bytes").asDouble();
      assertThat(Math.abs(x / y - 1)).as("checkpoint %d: %s and %s bytes", i, x, y)
          .isLessThan(0.01);
    }
  }

  private static List<JsonNode> ingest(Path log, Path dir) throws Exception {
    Files.createDirectories(dir);
    BenchConfig config = BenchConfig.expand(
        BenchConfig.parse("{\"compact_every\": 25, \"warmup_records\": 0}"),
        IngestRun.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
    Map<String, Object> summary = new IngestRun(config, dir, log).run();
    assertThat(summary.get("rejected")).isEqualTo(0L);
    List<JsonNode> rows = new ArrayList<>();
    for (String line : Files.readAllLines(dir.resolve("compactions.jsonl"))) {
      rows.add(BenchConfig.MAPPER.readTree(line));
    }
    return rows;
  }

  @Test
  void aTraceWithoutExpiriesIsItsOwnRewrite(@TempDir Path dir) throws Exception {
    generate(dir.resolve("plain"), 100, 0);
    LogView plain = log(dir.resolve("plain"));
    TraceRewrite.Stripped stripped = TraceRewrite.stripExpiries(plain.records());

    assertThat(stripped.expiries()).isZero();
    assertThat(stripped.records()).containsExactlyElementsOf(plain.records());
  }

  @Test
  void aTraceWhoseUpdatesDoNotFollowEachOtherIsRefused(@TempDir Path dir) throws Exception {
    generate(dir.resolve("source"), 60, 20);
    List<byte[]> records = new ArrayList<>(log(dir.resolve("source")).records());
    // a record of another writer's would follow a version its table had already passed
    records.add(records.get(records.size() - 1));

    assertThatThrownBy(() -> TraceRewrite.stripExpiries(records))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("not a single writer's trace");
  }

  @Test
  void aRewriteHashesApartFromItsSourceAndASourceAsBefore() {
    String trace = String.format(TRACE, 300, 20);
    BenchConfig source = BenchConfig.expand(BenchConfig.parse(trace), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0);
    BenchConfig plain = BenchConfig.expand(
        BenchConfig.parse(trace.replaceFirst("\\{", "{\"rewrite\": \"\", ")), LogTrace.DEFAULTS,
        ContentionRun.LATER_KEYS).get(0);
    BenchConfig rewrite = BenchConfig.expand(
        BenchConfig.parse(trace.replaceFirst("\\{", "{\"rewrite\": \"strip-expiries\", ")),
        LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0);

    assertThat(plain.hash()).isEqualTo(source.hash());
    assertThat(rewrite.hash()).isNotEqualTo(source.hash());
    assertThatThrownBy(() -> new LogTrace(rewrite, Path.of("unused")).run())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("rewrite");
  }
}
