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
package org.apache.iceberg.io.spark;

import static org.apache.iceberg.io.spark.Lakes.assertAlike;
import static org.apache.iceberg.io.spark.Lakes.describe;
import static org.apache.iceberg.io.spark.Lakes.sorted;
import static org.apache.iceberg.io.spark.Lakes.spark;
import static org.apache.iceberg.io.spark.Lakes.sql;
import static org.apache.iceberg.io.spark.Lakes.table;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Snapshot;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Structured Streaming: a file source streamed into a table (Iceberg's streaming sink, whose
 * restarts find the last epoch committed in the table's snapshot summaries), and the table read as
 * a micro-batch stream into a second table, each run three times from its checkpoint.
 */
@ExtendWith(SessionChecks.class)
class StreamingIT {

  private static final String SCHEMA = "id INT, kind STRING";

  private static void await(StreamingQuery query) {
    try {
      query.awaitTermination();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static void writeBatch(Path input, int batch) {
    StringBuilder lines = new StringBuilder();
    for (int i = 0; i < 4; i++) {
      int id = batch * 10 + i;
      lines.append(String.format("{\"id\": %d, \"kind\": \"%s\"}%n", id, i % 2 == 0 ? "x" : "y"));
    }
    try {
      Files.createDirectories(input);
      Files.writeString(input.resolve("batch-" + batch + ".json"), lines, StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Test
  void streamsInAndOutReadAlike() {
    Path dir = Path.of(System.getProperty("spark.it.dir", "target/spark-it"), "streaming");
    assertAlike(
        kind -> {
          String c = kind.catalog;
          String events = kind.name("streams", "events");
          String copy = kind.name("streams", "copy");
          sql("CREATE NAMESPACE %s.streams", c);
          sql("CREATE TABLE %s (%s) USING iceberg PARTITIONED BY (kind)", events, SCHEMA);
          sql("CREATE TABLE %s (%s) USING iceberg", copy, SCHEMA);
          Path input = dir.resolve(c).resolve("input");
          String sinkCheckpoint = dir.resolve(c).resolve("sink").toString();
          String sourceCheckpoint = dir.resolve(c).resolve("source").toString();

          for (int batch = 0; batch < 3; batch++) {
            writeBatch(input, batch);
            Lakes.unchecked(
                () ->
                    await(
                        spark()
                            .readStream()
                            .schema(SCHEMA)
                            .json(input.toString())
                            .writeStream()
                            .format("iceberg")
                            .outputMode("append")
                            .trigger(Trigger.AvailableNow())
                            .option("checkpointLocation", sinkCheckpoint)
                            .toTable(events)));
            Lakes.unchecked(
                () ->
                    await(
                        spark()
                            .readStream()
                            .format("iceberg")
                            .load(events)
                            .writeStream()
                            .format("iceberg")
                            .outputMode("append")
                            .trigger(Trigger.AvailableNow())
                            .option("checkpointLocation", sourceCheckpoint)
                            .toTable(copy)));
          }

          List<String> lines = new ArrayList<>();
          lines.add("events " + sorted(sql("SELECT * FROM %s", events)));
          lines.add("copy " + sorted(sql("SELECT * FROM %s", copy)));
          for (String name : List.of(events, copy)) {
            List<String> epochs = new ArrayList<>();
            for (Snapshot snapshot : Lakes.snapshotsBySequence(table(name)).values().stream()
                .map(id -> table(name).snapshot(id))
                .toList()) {
              Map<String, String> summary = snapshot.summary();
              epochs.add(summary.get("spark.sql.streaming.epochId"));
            }
            lines.add("epochs " + epochs);
          }
          lines.addAll(describe(events));
          lines.addAll(describe(copy));
          return lines;
        });
  }
}
