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
package org.apache.iceberg.io.flink;

import static org.apache.iceberg.io.flink.Flinks.assertAlike;
import static org.apache.iceberg.io.flink.Flinks.assertSealed;
import static org.apache.iceberg.io.flink.Flinks.assertStorage;
import static org.apache.iceberg.io.flink.Flinks.batch;
import static org.apache.iceberg.io.flink.Flinks.describe;
import static org.apache.iceberg.io.flink.Flinks.exec;
import static org.apache.iceberg.io.flink.Flinks.query;
import static org.apache.iceberg.io.flink.Flinks.snapshotsBySequence;
import static org.apache.iceberg.io.flink.Flinks.sorted;
import static org.apache.iceberg.io.flink.Flinks.streaming;
import static org.apache.iceberg.io.flink.Flinks.table;
import static org.apache.iceberg.io.flink.Flinks.text;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Flink's reads of a table deep enough that FileIOCatalog seals its oldest snapshots into pages (a
 * block of 4 behind a window of 8): each snapshot by id, a tag and a branch on sealed snapshots, an
 * incremental range, a time, and a streaming read from an old snapshot, which plans each snapshot
 * after it as it comes.
 */
@ExtendWith(UnclosedFileIOs.class)
class ReadsIT {

  /** The streaming rows of {@code sql} until none has come for {@code quietMs}. */
  private static List<String> streamUntilQuiet(String sql, long quietMs, Runnable meanwhile)
      throws Exception {
    BlockingQueue<String> rows = new LinkedBlockingQueue<>();
    List<String> read = new ArrayList<>();
    try (CloseableIterator<Row> it = streaming().executeSql(sql).collect()) {
      Thread reader =
          new Thread(
              () -> {
                try {
                  while (it.hasNext()) {
                    rows.add(text(it.next()));
                  }
                } catch (RuntimeException e) {
                  // the iterator closed: the job is cancelled
                }
              },
              "streaming-read");
      reader.setDaemon(true);
      reader.start();
      meanwhile.run();
      long deadline = System.currentTimeMillis() + 120_000;
      while (System.currentTimeMillis() < deadline) {
        String row = rows.poll(quietMs, TimeUnit.MILLISECONDS);
        if (row == null && !read.isEmpty()) {
          break;
        }
        if (row != null) {
          read.add(row);
        }
      }
    }
    return sorted(read);
  }

  @Test
  void readsOfADeepTableReadAlike() {
    assertAlike(
        kind -> {
          TableEnvironment env = batch();
          String t = kind.name("history", "events");
          exec(env, "CREATE DATABASE %s.history", kind.catalog);
          exec(
              env,
              "CREATE TABLE %s (id INT, part STRING) PARTITIONED BY (part) "
                  + "WITH ('format-version'='2')",
              t);
          for (int i = 0; i < 14; i++) {
            exec(env, "INSERT INTO %s VALUES (%d, 'p%d'), (%d, 'q')", t, 2 * i, i % 3, 2 * i + 1);
          }
          Map<Long, Long> ids = snapshotsBySequence(table(kind, "history", "events"));
          Table table = table(kind, "history", "events");
          table.manageSnapshots().createTag("old", ids.get(3L)).commit();
          table.manageSnapshots().createBranch("side", ids.get(5L)).commit();
          exec(env, "INSERT INTO %s /*+ OPTIONS('branch'='side') */ VALUES (100, 'side')", t);
          long asOf = table(kind, "history", "events").snapshot(ids.get(7L)).timestampMillis();

          List<String> lines = new ArrayList<>(describe(kind, "history", "events"));
          lines.add("tag " + sorted(query(env, "SELECT * FROM %s /*+ OPTIONS('tag'='old') */", t)));
          lines.add(
              "branch "
                  + sorted(query(env, "SELECT * FROM %s /*+ OPTIONS('branch'='side') */", t)));
          lines.add(
              "range "
                  + sorted(
                      query(
                          env,
                          "SELECT * FROM %s /*+ OPTIONS('start-snapshot-id'='%d', "
                              + "'end-snapshot-id'='%d') */",
                          t,
                          ids.get(2L),
                          ids.get(9L))));
          lines.add(
              "as-of "
                  + sorted(
                      query(
                          env,
                          "SELECT * FROM %s /*+ OPTIONS('as-of-timestamp'='%d') */",
                          t,
                          asOf)));
          try {
            lines.add(
                "streaming "
                    + streamUntilQuiet(
                        String.format(
                            "SELECT * FROM %s /*+ OPTIONS('streaming'='true', "
                                + "'monitor-interval'='100ms', "
                                + "'starting-strategy'='INCREMENTAL_FROM_SNAPSHOT_ID', "
                                + "'start-snapshot-id'='%d') */",
                            t, ids.get(4L)),
                        3_000,
                        () -> {
                          for (int i = 0; i < 2; i++) {
                            exec(env, "INSERT INTO %s VALUES (%d, 'late')", t, 200 + i);
                          }
                        }));
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
          assertStorage(kind, "history", "events");
          assertSealed(kind);
          return lines;
        });
  }
}
