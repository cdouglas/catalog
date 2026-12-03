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
import static org.apache.iceberg.io.flink.Flinks.assertStorage;
import static org.apache.iceberg.io.flink.Flinks.batch;
import static org.apache.iceberg.io.flink.Flinks.describe;
import static org.apache.iceberg.io.flink.Flinks.exec;
import static org.apache.iceberg.io.flink.Flinks.query;
import static org.apache.iceberg.io.flink.Flinks.sorted;
import static org.apache.iceberg.io.flink.Flinks.streaming;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Flink SQL's writes: inserts, static and dynamic overwrites, property changes, and upserts by a
 * primary key, which write equality deletes (no Spark scenario writes them); in batch, where a job
 * commits once at its end, and streaming, where Iceberg's sink commits at checkpoints.
 */
@ExtendWith(UnclosedFileIOs.class)
class WritesIT {

  private static final long ENDS_ROWS = 400;

  /**
   * Passes rows on, slowly for the first half of the ids. {@code fromSequence} cuts its range into a
   * split per subtask and hands them out in order as its readers ask, so the reader that asks first
   * reads for about a second and the other ends at once, unless it asks a second later, when the
   * first has read both. Slowing a subtask instead lets the other take both splits when it starts
   * first by the time it takes to read one.
   */
  private static final class SlowOnTheFirstSplit implements MapFunction<Long, RowData> {
    @Override
    public RowData map(Long value) throws Exception {
      if (value < ENDS_ROWS / 2) {
        Thread.sleep(5);
      }
      return GenericRowData.of(value);
    }
  }

  /**
   * A bounded DataStream job through Iceberg's {@code FlinkSink} with checkpoints, whose two
   * writers' inputs end about a second apart: each writer flushes its last files as its input ends,
   * and checkpoints come between the two (docs/ICEBERG_ISSUES.md C40: the committer staged the
   * first writer's last files under the end of input's checkpoint id, and the second writer's
   * replaced them there, so the first's last rows were never committed).
   */
  @Test
  void aBoundedJobWhoseWritersEndApartCommitsEveryRow() {
    assertAlike(
        kind -> {
          TableEnvironment env = batch();
          String t = kind.name("ends", "numbers");
          exec(env, "CREATE DATABASE %s.ends", kind.catalog);
          exec(env, "CREATE TABLE %s (id BIGINT) WITH ('format-version'='2')", t);
          StreamExecutionEnvironment stream =
              StreamExecutionEnvironment.getExecutionEnvironment(Flinks.configuration());
          stream.setParallelism(2);
          stream.enableCheckpointing(100);
          DataStream<RowData> rows =
              stream
                  .fromSequence(0, ENDS_ROWS - 1)
                  .map(new SlowOnTheFirstSplit())
                  .returns(InternalTypeInfo.of(RowType.of(new BigIntType())));
          FlinkSink.forRowData(rows).tableLoader(kind.tableLoader("ends", "numbers")).append();
          try {
            stream.execute("ends into " + t);
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
          List<String> counted =
              query(env, "SELECT count(*), count(DISTINCT id), min(id), max(id) FROM %s", t);
          assertThat(counted)
              .as("Iceberg issue C40 is back: see docs/ICEBERG_ISSUES.md (%s)", kind)
              .containsExactly(
                  String.format("[%d,%d,0,%d]", ENDS_ROWS, ENDS_ROWS, ENDS_ROWS - 1));
          return List.of("rows " + counted);
        });
  }

  @Test
  void batchWritesReadAlike() {
    assertAlike(
        kind -> {
          TableEnvironment env = batch();
          String t = kind.name("writes", "events");
          String u = kind.name("writes", "accounts");
          exec(env, "CREATE DATABASE %s.writes", kind.catalog);
          exec(
              env,
              "CREATE TABLE %s (id BIGINT, category STRING, amount DECIMAL(10,2)) "
                  + "PARTITIONED BY (category) WITH ('format-version'='2')",
              t);
          exec(env, "INSERT INTO %s VALUES (1, 'a', 1.50), (2, 'b', 2.25), (3, 'a', 3.00)", t);
          exec(env, "INSERT INTO %s VALUES (4, 'b', 4.00), (5, 'c', 5.50)", t);
          exec(
              env,
              "INSERT INTO %s SELECT id + 100, category, amount * 2 FROM %s WHERE category <> 'c'",
              t,
              t);
          // a static overwrite of one partition, then a dynamic one of those a query writes
          exec(
              env,
              "INSERT OVERWRITE %s PARTITION (category='b') "
                  + "SELECT id, amount FROM %s WHERE category = 'b' AND id > 100",
              t,
              t);
          exec(
              env,
              "INSERT OVERWRITE %s SELECT id, category, amount + 1 FROM %s WHERE category = 'a'",
              t,
              t);
          exec(env, "ALTER TABLE %s SET ('team'='flink-it')", t);

          exec(
              env,
              "CREATE TABLE %s (id INT, name STRING, balance INT, PRIMARY KEY (id) NOT ENFORCED) "
                  + "WITH ('format-version'='2', 'write.upsert.enabled'='true')",
              u);
          exec(env, "INSERT INTO %s VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)", u);
          exec(env, "INSERT INTO %s VALUES (2, 'b', 21), (4, 'd', 40)", u);
          exec(env, "INSERT INTO %s VALUES (1, 'a', 11), (2, 'b', 22)", u);

          List<String> lines = new ArrayList<>();
          lines.add("tables " + sorted(query(env, "SHOW TABLES IN %s.writes", kind.catalog)));
          lines.addAll(describe(kind, "writes", "events"));
          lines.addAll(describe(kind, "writes", "accounts"));
          assertStorage(kind, "writes", "events");
          assertStorage(kind, "writes", "accounts");
          return lines;
        });
  }

  /**
   * A streaming job's inserts and upserts. How many commits a job makes depends on when its
   * checkpoints fall, so only what the tables hold is compared, not their snapshots.
   */
  @Test
  void streamingWritesReadAlike() {
    assertAlike(
        kind -> {
          TableEnvironment env = streaming();
          String t = kind.name("streams", "events");
          String u = kind.name("streams", "accounts");
          exec(env, "CREATE DATABASE %s.streams", kind.catalog);
          exec(
              env,
              "CREATE TABLE %s (id INT, kind STRING) PARTITIONED BY (kind) "
                  + "WITH ('format-version'='2')",
              t);
          exec(
              env,
              "CREATE TABLE %s (id INT, name STRING, balance INT, PRIMARY KEY (id) NOT ENFORCED) "
                  + "WITH ('format-version'='2', 'write.upsert.enabled'='true')",
              u);
          for (int batch = 0; batch < 3; batch++) {
            exec(
                env,
                "INSERT INTO %s VALUES (%d, 'x'), (%d, 'y'), (%d, 'x')",
                t,
                batch * 10,
                batch * 10 + 1,
                batch * 10 + 2);
            exec(
                env,
                "INSERT INTO %s VALUES (1, 'a', %d), (%d, 'n', %d)",
                u,
                batch,
                10 + batch,
                batch);
          }
          List<String> lines = new ArrayList<>();
          lines.add("events " + sorted(query(batch(), "SELECT * FROM %s", t)));
          lines.add("accounts " + sorted(query(batch(), "SELECT * FROM %s", u)));
          assertStorage(kind, "streams", "events");
          assertStorage(kind, "streams", "accounts");
          return lines;
        });
  }
}
