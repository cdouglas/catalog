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

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Flink SQL's writes: inserts, static and dynamic overwrites, property changes, and upserts by a
 * primary key, which write equality deletes (no Spark scenario writes them); in batch, where a job
 * commits once at its end, and streaming, where Iceberg's sink commits at checkpoints.
 */
@ExtendWith(UnclosedFileIOs.class)
class WritesIT {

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
