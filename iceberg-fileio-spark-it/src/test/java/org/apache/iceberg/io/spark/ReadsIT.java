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
import static org.apache.iceberg.io.spark.Lakes.assertStorage;
import static org.apache.iceberg.io.spark.Lakes.describe;
import static org.apache.iceberg.io.spark.Lakes.sorted;
import static org.apache.iceberg.io.spark.Lakes.spark;
import static org.apache.iceberg.io.spark.Lakes.sql;
import static org.apache.iceberg.io.spark.Lakes.storeFiles;
import static org.apache.iceberg.io.spark.Lakes.table;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Reads: time travel by snapshot id, timestamp, branch and tag, to snapshots that paging has
 * sealed out of the catalog object included; incremental appends between two snapshots; and
 * planning on the executors, from tables shipped to them by Kryo.
 */
@ExtendWith(SessionChecks.class)
class ReadsIT {

  @Test
  void timeTravelIncrementalAndDistributedReadsReadAlike() {
    assertAlike(
        kind -> {
          String t = kind.name("reads", "readings");
          sql("CREATE NAMESPACE %s.reads", kind.catalog);
          sql(
              "CREATE TABLE %s (id INT, sensor STRING, value DOUBLE) USING iceberg "
                  + "PARTITIONED BY (bucket(2, id)) TBLPROPERTIES ('format-version'='2', "
                  + "'write.delete.mode'='merge-on-read', "
                  + "'read.data-planning-mode'='distributed', "
                  + "'read.delete-planning-mode'='distributed')",
              t);
          sql("INSERT INTO %s VALUES (1, 'a', 1.0), (2, 'b', 2.0), (3, 'c', 3.0)", t);
          Snapshot first = table(t).currentSnapshot();
          sql("INSERT INTO %s VALUES (4, 'a', 4.0), (5, 'b', 5.0)", t);
          sql("ALTER TABLE %s CREATE TAG early", t);
          sql("DELETE FROM %s WHERE id = 2", t);
          Snapshot afterDelete = table(t).currentSnapshot();
          sql("ALTER TABLE %s CREATE BRANCH side", t);
          sql("INSERT INTO %s.branch_side VALUES (100, 'side', 100.0)", t);
          for (int i = 0; i < 24; i++) {
            // paging (block 4, window 8) seals the first block at the 13th snapshot, and a
            // compaction, which a writer runs 3 to 6 records past the checkpoint, puts its page
            sql("INSERT INTO %s VALUES (%d, 'm', %d.5)", t, 10 + i, i);
          }
          Snapshot last = table(t).currentSnapshot();

          List<String> lines = new ArrayList<>();
          lines.add("current " + sorted(sql("SELECT * FROM %s", t)));
          lines.add(
              "first by id "
                  + sorted(sql("SELECT * FROM %s VERSION AS OF %d", t, first.snapshotId())));
          lines.add(
              "first by time "
                  + sorted(
                      sql(
                          "SELECT * FROM %s TIMESTAMP AS OF '%s'",
                          t, Instant.ofEpochMilli(first.timestampMillis()))));
          lines.add("tag " + sorted(sql("SELECT * FROM %s VERSION AS OF 'early'", t)));
          lines.add("branch " + sorted(sql("SELECT * FROM %s.branch_side", t)));
          lines.add(
              "incremental "
                  + sorted(
                      spark()
                          .read()
                          .format("iceberg")
                          .option("start-snapshot-id", String.valueOf(first.snapshotId()))
                          .option("end-snapshot-id", String.valueOf(last.snapshotId()))
                          .load(t)));
          lines.add(
              "aggregate "
                  + sorted(
                      sql(
                          "SELECT sensor, count(*), sum(value) FROM %s VERSION AS OF %d "
                              + "GROUP BY sensor",
                          t, afterDelete.snapshotId())));
          lines.addAll(describe(t));
          if (kind.isFileIOCatalog()) {
            assertStorage(kind, t);
            if (kind.inline) {
              assertThat(storeFiles(kind, kind.warehouse() + "/catalog"))
                  .as("%s: snapshot pages", kind)
                  .anyMatch(page -> page.contains("/snap."));
            }
          }
          return lines;
        });
  }

  /** A table read by a second catalog name over the same warehouse sees what the first wrote. */
  @Test
  void aSecondReaderOfTheWarehouseSeesEveryCommit() throws Exception {
    for (Lakes.Kind kind : Lakes.FILEIO) {
      String t = kind.name("shared", "counts");
      sql("CREATE NAMESPACE IF NOT EXISTS %s.shared", kind.catalog);
      sql("CREATE TABLE %s (n INT) USING iceberg", t);
      Catalog catalog = Lakes.secondCatalog(kind);
      try {
        Table second = catalog.loadTable(TableIdentifier.of("shared", "counts"));
        for (int i = 0; i < 5; i++) {
          sql("INSERT INTO %s VALUES (%d)", t, i);
          second.refresh();
          assertThat(second.currentSnapshot().snapshotId())
              .as("%s after insert %d", kind, i)
              .isEqualTo(table(t).currentSnapshot().snapshotId());
        }
      } finally {
        ((AutoCloseable) catalog).close();
      }
    }
  }
}
