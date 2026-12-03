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
import static org.apache.iceberg.io.spark.Lakes.exists;
import static org.apache.iceberg.io.spark.Lakes.readable;
import static org.apache.iceberg.io.spark.Lakes.rows;
import static org.apache.iceberg.io.spark.Lakes.sorted;
import static org.apache.iceberg.io.spark.Lakes.spark;
import static org.apache.iceberg.io.spark.Lakes.sql;
import static org.apache.iceberg.io.spark.Lakes.table;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Iceberg's Spark procedures that rewrite, expire and describe a table: their results and the
 * tables they leave must be the reference's.
 */
@ExtendWith(SessionChecks.class)
class ProceduresIT {

  private static final String CREATE =
      "CREATE TABLE %s (id INT, region STRING, qty INT) USING iceberg PARTITIONED BY (region) "
          + "TBLPROPERTIES ('format-version'='2', %s)";

  private static void fill(String t, int rounds) {
    for (int i = 0; i < rounds; i++) {
      sql(
          "INSERT INTO %s VALUES (%d, 'eu', %d), (%d, 'us', %d), (%d, 'ap', %d)",
          t, i * 3, i, i * 3 + 1, i, i * 3 + 2, i);
    }
  }

  /**
   * {@code rewrite_data_files}, {@code rewrite_position_delete_files}, {@code rewrite_manifests}
   * and {@code expire_snapshots} on a merge-on-read table, which leaves every file the table
   * still reaches in place.
   */
  @Test
  void rewritesAndExpiryReadAlike() {
    assertAlike(
        kind -> {
          String c = kind.catalog;
          String t = kind.name("maint", "stock");
          sql("CREATE NAMESPACE %s.maint", c);
          sql(CREATE, t, "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read'");
          fill(t, 6);
          sql("DELETE FROM %s WHERE id %% 4 = 0", t);
          sql("UPDATE %s SET qty = qty * 10 WHERE region = 'us'", t);
          sql("DELETE FROM %s WHERE id = 7", t);

          List<String> lines = new ArrayList<>();
          lines.add(
              "rewrite_position_delete_files "
                  + rows(
                      sql(
                          "CALL %s.system.rewrite_position_delete_files(table => 'maint.stock', "
                              + "options => map('rewrite-all', 'true'))",
                          c)
                          // bytes depend on the paths in delete files, which name each store
                          .select("rewritten_delete_files_count", "added_delete_files_count")));
          lines.add(
              "rewrite_data_files "
                  + rows(
                      sql(
                          "CALL %s.system.rewrite_data_files(table => 'maint.stock', "
                              + "options => map('min-input-files', '2', "
                              + "'delete-file-threshold', '1'))",
                          c)
                          .select(
                              "rewritten_data_files_count",
                              "added_data_files_count",
                              "failed_data_files_count")));
          lines.add(
              "rewrite_manifests "
                  + rows(sql("CALL %s.system.rewrite_manifests('maint.stock')", c)));
          lines.add("rows after rewrites " + sorted(sql("SELECT * FROM %s", t)));
          fill(t, 2);
          Map<Long, String> lists = new HashMap<>();
          for (Snapshot snapshot : table(t).snapshots()) {
            lists.put(snapshot.snapshotId(), snapshot.manifestListLocation());
          }
          Row expired =
              sql(
                      "CALL %s.system.expire_snapshots(table => 'maint.stock', "
                          + "older_than => TIMESTAMP '%s', retain_last => 3)",
                      c, Instant.now().plusSeconds(1))
                  .first();
          Table table = table(t);
          table.snapshots().forEach(kept -> lists.remove(kept.snapshotId()));
          // an inline list is no file: the expiry deletes one per expired snapshot that has one
          assertThat(expired.getLong(expired.fieldIndex("deleted_manifest_lists_count")))
              .as("list files deleted")
              .isEqualTo(lists.values().stream().filter(Objects::nonNull).count());
          assertThat(lists.values().stream().allMatch(Objects::isNull))
              .as("expired lists all inline")
              .isEqualTo(kind.inlineLists);
          lines.add(
              "expire_snapshots "
                  + rows(
                      spark()
                          .createDataFrame(List.of(expired), expired.schema())
                          .drop("deleted_manifest_lists_count")));
          lines.addAll(describe(t));
          for (Row row : sql("SELECT file_path FROM %s.all_files", t).collectAsList()) {
            assertThat(exists(kind, row.getString(0))).as(row.getString(0)).isTrue();
          }
          for (Row row : sql("SELECT path FROM %s.all_manifests", t).collectAsList()) {
            assertThat(readable(kind, table, row.getString(0))).as(row.getString(0)).isTrue();
          }
          if (kind.isFileIOCatalog()) {
            assertStorage(kind, t);
          }
          assertThat(table.snapshots()).hasSize(3);
          return lines;
        });
  }

  /** {@code compute_table_stats} and {@code compute_partition_stats}: their files and records. */
  @Test
  void statisticsReadAlike() {
    assertAlike(
        kind -> {
          String c = kind.catalog;
          String t = kind.name("stats", "stock");
          sql("CREATE NAMESPACE %s.stats", c);
          sql(CREATE, t, "'write.delete.mode'='merge-on-read'");
          fill(t, 4);
          sql("DELETE FROM %s WHERE id = 5", t);
          sql("CALL %s.system.compute_table_stats('stats.stock')", c);
          sql("CALL %s.system.compute_partition_stats('stats.stock')", c);
          fill(t, 1);
          sql("CALL %s.system.compute_partition_stats('stats.stock')", c);

          Table table = table(t);
          Map<Long, Long> seq = Lakes.sequenceNumbers(table);
          List<String> lines = new ArrayList<>();
          for (StatisticsFile file : table.statisticsFiles()) {
            assertThat(exists(kind, file.path())).as(file.path()).isTrue();
            for (BlobMetadata blob : file.blobMetadata()) {
              lines.add(
                  "statistics s"
                      + seq.get(file.snapshotId())
                      + " "
                      + blob.type()
                      + " fields "
                      + blob.fields()
                      + " "
                      + new TreeMap<>(blob.properties()));
            }
          }
          for (PartitionStatisticsFile file : table.partitionStatisticsFiles()) {
            assertThat(exists(kind, file.path())).as(file.path()).isTrue();
            lines.add("partition statistics s" + seq.get(file.snapshotId()));
          }
          lines.sort(null);
          lines.addAll(describe(t));
          if (kind.isFileIOCatalog()) {
            assertStorage(kind, t);
          }
          return lines;
        });
  }

  /** {@code create_changelog_view} over a copy-on-write table's inserts, updates and deletes. */
  @Test
  void changelogViewsReadAlike() {
    assertAlike(
        kind -> {
          String c = kind.catalog;
          String t = kind.name("changes", "stock");
          sql("CREATE NAMESPACE %s.changes", c);
          sql(CREATE, t, "'write.update.mode'='copy-on-write'");
          fill(t, 2);
          long start = table(t).currentSnapshot().snapshotId();
          sql("UPDATE %s SET qty = 100 WHERE id = 1", t);
          sql("DELETE FROM %s WHERE region = 'ap'", t);
          fill(t, 1);
          String view = "changes_" + kind.catalog;
          sql(
              "CALL %s.system.create_changelog_view(table => 'changes.stock', "
                  + "changelog_view => '%s', options => map('start-snapshot-id', '%d'), "
                  + "identifier_columns => array('id'), compute_updates => true)",
              c, view, start);
          List<String> lines = new ArrayList<>();
          lines.add(
              "changelog "
                  + rows(
                      sql(
                          "SELECT id, region, qty, _change_type, _change_ordinal FROM %s "
                              + "ORDER BY _change_ordinal, id, _change_type",
                          view)));
          lines.addAll(describe(t));
          return lines;
        });
  }
}
