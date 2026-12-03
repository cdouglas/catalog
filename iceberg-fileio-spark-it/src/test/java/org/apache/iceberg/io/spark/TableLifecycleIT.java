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
import static org.apache.iceberg.io.spark.Lakes.storeFiles;
import static org.apache.iceberg.io.spark.Lakes.table;
import static org.apache.iceberg.io.spark.Lakes.unchecked;
import static org.apache.spark.sql.functions.col;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.spark.Lakes.Kind;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * A table's life through Spark SQL and the DataFrame API: namespaces, DDL, every kind of insert
 * and overwrite, schema and partition evolution, CTAS and RTAS, renames, drops and registers.
 */
@ExtendWith(SessionChecks.class)
class TableLifecycleIT {

  private static final String EVENTS =
      "(id BIGINT, category STRING, ts TIMESTAMP, amount DECIMAL(10,2))";

  /** Fills {@code table} with a few rows in partitions {@code a} and {@code b}. */
  private static void insertEvents(String table, int from) {
    sql(
        "INSERT INTO %s VALUES "
            + "(%d, 'a', TIMESTAMP '2026-01-01 10:00:00', 1.50), "
            + "(%d, 'b', TIMESTAMP '2026-01-01 11:00:00', 2.25), "
            + "(%d, 'a', TIMESTAMP '2026-01-02 09:30:00', 3.00)",
        table, from, from + 1, from + 2);
  }

  @Test
  void writesAndEvolutionReadAlike() {
    assertAlike(
        kind -> {
          String ns = kind.catalog + ".lifecycle";
          String t = kind.name("lifecycle", "events");
          String t2 = kind.name("lifecycle", "snapshot_copy");
          String t3 = kind.name("lifecycle", "renamed_copy");
          sql("CREATE NAMESPACE %s", ns);
          sql(
              "CREATE TABLE %s %s USING iceberg PARTITIONED BY (category, days(ts)) "
                  + "TBLPROPERTIES ('format-version'='2')",
              t, EVENTS);
          insertEvents(t, 1);
          insertEvents(t, 10);
          sql(
              "INSERT INTO %s SELECT id + 100, category, ts + INTERVAL 1 DAY, amount * 2 FROM %s",
              t, t);
          // a static overwrite of one partition, then a dynamic one of those a query writes
          sql(
              "INSERT OVERWRITE %s PARTITION (category = 'b') "
                  + "SELECT id, ts, amount FROM %s WHERE category = 'b' AND id > 100",
              t, t);
          spark().conf().set("spark.sql.sources.partitionOverwriteMode", "dynamic");
          try {
            sql(
                "INSERT OVERWRITE %s SELECT id, category, ts, amount + 1 FROM %s "
                    + "WHERE category = 'a' AND id < 100",
                t, t);
          } finally {
            spark().conf().unset("spark.sql.sources.partitionOverwriteMode");
          }
          // DataFrameWriterV2
          unchecked(
              () ->
                  spark()
                      .table(t)
                      .where("category = 'b'")
                      .withColumn("id", col("id").plus(1000))
                      .writeTo(t)
                      .append());
          unchecked(
              () ->
                  spark()
                      .table(t)
                      .where("category = 'a' AND id < 10")
                      .withColumn("amount", col("amount").multiply(10))
                      .writeTo(t)
                      .overwritePartitions());
          // evolution
          sql("ALTER TABLE %s ADD COLUMN note STRING", t);
          sql("ALTER TABLE %s RENAME COLUMN amount TO total", t);
          sql("ALTER TABLE %s ADD PARTITION FIELD bucket(4, id)", t);
          sql("ALTER TABLE %s WRITE ORDERED BY id", t);
          sql("ALTER TABLE %s SET TBLPROPERTIES ('team'='spark-it')", t);
          sql(
              "INSERT INTO %s VALUES (500, 'c', TIMESTAMP '2026-01-03 00:00:00', 9.99, 'late')",
              t);
          // CTAS, RTAS and a rename
          sql(
              "CREATE TABLE %s USING iceberg PARTITIONED BY (category) "
                  + "AS SELECT id, category, total FROM %s WHERE id < 100",
              t2, t);
          sql(
              "CREATE OR REPLACE TABLE %s USING iceberg PARTITIONED BY (category) "
                  + "AS SELECT id, category, total, note FROM %s WHERE id >= 100",
              t2, t);
          sql("ALTER TABLE %s RENAME TO lifecycle.renamed_copy", t2);

          List<String> lines = new ArrayList<>();
          lines.add("tables " + sorted(sql("SHOW TABLES IN %s", ns).select("tableName")));
          lines.add("properties " + rows(sql("SHOW TBLPROPERTIES %s ('team')", t)));
          lines.addAll(describe(t));
          lines.addAll(describe(t3));
          if (kind.isFileIOCatalog()) {
            assertStorage(kind, t);
            assertStorage(kind, t3);
          }
          return lines;
        });
  }

  /**
   * {@code DROP TABLE ... PURGE}: Spark drops the table keeping its files, then deletes every file
   * reachable from the metadata location it loaded (docs/ENGINE_INTEGRATION.md E4). Afterwards
   * the store holds nothing of the table.
   */
  @Test
  void dropTablePurgeDeletesEveryFileOfTheTable() {
    assertAlike(
        kind -> {
          String t = kind.name("purge", "events");
          sql("CREATE NAMESPACE %s.purge", kind.catalog);
          sql(
              "CREATE TABLE %s %s USING iceberg PARTITIONED BY (category) "
                  + "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')",
              t, EVENTS);
          for (int i = 0; i < 4; i++) {
            insertEvents(t, i * 10);
          }
          sql("DELETE FROM %s WHERE id = 11", t);
          Table table = table(t);
          String location = table.location();
          Set<String> files = filesOf(t);
          long contentFiles = sql("SELECT * FROM %s.all_files", t).count();
          long manifests = sql("SELECT * FROM %s.all_manifests", t).count();
          assertThat(files).isNotEmpty().allMatch(file -> readable(kind, table, file));
          if (kind.isFileIOCatalog()) {
            assertThat(storeFiles(kind, location)).isNotEmpty();
          }

          sql("DROP TABLE %s PURGE", t);

          assertThat(rows(sql("SHOW TABLES IN %s.purge", kind.catalog))).isEmpty();
          assertThat(files).noneMatch(file -> exists(kind, file));
          if (kind.isFileIOCatalog()) {
            assertThat(storeFiles(kind, location)).as("what is left of the table").isEmpty();
          }
          // metadata files and lists are the storage mode's: the content is every catalog's
          return List.of(
              "purged "
                  + contentFiles
                  + " data and delete files, "
                  + manifests
                  + " manifests");
        });
  }

  /**
   * A drop that keeps the table's files leaves a metadata file to register: for an inline table,
   * the one the drop wrote ({@code fileio.catalog.drop.materialize}). Registered, it reads as the
   * table did.
   */
  @Test
  void aDroppedTableRegistersFromItsMetadataFile() {
    assertAlike(
        kind -> {
          String t = kind.name("registry", "events");
          sql("CREATE NAMESPACE %s.registry", kind.catalog);
          sql("CREATE TABLE %s %s USING iceberg PARTITIONED BY (category)", t, EVENTS);
          insertEvents(t, 1);
          insertEvents(t, 20);
          sql("UPDATE %s SET amount = 0 WHERE id = 21", t);
          List<String> before = describe(t);
          Table table = table(t);
          String current = Lakes.metadataLocation(table);

          sql("DROP TABLE %s", t);
          String metadata = kind.inline ? newestMetadataFile(kind, table.location()) : current;
          assertThat(exists(kind, metadata)).as("%s", metadata).isTrue();
          sql(
              "CALL %s.system.register_table(table => 'registry.events', metadata_file => '%s')",
              kind.catalog, metadata);
          List<String> after = describe(t);
          if (kind.inline) {
            // the file a drop writes for an inline table names no inline version in its log
            // (docs/ENGINE_INTEGRATION.md E7), and this table was inline from its create: the
            // registered table, inline again, has its own version alone in its log
            assertThat(rows(sql("SELECT file FROM %s.metadata_log_entries", t)))
                .as("the registered table's metadata log")
                .containsExactly("[" + Lakes.metadataLocation(table(t)) + "]");
            assertThat(withoutMetadataLog(after))
                .as("the registered table")
                .containsExactlyElementsOf(withoutMetadataLog(before));
          } else {
            assertThat(after).as("the registered table").containsExactlyElementsOf(before);
          }
          return before;
        });
  }

  /** {@code lines} of {@link Lakes#describe} but the metadata log's length. */
  private static List<String> withoutMetadataLog(List<String> lines) {
    return lines.stream().filter(line -> !line.startsWith("metadata log ")).toList();
  }

  /** The newest metadata file in the metadata directory of the table at {@code location}. */
  private static String newestMetadataFile(Kind kind, String location) {
    TreeSet<String> files = new TreeSet<>();
    for (String file : storeFiles(kind, location + "/metadata/")) {
      if (file.endsWith(".metadata.json")) {
        files.add(file); // named <version>-<uuid>.metadata.json
      }
    }
    assertThat(files).as("metadata files of the table at %s", location).isNotEmpty();
    return files.last();
  }

  /**
   * Every file {@code name} reaches as Spark's metadata tables list them: data and delete files,
   * manifests, manifest lists (an inline list has none) and metadata files (an inline table's
   * versions have none).
   */
  private static Set<String> filesOf(String name) {
    Set<String> files = new TreeSet<>();
    for (Row row : sql("SELECT file_path FROM %s.all_files", name).collectAsList()) {
      files.add(row.getString(0));
    }
    for (Row row : sql("SELECT path FROM %s.all_manifests", name).collectAsList()) {
      files.add(row.getString(0));
    }
    for (Row row : sql("SELECT manifest_list FROM %s.snapshots", name).collectAsList()) {
      if (!row.isNullAt(0)) {
        files.add(row.getString(0));
      }
    }
    for (Row row : sql("SELECT file FROM %s.metadata_log_entries", name).collectAsList()) {
      if (!row.getString(0).startsWith("inline://")) {
        files.add(row.getString(0));
      }
    }
    return files;
  }
}
