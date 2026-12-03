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

import static org.apache.iceberg.io.spark.Lakes.sorted;
import static org.apache.iceberg.io.spark.Lakes.sql;
import static org.apache.iceberg.io.spark.Lakes.storeFiles;
import static org.apache.iceberg.io.spark.Lakes.table;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.spark.Lakes.Kind;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Iceberg's orphan-file action, listing through the table's FileIO (prefix listing), as {@code
 * remove_orphan_files} runs it: it deletes exactly the files under the table's location that no
 * version of the table reaches, in every storage mode and in the reference, held to the exact set
 * of orphans the test put there. The test calls the action, not the procedure, as stage 3's smoke
 * run does: the procedure refuses a cutoff within a day unless the session says it is testing, and
 * these orphans are seconds old where the store records when a file was written.
 */
@ExtendWith(SessionChecks.class)
class OrphanFilesIT {

  private static void put(Kind kind, String location) {
    try (OutputStream out = Lakes.store(kind).newOutputFile(location).createOrOverwrite()) {
      out.write(new byte[] {1, 2, 3});
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Test
  void removeOrphanFilesDeletesExactlyTheOrphans() {
    for (Kind kind : Kind.values()) {
      String c = kind.catalog;
      String t = kind.name("orphans", "stock");
      sql("CREATE NAMESPACE %s.orphans", c);
      sql(
          "CREATE TABLE %s (id INT, region STRING, qty INT) USING iceberg PARTITIONED BY (region) "
              + "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')",
          t);
      for (int i = 0; i < 5; i++) {
        sql("INSERT INTO %s VALUES (%d, 'eu', %d), (%d, 'us', %d)", t, 2 * i, i, 2 * i + 1, i);
      }
      sql("DELETE FROM %s WHERE id = 3", t);
      sql("CALL %s.system.compute_table_stats('orphans.stock')", c);
      sql("CALL %s.system.rewrite_manifests('orphans.stock')", c);
      List<String> rows = sorted(sql("SELECT * FROM %s", t));
      Table table = table(t);
      String location = table.location();
      Set<String> orphans =
          new TreeSet<>(
              List.of(
                  location + "/data/region=eu/orphan-data.parquet",
                  location + "/data/orphan-delete.parquet",
                  location + "/metadata/orphan-manifest.avro",
                  location + "/metadata/snap-orphan-list.avro",
                  location + "/metadata/00099-orphan.metadata.json"));
      orphans.forEach(orphan -> put(kind, orphan));
      Set<String> before = storeFiles(kind, location);

      // every file is older than a cutoff ahead of now; the table reaches all but the orphans
      Set<String> removed = new TreeSet<>();
      SparkActions.get(Lakes.spark())
          .deleteOrphanFiles(table)
          .olderThan(System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(5))
          .usePrefixListing(true)
          .execute()
          .orphanFileLocations()
          .forEach(removed::add);

      assertThat(removed).as("%s: the orphans removed", kind).isEqualTo(orphans);
      Set<String> expected = new HashSet<>(before);
      expected.removeAll(orphans);
      assertThat(storeFiles(kind, location)).as("%s: what is left", kind).isEqualTo(expected);
      assertThat(sorted(sql("SELECT * FROM %s", t))).as("%s: the table", kind).isEqualTo(rows);
      for (Row row : sql("SELECT file_path FROM %s.all_files", t).collectAsList()) {
        assertThat(expected).as("%s: a file the table reaches", kind).contains(row.getString(0));
      }
    }
  }
}
