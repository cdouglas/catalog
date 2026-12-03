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
import static org.apache.iceberg.io.spark.Lakes.sql;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * {@code MERGE}, {@code UPDATE} and {@code DELETE}, copy-on-write and merge-on-read (position
 * deletes on v2, deletion vectors on v3), under both isolation levels: each table pairs a format
 * version, a mode and a level, so that four tables cover each of them.
 */
@ExtendWith(SessionChecks.class)
class RowLevelIT {

  private record Setup(String name, int formatVersion, String mode, String isolation) {}

  private static final List<Setup> SETUPS =
      List.of(
          new Setup("v2_cow", 2, "copy-on-write", "serializable"),
          new Setup("v2_mor", 2, "merge-on-read", "snapshot"),
          new Setup("v3_cow", 3, "copy-on-write", "snapshot"),
          new Setup("v3_mor", 3, "merge-on-read", "serializable"));

  @Test
  void mergeUpdateAndDeleteReadAlike() {
    assertAlike(
        kind -> {
          sql("CREATE NAMESPACE %s.rows", kind.catalog);
          List<String> lines = new ArrayList<>();
          for (Setup setup : SETUPS) {
            String t = kind.name("rows", setup.name());
            StringBuilder properties = new StringBuilder();
            properties.append(String.format("'format-version'='%d'", setup.formatVersion()));
            for (String op : List.of("merge", "update", "delete")) {
              properties.append(
                  String.format(
                      ", 'write.%s.mode'='%s', 'write.%s.isolation-level'='%s'",
                      op, setup.mode(), op, setup.isolation()));
            }
            sql(
                "CREATE TABLE %s (id INT, region STRING, qty INT, label STRING) USING iceberg "
                    + "PARTITIONED BY (region) TBLPROPERTIES (%s)",
                t, properties);
            sql(
                "INSERT INTO %s VALUES (1, 'eu', 10, 'a'), (2, 'eu', 20, 'b'), (3, 'us', 30, 'c'), "
                    + "(4, 'us', 40, 'd'), (5, 'ap', 50, 'e'), (6, 'ap', 60, 'f')",
                t);
            sql(
                "INSERT INTO %s VALUES (7, 'eu', 70, 'g'), (8, 'us', 80, 'h'), (9, 'ap', 90, 'i')",
                t);
            sql("UPDATE %s SET qty = qty + 1 WHERE region = 'eu'", t);
            sql("DELETE FROM %s WHERE id IN (4, 9)", t);
            sql(
                "MERGE INTO %s target USING (SELECT * FROM VALUES "
                    + "(1, 'eu', 0, 'gone'), (3, 'us', 333, 'updated'), (10, 'eu', 100, 'new'), "
                    + "(11, 'ap', 110, 'new') AS source(id, region, qty, label)) source "
                    + "ON target.id = source.id "
                    + "WHEN MATCHED AND source.qty = 0 THEN DELETE "
                    + "WHEN MATCHED THEN UPDATE SET qty = source.qty, label = source.label "
                    + "WHEN NOT MATCHED THEN INSERT *",
                t);
            // a second round on files that already carry deletes
            sql("UPDATE %s SET label = upper(label) WHERE qty > 50", t);
            sql("DELETE FROM %s WHERE region = 'ap' AND qty < 100", t);
            lines.add("== " + setup);
            lines.addAll(describe(t));
            if (kind.isFileIOCatalog()) {
              assertStorage(kind, t);
            }
          }
          return lines;
        });
  }
}
