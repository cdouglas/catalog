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
import static org.apache.iceberg.io.spark.Lakes.table;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Refs and write-audit-publish: branches and tags with retention, writes to a branch through
 * {@code spark.wap.branch}, staged snapshots through {@code spark.wap.id}, and the procedures that
 * move refs ({@code fast_forward}, {@code publish_changes}, {@code cherrypick_snapshot},
 * {@code rollback_to_snapshot}, {@code set_current_snapshot}).
 */
@ExtendWith(SessionChecks.class)
class RefsIT {

  private static void withSessionConf(String key, String value, Runnable action) {
    spark().conf().set(key, value);
    try {
      action.run();
    } finally {
      spark().conf().unset(key);
    }
  }

  @Test
  void writeAuditPublishAndRefProceduresReadAlike() {
    assertAlike(
        kind -> {
          String ns = "wap";
          String t = kind.name(ns, "orders");
          String ident = ns + ".orders";
          String c = kind.catalog;
          sql("CREATE NAMESPACE %s.%s", c, ns);
          sql(
              "CREATE TABLE %s (id INT, item STRING) USING iceberg "
                  + "TBLPROPERTIES ('format-version'='2', 'write.wap.enabled'='true')",
              t);
          sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", t);
          long first = table(t).currentSnapshot().snapshotId();
          sql("ALTER TABLE %s CREATE BRANCH audit RETAIN 7 DAYS WITH SNAPSHOT RETENTION 2 SNAPSHOTS", t);

          List<String> lines = new ArrayList<>();
          withSessionConf(
              "spark.wap.branch",
              "audit",
              () -> {
                sql("INSERT INTO %s VALUES (3, 'c')", t);
                sql("DELETE FROM %s WHERE id = 1", t);
                lines.add("audit while writing " + sorted(sql("SELECT * FROM %s", t)));
              });
          lines.add("main before publish " + sorted(sql("SELECT * FROM %s", t)));
          sql("CALL %s.system.fast_forward('%s', 'main', 'audit')", c, ident);
          lines.add("main after fast-forward " + sorted(sql("SELECT * FROM %s", t)));

          withSessionConf("spark.wap.id", "w1", () -> sql("INSERT INTO %s VALUES (4, 'd')", t));
          withSessionConf("spark.wap.id", "w2", () -> sql("INSERT INTO %s VALUES (5, 'e')", t));
          lines.add("main with two staged " + sorted(sql("SELECT * FROM %s", t)));
          sql("CALL %s.system.publish_changes('%s', 'w1')", c, ident);
          long staged =
              sql("SELECT snapshot_id FROM %s.snapshots WHERE summary['wap.id'] = 'w2'", t)
                  .first()
                  .getLong(0);
          sql("CALL %s.system.cherrypick_snapshot('%s', %d)", c, ident, staged);
          lines.add("main after publishing " + sorted(sql("SELECT * FROM %s", t)));

          sql("ALTER TABLE %s CREATE TAG published RETAIN 30 DAYS", t);
          sql("ALTER TABLE %s CREATE TAG scratch", t);
          sql("CALL %s.system.rollback_to_snapshot('%s', %d)", c, ident, first);
          lines.add("main rolled back " + sorted(sql("SELECT * FROM %s", t)));
          long published = table(t).refs().get("published").snapshotId();
          sql("CALL %s.system.set_current_snapshot('%s', %d)", c, ident, published);
          sql("ALTER TABLE %s DROP TAG scratch", t);
          sql("ALTER TABLE %s REPLACE BRANCH audit AS OF VERSION %d", t, first);
          sql("INSERT INTO %s.branch_audit VALUES (9, 'z')", t);
          sql("ALTER TABLE %s CREATE BRANCH doomed", t);
          sql("ALTER TABLE %s DROP BRANCH doomed", t);

          lines.add("audit " + sorted(sql("SELECT * FROM %s VERSION AS OF 'audit'", t)));
          lines.addAll(describe(t));
          if (kind.isFileIOCatalog()) {
            assertStorage(kind, t);
          }
          return lines;
        });
  }
}
