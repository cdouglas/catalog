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
import static org.apache.iceberg.io.spark.Lakes.rows;
import static org.apache.iceberg.io.spark.Lakes.sorted;
import static org.apache.iceberg.io.spark.Lakes.spark;
import static org.apache.iceberg.io.spark.Lakes.sql;
import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Views through Spark SQL, which {@code SparkCatalog} offers for a catalog that is a {@link
 * ViewCatalog}: create, replace, alter, rename, drop, show, and query them, a view over a view
 * included. Each view is created in its catalog and namespace ({@code USE}), so its SQL is the same
 * text in every catalog.
 */
@ExtendWith(SessionChecks.class)
class ViewsIT {

  /**
   * The Iceberg view catalog behind Spark's catalog {@code catalog}: {@code SparkCatalog} keeps it
   * apart from the (caching) table catalog it offers, in a field of its own.
   */
  private static ViewCatalog viewCatalog(String catalog) {
    SparkCatalog spark =
        (SparkCatalog) spark().sessionState().catalogManager().catalog(catalog);
    try {
      Field field = SparkCatalog.class.getDeclaredField("asViewCatalog");
      field.setAccessible(true);
      return (ViewCatalog) field.get(spark);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("SparkCatalog no longer keeps asViewCatalog", e);
    }
  }

  @Test
  void viewsReadAlike() {
    assertAlike(
        kind -> {
          String c = kind.catalog;
          sql("CREATE NAMESPACE %s.views", c);
          sql("CREATE TABLE %s.views.sales (id INT, region STRING, qty INT) USING iceberg", c);
          sql(
              "INSERT INTO %s.views.sales VALUES (1, 'eu', 5), (2, 'us', 7), (3, 'eu', 11), "
                  + "(4, 'ap', 1)",
              c);
          List<String> lines = new ArrayList<>();
          sql("USE %s.views", c);
          try {
            sql("CREATE VIEW totals AS SELECT region, sum(qty) AS total FROM sales GROUP BY region");
            lines.add("totals " + sorted(sql("SELECT * FROM totals")));
            sql(
                "CREATE OR REPLACE VIEW totals (region, total COMMENT 'units') COMMENT 'by region' "
                    + "AS SELECT region, sum(qty) AS units FROM sales WHERE qty > 1 GROUP BY region");
            sql("ALTER VIEW totals SET TBLPROPERTIES ('team'='sales', 'tier'='gold')");
            sql("ALTER VIEW totals UNSET TBLPROPERTIES ('tier')");
            sql("CREATE VIEW doomed AS SELECT 1 AS one");
            sql("DROP VIEW doomed");
            sql("ALTER VIEW totals RENAME TO views.region_totals");
            // a view keeps its SQL, not what it depends on: one over a view names it as it is now
            sql("CREATE VIEW big AS SELECT * FROM region_totals WHERE total > 6");
            sql("INSERT INTO sales VALUES (5, 'ap', 9)");

            lines.add("views " + sorted(sql("SHOW VIEWS").select("viewName")));
            lines.add("region_totals " + sorted(sql("SELECT * FROM region_totals")));
            lines.add("big " + sorted(sql("SELECT * FROM big")));
            lines.add("properties " + rows(sql("SHOW TBLPROPERTIES region_totals ('team')")));
          } finally {
            spark().catalog().setCurrentCatalog("spark_catalog");
          }
          ViewCatalog views = viewCatalog(c);
          for (String name : List.of("region_totals", "big")) {
            View view = views.loadView(TableIdentifier.of("views", name));
            lines.add(name + " versions " + view.history().size());
            for (ViewVersion version : view.versions()) {
              lines.add(
                  name
                      + " v"
                      + version.versionId()
                      + " "
                      + version.representations()
                      + " schema "
                      + view.schemas().get(version.schemaId()).asStruct()
                      + " namespace "
                      + version.defaultNamespace());
            }
            TreeMap<String, String> properties = new TreeMap<>(view.properties());
            properties.keySet().removeIf(key -> key.startsWith("engine-") || key.equals("create_version"));
            lines.add(name + " properties " + properties);
          }
          assertThat(views.viewExists(TableIdentifier.of("views", "doomed"))).isFalse();
          return lines;
        });
  }
}
