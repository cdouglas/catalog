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

import static org.apache.iceberg.io.spark.Lakes.sql;
import static org.apache.iceberg.io.spark.Lakes.storeFiles;
import static org.apache.iceberg.io.spark.Lakes.table;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.iceberg.io.spark.Lakes.Kind;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * {@code rewrite_table_path} opens the table's current metadata file by its location
 * (docs/ENGINE_INTEGRATION.md E5). A pointer table's rewrites as the reference's does; an inline
 * table's location names no metadata file, and the procedure fails before it writes anything.
 */
@ExtendWith(SessionChecks.class)
class RewriteTablePathIT {

  private static final String CALL =
      "CALL %s.system.rewrite_table_path(table => 'moves.stock', source_prefix => '%s', "
          + "target_prefix => '%s', staging_location => '%s')";

  private static String setUp(Kind kind) {
    String t = kind.name("moves", "stock");
    sql("CREATE NAMESPACE %s.moves", kind.catalog);
    sql("CREATE TABLE %s (id INT, region STRING) USING iceberg", t);
    sql("INSERT INTO %s VALUES (1, 'eu'), (2, 'us')", t);
    sql("INSERT INTO %s VALUES (3, 'ap')", t);
    return table(t).location();
  }

  @Test
  void aPointerTableRewritesAsTheReferenceDoes() {
    for (Kind kind : new Kind[] {Kind.REFERENCE, Kind.POINTER}) {
      String location = setUp(kind);
      Row row =
          sql(CALL, kind.catalog, location, location + "-moved", location + "-staging").first();
      assertThat(row.getString(0)).as("%s: the version rewritten", kind).startsWith("00002-");
      if (kind.isFileIOCatalog()) {
        assertThat(storeFiles(kind, location + "-staging/"))
            .as("%s: the rewritten metadata", kind)
            .anyMatch(file -> file.endsWith(".metadata.json"))
            .anyMatch(file -> file.endsWith("file-list"));
      }
    }
  }

  @Test
  void anInlineTableFailsBeforeWritingAnything() {
    for (Kind kind : new Kind[] {Kind.INLINE, Kind.INLINE_LISTS}) {
      String location = setUp(kind);
      assertThatThrownBy(
              () -> sql(CALL, kind.catalog, location, location + "-moved", location + "-staging"))
          .as("%s", kind)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("inline://moves.stock#")
          .hasMessageContaining("is not a valid metadata file");
      assertThat(storeFiles(kind, location + "-staging/")).as("%s: staging", kind).isEmpty();
    }
  }
}
