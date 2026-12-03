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
import static org.apache.iceberg.io.spark.Lakes.table;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.spark.Lakes.Kind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Two applications over one warehouse: two catalog names in the session, each a catalog of its
 * own, with writers on threads through both. Appends all land; updates of one row race, and a
 * writer that loses surfaces Iceberg's exception; the tables end as a serial run of the writes that
 * succeeded, read alike through both catalogs.
 */
@ExtendWith(SessionChecks.class)
class TwoApplicationsIT {

  private static final int WRITERS = 4;
  private static final int APPENDS = 6;
  private static final int UPDATES = 4;

  /** The Iceberg exception a failed statement carries: a conflict, or null for anything else. */
  private static Throwable conflict(Throwable thrown) {
    for (Throwable cause = thrown; cause != null; cause = cause.getCause()) {
      if (cause instanceof ValidationException || cause instanceof CommitFailedException) {
        return cause;
      }
    }
    return null;
  }

  @Test
  void writersThroughTwoCatalogsEndAsASerialRun() throws Exception {
    for (Kind kind : Lakes.FILEIO) {
      String a = kind.catalog;
      String b = kind.second();
      sql("CREATE NAMESPACE %s.apps", a);
      sql(
          "CREATE TABLE %s.apps.counters (writer INT, n INT) USING iceberg PARTITIONED BY (writer) "
              + "TBLPROPERTIES ('commit.retry.num-retries'='50', "
              + "'commit.retry.min-wait-ms'='1', 'commit.retry.max-wait-ms'='20')",
          a);
      sql(
          "CREATE TABLE %s.apps.balance (id INT, amount INT) USING iceberg "
              + "TBLPROPERTIES ('format-version'='2', 'write.update.mode'='copy-on-write', "
              + "'write.update.isolation-level'='serializable', "
              + "'commit.retry.num-retries'='50', 'commit.retry.min-wait-ms'='1', "
              + "'commit.retry.max-wait-ms'='20')",
          a);
      sql("INSERT INTO %s.apps.balance VALUES (1, 0)", a);

      AtomicInteger updated = new AtomicInteger();
      Map<String, AtomicInteger> conflicts = new ConcurrentHashMap<>();
      ExecutorService pool = Executors.newFixedThreadPool(WRITERS);
      try {
        List<Future<?>> writers = new ArrayList<>();
        for (int w = 0; w < WRITERS; w++) {
          int writer = w;
          String catalog = writer % 2 == 0 ? a : b;
          writers.add(
              pool.submit(
                  () -> {
                    for (int i = 0; i < APPENDS; i++) {
                      sql("INSERT INTO %s.apps.counters VALUES (%d, %d)", catalog, writer, i);
                      if (i < UPDATES) {
                        try {
                          sql("UPDATE %s.apps.balance SET amount = amount + 1", catalog);
                          updated.incrementAndGet();
                        } catch (RuntimeException e) {
                          Throwable conflict = conflict(e);
                          if (conflict == null) {
                            throw e;
                          }
                          conflicts
                              .computeIfAbsent(
                                  conflict.getClass().getSimpleName(), k -> new AtomicInteger())
                              .incrementAndGet();
                        }
                      }
                    }
                    return null;
                  }));
        }
        for (Future<?> writer : writers) {
          writer.get(10, TimeUnit.MINUTES);
        }
      } finally {
        pool.shutdownNow();
      }

      // each catalog caches its tables (cache-enabled), as Iceberg's catalogs do: a table a
      // catalog loaded shows what another catalog committed since only once it is refreshed
      for (String catalog : List.of(a, b)) {
        sql("REFRESH TABLE %s.apps.counters", catalog);
        sql("REFRESH TABLE %s.apps.balance", catalog);
      }
      List<String> expected = new ArrayList<>();
      for (int w = 0; w < WRITERS; w++) {
        for (int i = 0; i < APPENDS; i++) {
          expected.add("[" + w + "," + i + "]");
        }
      }
      expected.sort(null);
      for (String catalog : List.of(a, b)) {
        assertThat(sorted(sql("SELECT * FROM %s.apps.counters", catalog)))
            .as("%s: counters through %s", kind, catalog)
            .isEqualTo(expected);
        assertThat(sorted(sql("SELECT * FROM %s.apps.balance", catalog)))
            .as("%s: the balance through %s, after %d updates (conflicts %s)",
                kind, catalog, updated.get(), conflicts)
            .containsExactly("[1," + updated.get() + "]");
      }
      Table counters = table(a + ".apps.counters");
      assertThat(counters.snapshots()).hasSize(WRITERS * APPENDS);
      Table balance = table(a + ".apps.balance");
      long overwrites = 0;
      for (Snapshot snapshot : balance.snapshots()) {
        if (DataOperations.OVERWRITE.equals(snapshot.operation())) {
          overwrites += 1;
        }
      }
      assertThat(overwrites).as("%s: an overwrite per update that succeeded", kind)
          .isEqualTo(updated.get());
      assertThat(updated.get()).as("%s: some update succeeded", kind).isPositive();
      assertThat(table(b + ".apps.balance").currentSnapshot().snapshotId())
          .isEqualTo(balance.currentSnapshot().snapshotId());
    }
  }
}
