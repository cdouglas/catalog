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
package org.apache.iceberg.io;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.intentlog.LogRuntime;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A catalog's compactions after its commits, which its writer makes inside the commit (LOG.md
 * "Compaction"), measured apart from the commits: {@link CatalogLog.CommitCounts#compactions},
 * how many landed and their wall time, each counted on the committing thread; and an observer
 * ({@link CatalogLog#observeCompactions}) told as each begins and ends, between which the
 * catalog's requests are the compaction's (its checkpoint's write), and outside of which they are
 * the commits' own. On one object, and on each log that keeps its checkpoints apart.
 */
class TestCommitCompactions {

  private static final String WAREHOUSE = "mem:///warehouse";
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
  private static final TableIdentifier TABLE = TableIdentifier.of("db", "t");

  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"COMPACT", "MEMLOG", "AZLOG", "KAFLOG"})
  void aCommitsCompactionIsCountedAndObservedApartFromTheCommit(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
    String object = WAREHOUSE + "/catalog-c";
    catalog.createNamespace(Namespace.of("db"));
    Table table = catalog.createTable(TABLE, SCHEMA);
    CatalogLog.CommitCounts counts = catalog.log().counts();
    long committedBefore = counts.committed();
    long compactionsBefore = counts.compactions();
    long landedBefore = counts.compactionsLanded();
    long nanosBefore = counts.compactionNanos();

    // the catalog object's replaces (its checkpoints), inside and outside the compactions
    AtomicReference<Thread> compacting = new AtomicReference<>();
    AtomicInteger replacesInside = new AtomicInteger();
    AtomicInteger replacesOutside = new AtomicInteger();
    io.injectFaults((location, strategy) -> {
      if (location.equals(object) && strategy == AtomicOutputFile.Strategy.CAS) {
        (compacting.get() == Thread.currentThread() ? replacesInside : replacesOutside)
            .incrementAndGet();
      }
      return InMemoryAtomicFileIO.Fault.NONE;
    });
    List<String> told = new ArrayList<>();
    long[] nanos = {0L};
    catalog.log().observeCompactions(new LogRuntime.CompactionObserver() {
      @Override
      public void begun() {
        assertThat(compacting.get()).as("compactions do not nest").isNull();
        compacting.set(Thread.currentThread());
        told.add("begun");
      }

      @Override
      public void ended(boolean landed, long took) {
        compacting.set(null);
        told.add(landed ? "landed" : "not landed");
        nanos[0] += took;
      }
    });

    int commits = 10;
    for (int i = 0; i < commits; i++) {
      table.newFastAppend().appendFile(DataFiles.builder(PartitionSpec.unpartitioned())
          .withPath(WAREHOUSE + "/db/t/data/file-" + i + ".parquet")
          .withFileSizeInBytes(100)
          .withRecordCount(1)
          .build()).commit();
    }

    long compactions = told.stream().filter("begun"::equals).count();
    System.out.printf("COMMIT-COMPACTIONS %s: %d commits, %d compactions, %.2f ms; catalog"
        + " object replaces inside %d, outside %d%n", mode, commits, compactions,
        nanos[0] / 1e6, replacesInside.get(), replacesOutside.get());
    assertThat(counts.committed() - committedBefore).isEqualTo(commits);
    assertThat(compactions).as("commits past the limits compact after them").isPositive();
    assertThat(told).as("each compaction told as it begins, then as it ends, landed")
        .hasSize(2 * (int) compactions);
    for (int i = 0; i < told.size(); i += 2) {
      assertThat(told.subList(i, i + 2)).containsExactly("begun", "landed");
    }
    assertThat(counts.compactions() - compactionsBefore).isEqualTo(compactions);
    assertThat(counts.compactionsLanded() - landedBefore).isEqualTo(compactions);
    assertThat(counts.compactionNanos() - nanosBefore).isPositive().isEqualTo(nanos[0]);
    if (mode != LocalCatalogMode.MEMLOG) { // the shared log's checkpoints are not in the store
      assertThat(replacesInside.get()).as("a checkpoint's replace per compaction")
          .isEqualTo((int) compactions);
      assertThat(replacesOutside.get()).as("the commits' own replaces").isZero();
    }
  }
}
