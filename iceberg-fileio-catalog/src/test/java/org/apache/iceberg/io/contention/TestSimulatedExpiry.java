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
package org.apache.iceberg.io.contention;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.junit.jupiter.api.Test;

/**
 * The log generator's expiry on simulated times chooses what Iceberg's ExpireSnapshots does on the
 * snapshots' own: on a table with a main history, a branch keeping its own count and age, a tag,
 * and a staged snapshot no ref reaches, for every cutoff at and just past each snapshot's
 * timestamp and several retained counts.
 */
class TestSimulatedExpiry {

  @Test
  void itChoosesAsIcebergDoesOnTheSnapshotsOwnTimes() throws Exception {
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of());
    catalog.createNamespace(Namespace.of("ns"));
    Table table = catalog.buildTable(TableIdentifier.of("ns", "t"), Operations.SCHEMA)
        .withPartitionSpec(Operations.SPEC)
        .create();
    for (int i = 0; i < 4; i++) {
      append(table, null);
    }
    long branchPoint = table.currentSnapshot().snapshotId();
    long tagged = table.currentSnapshot().parentId();
    table.manageSnapshots().createBranch("b", branchPoint)
        .setMinSnapshotsToKeep("b", 2)
        .setMaxSnapshotAgeMs("b", TimeUnit.DAYS.toMillis(1))
        .createTag("t", tagged)
        .commit();
    append(table, "b");
    append(table, "b");
    Thread.sleep(2);
    table.newFastAppend().appendFile(Operations.newFile(table, 1, 10)).stageOnly().commit();
    for (int i = 0; i < 4; i++) {
      append(table, null);
    }
    TableMetadata metadata = ((HasTableOperations) table).operations().current();
    assertThat(metadata.snapshots()).hasSize(11);

    Set<Long> cutoffs = new TreeSet<>(Set.of(0L, Long.MAX_VALUE));
    for (Snapshot snapshot : metadata.snapshots()) {
      cutoffs.add(snapshot.timestampMillis());
      cutoffs.add(snapshot.timestampMillis() + 1);
    }
    long now = System.currentTimeMillis();
    int checked = 0;
    for (int retain : new int[] {1, 2, 3, 5, 20}) {
      for (long cutoff : cutoffs) {
        Set<Long> iceberg = table.expireSnapshots().expireOlderThan(cutoff).retainLast(retain)
            .apply().stream().map(Snapshot::snapshotId).collect(Collectors.toSet());
        Set<Long> simulated = SimulatedExpiry.expired(metadata,
            id -> metadata.snapshot(id).timestampMillis(), now, cutoff, retain);
        assertThat(simulated).as("retain %s, cutoff %s", retain, cutoff).isEqualTo(iceberg);
        checked += iceberg.isEmpty() ? 0 : 1;
      }
    }
    // the cutoffs reach every case: none expired, some, and all but the refs' and the kept
    assertThat(checked).isGreaterThan(20);
  }

  private static void append(Table table, String branch) throws InterruptedException {
    Thread.sleep(2);
    AppendFiles append = table.newFastAppend().appendFile(Operations.newFile(table, 0, 10));
    if (branch != null) {
      append.toBranch(branch);
    }
    append.commit();
  }
}
