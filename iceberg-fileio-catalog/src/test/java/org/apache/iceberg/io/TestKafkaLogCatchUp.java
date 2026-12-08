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

import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.intentlog.fileio.StreamLog;
import org.junit.jupiter.api.Test;

/**
 * docs/KAFKA_LOG.md "Catching up", through the catalog: a catalog further behind its stream log
 * than its compaction policy lets the log grow past a checkpoint replays the newest checkpoint
 * rather than folding every record since its replica. The threshold follows {@code
 * fileio.catalog.max.append.count}: set, its value; unset, the default count.
 */
class TestKafkaLogCatchUp {

  private static final String WAREHOUSE = "mem:///warehouse";
  private static final String LOCATION = WAREHOUSE + "/catalog";

  private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

  /** A catalog on the stream log at {@link #LOCATION}, through {@code log}. */
  private LogCatalog catalog(String name, StreamLog log, Map<String, String> extra) {
    Map<String, String> properties = Maps.newHashMap();
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE);
    properties.put(LogCatalogProperties.RACE_MIN_WAIT_MS, "0");
    properties.putAll(extra);
    LogCatalog catalog = new LogCatalog(name, log, io, Maps.newHashMap());
    catalog.compactionDraws(() -> 0.0); // each writer compacts at the policy's limits
    catalog.cleanupExecutor(Runnable::run);
    catalog.initialize(name, properties);
    return catalog;
  }

  private StreamLog log(Map<String, String> properties) {
    return LocalCatalogMode.streamLog(io, LOCATION, properties);
  }

  private static void createNamespaces(LogCatalog catalog, int from, int count) {
    for (int i = from; i < from + count; i++) {
      catalog.createNamespace(Namespace.of("ns" + i));
    }
  }

  /**
   * At a count of 20, a reader 15 records behind folds them; 50 more behind, past checkpoints a
   * writer made every 20 records, it reads the catalog object once and replays the newest.
   */
  @Test
  void aCatalogFarBehindItsCountReadsFromANewerCheckpoint() {
    Map<String, String> properties = Map.of(LogCatalogProperties.MAX_APPEND_COUNT, "20");
    StreamLog writes = log(properties);
    StreamLog reads = log(properties);
    LogCatalog writer = catalog("writer", writes, properties);
    LogCatalog reader = catalog("reader", reads, properties);
    assertThat(reader.listNamespaces()).isEmpty();

    createNamespaces(writer, 0, 15);
    assertThat(reader.listNamespaces()).hasSize(15);
    assertThat(reads.catchUpLooks()).as("15 records behind, within 20").isZero();

    createNamespaces(writer, 15, 50);
    assertThat(reader.listNamespaces()).hasSize(65);
    assertThat(reads.catchUpLooks()).as("one read of the catalog object").isEqualTo(1L);
    assertThat(reads.catchUps()).as("from the writer's newest checkpoint").isEqualTo(1L);

    createNamespaces(writer, 65, 5);
    assertThat(reader.listNamespaces()).as("a few behind again: folded").hasSize(70);
    assertThat(reads.catchUpLooks()).isEqualTo(1L);
    assertThat(writes.catchUpLooks()).as("a writer that keeps up").isZero();
  }

  /** Unset, the count is the default (1,000): the same reader 65 records behind folds them. */
  @Test
  void atTheDefaultCountTheSameReaderFoldsTheRecords() {
    Map<String, String> properties = Map.of();
    StreamLog reads = log(properties);
    LogCatalog writer = catalog("writer", log(properties), properties);
    LogCatalog reader = catalog("reader", reads, properties);
    assertThat(reader.listNamespaces()).isEmpty();
    createNamespaces(writer, 0, 65);
    assertThat(reader.listNamespaces()).hasSize(65);
    assertThat(reads.catchUpLooks()).isZero();
    assertThat(LogCatalogProperties.runtimeConfig(properties).compaction()
        .recordsPerCheckpoint(new org.intentlog.CompactionPolicy.Input(10, 1_000, 6_000, 0)))
        .isEqualTo(LogCatalogProperties.DEFAULT_MAX_APPEND_COUNT);
  }
}
