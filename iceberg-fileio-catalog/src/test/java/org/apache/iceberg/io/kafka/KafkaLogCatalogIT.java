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
package org.apache.iceberg.io.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.nio.ByteBuffer;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.FileIOCatalog;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.apache.iceberg.io.LogCatalogProperties;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.intentlog.fileio.AtomicFileLog;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

/**
 * A FileIOCatalog that opens its log on Kafka from its properties ({@code fileio.catalog.log}
 * {@code kafka}, docs/KAFKA_LOG.md "Configuration"), on one KRaft broker in Docker, its catalog
 * object and tables in a store in memory: two catalogs commit to one table and read each other's
 * commits. Skipped without Docker.
 */
class KafkaLogCatalogIT {

  private static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()));
  private static final TableIdentifier TABLE = TableIdentifier.of("ns", "t");

  private static KafkaContainer kafka;

  @BeforeAll
  static void startBroker() {
    assumeThat(DockerClientFactory.instance().isDockerAvailable()).as("Docker").isTrue();
    kafka = new KafkaContainer(System.getProperty("kafka.image", "apache/kafka:3.9.2"))
        .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
    kafka.start();
  }

  @AfterAll
  static void stopBroker() {
    if (kafka != null) {
      kafka.stop();
    }
  }

  private static FileIOCatalog catalog(InMemoryAtomicFileIO io, String name) {
    Map<String, String> properties = Maps.newHashMap();
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, "mem:///warehouse");
    properties.put("fileio.catalog.inline", "true");
    properties.put("fileio.catalog.inline.manifests", "true");
    properties.put(LogCatalogProperties.LOG, LogCatalogProperties.LOG_KAFKA);
    properties.put(LogCatalogProperties.LOG_KAFKA_PREFIX + "bootstrap.servers",
        kafka.getBootstrapServers());
    properties.put(LogCatalogProperties.LOG_KAFKA_TOPIC_REPLICATION, "1");
    properties.put(LogCatalogProperties.LOG_KAFKA_TOPIC_MIN_INSYNC, "1");
    properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "3"); // compact every few commits
    FileIOCatalog catalog = new FileIOCatalog(name, "mem:///warehouse/catalog", io,
        Maps.newHashMap());
    catalog.initialize(name, properties);
    return catalog;
  }

  private static DataFile file(int i) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath("mem:///data/f" + i + ".parquet").withFileSizeInBytes(10)
        .withRecordCount(1).build();
  }

  @Test
  void twoCatalogsCommitToOneTableOnKafka() throws Exception {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    try (FileIOCatalog a = catalog(io, "a"); FileIOCatalog b = catalog(io, "b")) {
      a.createNamespace(Namespace.of("ns"));
      Table table = a.createTable(TABLE, SCHEMA);
      for (int i = 0; i < 5; i++) {
        table.newFastAppend().appendFile(file(i)).commit();
      }
      // the catalog object is a stream log's, format 5
      assertThat(ByteBuffer.wrap(io.bytes("mem:///warehouse/catalog"), 4, 4).getInt())
          .isEqualTo(AtomicFileLog.STREAM_FORMAT_VERSION);

      Table seen = b.loadTable(TABLE);
      assertThat(seen.currentSnapshot().snapshotId())
          .isEqualTo(table.currentSnapshot().snapshotId());
      seen.newFastAppend().appendFile(file(5)).commit();
      table.refresh();
      assertThat(table.currentSnapshot().snapshotId())
          .isEqualTo(seen.currentSnapshot().snapshotId());
      assertThat(table.snapshots()).hasSize(6);

      a.dropTable(TABLE, false);
      assertThat(b.tableExists(TABLE)).isFalse();
    }
    // a catalog opened afresh reads the log back from the catalog object and the topic
    try (FileIOCatalog c = catalog(io, "c")) {
      assertThat(c.listNamespaces()).containsExactly(Namespace.of("ns"));
      assertThat(c.listTables(Namespace.of("ns"))).isEmpty();
    }
  }
}
