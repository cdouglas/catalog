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
package org.apache.iceberg.connect.channel;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.PayloadType;
import org.apache.iceberg.connect.events.StartCommit;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.ConnectCatalogs;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.apache.iceberg.io.LogCatalog;
import org.apache.iceberg.io.LogCatalogProperties;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The Kafka Connect sink's {@link Coordinator}, Iceberg's own, committing to FileIOCatalog: the
 * commits whose correctness rests on the catalog, driven through Kafka's mock clients with no
 * broker or worker. The control topic is a list the test keeps, which each coordinator's consumer
 * reads and its producer's committed sends extend; the workers are the events the test writes
 * there.
 *
 * <p>A coordinator commits a round's files with its control topic offsets in the snapshot's
 * summary, and skips, in a later round, the files of events below the offsets it finds walking
 * back from the branch's head ({@code lastCommittedOffsetsForTable}). Its append also checks, as
 * it commits and on each retry, that the offsets it found are still the newest ({@code
 * validateWith}): a coordinator a rebalance replaced, still committing, then fails. On
 * FileIOCatalog the walk reaches history the catalog has sealed into pages, and the check must not
 * be skipped by a conflict encoding that merges a stale append onto a newer table (the fork's
 * producers give an append with an ancestry validator an opaque footprint, which no encoding
 * merges).
 */
class TestCoordinatorOnFileIOCatalog {

  private static final String WAREHOUSE = "mem:///warehouse";
  private static final String CATALOG = "kc";
  private static final String CONTROL_TOPIC = "control-iceberg";
  private static final String CONNECT_GROUP = "cg-connect";
  private static final String SOURCE_TOPIC = "events";
  private static final String OFFSETS =
      "kafka.connect.offsets." + CONTROL_TOPIC + "." + CONNECT_GROUP;
  private static final TableIdentifier TABLE = TableIdentifier.of("db", "tbl");
  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()), optional(2, "data", Types.StringType.get()));
  /** Commits of other writers between the coordinators' rounds: enough to seal a block. */
  private static final int OTHER_COMMITS = 8;

  private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
  private final List<AutoCloseable> closing = new ArrayList<>();
  private final ControlTopic topic = new ControlTopic();

  @AfterEach
  void close() throws Exception {
    Collections.reverse(closing);
    for (AutoCloseable c : closing) {
      c.close();
    }
  }

  /**
   * A coordinator commits a round, then fails before its consumer's offsets reach Kafka; other
   * writers commit until its snapshot is sealed. Its successor, on a catalog opened afresh, reads
   * the control topic from the start: it must find the offsets in the sealed snapshot and skip the
   * round's files, committing only its own round's.
   */
  @ParameterizedTest
  @ValueSource(strings = {"COMPACT", "CAS_TM", "COMPACT_TM", "COMPACT_ML", "MEMLOG_ML", "AZLOG_ML"})
  void aRestartedCoordinatorFindsItsOffsetsInSealedHistory(String mode) {
    Map<String, String> properties = paged(Map.of());
    createTable(mode, properties);
    DataFile first = file("first");
    DataFile second = file("second");

    MockedCoordinator failing = new MockedCoordinator(catalog(mode, properties), true);
    UUID round1 = failing.startCommit();
    topic.add(written(round1, first));
    topic.add(complete(round1, 100));
    assertThatThrownBy(failing::process)
        .as("the coordinator fails as it commits its consumer's offsets")
        .isInstanceOf(TimeoutException.class);

    LogCatalog other = catalog(mode, properties);
    Table table = other.loadTable(TABLE);
    long connectorSnapshot = table.currentSnapshot().snapshotId();
    assertThat(offsets(table.currentSnapshot()))
        .as("the failed coordinator's commit landed")
        .isEqualTo(Map.of(0, (long) topic.offsetOf(PayloadType.DATA_COMPLETE, round1) + 1));
    for (int i = 0; i < OTHER_COMMITS; i += 1) {
      table.newFastAppend().appendFile(file("other-" + i)).commit();
    }
    if (ConnectCatalogs.inline(mode)) {
      assertThat(ConnectCatalogs.sealedSnapshots(catalog(mode, properties), TABLE))
          .as("the connector's snapshot is sealed")
          .contains(connectorSnapshot);
    }

    MockedCoordinator restarted = new MockedCoordinator(catalog(mode, properties), false);
    UUID round2 = restarted.startCommit();
    topic.add(written(round2, second));
    topic.add(complete(round2, 200));
    restarted.process();

    Table committed = catalog(mode, properties).loadTable(TABLE);
    List<String> expected = new ArrayList<>(List.of(first.location(), second.location()));
    for (int i = 0; i < OTHER_COMMITS; i += 1) {
      expected.add(file("other-" + i).location());
    }
    assertThat(liveFiles(committed))
        .as("each round's files committed once")
        .containsExactlyInAnyOrderElementsOf(expected);
    assertThat(offsets(committed.currentSnapshot()))
        .isEqualTo(Map.of(0, (long) topic.offsetOf(PayloadType.DATA_COMPLETE, round2) + 1));
  }

  static Stream<Arguments> zombies() {
    return Stream.of("APPEND", "APPEND_TM", "APPEND_ML", "CAS_ML")
        .flatMap(
            mode ->
                Stream.of("lamport", "manifest-window", "blind-append")
                    .map(encoding -> Arguments.of(mode, encoding)));
  }

  /**
   * A rebalance hands the coordinator's role on while the old coordinator is still committing a
   * round. Its successor reads that round's files from the control topic and commits them with its
   * own round's, landing just before the old coordinator's commit reaches the catalog. The old
   * coordinator's commit must fail on its offsets, under any conflict encoding: the catalog
   * rejects its record, and Iceberg's retry runs the offset check on the successor's commit.
   *
   * <p>A round before them has committed, so that both build on a head of main: a commit made
   * where main had none is not merged onto one that another commit made (TestConflictMatrix's
   * first commits), whatever its footprint. The catalog could merge the old coordinator's record
   * only under a merging encoding on inline manifest lists, where snapshots carry footprints;
   * elsewhere it pins the table's version.
   */
  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("zombies")
  void aZombieCoordinatorsCommitFailsOnItsSuccessorsOffsets(String mode, String encoding) {
    Map<String, String> properties =
        paged(Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding));
    createTable(mode, properties);
    DataFile zeroth = file("zeroth");
    DataFile first = file("first");
    DataFile second = file("second");

    MockedCoordinator zombie = new MockedCoordinator(catalog(mode, properties), false);
    UUID round0 = zombie.startCommit();
    topic.add(written(round0, zeroth));
    topic.add(complete(round0, 50));
    zombie.process();
    UUID round1 = zombie.startCommit();
    topic.add(written(round1, first));
    topic.add(complete(round1, 100));

    MockedCoordinator successor = new MockedCoordinator(catalog(mode, properties), false);
    UUID round2 = successor.startCommit();
    topic.add(written(round2, second));
    topic.add(complete(round2, 200));

    // the successor commits just before the zombie's first conditional write of the catalog
    AtomicBoolean armed = new AtomicBoolean(true);
    AtomicReference<RuntimeException> raced = new AtomicReference<>();
    String catalogObject = ConnectCatalogs.catalogObject(WAREHOUSE, CATALOG);
    io.injectFaults(
        (location, strategy) -> {
          if (location.equals(catalogObject) && armed.compareAndSet(true, false)) {
            try {
              successor.process();
            } catch (RuntimeException e) {
              raced.set(e);
            }
          }
          return InMemoryAtomicFileIO.Fault.NONE;
        });
    assertThatThrownBy(zombie::process)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("stale offsets");
    assertThat(armed).as("the successor raced the zombie").isFalse();
    assertThat(raced.get()).as("the successor's commit").isNull();

    Table committed = catalog(mode, properties).loadTable(TABLE);
    assertThat(liveFiles(committed))
        .as("each round's files committed once")
        .containsExactlyInAnyOrder(zeroth.location(), first.location(), second.location());
    assertThat(committed.snapshots()).hasSize(2);
    assertThat(offsets(committed.currentSnapshot()))
        .isEqualTo(Map.of(0, (long) topic.offsetOf(PayloadType.DATA_COMPLETE, round2) + 1));
  }

  /** {@code properties} with snapshots paged in blocks of 2, sealed 1 behind a table's last. */
  private static Map<String, String> paged(Map<String, String> properties) {
    Map<String, String> paged = new HashMap<>(properties);
    paged.put(LogCatalogProperties.SNAPSHOT_BLOCK, "2");
    paged.put(LogCatalogProperties.SNAPSHOT_WINDOW, "1");
    return paged;
  }

  private void createTable(String mode, Map<String, String> properties) {
    LogCatalog catalog = catalog(mode, properties);
    catalog.createNamespace(Namespace.of("db"));
    catalog.createTable(TABLE, SCHEMA, PartitionSpec.unpartitioned());
  }

  private LogCatalog catalog(String mode, Map<String, String> properties) {
    LogCatalog catalog = ConnectCatalogs.catalog(mode, io, WAREHOUSE, CATALOG, properties);
    closing.add(catalog);
    return catalog;
  }

  private static DataFile file(String name) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(WAREHOUSE + "/db/tbl/data/" + name + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(100)
        .withRecordCount(10)
        .build();
  }

  /** A worker's files for a round. */
  private static Event written(UUID round, DataFile... files) {
    return new Event(
        CONNECT_GROUP,
        new DataWritten(
            Types.StructType.of(),
            round,
            TableReference.of(CATALOG, TABLE, null),
            List.of(files),
            List.of()));
  }

  /** A worker's end of a round: its one source partition, read to {@code sourceOffset}. */
  private static Event complete(UUID round, long sourceOffset) {
    return new Event(
        CONNECT_GROUP,
        new DataComplete(
            round,
            List.of(
                new TopicPartitionOffset(
                    SOURCE_TOPIC,
                    0,
                    sourceOffset,
                    OffsetDateTime.of(2026, 12, 2, 0, 0, 0, 0, ZoneOffset.UTC)))));
  }

  private static List<String> liveFiles(Table table) {
    List<String> files = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(task -> files.add(task.file().location()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return files;
  }

  private static Map<Integer, Long> offsets(Snapshot snapshot) {
    String json = snapshot.summary().get(OFFSETS);
    assertThat(json).as("the snapshot's control topic offsets").isNotNull();
    try {
      return JsonUtil.mapper()
          .readValue(json, new TypeReference<Map<Integer, Long>>() {});
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The control topic's one partition: what the coordinators' producers committed, in order. */
  private static final class ControlTopic {
    private final List<byte[]> records = Collections.synchronizedList(new ArrayList<>());

    void add(Event event) {
      records.add(AvroUtil.encode(event));
    }

    void add(byte[] record) {
      records.add(record);
    }

    int size() {
      return records.size();
    }

    byte[] get(int offset) {
      return records.get(offset);
    }

    /** The offset of the event of {@code type} for {@code round}. */
    int offsetOf(PayloadType type, UUID round) {
      synchronized (records) {
        for (int offset = 0; offset < records.size(); offset += 1) {
          Event event = AvroUtil.decode(records.get(offset));
          if (event.type() == type && round.equals(commitId(event))) {
            return offset;
          }
        }
      }
      throw new AssertionError("No " + type + " for " + round + " in the control topic");
    }

    private static UUID commitId(Event event) {
      switch (event.type()) {
        case START_COMMIT:
          return ((StartCommit) event.payload()).commitId();
        case DATA_WRITTEN:
          return ((DataWritten) event.payload()).commitId();
        case DATA_COMPLETE:
          return ((DataComplete) event.payload()).commitId();
        default:
          return null;
      }
    }
  }

  /**
   * A coordinator with mock clients: its consumer is handed the control topic's records it has not
   * seen before each {@link #process}, and its producer's committed sends join the topic after.
   */
  private final class MockedCoordinator {
    private final Coordinator coordinator;
    private final MockProducer<String, byte[]> producer =
        new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
    private final MockConsumer<String, byte[]> consumer;
    private final TopicPartition partition = new TopicPartition(CONTROL_TOPIC, 0);
    private int delivered = 0;
    private int published = 0;

    /**
     * A coordinator over {@code catalog}; {@code failsToCommitOffsets}: its consumer's offset
     * commits time out, as a coordinator that fails between its table commit and Kafka's.
     */
    MockedCoordinator(LogCatalog catalog, boolean failsToCommitOffsets) {
      this.consumer =
          new MockConsumer<>(OffsetResetStrategy.EARLIEST) {
            @Override
            public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
              if (failsToCommitOffsets) {
                throw new TimeoutException("Timed out committing offsets " + offsets);
              }
              super.commitSync(offsets);
            }
          };
      producer.initTransactions();
      KafkaClientFactory clients =
          new KafkaClientFactory(Map.of()) {
            @Override
            Producer<String, byte[]> createProducer(String transactionalId) {
              return producer;
            }

            @Override
            Consumer<String, byte[]> createConsumer(String consumerGroupId) {
              return consumer;
            }

            @Override
            Admin createAdmin() {
              return mock(Admin.class);
            }
          };
      // one worker reading one source partition: a round is complete when it says so
      MemberDescription worker =
          new MemberDescription(
              "worker-0",
              Optional.empty(),
              "client-0",
              "localhost",
              new MemberAssignment(Set.of(new TopicPartition(SOURCE_TOPIC, 0))));
      this.coordinator =
          new Coordinator(
              catalog, config(), List.of(worker), clients, mock(SinkTaskContext.class));
      coordinator.start();
      consumer.rebalance(List.of(partition));
      consumer.updateBeginningOffsets(Map.of(partition, 0L));
      closing.add(coordinator::terminate);
    }

    /** Starts a round: the coordinator's first process, which sends its StartCommit. */
    UUID startCommit() {
      int before = topic.size();
      process();
      for (int offset = before; offset < topic.size(); offset += 1) {
        Event event = AvroUtil.decode(topic.get(offset));
        if (event.type() == PayloadType.START_COMMIT) {
          return ((StartCommit) event.payload()).commitId();
        }
      }
      throw new AssertionError("The coordinator started no commit");
    }

    void process() {
      synchronized (topic.records) {
        for (; delivered < topic.size(); delivered += 1) {
          consumer.addRecord(
              new ConsumerRecord<>(CONTROL_TOPIC, 0, delivered, "key", topic.get(delivered)));
        }
      }
      try {
        coordinator.process();
      } finally {
        List<ProducerRecord<String, byte[]>> sent = producer.history();
        for (; published < sent.size(); published += 1) {
          topic.add(sent.get(published).value());
        }
      }
    }
  }

  private static IcebergSinkConfig config() {
    return new IcebergSinkConfig(
        Map.of(
            "name", "sink",
            "iceberg.catalog.catalog-impl", "org.apache.iceberg.io.FileIOCatalog",
            "iceberg.tables", TABLE.toString(),
            "iceberg.control.topic", CONTROL_TOPIC,
            "iceberg.connect.group-id", CONNECT_GROUP,
            "iceberg.control.commit.interval-ms", "0",
            "iceberg.control.commit.timeout-ms", String.valueOf(Integer.MAX_VALUE),
            "iceberg.control.commit.threads", "1"));
  }
}
