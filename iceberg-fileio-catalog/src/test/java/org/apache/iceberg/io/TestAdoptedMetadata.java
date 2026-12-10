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
import java.util.Set;
import java.util.TreeSet;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.intentlog.memory.InMemorySharedLog;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A commit to an inline table whose record landed on the version it read leaves its table's
 * operations holding the metadata Iceberg's builder made for it, at the version's location, not a
 * second build of the same table from the catalog's form of it; a record that landed on a table
 * changed since its read (merged), or that a later record of the table followed in the replica the
 * commit landed in, leaves them holding the table as the catalog has it. Either way the table held
 * is what a fresh reader loads. The replay check (surefire) holds each adoption to the load it
 * replaces.
 */
class TestAdoptedMetadata {

  private static final String WAREHOUSE = "mem:///warehouse";
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
  private static final TableIdentifier TABLE = TableIdentifier.of("db", "t");

  private static DataFile file(int i) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(WAREHOUSE + "/db/t/data/file-" + i + ".parquet")
        .withFileSizeInBytes(100)
        .withRecordCount(10)
        .build();
  }

  private static TableOperations ops(Table table) {
    return ((HasTableOperations) table).operations();
  }

  /**
   * Commits through the table's operations what Iceberg's producers and update builders commit, a
   * builder's metadata: a property, then a snapshot. Each is held as it was built (its snapshot
   * log and properties the builder's own objects), at the location of the version it landed as,
   * with no changes, and reads as a fresh reader loads the table.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML", "CAS_TM",
      "CAS_ML", "MEMLOG_TM", "MEMLOG_ML", "AZLOG_ML"})
  void aCommitThatLandedOnItsReadHoldsTheMetadataItBuilt(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
    catalog.createNamespace(Namespace.of("db"));
    Table table = catalog.createTable(TABLE, SCHEMA);
    table.newFastAppend().appendFile(file(0)).commit();
    TableOperations ops = ops(table);

    TableMetadata base = ops.current();
    TableMetadata properties =
        TableMetadata.buildFrom(base).setProperties(Map.of("k", "v")).build();
    ops.commit(base, properties);
    assertAdopted(ops.current(), properties);

    base = ops.current();
    Snapshot snapshot = table.newFastAppend().appendFile(file(1)).apply();
    TableMetadata appended = TableMetadata.buildFrom(base).setBranchSnapshot(snapshot, "main").build();
    ops.commit(base, appended);
    assertAdopted(ops.current(), appended);
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot.snapshotId());

    // and the table's own producers commit through the same path
    table.newAppend().appendFile(file(2)).commit();
    table.updateProperties().set("k", "w").commit();

    LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
    assertHoldsWhatAFreshReaderLoads(table, reader);
    assertThat(files(table)).containsExactlyInAnyOrder(
        file(0).location(), file(1).location(), file(2).location());
  }

  /**
   * The replay check compares an adopted head with the load it replaces as one table: Iceberg's
   * builder keeps properties and statistics files in hash maps, so a writer's builder and the
   * catalog's form of a version may list them in other orders (the module suite met both: a
   * transaction's properties after a replace, a transaction's partition statistics), which are the
   * same table; anything else that differs is not.
   */
  @org.junit.jupiter.api.Test
  void aHeadIsTheSameTableWhateverTheOrderOfItsMapsAndStatistics() throws Exception {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog catalog = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of());
    catalog.createNamespace(Namespace.of("db"));
    Table table = catalog.createTable(TABLE, SCHEMA);
    table.updateProperties().set("a", "1").set("b", "2").set("c", "3").commit();
    for (int i = 0; i < 2; i++) {
      table.newFastAppend().appendFile(file(i)).commit();
      Snapshot snapshot = table.currentSnapshot();
      table.updateStatistics().setStatistics(new org.apache.iceberg.GenericStatisticsFile(
          snapshot.snapshotId(), WAREHOUSE + "/stats-" + i + ".puffin", 100, 10,
          java.util.List.of())).commit();
      table.updatePartitionStatistics().setPartitionStatistics(
          org.apache.iceberg.ImmutableGenericPartitionStatisticsFile.builder()
              .snapshotId(snapshot.snapshotId())
              .path(WAREHOUSE + "/stats-p" + i + ".parquet")
              .fileSizeInBytes(42)
              .build()).commit();
    }
    String head = TableMetadataParser.toJson(ops(table).current());
    com.fasterxml.jackson.databind.ObjectMapper mapper = org.apache.iceberg.util.JsonUtil.mapper();

    com.fasterxml.jackson.databind.node.ObjectNode reordered =
        (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(head);
    for (String field : java.util.List.of("statistics", "partition-statistics")) {
      java.util.List<com.fasterxml.jackson.databind.JsonNode> files = new java.util.ArrayList<>();
      reordered.get(field).forEach(files::add);
      assertThat(files).hasSize(2);
      java.util.Collections.reverse(files);
      reordered.putArray(field).addAll(files);
    }
    com.fasterxml.jackson.databind.node.ObjectNode properties = mapper.createObjectNode();
    java.util.List<String> keys = new java.util.ArrayList<>();
    reordered.get("properties").fieldNames().forEachRemaining(keys::add);
    java.util.Collections.reverse(keys);
    for (String key : keys) {
      properties.set(key, reordered.get("properties").get(key));
    }
    reordered.set("properties", properties);
    assertThat(mapper.writeValueAsString(reordered)).isNotEqualTo(head);
    assertThat(LogCatalog.sameHead(head, mapper.writeValueAsString(reordered))).isTrue();

    com.fasterxml.jackson.databind.node.ObjectNode otherFile =
        (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(head);
    ((com.fasterxml.jackson.databind.node.ObjectNode) otherFile.get("statistics").get(0))
        .put("statistics-path", WAREHOUSE + "/other.puffin");
    assertThat(LogCatalog.sameHead(head, mapper.writeValueAsString(otherFile))).isFalse();

    com.fasterxml.jackson.databind.node.ObjectNode otherLog =
        (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(head);
    java.util.List<com.fasterxml.jackson.databind.JsonNode> entries = new java.util.ArrayList<>();
    otherLog.get("snapshot-log").forEach(entries::add);
    java.util.Collections.reverse(entries);
    otherLog.putArray("snapshot-log").addAll(entries);
    assertThat(LogCatalog.sameHead(head, mapper.writeValueAsString(otherLog)))
        .as("a log's order is the table's").isFalse();
  }

  private static void assertAdopted(TableMetadata held, TableMetadata built) {
    assertThat(held).as("a version of its own").isNotSameAs(built);
    assertThat(held.metadataFileLocation()).startsWith("inline://");
    assertThat(held.changes()).isEmpty();
    assertThat(held.snapshotLog()).as("the builder's snapshot log").isSameAs(built.snapshotLog());
    assertThat(held.properties()).as("the builder's properties").isSameAs(built.properties());
    assertThat(held.refs()).as("the builder's refs").isSameAs(built.refs());
  }

  /**
   * A commit whose read through its own write reads on past its record, to another inline writer's
   * update of the table that landed just after it, holds the table with that update, as the
   * replica it landed in has it: not the metadata it built, which lacks it. A commit on the handle
   * after keeps the update.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"MEMLOG_TM", "MEMLOG_ML"})
  void aCommitFollowedByALaterUpdateInItsReplicaHoldsThatUpdate(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
    catalog.createNamespace(Namespace.of("db"));
    catalog.createTable(TABLE, SCHEMA);
    Table table = catalog.loadTable(TABLE);
    LogCatalog other = mode.catalog(io, WAREHOUSE, "c", Map.of());
    InMemorySharedLog log = LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-c");
    boolean[] raced = {false};
    log.intercept(new InMemorySharedLog.Interceptor() {
      @Override
      public InMemorySharedLog.ReadShape beforeRead(InMemorySharedLog.Request request) {
        if (request == InMemorySharedLog.Request.READ_THROUGH && !raced[0]) {
          raced[0] = true;
          other.loadTable(TABLE).updateProperties().set("k", "other").commit();
        }
        return InMemorySharedLog.ReadShape.NORMAL;
      }
    });
    TableOperations ops = ops(table);
    TableMetadata base = ops.current();
    TableMetadata built = TableMetadata.buildFrom(base).setProperties(Map.of("mine", "1")).build();
    try {
      ops.commit(base, built);
    } finally {
      log.intercept(null);
    }
    assertThat(raced[0]).as("the other writer's update landed just after the commit").isTrue();
    assertThat(ops.current().snapshotLog()).as("not the metadata the commit built")
        .isNotSameAs(built.snapshotLog());
    assertThat(table.properties()).as("the handle holds both updates")
        .containsEntry("k", "other").containsEntry("mine", "1");

    table.newFastAppend().appendFile(file(0)).commit();

    LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
    assertThat(reader.loadTable(TABLE).properties()).as("the next commit kept it")
        .containsEntry("k", "other").containsEntry("mine", "1");
    assertHoldsWhatAFreshReaderLoads(table, reader);
  }

  /**
   * A commit whose first attempt stages on the table its operations hold, which another writer's
   * append has moved on since, lands merged onto that append ({@code partition-vector}, the
   * default encoding, merges appends an inline-list writer's producers vouch for): its operations
   * hold the merged table, with both appends,
   * not the metadata it built on the version it read.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND_ML", "CAS_ML", "MEMLOG_ML"})
  void aCommitMergedOntoAChangedTableHoldsTheMergedTable(LocalCatalogMode mode) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    Map<String, String> stale = Map.of(LogCatalogProperties.COMMIT_REFRESH, "never");
    LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", stale);
    catalog.createNamespace(Namespace.of("db"));
    catalog.createTable(TABLE, SCHEMA);
    Table table = catalog.loadTable(TABLE);
    table.newFastAppend().appendFile(file(0)).commit();

    LogCatalog other = mode.catalog(io, WAREHOUSE, "c", Map.of());
    other.loadTable(TABLE).newFastAppend().appendFile(file(1)).commit();

    long conflicts = catalog.log().counts().conflicts();
    table.newFastAppend().appendFile(file(2)).commit();
    assertThat(catalog.log().counts().conflicts()).as("merged, not retried").isEqualTo(conflicts);

    assertThat(files(table)).as("the handle holds the merged table")
        .containsExactlyInAnyOrder(file(0).location(), file(1).location(), file(2).location());
    assertHoldsWhatAFreshReaderLoads(table, mode.catalog(io, WAREHOUSE, "c", Map.of()));
  }

  private static Set<String> files(Table table) {
    Set<String> files = new TreeSet<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(task -> files.add(task.file().location()));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    return files;
  }

  /** What {@code table} holds is what {@code reader} loads: the same location and metadata. */
  private static void assertHoldsWhatAFreshReaderLoads(Table table, LogCatalog reader) {
    TableMetadata held = ops(table).current();
    TableMetadata loaded = ops(reader.loadTable(TABLE)).current();
    assertThat(held.metadataFileLocation()).isEqualTo(loaded.metadataFileLocation());
    assertThat(TableMetadataParser.toJson(held)).isEqualTo(TableMetadataParser.toJson(loaded));
    assertThat(held.changes()).isEmpty();
  }
}
