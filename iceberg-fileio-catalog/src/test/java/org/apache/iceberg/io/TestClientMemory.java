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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * What a client catalog keeps of its inline tables' decoded forms (docs/CLIENT_MEMORY.md): a
 * checkpoint leaves each table it encodes as bytes (rule 1), and a catalog keeps decoded forms
 * within its budget, of the tables it used most recently, a table used twice outlasting a pass over
 * every table (rule 2); a table evicted reads as before.
 */
class TestClientMemory {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "cat", Types.IntegerType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("cat").build();
  private static final Namespace NS = Namespace.of("ns");

  private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
  private int files = 0;

  /** A catalog in {@code mode} paged in blocks of 2 behind a window of 2, with {@code budget}. */
  private LogCatalog catalog(LocalCatalogMode mode, long budget) {
    Map<String, String> properties = new HashMap<>();
    properties.put(LogCatalogProperties.SNAPSHOT_BLOCK, "2");
    properties.put(LogCatalogProperties.SNAPSHOT_WINDOW, "2");
    properties.put(LogCatalogProperties.DECODED_BUDGET, String.valueOf(budget));
    return mode.catalog(io, "mem:///wh", "memory", properties);
  }

  private void append(Table table) {
    table.newAppend()
        .appendFile(DataFiles.builder(SPEC)
            .withPath("mem:///data/f" + files + ".parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartitionPath("cat=" + (files++ % 4))
            .build())
        .commit();
  }

  /** {@code tables} tables of {@code appends} appends each, then a compaction (the pages put). */
  private List<TableIdentifier> tables(LogCatalog writer, int tables, int appends) {
    writer.createNamespace(NS);
    List<TableIdentifier> made = new ArrayList<>();
    for (int t = 0; t < tables; t++) {
      TableIdentifier id = TableIdentifier.of(NS, "t" + t);
      Table table = writer.buildTable(id, SCHEMA).withPartitionSpec(SPEC).create();
      for (int a = 0; a < appends; a++) {
        append(table);
      }
      made.add(id);
    }
    compact(writer);
    return made;
  }

  private static void compact(LogCatalog catalog) {
    try {
      catalog.log().compact();
    } catch (UnsupportedOperationException e) {
      // a log that replaces itself compacted at each commit
    }
  }

  /** Reads {@code table}'s whole history: every snapshot's list, sealed ones included. */
  private static int readHistory(Table table) {
    int entries = 0;
    for (Snapshot snapshot : table.snapshots()) {
      entries += snapshot.allManifests(table.io()).size();
    }
    return entries;
  }

  private static InlineTable newest(LogCatalog catalog, TableIdentifier id) {
    CatalogState state = catalog.log().newest().state();
    return state.inlineTable(state.tableId(id));
  }

  private static int tblId(LogCatalog catalog, TableIdentifier id) {
    return catalog.log().newest().state().tableId(id);
  }

  /**
   * After a checkpoint, a table it encoded holds its bytes alone, until something asks for more.
   * A writer's own table is loaded again by its commit right after the checkpoint that commit's
   * writer compacts to, so it is the other table that shows it.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"COMPACT_TM", "COMPACT_ML", "MEMLOG_ML"})
  void aCheckpointLeavesEachTableItEncodedAsBytes(LocalCatalogMode mode) {
    LogCatalog writer = catalog(mode, -1);
    List<TableIdentifier> ids = tables(writer, 2, 1);
    TableIdentifier busy = ids.get(0);
    TableIdentifier other = ids.get(1);
    append(writer.loadTable(other));
    assertThat(newest(writer, other).forms()).as("changed since the checkpoint")
        .contains("fields");

    for (int commits = 0; commits < 12 && newest(writer, other).forms().contains("fields");
        commits++) {
      compact(writer); // a log apart from its checkpoints; a log of one object compacts as it commits
      append(writer.loadTable(busy));
    }
    assertThat(newest(writer, other).forms()).as("after a checkpoint")
        .contains("bytes").doesNotContain("fields", "metadata");
    // and it decodes again when next asked for
    append(writer.loadTable(other));
    assertThat(TableViews.physical(writer.loadTable(other), false))
        .isEqualTo(TableViews.physical(catalog(mode, -1).loadTable(other), false));
  }

  /** Without a checkpoint memo (for ablation), a checkpoint leaves the tables as they are. */
  @Test
  void aCheckpointWithoutAMemoLeavesTheTablesDecoded() {
    LogCatalog writer = LocalCatalogMode.MEMLOG_ML.catalog(io, "mem:///wh", "memory", Map.of(
        LogCatalogProperties.DECODED_BUDGET, "-1", LogCatalogProperties.CHECKPOINT_MEMOIZE, "false"));
    TableIdentifier id = tables(writer, 1, 2).get(0);
    append(writer.loadTable(id));
    compact(writer);
    assertThat(newest(writer, id).forms()).contains("fields");
  }

  /** An inline table keeps the one form it has that is canonical, whatever is dropped. */
  @Test
  void anInlineTableKeepsItsCanonicalForm() {
    org.apache.iceberg.TableMetadata metadata = org.apache.iceberg.TableMetadata.newTableMetadata(
        SCHEMA, SPEC, "mem:///wh/ns/t", Map.of());
    byte codec = InlineMetadataCodecs.TAG_STRUCTURAL;

    InlineTable fields = InlineTable.ofFields(TableFields.of(metadata), codec);
    fields.metadata("inline://a");
    assertThat(fields.forms()).containsExactly("fields", "metadata");
    fields.dropDerived();
    assertThat(fields.forms()).as("changed since a checkpoint").containsExactly("fields");
    fields.leaveEncoded();
    assertThat(fields.forms()).as("no checkpoint encoded it").containsExactly("fields");

    InlineTable made = InlineTable.ofMetadata(metadata, codec);
    made.dropDerived();
    assertThat(made.forms()).as("made of metadata").containsExactly("metadata");

    byte[] bytes = fields.bytes();
    assertThat(fields.forms()).as("an encode keeps no metadata").containsExactly("bytes", "fields");
    InlineTable decoded = InlineTable.ofBytes(bytes, codec);
    decoded.loaded("inline://b", loaded -> loaded);
    assertThat(decoded.forms()).containsExactly("bytes", "metadata", "loaded");
    decoded.dropDerived();
    assertThat(decoded.forms()).containsExactly("bytes");
    assertThat(org.apache.iceberg.TableMetadataParser.toJson(decoded.metadata(null)))
        .isEqualTo(org.apache.iceberg.TableMetadataParser.toJson(fields.metadata(null)));
  }

  @Test
  void aCatalogHoldsAtMostItsBudget() {
    LogCatalog writer = catalog(LocalCatalogMode.APPEND_ML, -1);
    List<TableIdentifier> ids = tables(writer, 6, 8);
    long budget = 3 * (LogCatalog.InlineSnapshots.TABLE_BYTES
        + 9 * LogCatalog.InlineSnapshots.SNAPSHOT_BYTES + 64 * LogCatalog.InlineSnapshots.LIST_ENTRY_BYTES);
    LogCatalog reader = catalog(LocalCatalogMode.APPEND_ML, budget);
    DecodedResidency residency = reader.inlineSnapshots().residency();
    for (TableIdentifier id : ids) {
      readHistory(reader.loadTable(id));
      assertThat(residency.held()).isLessThanOrEqualTo(budget);
    }
    int held = 0;
    for (TableIdentifier id : ids) {
      int tblId = tblId(reader, id);
      if (residency.segment(tblId) != null) {
        held += 1;
        continue;
      }
      assertThat(reader.inlineSnapshots().holdsAnythingOf(tblId)).as("%s made", id).isFalse();
      // its fields may be back: a test JVM's replay check encodes each fold, which reads them
      assertThat(newest(reader, id).forms()).as("%s forms", id)
          .doesNotContain("loaded", "metadata");
    }
    assertThat(held).isBetween(1, 3);
  }

  @Test
  void aPassOverEveryTableLeavesATableUsedTwiceHeld() {
    LogCatalog writer = catalog(LocalCatalogMode.APPEND_ML, -1);
    List<TableIdentifier> ids = tables(writer, 8, 6);
    long table = LogCatalog.InlineSnapshots.TABLE_BYTES
        + 7 * LogCatalog.InlineSnapshots.SNAPSHOT_BYTES
        + 64 * LogCatalog.InlineSnapshots.LIST_ENTRY_BYTES;
    LogCatalog reader = catalog(LocalCatalogMode.APPEND_ML, 4 * table);
    DecodedResidency residency = reader.inlineSnapshots().residency();
    TableIdentifier hot = ids.get(0);
    readHistory(reader.loadTable(hot));
    readHistory(reader.loadTable(hot));
    assertThat(residency.segment(tblId(reader, hot))).isEqualTo(DecodedResidency.Segment.PROTECTED);
    for (TableIdentifier id : ids.subList(1, ids.size())) {
      readHistory(reader.loadTable(id)); // an expiry's walk over each table
    }
    assertThat(residency.segment(tblId(reader, hot))).isEqualTo(DecodedResidency.Segment.PROTECTED);
    assertThat(newest(reader, hot).forms()).contains("loaded");
    assertThat(residency.segment(tblId(reader, ids.get(1)))).as("the pass's first table").isNull();
  }

  @ParameterizedTest
  @EnumSource(
      value = LocalCatalogMode.class,
      names = {"APPEND_TM", "APPEND_ML", "CAS_ML", "COMPACT_ML", "MEMLOG_ML", "AZLOG_ML"})
  void aTableEvictedReadsAsBefore(LocalCatalogMode mode) {
    LogCatalog writer = catalog(mode, -1);
    List<TableIdentifier> ids = tables(writer, 2, 7);
    LogCatalog keeping = catalog(mode, -1);
    LogCatalog evicting = catalog(mode, 0);
    for (int round = 0; round < 3; round++) {
      for (TableIdentifier id : ids) {
        Table kept = keeping.loadTable(id);
        Table evicted = evicting.loadTable(id);
        assertThat(readHistory(evicted)).isEqualTo(readHistory(kept));
        assertThat(evicting.inlineSnapshots().residency().tables()).isEmpty();
        assertThat(newest(evicting, id).forms()).doesNotContain("loaded", "metadata");
        assertThat(TableViews.physical(evicted, false))
            .isEqualTo(TableViews.physical(kept, false));
        append(evicted); // a commit through the evicting catalog
        append(kept);
      }
    }
    for (TableIdentifier id : ids) {
      assertThat(TableViews.physical(evicting.loadTable(id), false))
          .isEqualTo(TableViews.physical(keeping.loadTable(id), false))
          .isEqualTo(TableViews.physical(catalog(mode, -1).loadTable(id), false));
    }
  }

  /**
   * A table's operations hold no load of the versions before their current one: the table's FileIO
   * reads the last few (InlineMetadataFileIO.EARLIER_VERSIONS) as files of their own lengths,
   * which it made on demand from each version's InlineTable, and so held that version's load, its
   * snapshot log copied and its supplier of every snapshot, nine versions a table (u4's generator
   * at 100,000 entries: 145 TableMetadata for 16 tables). Now it holds what an encoding is made
   * of, and the version itself only while its state does. With no budget, so that the catalog
   * evicts nothing itself.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML", "CAS_ML",
      "MEMLOG_ML"})
  void aTableHoldsNoLoadOfItsEarlierVersions(LocalCatalogMode mode) throws InterruptedException {
    LogCatalog catalog = catalog(mode, -1);
    catalog.createNamespace(NS);
    Table table = catalog.buildTable(TableIdentifier.of(NS, "t"), SCHEMA)
        .withPartitionSpec(SPEC).create();
    org.apache.iceberg.TableOperations ops =
        ((org.apache.iceberg.HasTableOperations) table).operations();
    List<java.lang.ref.WeakReference<org.apache.iceberg.TableMetadata>> versions =
        new ArrayList<>();
    List<String> locations = new ArrayList<>();
    for (int i = 0; i < 2 * InlineMetadataFileIO.EARLIER_VERSIONS; i++) {
      append(table);
      versions.add(new java.lang.ref.WeakReference<>(ops.current()));
      locations.add(ops.current().metadataFileLocation());
    }
    for (int i = 0; i < 50 && versions.stream().filter(v -> v.get() != null).count() > 1; i++) {
      System.gc();
      Thread.sleep(20);
    }
    assertThat(versions.subList(0, versions.size() - 1))
        .as("the versions before the current one").allMatch(version -> version.get() == null);
    assertThat(versions.get(versions.size() - 1).get()).isSameAs(ops.current());
    // and the versions the FileIO keeps still read as files of their lengths, encoded now
    List<String> earlier = locations.subList(
        locations.size() - 1 - InlineMetadataFileIO.EARLIER_VERSIONS, locations.size() - 1);
    for (String location : earlier) {
      assertThat(table.io().newInputFile(location).getLength()).as(location).isPositive();
    }
  }

  /**
   * A client's table handles fold each other's commits onto one lineage of replicas: a commit
   * stages on the catalog's newest read where that holds the version of the table its handle
   * read, so the replica it lands in shares every other table with the newest one. Each handle
   * staged on its own last read, folding the others' records onto it, decoding them anew: a
   * client of 16 tables held 16 copies of every snapshot and snapshot-log entry (u4's generator).
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML", "MEMLOG_ML"})
  void aClientsHandlesFoldTheirCommitsOntoOneReplica(LocalCatalogMode mode) {
    // on logs that append, with no compaction: a checkpoint stored leaves each table as its bytes
    // alone, in a replica of its own
    Map<String, String> properties = new HashMap<>();
    properties.put(LogCatalogProperties.DECODED_BUDGET, "-1");
    properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "1000");
    LogCatalog catalog = mode.catalog(io, "mem:///wh", "memory", properties);
    catalog.createNamespace(NS);
    TableIdentifier first = TableIdentifier.of(NS, "a");
    TableIdentifier second = TableIdentifier.of(NS, "b");
    Table a = catalog.buildTable(first, SCHEMA).withPartitionSpec(SPEC).create();
    Table b = catalog.buildTable(second, SCHEMA).withPartitionSpec(SPEC).create();
    LogCatalog.FileIOTableOperations ops = (LogCatalog.FileIOTableOperations)
        ((org.apache.iceberg.HasTableOperations) b).operations();
    for (int i = 0; i < 3; i++) {
      append(a);
      CatalogState newest = catalog.log().newest().state();
      append(b);
      CatalogState landed = ops.lastRead().state();
      assertThat(landed.inlineTable(landed.tableId(first)))
          .as("the first table, as the second's commit %d folded it", i)
          .isSameAs(newest.inlineTable(newest.tableId(first)));
    }
    LogCatalog reader = mode.catalog(io, "mem:///wh", "memory", properties);
    assertThat(TableViews.physical(a, false))
        .isEqualTo(TableViews.physical(reader.loadTable(first), false));
    assertThat(TableViews.physical(b, false))
        .isEqualTo(TableViews.physical(reader.loadTable(second), false));
  }

  @Test
  void aDroppedTableIsForgotten() {
    LogCatalog catalog = catalog(LocalCatalogMode.APPEND_ML, -1);
    TableIdentifier id = tables(catalog, 1, 3).get(0);
    readHistory(catalog.loadTable(id));
    int tblId = tblId(catalog, id);
    assertThat(catalog.inlineSnapshots().residency().segment(tblId)).isNotNull();
    catalog.dropTable(id, false);
    assertThat(catalog.inlineSnapshots().residency().segment(tblId)).isNull();
    assertThat(catalog.inlineSnapshots().residency().held()).isZero();
  }
}
