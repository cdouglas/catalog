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
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * What a client catalog keeps of its inline tables' decoded forms (docs/CLIENT_MEMORY.md): a
 * checkpoint leaves each table it encodes as bytes (rule 1).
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

  /** A catalog in {@code mode} paged in blocks of 2 behind a window of 2. */
  private LogCatalog catalog(LocalCatalogMode mode) {
    Map<String, String> properties = new HashMap<>();
    properties.put(LogCatalogProperties.SNAPSHOT_BLOCK, "2");
    properties.put(LogCatalogProperties.SNAPSHOT_WINDOW, "2");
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

  private static InlineTable newest(LogCatalog catalog, TableIdentifier id) {
    CatalogState state = catalog.log().newest().state();
    return state.inlineTable(state.tableId(id));
  }

  /**
   * After a checkpoint, a table it encoded holds its bytes alone, until something asks for more.
   * A writer's own table is loaded again by its commit right after the checkpoint that commit's
   * writer compacts to, so it is the other table that shows it.
   */
  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"COMPACT_TM", "COMPACT_ML", "MEMLOG_ML"})
  void aCheckpointLeavesEachTableItEncodedAsBytes(LocalCatalogMode mode) {
    LogCatalog writer = catalog(mode);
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
        .isEqualTo(TableViews.physical(catalog(mode).loadTable(other), false));
  }

  /** Without a checkpoint memo (for ablation), a checkpoint leaves the tables as they are. */
  @Test
  void aCheckpointWithoutAMemoLeavesTheTablesDecoded() {
    LogCatalog writer = LocalCatalogMode.MEMLOG_ML.catalog(io, "mem:///wh", "memory", Map.of(
        LogCatalogProperties.CHECKPOINT_MEMOIZE, "false"));
    TableIdentifier id = tables(writer, 1, 2).get(0);
    append(writer.loadTable(id));
    compact(writer);
    assertThat(newest(writer, id).forms()).contains("fields");
  }

  /** An encode keeps no metadata, and a table without bytes keeps its fields when left. */
  @Test
  void anInlineTableKeepsItsCanonicalForm() {
    org.apache.iceberg.TableMetadata metadata = org.apache.iceberg.TableMetadata.newTableMetadata(
        SCHEMA, SPEC, "mem:///wh/ns/t", Map.of());
    byte codec = InlineMetadataCodecs.TAG_STRUCTURAL;

    InlineTable fields = InlineTable.ofFields(TableFields.of(metadata), codec);
    fields.leaveEncoded();
    assertThat(fields.forms()).as("no checkpoint encoded it").containsExactly("fields");

    byte[] bytes = fields.bytes();
    assertThat(fields.forms()).as("an encode keeps no metadata").containsExactly("bytes", "fields");
    fields.leaveEncoded();
    assertThat(fields.forms()).containsExactly("bytes");
    assertThat(org.apache.iceberg.TableMetadataParser.toJson(fields.metadata(null)))
        .isEqualTo(org.apache.iceberg.TableMetadataParser.toJson(
            InlineTable.ofBytes(bytes, codec).metadata(null)));
  }
}
