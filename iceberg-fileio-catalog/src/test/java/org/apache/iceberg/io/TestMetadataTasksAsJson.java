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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ScanTaskParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A metadata table's scan tasks shipped as JSON, as Flink's {@code IcebergSource} ships every
 * split ({@code IcebergSourceSplitSerializer}, through {@link ScanTaskParser}). The tasks that
 * read manifests ({@code files}, {@code entries}, {@code all_manifests} and their kin) carry the
 * table's FileIO as its class and properties ({@link FileIOParser}), and the reader builds it again
 * with {@link CatalogUtil#loadFileIO}: through a public no-arg constructor, then {@code initialize}
 * with those properties (docs/ENGINE_INTEGRATION.md E8).
 */
class TestMetadataTasksAsJson {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "category", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("category").build();
  private static final Namespace NS = Namespace.of("db");
  private static final TableIdentifier TABLE = TableIdentifier.of(NS, "t");

  // every metadata table whose tasks ScanTaskParser ships
  private static final List<MetadataTableType> READ =
      List.of(
          MetadataTableType.FILES,
          MetadataTableType.DATA_FILES,
          MetadataTableType.DELETE_FILES,
          MetadataTableType.ALL_FILES,
          MetadataTableType.ALL_DATA_FILES,
          MetadataTableType.ALL_DELETE_FILES,
          MetadataTableType.ENTRIES,
          MetadataTableType.ALL_ENTRIES,
          MetadataTableType.MANIFESTS,
          MetadataTableType.ALL_MANIFESTS,
          MetadataTableType.SNAPSHOTS,
          MetadataTableType.HISTORY,
          MetadataTableType.REFS,
          MetadataTableType.METADATA_LOG_ENTRIES,
          MetadataTableType.PARTITIONS);

  private final String store = "json-tasks-" + UUID.randomUUID();
  private final String warehouse = "mem:///" + store;

  @AfterEach
  void dropStore() {
    NamedInMemoryAtomicFileIO.drop(store);
  }

  static List<LocalCatalogMode> modes() {
    return LocalCatalogMode.fileModes();
  }

  /**
   * The modes whose tables' manifest lists are inline, each with snapshot paging or without, and
   * with a content budget that exports manifests to their files or without.
   */
  static Stream<Arguments> inlineListModes() {
    return LocalCatalogMode.fileModes().stream()
        .filter(mode -> mode.inlineML)
        .flatMap(mode -> Stream.of(
            Arguments.of(mode, false, false),
            Arguments.of(mode, true, false),
            Arguments.of(mode, false, true),
            Arguments.of(mode, true, true)));
  }

  private Catalog catalog(LocalCatalogMode mode) {
    return catalog(mode, Map.of());
  }

  private Catalog catalog(LocalCatalogMode mode, Map<String, String> extra) {
    Map<String, String> properties = Maps.newHashMap(mode.properties(warehouse, extra));
    properties.put(CatalogProperties.CATALOG_IMPL, FileIOCatalog.class.getName());
    properties.put(CatalogProperties.FILE_IO_IMPL, NamedInMemoryAtomicFileIO.class.getName());
    properties.put(NamedInMemoryAtomicFileIO.STORE, store);
    return CatalogUtil.buildIcebergCatalog("c", properties, null);
  }

  private static DataFile dataFile(String category) {
    return DataFiles.builder(SPEC)
        .withPath("mem:///data/" + category + "-" + UUID.randomUUID() + ".parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .withPartitionPath("category=" + category)
        .build();
  }

  private static org.apache.iceberg.DeleteFile positionDeletes() {
    return FileMetadata.deleteFileBuilder(SPEC)
        .ofPositionDeletes()
        .withPath("mem:///data/p0-deletes-" + UUID.randomUUID() + ".parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .withPartitionPath("category=p0")
        .build();
  }

  /** A value as text: a struct's fields in order, a map's entries by key, a buffer's bytes. */
  private static String text(Object value) {
    if (value instanceof StructLike struct) {
      List<String> fields = new ArrayList<>();
      for (int i = 0; i < struct.size(); i++) {
        fields.add(text(struct.get(i, Object.class)));
      }
      return "{" + String.join(",", fields) + "}";
    }
    if (value instanceof Map<?, ?> map) {
      Map<String, String> entries = new TreeMap<>();
      map.forEach((k, v) -> entries.put(text(k), text(v)));
      return entries.toString();
    }
    if (value instanceof List<?> list) {
      return list.stream().map(TestMetadataTasksAsJson::text).toList().toString();
    }
    if (value instanceof ByteBuffer buffer) {
      ByteBuffer copy = buffer.duplicate();
      byte[] bytes = new byte[copy.remaining()];
      copy.get(bytes);
      return HexFormat.of().formatHex(bytes);
    }
    return String.valueOf(value);
  }

  private static List<String> rows(FileScanTask task) throws Exception {
    List<String> rows = new ArrayList<>();
    try (CloseableIterable<StructLike> taskRows = task.asDataTask().rows()) {
      for (StructLike row : taskRows) {
        rows.add(text(row));
      }
    }
    return rows;
  }

  /**
   * In every mode, each task of each metadata table, shipped as JSON, reads the rows the task
   * itself reads.
   */
  @ParameterizedTest
  @MethodSource("modes")
  void aMetadataTableTaskShippedAsJsonReadsItsRows(LocalCatalogMode mode) throws Exception {
    Catalog catalog = catalog(mode);
    try {
      ((SupportsNamespaces) catalog).createNamespace(NS);
      Table table = catalog.createTable(TABLE, SCHEMA, SPEC);
      for (int i = 0; i < 4; i++) {
        table.newAppend().appendFile(dataFile("p" + (i % 2))).commit();
      }
      table.newRowDelta().addDeletes(positionDeletes()).commit();
      if (!mode.inlineML) {
        assertThat(table.io().properties())
            .as("a table that holds no manifest's content names no catalog")
            .doesNotContainKey(CatalogReach.TABLE);
      }
      readsEachTaskShippedAsJson(table);
    } finally {
      ((AutoCloseable) catalog).close();
    }
  }

  /** Each task of each metadata table of {@code table}, shipped as JSON, reads its rows. */
  private static void readsEachTaskShippedAsJson(Table table) throws Exception {
    readsEachTaskShippedAsJson(table, () -> {});
  }

  /**
   * Each task of each metadata table of {@code table}, shipped as JSON, then {@code meanwhile}
   * run, reads the rows the task read before it; and shipped on again from where it was shipped,
   * as Flink's checkpoints ship its splits.
   */
  private static void readsEachTaskShippedAsJson(Table table, Runnable meanwhile)
      throws Exception {
    List<String> shipped = new ArrayList<>();
    List<List<String>> read = new ArrayList<>();
    List<String> named = new ArrayList<>();
    for (MetadataTableType type : READ) {
      Table metadataTable = MetadataTableUtils.createMetadataTableInstance(table, type);
      int tasks = 0;
      try (CloseableIterable<FileScanTask> planned = metadataTable.newScan().planFiles()) {
        for (FileScanTask task : planned) {
          shipped.add(ScanTaskParser.toJson(task));
          read.add(rows(task));
          named.add(type + "'s task " + tasks);
          tasks += 1;
        }
      }
      assertThat(tasks).as("tasks of %s", type).isPositive();
    }
    meanwhile.run();
    for (int i = 0; i < shipped.size(); i++) {
      FileScanTask arrived = ScanTaskParser.fromJson(shipped.get(i), true);
      assertThat(rows(arrived))
          .as("%s, shipped as JSON", named.get(i))
          .containsExactlyElementsOf(read.get(i));
      assertThat(rows(ScanTaskParser.fromJson(ScanTaskParser.toJson(arrived), true)))
          .as("%s, shipped as JSON twice", named.get(i))
          .containsExactlyElementsOf(read.get(i));
    }
  }

  /**
   * A table whose manifests' content the catalog holds (docs/INLINE_MANIFESTS.md), in the table's
   * pool or, with snapshot paging, in sealed pages: no file has it, and a task shipped as JSON,
   * whose FileIO is built again from its properties alone, reads those manifests through the
   * catalog the properties name ({@link CatalogReach}), as the table reads them, and those the
   * budget exported (MD4) from their files; and again once the table has moved on, past the
   * version of it the JVM loaded through that catalog, and been renamed since its tasks were
   * planned: the catalog finds the table by its id.
   */
  @ParameterizedTest
  @MethodSource("inlineListModes")
  void aTaskShippedAsJsonReadsTheManifestsTheCatalogHolds(
      LocalCatalogMode mode, boolean paging, boolean budget) throws Exception {
    Map<String, String> extra = Maps.newHashMap();
    extra.put(LogCatalog.INLINE_MANIFEST_CONTENT, "true");
    if (paging) {
      extra.put(LogCatalogProperties.SNAPSHOT_BLOCK, "2");
      extra.put(LogCatalogProperties.SNAPSHOT_WINDOW, "1");
    }
    if (budget) {
      // a manifest here holds one file, about 100 B: the budget holds a few
      extra.put(LogCatalog.INLINE_MANIFEST_CONTENT_TABLE_BYTES, "512");
    }
    Catalog catalog = catalog(mode, extra);
    try {
      ((SupportsNamespaces) catalog).createNamespace(NS);
      Table table = catalog.createTable(TABLE, SCHEMA, SPEC);
      for (int round = 0; round < 2; round++) {
        for (int i = 0; i < 6; i++) {
          table.newAppend().appendFile(dataFile("p" + (i % 2))).commit();
        }
        table.newRowDelta().addDeletes(positionDeletes()).commit();
        FileIO files = ((InlineMetadataFileIO) table.io()).delegate();
        java.util.Set<String> held = new java.util.HashSet<>();
        java.util.Set<String> written = new java.util.HashSet<>();
        for (org.apache.iceberg.Snapshot snapshot : table.snapshots()) {
          for (ManifestFile manifest : snapshot.allManifests(table.io())) {
            (files.newInputFile(manifest.path()).exists() ? written : held).add(manifest.path());
          }
        }
        assertThat(held).as("manifests that no file has, in round %d", round).isNotEmpty();
        if (budget) {
          assertThat(written).as("manifests exported to their files, in round %d", round)
              .isNotEmpty();
        }
        assertThat(table.io().properties())
            .as("the table's FileIO names its catalog")
            .containsKey(CatalogReach.TABLE);
        // the second round's tasks are read after a rename
        readsEachTaskShippedAsJson(table, round == 0 ? () -> {} : () ->
            catalog.renameTable(TABLE, TableIdentifier.of(NS, "renamed")));
      }
    } finally {
      ((AutoCloseable) catalog).close();
    }
  }
}
