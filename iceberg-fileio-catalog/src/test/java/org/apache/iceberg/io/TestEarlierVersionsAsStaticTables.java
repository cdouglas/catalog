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

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * An engine that reads a version of a table its operations held before a commit, as a static
 * table over that version and the table's FileIO: Spark's {@code expire_snapshots}
 * ({@code ExpireSnapshotsSparkAction}) keeps the version it expires from and, once its expiry has
 * committed, lists that version's files through the metadata tables of such a table. Iceberg's
 * metadata tables stand the table's metadata file in for the rows they hold in memory, asking its
 * length; {@code all_manifests} does so for a snapshot whose manifest list is no file, an inline
 * list's (docs/ENGINE_INTEGRATION.md E6).
 */
class TestEarlierVersionsAsStaticTables {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "category", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("category").build();
  private static final Namespace NS = Namespace.of("db");
  private static final TableIdentifier TABLE = TableIdentifier.of(NS, "t");

  // the metadata tables Spark's actions and procedures read from a static table
  private static final List<MetadataTableType> READ =
      List.of(
          MetadataTableType.ALL_MANIFESTS,
          MetadataTableType.MANIFESTS,
          MetadataTableType.SNAPSHOTS,
          MetadataTableType.HISTORY,
          MetadataTableType.REFS,
          MetadataTableType.METADATA_LOG_ENTRIES,
          MetadataTableType.FILES,
          MetadataTableType.ALL_FILES,
          MetadataTableType.ENTRIES,
          MetadataTableType.ALL_ENTRIES,
          MetadataTableType.PARTITIONS);

  private final String store = "earlier-" + UUID.randomUUID();
  private final String warehouse = "mem:///" + store;

  @AfterEach
  void dropStore() {
    NamedInMemoryAtomicFileIO.drop(store);
  }

  static List<LocalCatalogMode> modes() {
    return LocalCatalogMode.fileModes();
  }

  private Catalog catalog(LocalCatalogMode mode) {
    Map<String, String> properties = Maps.newHashMap(mode.properties(warehouse, Map.of()));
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

  /**
   * In every mode, a static table over the version an expiry started from, with the table's
   * FileIO, plans and reads each metadata table after the expiry, and its {@code all_manifests}
   * names every manifest that version's snapshots had: the expired ones' too, which an expiry
   * action deletes unless the table still reaches them.
   */
  @ParameterizedTest
  @MethodSource("modes")
  void aVersionBeforeAnExpiryReadsAsAStaticTable(LocalCatalogMode mode) throws Exception {
    Catalog catalog = catalog(mode);
    try {
      ((SupportsNamespaces) catalog).createNamespace(NS);
      Table table = catalog.createTable(TABLE, SCHEMA, SPEC);
      for (int i = 0; i < 6; i++) {
        table.newAppend().appendFile(dataFile("p" + i)).commit();
      }
      TableMetadata original = ((HasTableOperations) table).operations().current();
      Set<String> manifests = new HashSet<>();
      for (Snapshot snapshot : original.snapshots()) {
        for (ManifestFile manifest : snapshot.allManifests(table.io())) {
          manifests.add(manifest.path());
        }
      }

      table
          .expireSnapshots()
          .expireOlderThan(System.currentTimeMillis() + 60_000)
          .retainLast(2)
          .cleanExpiredFiles(false)
          .commit();
      assertThat(table.snapshots()).hasSize(2);

      Table staticTable =
          new BaseTable(
              new StaticTableOperations(original, table.io()), original.metadataFileLocation());
      for (MetadataTableType type : READ) {
        Table metadataTable = MetadataTableUtils.createMetadataTableInstance(staticTable, type);
        long rows = 0;
        try (CloseableIterable<FileScanTask> tasks = metadataTable.newScan().planFiles()) {
          for (FileScanTask task : tasks) {
            if (task.isDataTask()) {
              try (CloseableIterable<StructLike> taskRows = task.asDataTask().rows()) {
                for (StructLike ignored : taskRows) {
                  rows += 1;
                }
              }
            }
          }
        }
        assertThat(rows).as("rows of %s of the version before the expiry", type).isNotNegative();
      }

      Set<String> listed = new HashSet<>();
      Table allManifests =
          MetadataTableUtils.createMetadataTableInstance(
              staticTable, MetadataTableType.ALL_MANIFESTS);
      try (CloseableIterable<FileScanTask> tasks = allManifests.newScan().planFiles()) {
        for (FileScanTask task : tasks) {
          // a list file's rows, or those of a list held in memory
          try (CloseableIterable<StructLike> taskRows = task.asDataTask().rows()) {
            for (StructLike row : taskRows) {
              listed.add(row.get(1, String.class)); // path
            }
          }
        }
      }
      assertThat(listed).as("the manifests of the version before the expiry").isEqualTo(manifests);
    } finally {
      ((AutoCloseable) catalog).close();
    }
  }

  /**
   * A version a table's operations never held is no file of its FileIO: a second catalog's table
   * finds no file at the location of a version only the first one loaded and replaced.
   */
  @ParameterizedTest
  @MethodSource("modes")
  void aVersionTheTableNeverHeldIsNoFile(LocalCatalogMode mode) throws Exception {
    Catalog first = catalog(mode);
    Catalog second = catalog(mode);
    try {
      ((SupportsNamespaces) first).createNamespace(NS);
      Table table = first.createTable(TABLE, SCHEMA, SPEC);
      table.newAppend().appendFile(dataFile("a")).commit();
      String held = ((HasTableOperations) table).operations().current().metadataFileLocation();
      table.newAppend().appendFile(dataFile("b")).commit();

      assertThat(table.io().newInputFile(held).exists()).as("a version the table held").isTrue();
      Table other = second.loadTable(TABLE);
      boolean inline = held.startsWith("inline://");
      assertThat(other.io().newInputFile(held).exists())
          .as("%s, which the second catalog's table never held", held)
          .isEqualTo(!inline);
    } finally {
      ((AutoCloseable) first).close();
      ((AutoCloseable) second).close();
    }
  }
}
