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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The conditions an engine needs to load the catalog from its properties alone, as Spark's
 * {@code SparkCatalog}, Flink's {@code CatalogLoader} and the Kafka Connect sink do: through
 * {@link CatalogUtil#buildIcebergCatalog} or {@link CatalogUtil#loadCatalog} with {@code
 * catalog-impl}, the store named by {@code io-impl} and the catalog's settings passed as
 * properties (docs/ENGINE_INTEGRATION.md, stage 0).
 */
class TestLoadableByName {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "category", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("category").build();
  private static final Namespace NS = Namespace.of("db");
  private static final TableIdentifier TABLE = TableIdentifier.of(NS, "t");

  private final String store = "by-name-" + UUID.randomUUID();
  private final String warehouse = "mem:///" + store;

  @AfterEach
  void dropStore() {
    NamedInMemoryAtomicFileIO.drop(store);
  }

  /** The catalog modes on one object, which a deployment configures by properties alone. */
  static List<LocalCatalogMode> modes() {
    return LocalCatalogMode.fileModes();
  }

  private Map<String, String> properties(LocalCatalogMode mode) {
    Map<String, String> properties = Maps.newHashMap(mode.properties(warehouse, Map.of()));
    properties.put(CatalogProperties.CATALOG_IMPL, FileIOCatalog.class.getName());
    properties.put(CatalogProperties.FILE_IO_IMPL, NamedInMemoryAtomicFileIO.class.getName());
    properties.put(NamedInMemoryAtomicFileIO.STORE, store);
    return properties;
  }

  /**
   * Iceberg constructs a {@code catalog-impl} with its public no-arg constructor ({@code
   * DynConstructors.Builder.impl} calls {@code getConstructor}), so the class must be public and
   * concrete and the constructor public.
   */
  @Test
  void theCatalogHasWhatALoaderNeeds() throws Exception {
    assertThat(Modifier.isPublic(FileIOCatalog.class.getModifiers())).isTrue();
    assertThat(Modifier.isAbstract(FileIOCatalog.class.getModifiers())).isFalse();
    Constructor<FileIOCatalog> constructor = FileIOCatalog.class.getConstructor();
    assertThat(Modifier.isPublic(constructor.getModifiers())).isTrue();
  }

  /**
   * A catalog on the segmented log loads its FileIO with the ADLS blob type {@code block-blob}, so
   * that its catalog object is a Block Blob that one conditional Put Blob replaces, on any account
   * (errata D58 (Block Blob catalog object)); unless its properties name a type. Other logs
   * leave the FileIO's default.
   */
  @Test
  void aSegmentedLogsCatalogLoadsItsFileIOWithBlockBlobs() {
    Map<String, String> segmented = Map.of(LogCatalogProperties.LOG,
        LogCatalogProperties.LOG_AZURE_APPEND, "warehouse", "abfss://c@a.dfs.core.windows.net/w");
    assertThat(FileIOCatalog.ioProperties(segmented))
        .containsAllEntriesOf(segmented)
        .containsEntry(LogCatalogProperties.ADLS_ATOMIC_BLOB_TYPE, "block-blob");
    Map<String, String> named = Map.of(LogCatalogProperties.LOG,
        LogCatalogProperties.LOG_AZURE_APPEND, LogCatalogProperties.ADLS_ATOMIC_BLOB_TYPE,
        "append-blob");
    assertThat(FileIOCatalog.ioProperties(named)).isEqualTo(named);
    for (String log :
        List.of(LogCatalogProperties.LOG_ATOMIC_FILE, LogCatalogProperties.LOG_KAFKA)) {
      Map<String, String> other = Map.of(LogCatalogProperties.LOG, log);
      assertThat(FileIOCatalog.ioProperties(other)).as(log).isEqualTo(other);
    }
    assertThat(FileIOCatalog.ioProperties(Map.of())).isEmpty();
  }

  /**
   * Spark's {@code SparkCatalog} offers namespace operations only on a {@link SupportsNamespaces}
   * and views only on a {@link ViewCatalog}, and Hadoop's configuration, which Spark passes, must
   * not be needed.
   */
  @Test
  void aCatalogLoadedByNameOffersNamespacesAndViews() throws Exception {
    Catalog catalog =
        CatalogUtil.loadCatalog(
            FileIOCatalog.class.getName(),
            "spark_catalog",
            properties(LocalCatalogMode.APPEND),
            new Configuration());
    try {
      assertThat(catalog).isInstanceOf(FileIOCatalog.class);
      assertThat(catalog.name()).isEqualTo("spark_catalog");
      assertThat(catalog).isInstanceOf(SupportsNamespaces.class).isInstanceOf(ViewCatalog.class);
    } finally {
      ((AutoCloseable) catalog).close();
    }
  }

  /**
   * In every mode, a catalog built from its properties alone keeps its tables as the properties
   * ask, and a second one built the same way, as another application would build it, reads what
   * the first committed.
   */
  @ParameterizedTest
  @MethodSource("modes")
  void aCatalogBuiltFromItsPropertiesWorks(LocalCatalogMode mode) throws Exception {
    Map<String, String> properties = properties(mode);
    Catalog writer = CatalogUtil.buildIcebergCatalog("writer", properties, null);
    Catalog reader = CatalogUtil.buildIcebergCatalog("reader", properties, null);
    try {
      ((SupportsNamespaces) writer).createNamespace(NS);
      Table table = writer.createTable(TABLE, SCHEMA, SPEC);
      table.newAppend().appendFile(file("a")).appendFile(file("b")).commit();
      table.updateSchema().addColumn("note", Types.StringType.get()).commit();
      table.newDelete().deleteFile(file("a")).commit();

      String location = ((HasTableOperations) table).operations().current().metadataFileLocation();
      assertThat(location.startsWith("inline://")).isEqualTo(mode.inlineTM);
      // an inline manifest list has no file, as a v1 snapshot without a list has none
      assertThat(table.currentSnapshot().manifestListLocation() == null).isEqualTo(mode.inlineML);

      Table read = reader.loadTable(TABLE);
      assertThat(TableMetadataParser.toJson(((HasTableOperations) read).operations().current()))
          .isEqualTo(
              TableMetadataParser.toJson(((HasTableOperations) table).operations().current()));
      assertThat(read.newScan().planFiles()).hasSize(1);
    } finally {
      ((AutoCloseable) writer).close();
      ((AutoCloseable) reader).close();
    }
  }

  @Test
  void aCatalogWithoutAStoreSaysWhichPropertyNamesOne() {
    Map<String, String> properties = properties(LocalCatalogMode.APPEND);
    properties.remove(CatalogProperties.FILE_IO_IMPL);
    assertThatThrownBy(() -> CatalogUtil.buildIcebergCatalog("c", properties, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(CatalogProperties.FILE_IO_IMPL);
  }

  /** A FileIO without atomic operations cannot hold the catalog: say so, and close it. */
  @Test
  void aStoreWithoutAtomicOperationsIsRefusedAndClosed() {
    Map<String, String> properties = properties(LocalCatalogMode.APPEND);
    properties.put(CatalogProperties.FILE_IO_IMPL, PlainFileIO.class.getName());
    int closed = PlainFileIO.CLOSES.get();
    assertThatThrownBy(() -> CatalogUtil.buildIcebergCatalog("c", properties, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(CatalogProperties.FILE_IO_IMPL)
        .hasMessageContaining(PlainFileIO.class.getName());
    assertThat(PlainFileIO.CLOSES.get()).isEqualTo(closed + 1);
  }

  /** A store with no atomic operations, which counts its closes. */
  public static class PlainFileIO extends InMemoryFileIO {
    static final AtomicInteger CLOSES = new AtomicInteger();

    public PlainFileIO() {}

    @Override
    public void close() {
      CLOSES.incrementAndGet();
      super.close();
    }
  }

  private DataFile file(String name) {
    return DataFiles.builder(SPEC)
        .withPath(warehouse + "/data/" + name + ".parquet")
        .withPartitionPath("category=" + name)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }
}
