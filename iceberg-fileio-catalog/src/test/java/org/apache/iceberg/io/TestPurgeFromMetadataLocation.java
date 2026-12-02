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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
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
 * An engine that purges a table itself, as Spark's {@code DROP TABLE ... PURGE} does on any catalog
 * but REST (docs/ENGINE_INTEGRATION.md E4): it notes the table's metadata location, drops the
 * table keeping its files, then reads the metadata from that location and deletes everything
 * reachable from it through the table's FileIO. {@link #purgeAsSparkDoes} follows {@code
 * SparkCatalog.purgeTable} and {@code DeleteReachableFilesSparkAction} step for step, over a store
 * that refuses any location outside its own (an inline table's {@code inline://} names none), as
 * a cloud FileIO does.
 */
class TestPurgeFromMetadataLocation {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "category", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("category").build();
  private static final Namespace NS = Namespace.of("db");
  private static final TableIdentifier TABLE = TableIdentifier.of(NS, "t");

  private final String store = "purge-" + UUID.randomUUID();
  private final String warehouse = "mem:///" + store;

  @AfterEach
  void dropStore() {
    NamedInMemoryAtomicFileIO.drop(store);
  }

  static List<LocalCatalogMode> modes() {
    return LocalCatalogMode.fileModes();
  }

  private Map<String, String> properties(LocalCatalogMode mode, Map<String, String> extra) {
    Map<String, String> properties = Maps.newHashMap(mode.properties(warehouse, extra));
    properties.put(CatalogProperties.CATALOG_IMPL, FileIOCatalog.class.getName());
    properties.put(CatalogProperties.FILE_IO_IMPL, NamedInMemoryAtomicFileIO.class.getName());
    properties.put(NamedInMemoryAtomicFileIO.STORE, store);
    return properties;
  }

  /**
   * In every mode, the engine's purge reads the table and deletes every file it had: for an inline
   * table, the metadata file the drop wrote ({@code drop.materialize}) stands for the location the
   * engine noted, and the engine deletes it too.
   */
  @ParameterizedTest
  @MethodSource("modes")
  void anEnginePurgeDeletesEveryFileOfTheTable(LocalCatalogMode mode) throws Exception {
    Catalog catalog = CatalogUtil.buildIcebergCatalog("c", properties(mode, Map.of()), null);
    try {
      Table table = populate(catalog);
      String tableLocation = table.location();
      assertThat(files(tableLocation)).isNotEmpty();

      purgeAsSparkDoes(catalog, TABLE);

      assertThat(catalog.tableExists(TABLE)).isFalse();
      assertThat(files(tableLocation)).isEmpty();
    } finally {
      ((AutoCloseable) catalog).close();
    }
  }

  /**
   * A drop that wrote the table to no file leaves the engine nothing to purge from, and reading the
   * location says why, naming the setting.
   */
  @ParameterizedTest
  @MethodSource("inlineModes")
  void aDropThatWroteNoFileSaysSoToTheEngine(LocalCatalogMode mode) throws Exception {
    Catalog catalog =
        CatalogUtil.buildIcebergCatalog(
            "c",
            properties(mode, Map.of(LogCatalogProperties.DROP_MATERIALIZE, "false")),
            null);
    try {
      populate(catalog);
      assertThatThrownBy(() -> purgeAsSparkDoes(catalog, TABLE))
          .hasMessageContaining(TABLE.toString())
          .hasMessageContaining(LogCatalogProperties.DROP_MATERIALIZE);
      assertThat(catalog.tableExists(TABLE)).isFalse();
    } finally {
      ((AutoCloseable) catalog).close();
    }
  }

  /**
   * If another writer committed after the engine loaded the table, the drop removes (and writes
   * out) a later version than the one the engine reads: reading the engine's says which file holds
   * the dropped version, rather than purging from a stale one.
   */
  @ParameterizedTest
  @MethodSource("inlineModes")
  void anEngineThatLoadedAnEarlierVersionIsToldWhereTheDroppedOneIs(LocalCatalogMode mode)
      throws Exception {
    Map<String, String> properties = properties(mode, Map.of());
    Catalog catalog = CatalogUtil.buildIcebergCatalog("c", properties, null);
    Catalog other = CatalogUtil.buildIcebergCatalog("other", properties, null);
    try {
      populate(catalog);
      Table loaded = catalog.loadTable(TABLE);
      String noted = ((HasTableOperations) loaded).operations().current().metadataFileLocation();
      other.loadTable(TABLE).newAppend().appendFile(dataFile("late")).commit();

      assertThat(catalog.dropTable(TABLE, false)).isTrue();
      // the engine asks whether the location exists, to purge from it: a purge that went on from
      // there would leave the later version's files, and one that stopped would say nothing
      InputFile file = loaded.io().newInputFile(noted);
      assertThatThrownBy(file::exists)
          .hasMessageContaining(TABLE.toString())
          .hasMessageContaining("later version")
          .hasMessageContaining(".metadata.json");
    } finally {
      ((AutoCloseable) catalog).close();
      ((AutoCloseable) other).close();
    }
  }

  /**
   * A table that kept its versions in files before it went inline: a metadata file the catalog
   * writes for it at its drop names in its log the files of the first versions, which read, and
   * none of the inline ones, which do not.
   */
  @ParameterizedTest
  @MethodSource("inlineModes")
  void aDroppedTablesFileNamesItsEarlierFilesAndNoInlineVersion(LocalCatalogMode mode)
      throws Exception {
    Catalog pointer =
        CatalogUtil.buildIcebergCatalog(
            "pointer", properties(mode, Map.of("fileio.catalog.inline", "false", "fileio.catalog.inline.manifests", "false")), null);
    Catalog catalog = CatalogUtil.buildIcebergCatalog("c", properties(mode, Map.of()), null);
    try {
      ((SupportsNamespaces) pointer).createNamespace(NS);
      Table table = pointer.createTable(TABLE, SCHEMA, SPEC);
      table.newAppend().appendFile(dataFile("f0")).commit();
      table.newAppend().appendFile(dataFile("f1")).commit();
      TableMetadata last = ((HasTableOperations) pointer.loadTable(TABLE)).operations().current();
      List<String> earlier = new java.util.ArrayList<>();
      last.previousFiles().forEach(entry -> earlier.add(entry.file()));
      earlier.add(last.metadataFileLocation());

      Table inline = catalog.loadTable(TABLE);
      for (int i = 0; i < 3; i++) {
        inline.newAppend().appendFile(dataFile("i" + i)).commit();
      }
      Table loaded = catalog.loadTable(TABLE);
      TableMetadata dropped = ((HasTableOperations) loaded).operations().current();
      assertThat(dropped.previousFiles())
          .as("the inline table's log: the files, then inline versions")
          .anyMatch(entry -> entry.file().startsWith("inline://"));
      assertThat(catalog.dropTable(TABLE, false)).isTrue();

      // the location of the dropped version reads as the file the drop wrote (E4)
      TableMetadata file = TableMetadataParser.read(loaded.io(), dropped.metadataFileLocation());
      assertThat(file.previousFiles())
          .extracting(TableMetadata.MetadataLogEntry::file)
          .containsExactlyElementsOf(earlier);
      assertNamesOnlyFiles(file, loaded.io());
    } finally {
      ((AutoCloseable) catalog).close();
      ((AutoCloseable) pointer).close();
    }
  }

  /**
   * A commit to an inline table through a catalog that does not inline writes the table to a
   * metadata file, whose log names no inline version: a later purge of the table, now a pointer
   * table, reads its log as Spark does without meeting a location that names no file.
   */
  @ParameterizedTest
  @MethodSource("inlineModes")
  void aTableWrittenOutOfInlineStorageNamesNoInlineVersionInItsLog(LocalCatalogMode mode)
      throws Exception {
    Catalog catalog = CatalogUtil.buildIcebergCatalog("c", properties(mode, Map.of()), null);
    Catalog pointer =
        CatalogUtil.buildIcebergCatalog(
            "pointer", properties(mode, Map.of("fileio.catalog.inline", "false", "fileio.catalog.inline.manifests", "false")), null);
    try {
      populate(catalog);
      Table table = pointer.loadTable(TABLE);
      table.newAppend().appendFile(dataFile("out")).commit();
      TableMetadata written = ((HasTableOperations) pointer.loadTable(TABLE)).operations().current();
      assertThat(written.metadataFileLocation()).doesNotStartWith("inline://");
      assertNamesOnlyFiles(TableMetadataParser.read(table.io(), written.metadataFileLocation()),
          table.io());
      table.newAppend().appendFile(dataFile("after")).commit();

      purgeAsSparkDoes(pointer, TABLE);
      assertThat(files(warehouse + "/db/t/")).isEmpty();
    } finally {
      ((AutoCloseable) catalog).close();
      ((AutoCloseable) pointer).close();
    }
  }

  /**
   * Each entry of {@code metadata}'s log reads as a metadata file, as {@code
   * ReachableFileUtil.metadataFileLocations} reads them, logging an error with a stack trace for
   * each one that does not (docs/ENGINE_INTEGRATION.md E7).
   */
  static void assertNamesOnlyFiles(TableMetadata metadata, FileIO io) {
    for (TableMetadata.MetadataLogEntry entry : metadata.previousFiles()) {
      assertThat(entry.file()).as("a metadata log entry").doesNotStartWith("inline://");
      TableMetadataParser.read(io, entry.file());
    }
  }

  static List<LocalCatalogMode> inlineModes() {
    return modes().stream().filter(mode -> mode.inlineTM).toList();
  }

  /** A table with data files, a delete file and several versions, all of whose files exist. */
  private Table populate(Catalog catalog) {
    ((SupportsNamespaces) catalog).createNamespace(NS);
    Table table = catalog.createTable(TABLE, SCHEMA, SPEC);
    for (int i = 0; i < 6; i++) {
      table.newAppend().appendFile(dataFile("p" + i)).commit();
    }
    table.newRowDelta().addDeletes(deleteFile("p1")).commit();
    table.newOverwrite().deleteFile(dataFile("p2")).addFile(dataFile("p2b")).commit();
    table.updateProperties().set("owner", "purge").commit();
    return table;
  }

  private DataFile dataFile(String name) {
    String path = warehouse + "/db/t/data/" + name + ".parquet";
    touch(path);
    return DataFiles.builder(SPEC)
        .withPath(path)
        .withPartitionPath("category=" + name)
        .withFileSizeInBytes(1)
        .withRecordCount(1)
        .build();
  }

  private DeleteFile deleteFile(String name) {
    String path = warehouse + "/db/t/data/" + name + "-deletes.parquet";
    touch(path);
    return FileMetadata.deleteFileBuilder(SPEC)
        .ofPositionDeletes()
        .withPath(path)
        .withPartitionPath("category=" + name)
        .withFileSizeInBytes(1)
        .withRecordCount(1)
        .build();
  }

  private void touch(String path) {
    try (PositionOutputStream out =
        NamedInMemoryAtomicFileIO.store(store).newOutputFile(path).createOrOverwrite()) {
      out.write(1);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private Set<String> files(String prefix) {
    Set<String> files = new TreeSet<>();
    for (FileInfo info : NamedInMemoryAtomicFileIO.store(store).listPrefix(prefix)) {
      files.add(info.location());
    }
    return files;
  }

  /**
   * As {@code SparkCatalog.purgeTable} on a catalog that is not REST: note the metadata location,
   * drop keeping the files, then, if the location exists, delete what is reachable from it as
   * {@code DeleteReachableFilesSparkAction} does, through the table's FileIO.
   */
  static void purgeAsSparkDoes(Catalog catalog, TableIdentifier identifier) {
    Table table = catalog.loadTable(identifier);
    String location = ((HasTableOperations) table).operations().current().metadataFileLocation();
    assertThat(catalog.dropTable(identifier, false)).isTrue();
    FileIO io = table.io();
    if (!io.newInputFile(location).exists()) {
      return;
    }
    TableMetadata metadata = TableMetadataParser.read(io, location);
    assertNamesOnlyFiles(metadata, io);
    Table staticTable = new BaseTable(new StaticTableOperations(metadata, io), location);

    // contentFileDS, manifestDS, manifestListDS, allReachableOtherMetadataFileDS
    Set<String> reachable = new TreeSet<>();
    for (Snapshot snapshot : staticTable.snapshots()) {
      if (snapshot.manifestListLocation() != null) {
        reachable.add(snapshot.manifestListLocation());
      }
      for (ManifestFile manifest : snapshot.allManifests(io)) {
        reachable.add(manifest.path());
        reachable.addAll(contentFiles(manifest, staticTable, io));
      }
    }
    reachable.addAll(ReachableFileUtil.metadataFileLocations(staticTable, true));
    reachable.add(ReachableFileUtil.versionHintLocation(staticTable));
    reachable.addAll(ReachableFileUtil.statisticsFilesLocations(staticTable));

    // BaseSparkAction.deleteFiles: in bulk where the FileIO can, counting what it could not
    if (io instanceof SupportsBulkOperations bulk) {
      try {
        bulk.deleteFiles(reachable);
      } catch (BulkDeletionFailureException e) {
        // Spark logs and counts these; a location that names no file is not one to delete
        throw new AssertionError(e.numberFailedObjects() + " deletes failed of " + reachable, e);
      }
    } else {
      reachable.forEach(io::deleteFile);
    }
  }

  private static Set<String> contentFiles(ManifestFile manifest, Table table, FileIO io) {
    Set<String> paths = new TreeSet<>();
    CloseableIterable<? extends ContentFile<?>> files =
        manifest.content() == ManifestContent.DATA
            ? ManifestFiles.read(manifest, io, table.specs())
            : ManifestFiles.readDeleteManifest(manifest, io, table.specs());
    try (files) {
      for (ContentFile<?> file : files) {
        paths.add(file.location());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return paths;
  }
}
