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
package org.apache.iceberg.io.runtime;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.function.Function;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SerializableTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

/**
 * Iceberg's table API through a catalog loaded by name, run in a class loader that holds only the
 * runtime jar, Iceberg's runtime and a store (RuntimeCatalogIT): what an engine's driver and
 * executors do with a table, short of the engine. Commits of every kind, refs, an expiry, a second
 * catalog's load, metadata tables read row by row, and a table shipped by Java serialization, as
 * Spark ships one. Returns what it found, for the test to compare across storage modes.
 */
public class RuntimeScenario implements Function<Map<String, String>, String> {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "category", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("category").build();
  private static final Namespace NS = Namespace.of("db");
  private static final TableIdentifier TABLE = TableIdentifier.of(NS, "t");

  public RuntimeScenario() {}

  @Override
  public String apply(Map<String, String> properties) {
    String warehouse = properties.get("warehouse");
    Catalog writer = CatalogUtil.buildIcebergCatalog("writer", properties, null);
    Catalog reader = CatalogUtil.buildIcebergCatalog("reader", properties, null);
    try {
      ((SupportsNamespaces) writer).createNamespace(NS);
      Table table = writer.createTable(TABLE, SCHEMA, SPEC);
      for (int i = 0; i < 12; i++) {
        table.newAppend().appendFile(file(warehouse, "p" + i)).commit();
      }
      table.updateSchema().addColumn("note", Types.StringType.get()).commit();
      table.newDelete().deleteFile(file(warehouse, "p0")).commit();
      table
          .newOverwrite()
          .deleteFile(file(warehouse, "p1"))
          .addFile(file(warehouse, "p1b"))
          .commit();
      table.newRowDelta().addDeletes(positionDeletes(warehouse, "p2")).commit();
      table.updateProperties().set("owner", "runtime").commit();
      long head = table.currentSnapshot().snapshotId();
      table.manageSnapshots().createBranch("audit", head).createTag("v1", head).commit();
      table.newAppend().appendFile(file(warehouse, "audit")).toBranch("audit").commit();
      int history = table.history().size();
      table.expireSnapshots().retainLast(4).expireOlderThan(System.currentTimeMillis()).commit();

      Table read = reader.loadTable(TABLE);
      table.refresh();
      boolean same =
          TableMetadataParser.toJson(((HasTableOperations) read).operations().current())
              .equals(
                  TableMetadataParser.toJson(((HasTableOperations) table).operations().current()));
      String location = ((HasTableOperations) read).operations().current().metadataFileLocation();
      boolean inlineLists = read.currentSnapshot().manifestListLocation() == null;

      Table shipped = ship(SerializableTable.copyOf(read));
      return String.format(
          "metadata=%s lists=%s same=%s history=%d snapshots=%d files=%d deletes=%d "
              + "branchFiles=%d filesRows=%d manifestsRows=%d refsRows=%d "
              + "shippedFiles=%d shippedFilesRows=%d",
          location.startsWith("inline://") ? "inline" : "file",
          inlineLists ? "inline" : "file",
          same,
          history,
          count(read.snapshots()),
          count(read.newScan().planFiles()),
          deletes(read.newScan().planFiles()),
          count(read.newScan().useRef("audit").planFiles()),
          rows(read, MetadataTableType.FILES),
          rows(read, MetadataTableType.MANIFESTS),
          rows(read, MetadataTableType.REFS),
          count(shipped.newScan().planFiles()),
          rows(shipped, MetadataTableType.FILES));
    } finally {
      close(writer);
      close(reader);
    }
  }

  private static DataFile file(String warehouse, String name) {
    return DataFiles.builder(SPEC)
        .withPath(warehouse + "/db/t/data/" + name + ".parquet")
        .withPartitionPath("category=" + name)
        .withFileSizeInBytes(100)
        .withRecordCount(10)
        .build();
  }

  private static DeleteFile positionDeletes(String warehouse, String name) {
    return FileMetadata.deleteFileBuilder(SPEC)
        .ofPositionDeletes()
        .withPath(warehouse + "/db/t/data/" + name + "-deletes.parquet")
        .withFormat(FileFormat.PARQUET)
        .withPartitionPath("category=" + name)
        .withFileSizeInBytes(50)
        .withRecordCount(1)
        .build();
  }

  private static int count(Iterable<?> items) {
    int n = 0;
    for (Object ignored : items) {
      n++;
    }
    if (items instanceof CloseableIterable<?> closeable) {
      try {
        closeable.close();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    return n;
  }

  private static int deletes(CloseableIterable<FileScanTask> tasks) {
    int n = 0;
    try (tasks) {
      for (FileScanTask task : tasks) {
        n += task.deletes().size();
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return n;
  }

  /** The rows of one of the table's metadata tables, read as an engine's task reads them. */
  private static int rows(Table table, MetadataTableType type) {
    Table metadata = MetadataTableUtils.createMetadataTableInstance(table, type);
    int n = 0;
    try (CloseableIterable<FileScanTask> tasks = metadata.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        n += count(task.asDataTask().rows());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return n;
  }

  /** {@code table} after a round trip through Java serialization, as Spark ships a table. */
  private static Table ship(Table table) {
    try {
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
        out.writeObject(table);
      }
      try (ObjectInputStream in =
          new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
        return (Table) in.readObject();
      }
    } catch (IOException | ClassNotFoundException e) {
      throw new IllegalStateException("Cannot ship the table", e);
    }
  }

  private static void close(Catalog catalog) {
    try {
      ((AutoCloseable) catalog).close();
    } catch (Exception e) {
      throw new IllegalStateException("Cannot close " + catalog.name(), e);
    }
  }
}
