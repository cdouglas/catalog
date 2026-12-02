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

import java.io.Serializable;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.exceptions.NotFoundException;

/**
 * How a copy of a table's FileIO built again by name reaches the table's catalog, for the
 * manifests whose content the catalog holds (docs/INLINE_MANIFESTS.md MD1). Iceberg ships the tasks
 * of the metadata tables that read manifests as JSON, which carry the table's FileIO as its class
 * and properties, and the reader builds it again from them alone (docs/ENGINE_INTEGRATION.md E8);
 * a manifest whose content the table's pool or one of its sealed pages holds has no file. So where
 * the table holds manifests' content, its FileIO's properties also name its catalog (class, name,
 * the catalog object's location and the properties it loads by name with) and the table (its id
 * and version), and a copy built from them reads each manifest it finds no content for as the
 * catalog's own FileIO of the table serves it: from a load of the table at that version or later.
 * A manifest's content never changes, and one a later version no longer holds was written to its
 * file (an export, MD4) or went with the snapshots an expiry removed, as a file would have.
 *
 * <p>A JVM opens each catalog once, the first time a copy reads a manifest through it, and keeps
 * it, with the table's FileIO as the newest load found it: a copy whose table is newer loads it
 * again. A copy never creates a catalog: if the catalog object does not exist, the read fails.
 */
final class CatalogReach implements Serializable {
  private static final String PREFIX = "fileio.catalog.table-io.";
  /** The catalog's class, which loads by name. */
  static final String CATALOG_IMPL = PREFIX + "catalog-impl";
  /** The catalog's name. */
  static final String CATALOG_NAME = PREFIX + "catalog-name";
  /** The catalog object's location, which a copy checks exists before it opens the catalog. */
  static final String CATALOG_LOCATION = PREFIX + "catalog-location";
  /** The table's id and version, {@code <id>.<version>}. */
  static final String TABLE = PREFIX + "table";
  /** The prefix of each property the catalog loads by name with. */
  static final String CATALOG_PROPERTY = PREFIX + "catalog.";

  // The catalogs copies in this JVM opened, each kept for the JVM's life
  private static final ConcurrentMap<CatalogReach, Opened> OPENED = new ConcurrentHashMap<>();

  private final String impl;
  private final String name;
  private final String location;
  // A plain map: Kryo, which ships a table to a worker as Spark does, rebuilds no immutable one
  private final HashMap<String, String> properties;

  CatalogReach(String impl, String name, String location, Map<String, String> properties) {
    this.impl = impl;
    this.name = name;
    this.location = location;
    this.properties = new HashMap<>(properties);
  }

  /** Adds to {@code into} the properties that name this catalog and table {@code tableId}. */
  void describe(Map<String, String> into, int tableId, int version) {
    into.put(CATALOG_IMPL, impl);
    into.put(CATALOG_NAME, name);
    into.put(CATALOG_LOCATION, location);
    into.put(TABLE, tableId + "." + version);
    properties.forEach((key, value) -> into.put(CATALOG_PROPERTY + key, value));
  }

  /**
   * Removes the properties {@link #describe} adds from {@code from}, which the FileIO they came
   * with does not take: the table they name, or null if they name none.
   */
  static Table take(Map<String, String> from) {
    String impl = from.remove(CATALOG_IMPL);
    String name = from.remove(CATALOG_NAME);
    String location = from.remove(CATALOG_LOCATION);
    String table = from.remove(TABLE);
    Map<String, String> catalogProperties = new HashMap<>();
    for (Iterator<Map.Entry<String, String>> it = from.entrySet().iterator(); it.hasNext(); ) {
      Map.Entry<String, String> entry = it.next();
      if (entry.getKey().startsWith(CATALOG_PROPERTY)) {
        catalogProperties.put(
            entry.getKey().substring(CATALOG_PROPERTY.length()), entry.getValue());
        it.remove();
      }
    }
    if (impl == null || name == null || location == null || table == null) {
      return null;
    }
    int dot = table.indexOf('.');
    return new Table(
        new CatalogReach(impl, name, location, catalogProperties),
        Integer.parseInt(table.substring(0, dot)),
        Integer.parseInt(table.substring(dot + 1)));
  }

  /** A table of a catalog, at a version, that a copy built again by name reads manifests of. */
  static final class Table {
    private final CatalogReach catalog;
    private final int tableId;
    private final int version;

    private Table(CatalogReach catalog, int tableId, int version) {
      this.catalog = catalog;
      this.tableId = tableId;
      this.version = version;
    }

    /** Adds to {@code into} the properties that name it. */
    void describe(Map<String, String> into) {
      catalog.describe(into, tableId, version);
    }

    /**
     * The file of the manifest at {@code path}, as the catalog's FileIO of the table serves it at
     * the table's version or later; null if it serves none (the manifest is a file, or gone), or
     * the table is gone. {@code io}, the copy's FileIO, checks the catalog object exists before the
     * JVM first opens the catalog, which {@code conf} is passed to.
     */
    byte[] file(String path, FileIO io, Object conf) {
      Opened opened = OPENED.computeIfAbsent(catalog, reach -> reach.open(io, conf));
      InlineMetadataFileIO tableIO = opened.tableIO(tableId, version);
      return tableIO != null ? tableIO.servedFile(path) : null;
    }
  }

  /** A table's FileIO as a load of the catalog found it, and the table's version there. */
  record Loaded(int version, InlineMetadataFileIO io) {}

  private Opened open(FileIO io, Object conf) {
    if (!io.newInputFile(location).exists()) {
      throw new NotFoundException(
          "Cannot read a manifest of a table of catalog %s: its content is in the catalog, whose "
              + "object %s does not exist",
          name,
          location);
    }
    Catalog opened = CatalogUtil.loadCatalog(impl, name, properties, conf);
    if (!(opened instanceof LogCatalog)) {
      throw new IllegalStateException(
          String.format("Cannot read manifests through catalog %s: %s is no LogCatalog", name, impl));
    }
    return new Opened((LogCatalog) opened);
  }

  /** A catalog a copy opened, and the FileIOs of the tables copies read through it. */
  private static final class Opened {
    private final LogCatalog catalog;
    private final ConcurrentMap<Integer, Loaded> tables = new ConcurrentHashMap<>();

    private Opened(LogCatalog catalog) {
      this.catalog = catalog;
    }

    /** The FileIO of table {@code tableId} at {@code version} or later; null if it is gone. */
    InlineMetadataFileIO tableIO(int tableId, int version) {
      Loaded loaded = tables.get(tableId);
      if (loaded == null || loaded.version() < version) {
        synchronized (this) {
          loaded = tables.get(tableId);
          if (loaded == null || loaded.version() < version) {
            loaded = catalog.loadTableIO(tableId);
            if (loaded == null) {
              tables.remove(tableId);
              return null;
            }
            tables.put(tableId, loaded);
          }
        }
      }
      return loaded.io();
    }
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof CatalogReach)) {
      return false;
    }
    CatalogReach that = (CatalogReach) other;
    return impl.equals(that.impl)
        && name.equals(that.name)
        && location.equals(that.location)
        && properties.equals(that.properties);
  }

  @Override
  public int hashCode() {
    return Objects.hash(impl, name, location, properties);
  }
}
