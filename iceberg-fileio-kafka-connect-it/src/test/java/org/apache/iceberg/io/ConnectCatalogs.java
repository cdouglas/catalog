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

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * The catalog's storage modes ({@link LocalCatalogMode}) and the sealed history of its tables, for
 * tests in another package.
 */
public final class ConnectCatalogs {

  private ConnectCatalogs() {}

  /**
   * A catalog named {@code name} over {@code io}, in the {@link LocalCatalogMode} named {@code
   * mode}, with {@code extra} applied last to the mode's properties. Catalogs of one name over one
   * store share their log.
   */
  public static LogCatalog catalog(
      String mode, InMemoryAtomicFileIO io, String warehouse, String name,
      Map<String, String> extra) {
    return LocalCatalogMode.valueOf(mode).catalog(io, warehouse, name, extra);
  }

  /** Whether the mode keeps table metadata in the catalog, where snapshots are paged. */
  public static boolean inline(String mode) {
    return LocalCatalogMode.valueOf(mode).inlineTM;
  }

  /** Where a catalog named {@code name} keeps its catalog object (a one-object mode's log). */
  public static String catalogObject(String warehouse, String name) {
    return warehouse + "/catalog-" + name;
  }

  /** The ids of the snapshots of {@code table} that the log's newest state keeps in pages. */
  public static Set<Long> sealedSnapshots(LogCatalog catalog, TableIdentifier table) {
    CatalogState state = catalog.log().read().state();
    Set<Long> sealed = new TreeSet<>();
    if (state.isInlineTable(table)) {
      for (SnapshotPages.SealedBlock block :
          state.sealedBlocks(state.tableId(table)).values()) {
        for (long id : block.liveIds) {
          sealed.add(id);
        }
      }
    }
    return sealed;
  }
}
