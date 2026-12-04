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

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

/**
 * What a client catalog keeps of the inline-ML tables it reads (docs/CLIENT_MEMORY.md): the heap
 * a reader catalog holds after a full GC as it loads and plans every table and reads each one's
 * history, beside its own estimate of what it keeps decoded (its residency's weight), and after it
 * evicts every table. A writer catalog first makes {@code tables} tables of {@code snapshots} merge
 * appends of {@code files} data files each (metadata only), and is closed. The reader keeps its
 * tables' decoded forms within {@code budget} bytes (negative: no bound); it loads every table (the
 * handles kept, as a client's are), plans each (its current snapshot's manifests read), reads each
 * one's history (every snapshot's list, as an expiry's cleanup does, sealed pages included), lets
 * the handles go, and then evicts every table (a budget of 0, each table loaded once more).
 *
 * <p>Args: tables snapshots files budget block window [content]: content (true|false, default
 * false) has the catalogs hold manifests' content (docs/INLINE_MANIFESTS.md). Run on the module's
 * test classpath with a capped heap, e.g. {@code java -Xmx6g -cp <test classpath>
 * org.apache.iceberg.io.RetainedSizes 20 1000 8 -1 64 128 true}.
 */
public final class RetainedSizes {
  private static final String WAREHOUSE = "mem:///w";
  private static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.required(2, "category", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("category").build();

  private RetainedSizes() {}

  public static void main(String[] args) throws Exception {
    int tables = Integer.parseInt(args[0]);
    int snapshots = Integer.parseInt(args[1]);
    int files = Integer.parseInt(args[2]);
    long budget = Long.parseLong(args[3]);
    String block = args[4];
    String window = args[5];
    boolean content = args.length > 6 && Boolean.parseBoolean(args[6]);

    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    io.recordHistory(false);
    Map<String, String> properties = new HashMap<>();
    properties.put(LogCatalogProperties.SNAPSHOT_BLOCK, block);
    properties.put(LogCatalogProperties.SNAPSHOT_WINDOW, window);
    properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "1000");
    properties.put(LogCatalogProperties.DECODED_BUDGET, "-1");
    properties.put(LogCatalog.INLINE_MANIFEST_CONTENT, String.valueOf(content));

    long start = System.nanoTime();
    List<TableIdentifier> ids = new ArrayList<>();
    try (LogCatalog writer = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", properties)) {
      writer.createNamespace(Namespace.of("ns"));
      int file = 0;
      for (int t = 0; t < tables; t++) {
        TableIdentifier id = TableIdentifier.of("ns", "t" + t);
        ids.add(id);
        Table table = writer.buildTable(id, SCHEMA).withPartitionSpec(SPEC).create();
        for (int s = 0; s < snapshots; s++) {
          org.apache.iceberg.AppendFiles append = table.newAppend();
          for (int f = 0; f < files; f++) {
            append.appendFile(file(file++));
          }
          append.commit();
        }
      }
    }
    System.out.printf("made %d tables of %d snapshots of %d files in %.0f s (budget %d, block %s,"
        + " window %s, content %s)%n", tables, snapshots, files, (System.nanoTime() - start) / 1e9,
        budget, block, window, content);

    properties.put(LogCatalogProperties.DECODED_BUDGET, String.valueOf(budget));
    long base = used();
    LogCatalog reader = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", properties);
    DecodedResidency residency = reader.inlineSnapshots().residency();
    reader.listTables(Namespace.of("ns"));
    long replica = used();
    report("a reader's first read (the replica)", base, replica, residency);

    long before = used();
    List<Table> handles = new ArrayList<>();
    for (TableIdentifier id : ids) {
      handles.add(reader.loadTable(id));
    }
    report("every table loaded, the handles kept", before, used(), residency);

    before = used();
    long planned = 0;
    for (Table handle : handles) {
      try (CloseableIterable<FileScanTask> tasks = handle.newScan().planFiles()) {
        for (FileScanTask task : tasks) {
          planned += task.file().recordCount() > 0 ? 1 : 0;
        }
      }
    }
    report("every table planned (" + planned + " files)", before, used(), residency);

    before = used();
    long listed = 0;
    for (Table handle : handles) {
      for (org.apache.iceberg.Snapshot snapshot : handle.snapshots()) {
        listed += snapshot.allManifests(handle.io()).size();
      }
    }
    report("every table's history read (" + listed + " manifest entries)", before, used(),
        residency);

    before = used();
    handles.clear();
    long kept = used();
    report("the handles let go", before, kept, residency);
    System.out.printf("kept beyond the replica: %.1f MB, estimated %.1f MB%n",
        (kept - replica) / 1e6, residency.held() / 1e6);

    before = used();
    residency.budget(0);
    for (TableIdentifier id : ids) {
      reader.loadTable(id);
    }
    report("every table evicted", before, used(), residency);
    System.out.printf("left: %.1f MB beyond the base (the replica: %.1f MB)%n",
        (used() - base) / 1e6, (replica - base) / 1e6);
    reader.close();
  }

  private static DataFile file(int i) {
    return DataFiles.builder(SPEC)
        .withPath(WAREHOUSE + "/data/f" + i + ".parquet")
        .withFileSizeInBytes(1_000_000 + i)
        .withRecordCount(1_000 + i)
        .withPartitionPath("category=c" + (i % 4))
        .build();
  }

  private static void report(String what, long before, long after, DecodedResidency residency) {
    System.out.printf("%-58s %+9.1f MB (heap %7.1f MB; estimate %7.1f MB, %d tables)%n", what,
        (after - before) / 1e6, after / 1e6, residency.held() / 1e6, residency.tables().size());
  }

  /** The heap in use after collections settle. */
  private static long used() throws InterruptedException {
    long last = Long.MAX_VALUE;
    for (int i = 0; i < 8; i++) {
      System.gc();
      Thread.sleep(100);
      long now = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
      if (Math.abs(now - last) < 1_000_000) {
        return now;
      }
      last = now;
    }
    return last;
  }
}
