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

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SerializableTable;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Manifests whose content the catalog holds (docs/INLINE_MANIFESTS.md, stage 1): a small commit's
 * manifest is inline, not a file, and reads through the table's FileIO as its writer wrote it; a
 * metadata file names only files.
 */
class TestInlineManifestContent {
  private static final String WAREHOUSE = "mem:///w";
  private static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.optional(2, "category", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("category").build();
  private final TableIdentifier id = TableIdentifier.of("ns", "t");
  private InMemoryAtomicFileIO io;

  @BeforeEach
  void store() {
    io = new InMemoryAtomicFileIO();
  }

  private LogCatalog catalog(Map<String, String> extra) {
    Map<String, String> properties = new HashMap<>(extra);
    properties.put(LogCatalog.INLINE_MANIFEST_CONTENT, "true");
    return LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", properties);
  }

  private Table table(LogCatalog catalog, Map<String, String> properties) {
    catalog.createNamespace(Namespace.of("ns"));
    return catalog.buildTable(id, SCHEMA).withPartitionSpec(SPEC).withProperties(properties)
        .create();
  }

  private static DataFile file(int i) {
    return DataFiles.builder(SPEC)
        .withPath(WAREHOUSE + "/ns/t/data/f" + i + ".parquet")
        .withFileSizeInBytes(100 + i)
        .withRecordCount(1 + i)
        .withPartitionPath("category=c" + (i % 3))
        .build();
  }

  /** The manifests in the store: every Avro file a producer named as one. */
  private List<String> manifestFiles() {
    List<String> paths = new ArrayList<>();
    for (FileInfo info : io.listPrefix(WAREHOUSE + "/")) {
      if (InlineManifests.isManifestName(info.location())) {
        paths.add(info.location());
      }
    }
    return paths;
  }

  private static List<String> scanned(Table table) throws IOException {
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      return StreamSupport.stream(tasks.spliterator(), false)
          .map(task -> task.file().location())
          .sorted()
          .collect(Collectors.toList());
    }
  }

  /** The table's pooled manifests, as the last read of its operations holds them. */
  private List<ManifestFile> pool(Table table) {
    CatalogState state =
        ((LogCatalog.FileIOTableOperations) ((HasTableOperations) table).operations())
            .lastRead().state();
    return new ArrayList<>(state.manifestPool(state.tableId(id)).values());
  }

  private static List<ManifestFile> manifests(Table table) {
    Snapshot current = table.currentSnapshot();
    return current.allManifests(((HasTableOperations) table).operations().io());
  }

  @Test
  void appendsAreInlineAndReadEverywhere() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    table.newFastAppend().appendFile(file(0)).commit();
    table.newFastAppend().appendFile(file(1)).appendFile(file(2)).commit();

    assertThat(manifestFiles()).isEmpty();
    assertThat(pool(table)).hasSize(2)
        .allSatisfy(m -> assertThat(InlineManifests.contentOf(m)).isNotNull());
    assertThat(scanned(table)).hasSize(3);
    // another catalog of the same log, which does not inline manifests itself, reads them
    LogCatalog reader = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of());
    assertThat(scanned(reader.loadTable(id))).isEqualTo(scanned(table));
    assertThat(catalog.inlineManifestBuffers().size()).isZero();
  }

  @Test
  void aMergedManifestIsInlineToo() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    for (int i = 0; i < 4; i++) {
      table.newAppend().appendFile(file(i)).commit();
    }

    assertThat(manifestFiles()).isEmpty();
    assertThat(scanned(table)).hasSize(4);
    assertThat(manifests(table)).hasSizeLessThan(4);
  }

  @Test
  void aManifestPastTheLimitIsAFile() throws IOException {
    LogCatalog catalog = catalog(Map.of(LogCatalog.INLINE_MANIFEST_CONTENT_MAX_BYTES, "16"));
    Table table = table(catalog, Map.of());
    table.newFastAppend().appendFile(file(0)).commit();

    assertThat(manifestFiles()).hasSize(1);
    assertThat(pool(table)).hasSize(1).allSatisfy(
        m -> assertThat(InlineManifests.contentOf(m)).isNull());
    assertThat(scanned(table)).hasSize(1);
  }

  @Test
  void aRecordPastTheUpdateSizeWritesItsLargestManifests() throws IOException {
    // room for the delta, not for its manifest's content (about 390 bytes for 40 files here)
    LogCatalog catalog = catalog(Map.of("fileio.catalog.inline.max.update.size", "600"));
    Table table = table(catalog, Map.of());
    AppendFiles append = table.newFastAppend();
    for (int i = 0; i < 40; i++) {
      append.appendFile(file(i));
    }
    append.commit();

    assertThat(manifestFiles()).hasSize(1);
    // the table stayed inline: only its manifest went to a file
    assertThat(((LogCatalog.FileIOTableOperations) ((HasTableOperations) table).operations())
            .lastRead().state().isInlineTable(id))
        .isTrue();
    assertThat(scanned(table)).hasSize(40);
  }

  @Test
  void aWriterThatDoesNotInlineWritesEveryManifestToItsFile() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    table.newFastAppend().appendFile(file(0)).commit();
    table.newFastAppend().appendFile(file(1)).commit();
    Map<String, byte[]> served = new HashMap<>();
    FileIO tableIO = ((HasTableOperations) table).operations().io();
    for (ManifestFile manifest : manifests(table)) {
      served.put(manifest.path(), bytes(tableIO.newInputFile(manifest)));
    }

    // a pointer catalog's commit writes a metadata file, which names only files
    LogCatalog pointers = LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", Map.of());
    Table asPointer = pointers.loadTable(id);
    asPointer.newFastAppend().appendFile(file(2)).commit();

    assertThat(manifestFiles()).containsAll(served.keySet()).hasSize(3);
    for (Map.Entry<String, byte[]> manifest : served.entrySet()) {
      assertThat(bytes(io.newInputFile(manifest.getKey()))).isEqualTo(manifest.getValue());
    }
    assertThat(scanned(pointers.loadTable(id))).hasSize(3);
  }

  @Test
  void aCommitRemovingTheSchemaOfAnInlineManifestWritesItFirst() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    table.newFastAppend().appendFile(file(0)).commit();
    table.updateSchema().addColumn("amount", Types.DoubleType.get()).commit();
    table.newFastAppend().appendFile(file(1)).commit();
    assertThat(manifestFiles()).isEmpty();

    // all but the last snapshot: Iceberg keeps the schemas of snapshots younger than the table's
    // maximum snapshot age, even of one an expiry names
    table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
        .cleanExpiredMetadata(true).commit();

    assertThat(table.schemas()).doesNotContainKey(0);
    // the first append's manifest, written with schema 0, regenerates from it no more
    assertThat(manifestFiles()).hasSize(1);
    LogCatalog reader = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of());
    assertThat(scanned(reader.loadTable(id))).hasSize(2);
  }

  /**
   * A writer that holds no manifest's content itself (one that keeps lists in files, one with
   * inline lists that does not inline manifests, a pointer writer) commits a schema removal on a
   * table whose pool holds content written with that schema: it writes those manifests to their
   * files first, as a writer that inlines does (MD9). Found by the differential property on
   * 2026-12-01: an inline-TM catalog's stale handle expired the snapshots of the schema, and the
   * table named a manifest with neither content it could regenerate nor a file.
   */
  @ParameterizedTest
  @ValueSource(strings = {"APPEND_TM", "APPEND_ML", "APPEND"})
  void aSchemaRemovalByAnyWriterWritesItsManifestsFirst(String remover) throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    table.newFastAppend().appendFile(file(0)).commit();
    table.updateSchema().addColumn("amount", Types.DoubleType.get()).commit();
    table.newFastAppend().appendFile(file(1)).commit();
    assertThat(manifestFiles()).isEmpty();

    LogCatalog other = LocalCatalogMode.valueOf(remover).catalog(io, WAREHOUSE, "c",
        Map.of(LogCatalog.INLINE_MANIFEST_CONTENT, "false"));
    other.loadTable(id).expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
        .cleanExpiredMetadata(true).commit();

    LogCatalog reader = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of());
    Table read = reader.loadTable(id);
    assertThat(read.schemas()).doesNotContainKey(0);
    assertThat(scanned(read)).hasSize(2);
  }

  @Test
  void aSealedSnapshotsManifestsReadFromItsPage() throws IOException {
    Map<String, String> paged = Map.of(
        LogCatalogProperties.SNAPSHOT_BLOCK, "2", LogCatalogProperties.SNAPSHOT_WINDOW, "1");
    LogCatalog catalog = catalog(paged);
    // merges supersede the older manifests, which only the older snapshots then name
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    List<String> data = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      DataFile file = file(i);
      try (PositionOutputStream out = io.newOutputFile(file.location()).createOrOverwrite()) {
        out.write(1);
      }
      data.add(file.location());
      table.newAppend().appendFile(file).commit();
    }
    try {
      catalog.log().compact(); // puts the pages
    } catch (UnsupportedOperationException e) {
      // a log that replaces itself compacted at each commit
    }
    CatalogState state = catalog.log().read().state();
    assertThat(state.sealedBlocks(state.tableId(id))).isNotEmpty();
    assertThat(manifestFiles()).isEmpty();

    // a catalog that has read nothing of the table reads every snapshot, its pages' included
    LogCatalog reader = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of());
    Table read = reader.loadTable(id);
    List<Snapshot> snapshots = new ArrayList<>();
    read.snapshots().forEach(snapshots::add);
    assertThat(snapshots).hasSize(12);
    for (int i = 0; i < snapshots.size(); i++) {
      try (CloseableIterable<FileScanTask> tasks =
          read.newScan().useSnapshot(snapshots.get(i).snapshotId()).planFiles()) {
        assertThat(tasks).as("snapshot %s's files", i).hasSize(i + 1);
      }
    }
    // a purge finds the data files through every snapshot's manifests
    assertThat(reader.dropTable(id, true)).isTrue();
    assertThat(data).noneMatch(path -> io.newInputFile(path).exists());
  }

  @Test
  void anExpirysCleanupFindsTheFilesItsInlineManifestsReach() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    // the merge takes the manifest that deletes the file out of the current list, so only the
    // snapshots the expiry removes name it
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    DataFile removed = stored(file(0));
    DataFile kept = stored(file(1));
    table.newAppend().appendFile(removed).commit();
    table.newDelete().deleteFile(removed).commit();
    table.newAppend().appendFile(kept).commit();
    assertThat(manifestFiles()).isEmpty();

    // the cleanup reads the removed snapshots' manifests after the commit that drops them from
    // the pool: the table's FileIO still serves them
    table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1).commit();

    assertThat(io.newInputFile(removed.location()).exists()).as("the removed file").isFalse();
    assertThat(io.newInputFile(kept.location()).exists()).as("the kept file").isTrue();
  }

  /**
   * Spark's expire action (ExpireSnapshotsSparkAction) finds the files of the snapshots it removed
   * after its commit and a refresh: through a table of the metadata before the expiry over the
   * table's FileIO, which it ships to executors that read those snapshots' manifests there.
   */
  @ParameterizedTest
  @ValueSource(strings = {"java", "kryo"})
  void aShippedTableOfTheMetadataBeforeAnExpiryReadsTheManifestsItRemoved(String serializer)
      throws Exception {
    LogCatalog catalog = catalog(Map.of());
    // the merge takes the manifest that deletes the file out of the current list, so only the
    // snapshots the expiry removes name it
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    DataFile removed = stored(file(0));
    DataFile kept = stored(file(1));
    table.newAppend().appendFile(removed).commit();
    table.newDelete().deleteFile(removed).commit();
    table.newAppend().appendFile(kept).commit();
    TableMetadata original = ((HasTableOperations) table).operations().current();

    table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
        .cleanExpiredFiles(false).commit();
    table.refresh();

    Table before = new BaseTable(new StaticTableOperations(original, table.io()), "before");
    Table copy = SerializableTable.copyOf(before);
    Table shipped = serializer.equals("kryo")
        ? TestSerializableInlineTable.kryoRoundTrip(copy)
        : TestHelpers.roundTripSerialize(copy);
    assertThat(added(before)).as("read in the driver").contains(removed.location());
    assertThat(added(shipped)).as("read where it was shipped").contains(removed.location());
  }

  /**
   * An expiry whose snapshot names thousands of inline manifests (more than the 4,096 a catalog
   * once kept of what pools dropped, catalog-wide) cleans up every data file only they reach.
   */
  @Test
  void anExpiryRemovingThousandsOfInlineManifestsDeletesTheFilesOnlyTheyReach()
      throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    DataFile kept = stored(file(0));
    table.newFastAppend().appendFile(kept).commit();
    // a branch's snapshot of 4,200 manifests of a file each, named as a producer names them, which
    // the table's FileIO holds until the commit inlines them
    String commit = java.util.UUID.randomUUID().toString();
    List<String> data = new ArrayList<>();
    AppendFiles append = table.newFastAppend().toBranch("b");
    for (int i = 0; i < 4200; i++) {
      DataFile file = stored(file(1 + i));
      data.add(file.location());
      ManifestWriter<DataFile> writer = ManifestFiles.write(2, SPEC,
          table.io().newOutputFile(table.location() + "/metadata/" + commit + "-m" + i + ".avro"),
          null);
      try (writer) {
        writer.add(file);
      }
      append.appendManifest(writer.toManifestFile());
    }
    append.commit();
    assertThat(manifestFiles()).as("every manifest inline").isEmpty();
    long branched = table.refs().get("b").snapshotId();
    table.manageSnapshots().removeBranch("b").commit();

    // an expiry by id cleans up by reachability: it reads each manifest the snapshot named
    table.expireSnapshots().expireSnapshotId(branched).commit();

    assertThat(data).as("the files only the expired snapshot's manifests reach")
        .noneMatch(path -> io.newInputFile(path).exists());
    assertThat(io.newInputFile(kept.location()).exists()).as("the kept file").isTrue();
  }

  /** The data files each snapshot of {@code table} holds, read through its FileIO. */
  private static Set<String> added(Table table) throws IOException {
    Set<String> files = new TreeSet<>();
    for (Snapshot snapshot : table.snapshots()) {
      for (ManifestFile manifest : snapshot.dataManifests(table.io())) {
        try (ManifestReader<DataFile> reader =
            ManifestFiles.read(manifest, table.io(), table.specs())) {
          reader.forEach(file -> files.add(file.location()));
        }
      }
    }
    return files;
  }

  private DataFile stored(DataFile file) throws IOException {
    try (PositionOutputStream out = io.newOutputFile(file.location()).createOrOverwrite()) {
      out.write(1);
    }
    return file;
  }

  private static byte[] bytes(InputFile file) throws IOException {
    try (SeekableInputStream in = file.newStream()) {
      return in.readAllBytes();
    }
  }
}
