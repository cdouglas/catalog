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
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.intentlog.memory.InMemorySharedLog;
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

  /**
   * The contention driver reads the counts as they go (ContentionAccess), each path under a key
   * of its own.
   */
  @Test
  void aDriverReadsEachCountUnderAKeyOfItsOwn() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    java.util.function.Supplier<Map<String, Long>> counts =
        ContentionAccess.inlineManifestCounts(catalog);
    table.newFastAppend().appendFile(file(0)).commit();
    assertThat(counts.get()).containsEntry("inlined", 1L);
    assertThat(ContentionAccess.MANIFEST_COUNT_KEYS.keySet())
        .containsExactlyInAnyOrderElementsOf(InlineManifestReach.PATHS);
    assertThat(java.util.Set.copyOf(ContentionAccess.MANIFEST_COUNT_KEYS.values()))
        .hasSize(InlineManifestReach.PATHS.size())
        .allMatch(key -> key.matches("[a-z_]+"));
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

  /**
   * A table's operations serve, after each commit and load, the content of exactly the manifests
   * its pool holds content for: as appends pool it, a merge replaces it, a writer that does not
   * inline adds a file, and an expiry drops what only the snapshots it removed named. Each load
   * looks only at the pool entries that changed since its operations' last.
   */
  @Test
  void aHandleServesWhatItsPoolHoldsAfterEachCommit() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of(
        org.apache.iceberg.TableProperties.MANIFEST_MIN_MERGE_COUNT, "3"));
    LogCatalog plain = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of());
    Table other = null;
    for (int i = 0; i < 8; i++) {
      if (i == 5) {
        other = plain.loadTable(id);
        other.newFastAppend().appendFile(file(100 + i)).commit();
        table.refresh();
      } else {
        table.newAppend().appendFile(file(i)).commit();
      }
      assertServesItsPool(table);
    }
    org.apache.iceberg.ExpireSnapshots expiry = table.expireSnapshots().cleanExpiredFiles(false);
    long current = table.currentSnapshot().snapshotId();
    for (Snapshot snapshot : table.snapshots()) {
      if (snapshot.snapshotId() != current) {
        expiry.expireSnapshotId(snapshot.snapshotId());
      }
    }
    expiry.commit();
    assertServesItsPool(table);
    assertThat(scanned(table)).isEqualTo(scanned(catalog(Map.of()).loadTable(id)));
  }

  private void assertServesItsPool(Table table) {
    java.util.Set<String> held = new java.util.HashSet<>();
    for (ManifestFile manifest : pool(table)) {
      if (InlineManifests.contentOf(manifest) != null) {
        held.add(manifest.path());
      }
    }
    InlineMetadataFileIO tableIO =
        (InlineMetadataFileIO) ((HasTableOperations) table).operations().io();
    assertThat(tableIO.servedPaths()).isEqualTo(held);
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

  /**
   * A manifest written with a schema an expiry removed, the table's highest, reads as its writer
   * wrote it once a later schema is added: from its file, which the removal wrote (MD9), not
   * regenerated with another schema's header. The table keeps the last schema id it assigned
   * (SPEC_TM.md, "Schema and spec id counters"), so the later schema takes the next id, not the
   * removed one's (Bug 189 (reused schema id regenerates); found by soak p62-s-2's contract job, a
   * replace back to the table's first schema).
   */
  @Test
  void aManifestOfARemovedSchemaReadsAsWrittenOnceALaterSchemaIsAdded() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    table.updateSchema().addColumn("amount", Types.DoubleType.get()).commit();
    table.newFastAppend().appendFile(stored(file(0))).commit();
    ManifestFile written = manifests(table).get(0);
    // back to schema 0, whose next snapshot keeps the manifest written with schema 1
    table.updateSchema().deleteColumn("amount").commit();
    table.newFastAppend().appendFile(stored(file(1))).commit();
    table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
        .cleanExpiredMetadata(true).commit();
    assertThat(table.schemas()).containsOnlyKeys(0);
    byte[] file = bytes(io.newInputFile(written.path()));
    assertThat(file).as("the manifest's file, which the removal wrote").hasSize(
        (int) written.length());

    table.updateSchema().addColumn("note", Types.StringType.get()).commit();

    for (Table read : List.of(table, catalog(Map.of()).loadTable(id))) {
      FileIO tableIO = ((HasTableOperations) read).operations().io();
      ManifestFile manifest = manifests(read).stream()
          .filter(m -> m.path().equals(written.path()))
          .findFirst()
          .orElseThrow();
      assertThat(bytes(tableIO.newInputFile(manifest))).as("by its entry").isEqualTo(file);
      assertThat(bytes(tableIO.newInputFile(written.path()))).as("by path").isEqualTo(file);
      assertThat(scanned(read)).hasSize(2);
      assertThat(read.schema().schemaId()).as("past the removed schema's id").isEqualTo(2);
    }
    CheckpointRoundTrip.assertContentServes(io);
  }

  /**
   * As {@link #aManifestOfARemovedSchemaReadsAsWrittenOnceALaterSchemaIsAdded}, for a manifest
   * only a sealed snapshot names: its page, written before the schema's removal and never
   * changed, holds its content still.
   */
  @Test
  void aSealedManifestOfARemovedSchemaReadsAsWrittenOnceALaterSchemaIsAdded()
      throws IOException {
    LogCatalog catalog = catalog(Map.of(
        LogCatalogProperties.SNAPSHOT_BLOCK, "2", LogCatalogProperties.SNAPSHOT_WINDOW, "1"));
    // merges take the manifest out of the lists after the second snapshot
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    table.updateSchema().addColumn("amount", Types.DoubleType.get()).commit();
    table.newFastAppend().appendFile(stored(file(0))).commit();
    long first = table.currentSnapshot().snapshotId();
    ManifestFile written = manifests(table).get(0);
    table.updateSchema().deleteColumn("amount").commit();
    table.newFastAppend().appendFile(stored(file(1))).commit();
    long naming = table.currentSnapshot().snapshotId();
    for (int i = 2; i < 10; i++) {
      table.newAppend().appendFile(stored(file(i))).commit();
    }
    assertThat(manifests(table)).noneMatch(m -> m.path().equals(written.path()));
    try {
      catalog.log().compact(); // puts the pages
    } catch (UnsupportedOperationException e) {
      // a log that replaces itself compacted at each commit
    }
    CatalogState sealed = catalog.log().read().state();
    assertThat(sealed.sealedBlocks(sealed.tableId(id))).isNotEmpty();
    // every snapshot but the first, the only one of schema 1
    table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(9)
        .cleanExpiredMetadata(true).commit();
    assertThat(table.snapshot(first)).isNull();
    assertThat(table.schemas()).containsOnlyKeys(0);
    byte[] file = bytes(io.newInputFile(written.path()));

    table.updateSchema().addColumn("note", Types.StringType.get()).commit();

    Table read = catalog(Map.of()).loadTable(id);
    FileIO tableIO = ((HasTableOperations) read).operations().io();
    ManifestFile manifest = read.snapshot(naming).allManifests(tableIO).stream()
        .filter(m -> m.path().equals(written.path()))
        .findFirst()
        .orElseThrow();
    assertThat(bytes(tableIO.newInputFile(manifest))).as("by its entry").isEqualTo(file);
    assertThat(bytes(tableIO.newInputFile(written.path()))).as("by path").isEqualTo(file);
    try (CloseableIterable<FileScanTask> tasks =
        read.newScan().useSnapshot(naming).planFiles()) {
      assertThat(tasks).hasSize(2);
    }
    assertThat(read.schema().schemaId()).as("past the removed schema's id").isEqualTo(2);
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
   * An expiry that also removes the partition spec its expired manifests were written with
   * ({@code cleanExpiredMetadata}) cleans up the files only they reach: their content regenerates
   * with the spec of the version they left, which the table no longer has.
   */
  @Test
  void anExpiryRemovingTheSpecOfItsManifestsCleansUpTheFilesOnlyTheyReach() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    DataFile removed = stored(file(0));
    table.newAppend().appendFile(removed).commit();
    table.updateSpec().removeField("category").commit();
    DataFile kept = stored(DataFiles.builder(table.spec())
        .withPath(WAREHOUSE + "/ns/t/data/kept.parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build());
    // the overwrite drops the old spec's manifest from the lists that follow it
    table.newOverwrite().deleteFile(removed).addFile(kept).commit();
    table.newAppend().appendFile(stored(DataFiles.builder(table.spec())
        .withPath(WAREHOUSE + "/ns/t/data/more.parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build())).commit();
    assertThat(manifestFiles()).isEmpty();
    int oldSpec = SPEC.specId();

    table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
        .cleanExpiredMetadata(true).commit();

    assertThat(table.specs()).as("the old spec, removed").doesNotContainKey(oldSpec);
    assertThat(io.newInputFile(removed.location()).exists()).as("the removed file").isFalse();
    assertThat(io.newInputFile(kept.location()).exists()).as("the kept file").isTrue();
  }

  /**
   * An expiry by a writer that keeps no table inline moves the table to a metadata file, which
   * names only the files of what it keeps: its cleanup still reads the manifests its pool dropped,
   * and cleans up the files only they reach.
   */
  @Test
  void anExpiryThatMovesTheTableToAMetadataFileCleansUpTheFilesOnlyItsManifestsReach()
      throws IOException {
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
    LogCatalog pointer = LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", Map.of());

    pointer.loadTable(id).expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
        .commit();

    CatalogState state = pointer.log().read().state();
    assertThat(state.isInlineTable(state.tableId(id))).as("inline").isFalse();
    assertThat(io.newInputFile(removed.location()).exists()).as("the removed file").isFalse();
    assertThat(io.newInputFile(kept.location()).exists()).as("the kept file").isTrue();
  }

  /**
   * A record merged onto a table that, since its writer read it, removed the schema the record's
   * manifest was written with (a schema change, then an expiry's cleanExpiredMetadata) cannot
   * take its content there, which would not regenerate: the merge is refused, and its writer's
   * retry writes the manifest to its file, which every read reads.
   */
  @Test
  void anAppendMergedPastTheRemovalOfItsManifestsSchemaReads() throws IOException {
    Map<String, String> admitting =
        Map.of(LogCatalogProperties.CONFLICT_ENCODING, AdmitDeltasEncoding.register());
    LogCatalog catalog = catalog(admitting);
    Table table = table(catalog, Map.of());
    DataFile first = stored(file(0));
    table.newFastAppend().appendFile(first).commit();
    // the schema the append's manifest is written with, which no snapshot has
    table.updateSchema().addColumn("a", Types.LongType.get()).commit();
    LogCatalog other = catalog(admitting);
    DataFile second = stored(file(1));
    DataFile appended = stored(file(2));
    boolean[] raced = {false};
    io.injectFaults((location, strategy) -> {
      if (!raced[0] && location.equals(WAREHOUSE + "/catalog-c")) {
        raced[0] = true;
        Table o = other.loadTable(id);
        o.updateSchema().addColumn("b", Types.LongType.get()).commit();
        o.newFastAppend().appendFile(second).commit();
        // both snapshots stay, so the append's parent does: the schema neither has goes
        o.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(2)
            .cleanExpiredMetadata(true).commit();
      }
      return InMemoryAtomicFileIO.Fault.NONE;
    });

    table.newFastAppend().appendFile(appended).commit();
    io.injectFaults((location, strategy) -> InMemoryAtomicFileIO.Fault.NONE);

    assertThat(raced[0]).isTrue();
    Table read = catalog(Map.of()).loadTable(id);
    assertThat(read.schemas()).as("the append's schema, removed").doesNotContainKey(1);
    assertThat(scanned(read)).containsExactlyInAnyOrder(
        first.location(), second.location(), appended.location());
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
    // a budget past the branch's content, so every manifest stays inline (MD4)
    LogCatalog catalog = catalog(
        Map.of(LogCatalog.INLINE_MANIFEST_CONTENT_TABLE_BYTES, String.valueOf(16 << 20)));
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

  /** The bytes of content {@code table}'s pool holds, as its operations last read it. */
  private int pooledContent(Table table) {
    int bytes = 0;
    for (ManifestFile manifest : pool(table)) {
      InlineManifests.Content content = InlineManifests.contentOf(manifest);
      bytes += content != null ? content.size() : 0;
    }
    return bytes;
  }

  /**
   * A writer keeps a table's pooled content within its budget (MD4; errata D37 (no per-table
   * content bound)): a fast-append table, whose list names every manifest it has (D18), past it
   * has its oldest held manifests written to their files, which read as the writer wrote them.
   */
  @Test
  void aWriterKeepsATablesContentWithinItsBudget() throws IOException {
    LogCatalog catalog = catalog(Map.of(LogCatalog.INLINE_MANIFEST_CONTENT_TABLE_BYTES, "1024"));
    Table table = table(catalog, Map.of());
    List<String> data = new ArrayList<>();
    Map<String, byte[]> served = new HashMap<>();
    int largest = 0;
    for (int i = 0; i < 24; i++) {
      DataFile file = file(i);
      data.add(file.location());
      int before = pooledContent(table);
      table.newFastAppend().appendFile(file).commit();
      largest = Math.max(largest, pooledContent(table) - before);
      assertThat(pooledContent(table)).as("content after append %s", i)
          .isLessThanOrEqualTo(Math.max(1024, largest));
      for (ManifestFile manifest : manifests(table)) {
        served.putIfAbsent(manifest.path(), bytes(table.io().newInputFile(manifest.path())));
      }
    }
    List<String> written = manifestFiles();
    assertThat(written).as("the oldest manifests, written").isNotEmpty();
    for (String path : written) {
      assertThat(bytes(io.newInputFile(path))).as("%s as served before", path)
          .isEqualTo(served.get(path));
    }
    java.util.Collections.sort(data);
    assertThat(scanned(table)).isEqualTo(data);
    LogCatalog reader = catalog(Map.of());
    assertThat(scanned(reader.loadTable(id))).as("a fresh catalog's read").isEqualTo(data);
  }

  // Every snapshot but the newest two sealed, a block each: a page a snapshot
  private static final Map<String, String> PAGED = Map.of(
      LogCatalogProperties.SNAPSHOT_BLOCK, "1", LogCatalogProperties.SNAPSHOT_WINDOW, "1");

  /**
   * A table of {@code count} appends of a file each, every snapshot but the newest two sealed in a
   * page of its own; merges supersede each manifest, which only the older snapshots then name.
   */
  private Table pagedHistory(LogCatalog catalog, int count) throws IOException {
    Table table = sealedHistory(catalog, count);
    assertThat(manifestFiles()).as("every manifest inline").isEmpty();
    return table;
  }

  /** As {@link #pagedHistory}, whether or not {@code catalog} holds manifests' content. */
  private Table sealedHistory(LogCatalog catalog, int count) throws IOException {
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    for (int i = 0; i < count; i++) {
      table.newAppend().appendFile(stored(file(i))).commit();
    }
    try {
      catalog.log().compact(); // puts the pages
    } catch (UnsupportedOperationException e) {
      // a log that replaces itself compacted at each commit
    }
    CatalogState state = catalog.log().read().state();
    assertThat(state.sealedBlocks(state.tableId(id))).hasSize(count - 2);
    return table;
  }

  /** The table's id in the catalog {@code catalog} reads. */
  private int tableId(LogCatalog catalog) {
    CatalogState state = catalog.log().read().state();
    return state.tableId(id);
  }

  /**
   * A catalog keeps the content of a sealed page's manifests as long as it keeps the page (errata
   * D36 (paged content kept forever)): a long-lived catalog that reads deep history holds no more
   * of it than its budget for decoded forms (docs/CLIENT_MEMORY.md), here none.
   */
  @Test
  void aCatalogKeepsTheContentOfOnlyThePagesItsBudgetHolds() throws IOException {
    pagedHistory(catalog(PAGED), 16);
    LogCatalog reader = catalog(Map.of(LogCatalogProperties.DECODED_BUDGET, "0"));

    Table read = reader.loadTable(id);
    assertThat(added(read)).as("every snapshot's manifests, read by path").hasSize(16);
    assertThat(added(read)).as("read again, its pages read again").hasSize(16);
    assertThat(reader.inlineSnapshots().pagedContentHeld()).isZero();
  }

  /**
   * What a catalog keeps of a table's pages weighs the content they hold, in its budget for
   * decoded forms (docs/CLIENT_MEMORY.md): the same history read from pages without content
   * weighs that much less.
   */
  @Test
  void aPageWeighsTheContentItHolds() throws IOException {
    long[] held = new long[2];
    long content = 0;
    for (boolean withContent : new boolean[] {false, true}) {
      io = new InMemoryAtomicFileIO();
      Map<String, String> writing = new HashMap<>(PAGED);
      writing.put(LogCatalog.INLINE_MANIFEST_CONTENT, String.valueOf(withContent));
      sealedHistory(LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", writing), 8);
      LogCatalog reader = catalog(Map.of(LogCatalogProperties.DECODED_BUDGET, "-1"));
      assertThat(added(reader.loadTable(id))).hasSize(8);
      held[withContent ? 1 : 0] = reader.inlineSnapshots().residency().held();
      if (withContent) {
        content = reader.inlineSnapshots().pagedContentBytes();
      }
    }
    assertThat(content).isPositive();
    assertThat(held[1] - held[0]).isEqualTo(content);
  }

  /**
   * A drop of a table releases what the catalog keeps of its pages (errata D36 (paged content kept
   * forever)).
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aDropReleasesWhatTheCatalogKeptOfTheTablesPages(boolean purge) throws IOException {
    LogCatalog catalog = catalog(PAGED);
    pagedHistory(catalog, 6);
    int tblId = tableId(catalog);
    assertThat(added(catalog.loadTable(id))).hasSize(6);
    assertThat(catalog.inlineSnapshots().holdsPagesOf(tblId)).isTrue();

    assertThat(catalog.dropTable(id, purge)).isTrue();

    assertThat(catalog.inlineSnapshots().holdsPagesOf(tblId)).isFalse();
  }

  /**
   * A table another writer drops leaves nothing of its pages in a catalog that read them, once that
   * catalog loads anything from a read in which the table is gone (errata D36 (paged content kept
   * forever)).
   */
  @Test
  void aTableAnotherWriterDropsLeavesNothingOfItsPagesOnTheNextLoad() throws IOException {
    LogCatalog writer = catalog(PAGED);
    pagedHistory(writer, 6);
    int tblId = tableId(writer);
    writer.createTable(TableIdentifier.of("ns", "other"), SCHEMA);
    LogCatalog reader = catalog(Map.of());
    assertThat(added(reader.loadTable(id))).hasSize(6);
    assertThat(reader.inlineSnapshots().holdsPagesOf(tblId)).isTrue();

    assertThat(writer.dropTable(id, false)).isTrue();
    reader.loadTable(TableIdentifier.of("ns", "other"));

    assertThat(reader.inlineSnapshots().holdsPagesOf(tblId)).isFalse();
  }

  /**
   * A manifest whose content two sealed pages hold (an older snapshot's, and a later one's whose
   * list names it too) reads from the later page once another writer's expiry removes the older
   * one, in a catalog that read both: round p38-im-r0's faultB2, where a retained snapshot's
   * manifest had neither a file nor content.
   */
  @Test
  void aManifestTwoPagesHoldReadsFromTheOtherOnceAnExpiryRemovesOne() throws IOException {
    LogCatalog catalog = catalog(PAGED);
    // a merge at three manifests: the first is in the first two snapshots' lists, and no later one
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "3"));
    for (int i = 0; i < 5; i++) {
      table.newAppend().appendFile(stored(file(i))).commit();
    }
    try {
      catalog.log().compact(); // puts the pages
    } catch (UnsupportedOperationException e) {
      // a log that replaces itself compacted at each commit
    }
    List<Snapshot> history = new ArrayList<>();
    table.snapshots().forEach(history::add);
    String first = history.get(0).allManifests(table.io()).get(0).path();
    assertThat(history.get(1).allManifests(table.io())).extracting(ManifestFile::path)
        .contains(first);
    CatalogState state = catalog.log().read().state();
    int tblId = state.tableId(id);
    assertThat(state.sealedBlocks(tblId)).as("the first three snapshots' pages").hasSize(3);
    assertThat(state.manifestPool(tblId)).doesNotContainKey(first);
    assertThat(manifestFiles()).isEmpty();
    LogCatalog reader = catalog(Map.of());
    assertThat(added(reader.loadTable(id))).as("every page read").hasSize(5);

    table.expireSnapshots().expireSnapshotId(history.get(0).snapshotId())
        .cleanExpiredFiles(false).commit();

    Table read = reader.loadTable(id);
    Snapshot second = read.snapshot(history.get(1).snapshotId());
    assertThat(second.allManifests(read.io())).extracting(ManifestFile::path).contains(first);
    for (ManifestFile manifest : second.allManifests(read.io())) {
      assertThat(read.io().newInputFile(manifest).exists()).as(manifest.path()).isTrue();
    }
    assertThat(added(read)).hasSize(5);
  }

  /** The manifests' content a Java serialization of {@code value} writes, as objects. */
  private static int contentShipped(Object value) throws IOException {
    int[] content = {0};
    try (java.io.ObjectOutputStream out =
        new java.io.ObjectOutputStream(java.io.OutputStream.nullOutputStream()) {
          {
            enableReplaceObject(true);
          }

          @Override
          protected Object replaceObject(Object obj) {
            if (obj instanceof InlineManifests.Content) {
              content[0]++;
            }
            return obj;
          }
        }) {
      out.writeObject(value);
    }
    return content[0];
  }

  /**
   * A copy of a table shipped to a worker carries no more manifest content once the driver has read
   * the table's history (errata D36 (paged content kept forever)): the copy reads a sealed
   * manifest's page where it was shipped.
   */
  @Test
  void aShippedCopyCarriesNoContentOfThePagesTheDriverRead() throws IOException {
    pagedHistory(catalog(PAGED), 8);
    LogCatalog driver = catalog(Map.of());
    Table table = driver.loadTable(id);
    int before = contentShipped(SerializableTable.copyOf(table));

    assertThat(added(table)).hasSize(8);

    assertThat(contentShipped(SerializableTable.copyOf(table))).isEqualTo(before);
    assertThat(contentShipped(SerializableTable.copyOf(driver.loadTable(id))))
        .as("a copy of a later load").isEqualTo(before);
  }

  /**
   * Spark's actions read manifests on executors by path alone (ReadManifest, of a
   * ManifestFileBean), through the table's FileIO shipped with a copy whose snapshots the driver
   * read: each sealed snapshot's manifest reads there as it does in the driver.
   */
  @ParameterizedTest
  @ValueSource(strings = {"java", "kryo"})
  void aShippedCopyReadsASealedManifestByPath(String serializer) throws Exception {
    pagedHistory(catalog(PAGED), 8);
    LogCatalog driver = catalog(Map.of(LogCatalogProperties.DECODED_BUDGET, "0"));
    Table table = driver.loadTable(id);
    Map<String, List<String>> inDriver = new HashMap<>();
    List<ManifestFile> beans = new ArrayList<>();
    for (Snapshot snapshot : table.snapshots()) {
      for (ManifestFile manifest : snapshot.dataManifests(table.io())) {
        if (!inDriver.containsKey(manifest.path())) {
          inDriver.put(manifest.path(), entries(manifest, table));
          // a manifest as a bean carries it: its fields, not its content
          beans.add(org.apache.iceberg.GenericManifestFile.copyOf(manifest).build());
        }
      }
    }
    assertThat(inDriver).as("a merged manifest a snapshot").hasSize(8);

    Table copy = SerializableTable.copyOf(table);
    Table shipped = serializer.equals("kryo")
        ? TestSerializableInlineTable.kryoRoundTrip(copy)
        : TestHelpers.roundTripSerialize(copy);

    for (ManifestFile bean : beans) {
      assertThat(entries(bean, shipped)).as(bean.path()).isEqualTo(inDriver.get(bean.path()));
    }
  }

  private static List<String> entries(ManifestFile manifest, Table table) throws IOException {
    List<String> entries = new ArrayList<>();
    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(manifest, table.io(), table.specs())) {
      reader.forEach(file -> entries.add(file.location()));
    }
    return entries;
  }

  /**
   * A writer that compacts after each commit, sealing a snapshot a page, and keeps no page: each
   * read of a sealed manifest reads its page again.
   */
  private LogCatalog compactingAfterEachCommit() {
    // past one record, a writer compacts after its commit
    return LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of(
        LogCatalog.INLINE_MANIFEST_CONTENT, "true", LogCatalogProperties.MAX_APPEND_COUNT, "1",
        LogCatalogProperties.SNAPSHOT_BLOCK, "1", LogCatalogProperties.SNAPSHOT_WINDOW, "1",
        LogCatalogProperties.DECODED_BUDGET, "0"));
  }

  /**
   * Appends of {@code removed}, its delete and {@code kept} to {@code table}, and one more, so that
   * only the two sealed snapshots' manifests reach {@code removed}; returns their pages, stored.
   */
  private List<String> sealedRemoval(LogCatalog catalog, Table table, DataFile removed,
      DataFile kept) throws IOException {
    table.newAppend().appendFile(removed).commit();
    table.newDelete().deleteFile(removed).commit();
    table.newAppend().appendFile(kept).commit();
    table.newAppend().appendFile(stored(file(2))).commit();
    CatalogState state = catalog.log().read().state();
    int tblId = state.tableId(id);
    List<String> pages = new ArrayList<>();
    state.sealedBlocks(tblId).values().forEach(block -> pages.add(block.pageName(tblId)));
    assertThat(pages).as("the pages of the snapshots an expiry removes").hasSize(2);
    assertThat(catalog.log().pages().list()).as("stored").containsAll(pages);
    assertThat(manifestFiles()).isEmpty();
    return pages;
  }

  /**
   * An expiry of sealed snapshots whose writer deletes their pages as it compacts after the commit
   * cleans up the files only their manifests reach: its cleanup reads those manifests after the
   * commit, with their pages gone from the store and from a catalog that keeps few.
   */
  @Test
  void anExpiryOfSealedSnapshotsCleansUpAfterItsCompactionDeletedTheirPages() throws IOException {
    LogCatalog catalog = compactingAfterEachCommit();
    // the merge takes the manifest that deletes the file out of the current list, so only the
    // snapshots the expiry removes name it
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    DataFile removed = stored(file(0));
    DataFile kept = stored(file(1));
    List<String> pages = sealedRemoval(catalog, table, removed, kept);

    table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1).commit();

    assertThat(catalog.log().pages().list()).as("the expired snapshots' pages")
        .doesNotContainAnyElementsOf(pages);
    assertThat(io.newInputFile(removed.location()).exists()).as("the removed file").isFalse();
    assertThat(io.newInputFile(kept.location()).exists()).as("the kept file").isTrue();
  }

  /**
   * As {@link #anExpiryOfSealedSnapshotsCleansUpAfterItsCompactionDeletedTheirPages}, for an
   * expiry in a catalog transaction, whose cleanup runs once the transaction commits, through the
   * operations of the table the transaction loaded.
   */
  @Test
  void aTransactionsExpiryOfSealedSnapshotsCleansUpAfterItsCompactionDeletedTheirPages()
      throws IOException {
    LogCatalog catalog = compactingAfterEachCommit();
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    DataFile removed = stored(file(0));
    DataFile kept = stored(file(1));
    List<String> pages = sealedRemoval(catalog, table, removed, kept);

    org.apache.iceberg.catalog.CatalogTransaction txn = catalog.createTransaction(
        org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT);
    txn.asCatalog().loadTable(id).expireSnapshots().expireOlderThan(Long.MAX_VALUE)
        .retainLast(1).commit();
    txn.commitTransaction();

    assertThat(catalog.log().pages().list()).as("the expired snapshots' pages")
        .doesNotContainAnyElementsOf(pages);
    assertThat(io.newInputFile(removed.location()).exists()).as("the removed file").isFalse();
    assertThat(io.newInputFile(kept.location()).exists()).as("the kept file").isTrue();
  }

  /**
   * A handle loaded before an expiry reads no manifest the expiry removed once its catalog has read
   * the expiry: the content went with the snapshots that named it, as a pointer table's files go
   * with the expiring writer's cleanup, which may have deleted the data files they name. A handle
   * of the catalog that expired reads them until its cleanup deletes them, as a pointer table's
   * files stay without one. Before, a stale handle served what it loaded whatever its catalog had
   * read since, and could commit on data files the cleanup deleted (Bug 163 (stale handle served
   * expired content); soak p41-im-s-1's differential failure).
   */
  @ParameterizedTest
  @ValueSource(strings = {"another catalog", "another catalog, no cleanup",
      "the expiring catalog", "the expiring catalog, no cleanup"})
  void aStaleHandleReadsNoManifestAnExpiryRemoved(String which) throws IOException {
    LogCatalog writer = catalog(Map.of());
    Table table = table(writer, Map.of());
    DataFile first = stored(file(0));
    table.newFastAppend().appendFile(first).commit();
    LogCatalog reader = which.startsWith("another") ? catalog(Map.of()) : writer;
    Table stale = reader.loadTable(id);
    assertThat(scanned(stale)).containsExactly(first.location());
    table.newOverwrite().deleteFile(first).addFile(stored(file(1))).commit();
    table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
        .cleanExpiredFiles(!which.endsWith("no cleanup")).commit();
    assertThat(manifestFiles()).as("every manifest inline").isEmpty();
    reader.loadTable(id); // its catalog reads the expiry
    if (which.equals("the expiring catalog, no cleanup")) {
      assertThat(scanned(stale)).containsExactly(first.location());
    } else {
      org.assertj.core.api.Assertions.assertThatThrownBy(() -> scanned(stale))
          .isInstanceOf(org.apache.iceberg.exceptions.NotFoundException.class);
    }
  }

  /**
   * A handle loaded before its snapshot was sealed still reads the manifest only that snapshot
   * names, which left the table's pool for the snapshot's page: sealed, not expired (Bug 163's
   * control).
   */
  @Test
  void aStaleHandleReadsAManifestItsSnapshotsPageHolds() throws IOException {
    LogCatalog writer = catalog(PAGED);
    Table table = table(writer, Map.of());
    DataFile first = stored(file(0));
    table.newFastAppend().appendFile(first).commit();
    LogCatalog reader = catalog(PAGED);
    Table stale = reader.loadTable(id);
    String manifest = stale.currentSnapshot().allManifests(stale.io()).get(0).path();
    table.newOverwrite().deleteFile(first).addFile(stored(file(1))).commit();
    for (int i = 2; i < 6; i++) {
      table.newFastAppend().appendFile(stored(file(i))).commit();
    }
    CatalogState state = reader.log().read().state();
    int tblId = state.tableId(id);
    assertThat(state.sealedBlocks(tblId)).as("sealed blocks").isNotEmpty();
    assertThat(state.manifestPool(tblId)).as("the pool").doesNotContainKey(manifest);
    reader.loadTable(id);
    assertThat(scanned(stale)).containsExactly(first.location());
  }

  /**
   * An expiry of a staged snapshot (one no ref reaches) cleans up the data file only its manifest
   * reaches, through a table, or in a catalog transaction that appended to the table first: its
   * cleanup, which runs once the transaction has landed, reads every snapshot's manifests (the
   * history is not linear), the transaction's own among them, which the catalog no longer held as
   * a producer's and the transaction's table did not serve, and failed, keeping every file (Bug 162
   * (txn cleanup lost its manifests); soak p41-im-s's differential failures).
   */
  @ParameterizedTest
  @ValueSource(strings = {"table", "catalog transaction", "transaction after an append",
      "transaction after appends to two tables"})
  void anExpiryOfAStagedSnapshotCleansUpItsFile(String through) throws IOException {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    DataFile staged = stored(file(0));
    table.newFastAppend().appendFile(staged).stageOnly().commit();
    table.newFastAppend().appendFile(stored(file(1))).commit();
    table.newFastAppend().appendFile(stored(file(2))).commit();
    if (through.equals("table")) {
      table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1).commit();
    } else {
      TableIdentifier other = TableIdentifier.of("ns", "other");
      catalog.buildTable(other, SCHEMA).withPartitionSpec(SPEC).create();
      org.apache.iceberg.catalog.CatalogTransaction txn = catalog.createTransaction(
          org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SERIALIZABLE);
      Table inTxn = txn.asCatalog().loadTable(id);
      if (!through.equals("catalog transaction")) {
        inTxn.newFastAppend().appendFile(stored(file(3))).commit();
      }
      if (through.equals("transaction after appends to two tables")) {
        txn.asCatalog().loadTable(other).newFastAppend().appendFile(stored(file(4))).commit();
      }
      inTxn.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1).commit();
      txn.commitTransaction();
    }
    assertThat(io.newInputFile(staged.location()).exists()).as("the staged snapshot's file")
        .isFalse();
    assertThat(catalog.loadTable(id).newScan().planFiles()).as("the table's files").isNotEmpty();
  }

  /**
   * A catalog transaction that lands forgets the manifests its producers wrote that it pooled, as a
   * table's own commit does (MD5). Held on, one that another writer wrote to its file next (a
   * commit that moved the table to a metadata file, MD7) is taken for one not written yet: a purge
   * deletes it from the producers' buffers and leaves its file.
   */
  @Test
  void aTransactionsManifestsAreNotHeldOnceItLands() throws IOException {
    LogCatalog catalog = catalog(Map.of());
    table(catalog, Map.of());
    org.apache.iceberg.catalog.CatalogTransaction txn = catalog.createTransaction(
        org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT);
    txn.asCatalog().loadTable(id).newFastAppend().appendFile(file(0)).commit();
    txn.commitTransaction();
    assertThat(manifestFiles()).as("the transaction's manifest, pooled").isEmpty();

    // before the catalog loads the table again, a pointer catalog's commit writes the table's
    // manifests to their files
    LogCatalog pointers = LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", Map.of());
    pointers.loadTable(id).newFastAppend().appendFile(file(1)).commit();
    List<String> written = manifestFiles();
    assertThat(written).as("the transaction's manifest and the pointer commit's").hasSize(2);

    assertThat(catalog.dropTable(id, true)).isTrue();
    assertThat(written).as("the purged table's manifests")
        .noneMatch(path -> io.newInputFile(path).exists());
  }

  /**
   * A table's commit that lands forgets the manifests its producers wrote that it inlined, even
   * where the replica it landed in has the table in a metadata file already: another writer's
   * commit, landing just after it, moved the table there and wrote them to their files (MD7), so
   * the table's pool, which its load serves and forgets them by, no longer names them. Held on, a
   * purge deletes them from the producers' buffers and leaves their files.
   */
  @Test
  void aCommitsManifestsAreNotHeldOnceItLandsWhereAnotherWriterMovedTheTable()
      throws IOException {
    Map<String, String> content = Map.of(LogCatalog.INLINE_MANIFEST_CONTENT, "true");
    LogCatalog catalog = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", content);
    Table table = table(catalog, Map.of());
    table.newFastAppend().appendFile(file(0)).commit();
    LogCatalog pointers = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of());
    InMemorySharedLog log = LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-c");
    boolean[] armed = {false};
    log.intercept(new InMemorySharedLog.Interceptor() {
      @Override
      public void afterLanding(InMemorySharedLog.Request request) {
        if (armed[0] && request == InMemorySharedLog.Request.APPEND) {
          armed[0] = false;
          // lands before the commit reads through its record
          pointers.loadTable(id).updateProperties().set("k", "v").commit();
        }
      }
    });

    armed[0] = true;
    table.newFastAppend().appendFile(file(1)).commit();
    assertThat(armed[0]).as("the pointer writer's commit ran").isFalse();
    log.intercept(new InMemorySharedLog.Interceptor() {});
    CatalogState state = catalog.log().read().state();
    assertThat(state.isInlineTable(id)).as("moved to a metadata file").isFalse();
    List<String> written = manifestFiles();
    assertThat(written).as("both appends' manifests, written by the pointer writer").hasSize(2);

    assertThat(catalog.dropTable(id, true)).isTrue();
    assertThat(written).as("the purged table's manifests")
        .noneMatch(path -> io.newInputFile(path).exists());
  }

  /**
   * A table's commit whose outcome is unknown forgets the manifests it inlined too: Iceberg neither
   * retries it nor cleans up after it, so nothing else would. Its record landed here, and another
   * writer's commit moved the table to a metadata file, writing them to their files (MD7); held
   * on, a purge would delete them from the producers' buffers and leave their files.
   */
  @Test
  void aCommitsManifestsAreNotHeldOnceItsOutcomeIsUnknown() throws IOException {
    Map<String, String> content = Map.of(LogCatalog.INLINE_MANIFEST_CONTENT, "true");
    LogCatalog catalog = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", content);
    Table table = table(catalog, Map.of());
    table.newFastAppend().appendFile(file(0)).commit();
    InMemorySharedLog log = LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-c");
    boolean[] lose = {true};
    boolean[] unreadable = {false};
    log.intercept(new InMemorySharedLog.Interceptor() {
      @Override
      public InMemorySharedLog.WriteFault beforeWrite(
          InMemorySharedLog.Request request, byte[] payload) {
        if (lose[0] && request == InMemorySharedLog.Request.APPEND) {
          lose[0] = false;
          unreadable[0] = true;
          return InMemorySharedLog.WriteFault.LOST_REPLY;
        }
        return InMemorySharedLog.WriteFault.NONE;
      }

      @Override
      public InMemorySharedLog.ReadShape beforeRead(InMemorySharedLog.Request request) {
        // the log cannot be read to settle whether the record landed
        return unreadable[0]
            ? InMemorySharedLog.ReadShape.FAIL
            : InMemorySharedLog.ReadShape.NORMAL;
      }
    });

    AppendFiles append = table.newFastAppend().appendFile(file(1));
    assertThatThrownBy(append::commit).isInstanceOf(CommitStateUnknownException.class);
    log.intercept(new InMemorySharedLog.Interceptor() {});
    LogCatalog pointers = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of());
    pointers.loadTable(id).updateProperties().set("k", "v").commit();
    List<String> written = manifestFiles();
    assertThat(written).as("both appends' manifests, written by the pointer writer").hasSize(2);

    assertThat(catalog.dropTable(id, true)).isTrue();
    assertThat(written).as("the purged table's manifests")
        .noneMatch(path -> io.newInputFile(path).exists());
  }

  /**
   * A drop with purge of a paged table, whose writer deletes the table's pages as it compacts after
   * the drop, deletes the files only its sealed snapshots' manifests reach: the purge reads them
   * after the drop, with their pages gone from the store and from a catalog that keeps few.
   */
  @Test
  void aPurgeReadsTheSealedManifestsAfterItsCompactionDeletedTheirPages() throws IOException {
    LogCatalog catalog = compactingAfterEachCommit();
    // the merge takes the manifest that deletes the file out of the current list, so only the
    // oldest snapshot's manifest names it live
    Table table = table(catalog, Map.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    DataFile removed = stored(file(0));
    table.newAppend().appendFile(removed).commit();
    table.newDelete().deleteFile(removed).commit();
    List<String> data = new ArrayList<>(List.of(removed.location()));
    for (int i = 1; i <= 3; i++) {
      DataFile file = stored(file(i));
      data.add(file.location());
      table.newAppend().appendFile(file).commit();
    }
    CatalogState state = catalog.log().read().state();
    int tblId = state.tableId(id);
    List<String> pages = new ArrayList<>();
    state.sealedBlocks(tblId).values().forEach(block -> pages.add(block.pageName(tblId)));
    assertThat(pages).hasSize(3);
    assertThat(catalog.log().pages().list()).as("stored").containsAll(pages);
    assertThat(manifestFiles()).isEmpty();

    assertThat(catalog.dropTable(id, true)).isTrue();

    assertThat(catalog.log().pages().list()).as("the table's pages")
        .doesNotContainAnyElementsOf(pages);
    assertThat(data).as("the table's files").noneMatch(path -> io.newInputFile(path).exists());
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

  /**
   * A reader on one thread reads the held manifests of the version it holds while the table reloads
   * on another, as Spark's threads share a catalog's cached table: by a commit through it
   * ({@code own}), or by a refresh after another catalog's commit ({@code other}). Each load served
   * no pool until it had made the new version current (Bug 160 (reload stopped serving pool)), so a
   * scan's manifest reads went to the store, which has no file of them. A second reader reads the
   * manifests each version adds as soon as it is current: its pool must be served before, since no
   * manifest of another catalog's commit is in this catalog's producers' buffers.
   */
  @ParameterizedTest
  @ValueSource(strings = {"own", "other"})
  void aReaderOnAnotherThreadReadsHeldManifestsAsTheTableReloads(String committer)
      throws Exception {
    LogCatalog catalog = catalog(Map.of());
    Table table = table(catalog, Map.of());
    table.newAppend().appendFile(stored(file(0))).commit();
    Table writing =
        committer.equals("own") ? table : catalog(Map.of()).loadTable(id);
    java.util.concurrent.atomic.AtomicBoolean done =
        new java.util.concurrent.atomic.AtomicBoolean();
    java.util.concurrent.atomic.AtomicInteger scans =
        new java.util.concurrent.atomic.AtomicInteger();
    java.util.concurrent.atomic.AtomicInteger added =
        new java.util.concurrent.atomic.AtomicInteger();
    java.util.concurrent.ExecutorService reader =
        java.util.concurrent.Executors.newFixedThreadPool(2);
    java.util.concurrent.Future<?> scanning =
        reader.submit(
            () -> {
              while (!done.get()) {
                assertThat(scanned(table)).isNotEmpty();
                scans.incrementAndGet();
              }
              return null;
            });
    org.apache.iceberg.TableOperations ops = ((HasTableOperations) table).operations();
    java.util.concurrent.Future<?> following =
        reader.submit(
            () -> {
              long seen = -1;
              while (!done.get()) {
                Snapshot current = ops.current().currentSnapshot();
                if (current.snapshotId() != seen) {
                  seen = current.snapshotId();
                  for (ManifestFile manifest : current.allManifests(ops.io())) {
                    if (manifest.snapshotId() == seen) {
                      assertThat(bytes(ops.io().newInputFile(manifest.path()))).isNotEmpty();
                      added.incrementAndGet();
                    }
                  }
                }
              }
              return null;
            });
    int commits = 0;
    try {
      while (commits < 60 && !scanning.isDone() && !following.isDone()) {
        writing.newAppend().appendFile(stored(file(1 + commits))).commit();
        if (writing != table) {
          table.refresh();
        }
        commits += 1;
      }
    } finally {
      done.set(true);
      reader.shutdown();
    }
    scanning.get();
    following.get();
    assertThat(commits).isEqualTo(60);
    assertThat(scans.get()).as("scans as the table reloaded").isGreaterThan(20);
    assertThat(added.get()).as("manifests read as their versions came").isGreaterThan(20);
    assertThat(manifestFiles()).as("every manifest held").isEmpty();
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
