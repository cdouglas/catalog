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

import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.InlineSnapshot;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@link LogCatalog.InlineSnapshots}: a load of an inline-ML table reuses the InlineSnapshots an
 * earlier load made for the snapshots whose lists did not change, and reads what a fresh catalog's
 * load of the same log reads, also after a pool entry was replaced (by an equal copy: a record that
 * sends again a manifest the pool holds; a commit that would change one writes a metadata file,
 * LogCatalog.restatesAManifest) and after a compaction (a decoded state shares no list with the
 * last). Its catalogs keep what they make without bound (docs/CLIENT_MEMORY.md), as this is what
 * they keep.
 */
class TestInlineSnapshotReuse {
  private static final String UNBOUNDED = LogCatalogProperties.DECODED_BUDGET;
  private static final TableIdentifier TABLE = TableIdentifier.of("ns", "t");
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "cat", Types.IntegerType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("cat").build();

  private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
  private int files = 0;

  private LogCatalog catalog(LocalCatalogMode mode) {
    return mode.catalog(io, "mem:///wh", "reuse", Map.of(UNBOUNDED, "-1"));
  }

  private void append(Table table) {
    table.newFastAppend()
        .appendFile(DataFiles.builder(SPEC)
            .withPath("mem:///data/f" + files + ".parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartitionPath("cat=" + (files++ % 4))
            .build())
        .commit();
  }

  private static TableMetadata current(Table table) {
    return ((HasTableOperations) table).operations().current();
  }

  /** What {@code catalog} loads of the table is what a fresh catalog on the same log loads. */
  private void readsAsAFreshCatalog(LogCatalog catalog, LocalCatalogMode mode) {
    assertThat(TableViews.physical(catalog.loadTable(TABLE), true))
        .isEqualTo(TableViews.physical(catalog(mode).loadTable(TABLE), true));
  }

  @Test
  void aLoadReusesTheSnapshotsAnEarlierLoadMade() {
    LogCatalog catalog = catalog(LocalCatalogMode.APPEND_ML);
    catalog.createNamespace(Namespace.of("ns"));
    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    for (int i = 0; i < 5; i++) {
      append(table);
    }
    TableMetadata first = current(catalog.loadTable(TABLE));
    append(table);
    TableMetadata second = current(catalog.loadTable(TABLE));

    assertThat(second.snapshots()).hasSize(first.snapshots().size() + 1);
    for (Snapshot made : first.snapshots()) {
      assertThat(made).isInstanceOf(InlineSnapshot.class);
      assertThat(second.snapshot(made.snapshotId())).isSameAs(made);
    }
    assertThat(second.currentSnapshot()).isInstanceOf(InlineSnapshot.class);
    assertThat(first.snapshot(second.currentSnapshot().snapshotId())).isNull();
    readsAsAFreshCatalog(catalog, LocalCatalogMode.APPEND_ML);
  }

  /**
   * The table {@code TABLE}, created by {@code writer} with a few appends, its history loaded by
   * {@code reader} (paged in blocks of 1, so that the reader keeps its pages too); returns its id.
   */
  private int loadedHistory(LogCatalog writer, LogCatalog reader) {
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    for (int i = 0; i < 5; i++) {
      append(table);
    }
    try {
      writer.log().compact(); // puts the pages
    } catch (UnsupportedOperationException e) {
      // a log that replaces itself compacted at each commit
    }
    Table read = reader.loadTable(TABLE);
    read.snapshots().forEach(snapshot -> snapshot.allManifests(read.io()));
    CatalogState state = reader.log().read().state();
    int tblId = state.tableId(TABLE);
    assertThat(state.sealedBlocks(tblId)).as("sealed").isNotEmpty();
    assertThat(reader.inlineSnapshots().holdsAnythingOf(tblId)).isTrue();
    return tblId;
  }

  private LogCatalog paged() {
    return LocalCatalogMode.APPEND_ML.catalog(io, "mem:///wh", "reuse", Map.of(
        LogCatalogProperties.SNAPSHOT_BLOCK, "1", LogCatalogProperties.SNAPSHOT_WINDOW, "1",
        UNBOUNDED, "-1"));
  }

  /** A drop of a table releases the snapshots its catalog made of it, and its pages (Bug 159). */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aDropReleasesWhatTheCatalogKeptOfTheTable(boolean purge) {
    LogCatalog catalog = paged();
    int tblId = loadedHistory(catalog, catalog);

    assertThat(catalog.dropTable(TABLE, purge)).isTrue();

    assertThat(catalog.inlineSnapshots().holdsAnythingOf(tblId)).isFalse();
  }

  /** As {@link #aDropReleasesWhatTheCatalogKeptOfTheTable}, for a catalog transaction's drop. */
  @Test
  void aTransactionsDropReleasesWhatTheCatalogKeptOfTheTable() {
    LogCatalog catalog = paged();
    int tblId = loadedHistory(catalog, catalog);

    CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
    txn.asCatalog().dropTable(TABLE, true);
    txn.commitTransaction();

    assertThat(catalog.inlineSnapshots().holdsAnythingOf(tblId)).isFalse();
  }

  /**
   * A table another writer drops, or moves out of inline storage, leaves nothing in a catalog
   * that loaded it once that catalog loads anything from a read in which it is gone (Bug 159).
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aTableGoneByAnotherWritersCommitLeavesNothingOnTheNextLoad(boolean dropped) {
    LogCatalog writer = LocalCatalogMode.APPEND_ML.catalog(io, "mem:///wh", "reuse", Map.of(
        LogCatalogProperties.SNAPSHOT_BLOCK, "1", LogCatalogProperties.SNAPSHOT_WINDOW, "1",
        LogCatalog.INLINE_MAX_UPDATE_SIZE, "4096", UNBOUNDED, "-1"));
    LogCatalog reader = paged();
    int tblId = loadedHistory(writer, reader);
    writer.createTable(TableIdentifier.of("ns", "other"), SCHEMA);

    if (dropped) {
      assertThat(writer.dropTable(TABLE, false)).isTrue();
    } else {
      // an update past the inline update size moves the table to a metadata file: random letters,
      // which compress little
      java.util.Random random = new java.util.Random(1);
      StringBuilder big = new StringBuilder();
      for (int i = 0; i < 16384; i++) {
        big.append((char) ('a' + random.nextInt(26)));
      }
      writer.loadTable(TABLE).updateProperties().set("big", big.toString()).commit();
      CatalogState state = writer.log().read().state();
      assertThat(state.isInlineTable(tblId)).as("inline").isFalse();
    }
    reader.loadTable(TableIdentifier.of("ns", "other"));

    assertThat(reader.inlineSnapshots().holdsAnythingOf(tblId)).isFalse();
  }

  /**
   * A lazy load ({@code fileio.catalog.load.lazy}, the default) makes a snapshot's list only when
   * its manifests are asked for, and reads as a load that makes them all.
   */
  @Test
  void aLazyLoadMakesAListOnlyWhenAskedFor() {
    LogCatalog catalog = catalog(LocalCatalogMode.APPEND_ML);
    catalog.createNamespace(Namespace.of("ns"));
    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    for (int i = 0; i < 4; i++) {
      append(table);
    }
    Table loaded = catalog(LocalCatalogMode.APPEND_ML).loadTable(TABLE);
    Snapshot oldest = current(loaded).snapshots().get(0);
    assertThat(oldest).isInstanceOf(InlineSnapshot.class);
    assertThat(oldest.toString()).contains("not yet made");
    assertThat(oldest.allManifests(loaded.io())).hasSize(1);
    assertThat(oldest.toString()).doesNotContain("not yet made");

    LogCatalog eager =
        LocalCatalogMode.APPEND_ML.catalog(
            io, "mem:///wh", "reuse", Map.of(LogCatalog.LOAD_LAZY, "false", UNBOUNDED, "-1"));
    Snapshot made = current(eager.loadTable(TABLE)).snapshots().get(0);
    assertThat(made.toString()).doesNotContain("not yet made");
    assertThat(TableViews.physical(eager.loadTable(TABLE), true))
        .isEqualTo(TableViews.physical(catalog(LocalCatalogMode.APPEND_ML).loadTable(TABLE), true));
  }

  /**
   * A lazy load holds the snapshots its refs target until something asks for another, and then
   * every one, as a whole load holds them; the supplier serializes what it made.
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_TM", "APPEND_ML"})
  void aLazyLoadHoldsItsRefsTargetsUntilAskedForMore(LocalCatalogMode mode) throws Exception {
    LogCatalog catalog = catalog(mode);
    catalog.createNamespace(Namespace.of("ns"));
    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    for (int i = 0; i < 5; i++) {
      append(table);
    }
    long tagged = current(table).snapshots().get(1).snapshotId();
    table.manageSnapshots().createTag("t", tagged).commit();

    TableMetadata lazy = current(catalog(mode).loadTable(TABLE));
    assertThat(lazy)
        .extracting("snapshots")
        .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.list(Snapshot.class))
        .extracting(Snapshot::snapshotId)
        .containsExactly(tagged, lazy.currentSnapshot().snapshotId());

    // The supplier (TableMetadata itself does not serialize): a copy holds what it made
    Object unserializable = new Object();
    LogCatalog.LazySnapshots supplier = new LogCatalog.LazySnapshots(() -> {
      assertThat(unserializable).isNotNull();
      return List.of(lazy.currentSnapshot());
    });
    java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
    try (java.io.ObjectOutputStream out = new java.io.ObjectOutputStream(bytes)) {
      out.writeObject(supplier);
    }
    Object copy;
    try (java.io.ObjectInputStream in = new java.io.ObjectInputStream(
        new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
      copy = in.readObject();
    }
    assertThat(((LogCatalog.LazySnapshots) copy).get())
        .extracting(Snapshot::snapshotId)
        .containsExactly(lazy.currentSnapshot().snapshotId());

    TableMetadata whole = current(LocalCatalogMode.valueOf(mode.name())
        .catalog(io, "mem:///wh", "reuse", Map.of(LogCatalog.LOAD_LAZY, "false", UNBOUNDED, "-1"))
        .loadTable(TABLE));
    assertThat(lazy.snapshots()).hasSize(5);
    assertThat(org.apache.iceberg.TableMetadataParser.toJson(lazy))
        .isEqualTo(org.apache.iceberg.TableMetadataParser.toJson(whole));
  }

  /**
   * A snapshot a lazy load made, whose list it has not made yet, still makes it of the pool of the
   * state it was loaded from once a later load leaves it behind: here a delete of every row
   * rewrites its manifests and it is expired, so the newest pool lacks them. The catalog's later loads look only at the
   * lists that changed (PersistentMap.diff) and make a kept snapshot's list of the newest pool,
   * which resolves every list that state holds alike; one they drop takes its pool along.
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "CAS_ML", "MEMLOG_ML"})
  void aSnapshotLeftBeforeItsListWasMadeMakesItOfItsOwnPool(LocalCatalogMode mode) {
    LogCatalog writer = catalog(mode);
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    for (int i = 0; i < 3; i++) {
      append(table);
    }
    LogCatalog catalog = catalog(mode);
    Table old = catalog.loadTable(TABLE);
    Snapshot held = old.currentSnapshot();
    assertThat(held.toString()).contains("not yet made");
    List<String> manifests = new java.util.ArrayList<>();
    table.currentSnapshot().allManifests(table.io())
        .forEach(manifest -> manifests.add(manifest.path()));
    assertThat(manifests).hasSize(3);

    table.newDelete().deleteFromRowFilter(org.apache.iceberg.expressions.Expressions.alwaysTrue())
        .commit();
    append(table);
    long newest = table.currentSnapshot().snapshotId();
    org.apache.iceberg.ExpireSnapshots expiry = table.expireSnapshots().cleanExpiredFiles(false);
    for (Snapshot snapshot : table.snapshots()) {
      if (snapshot.snapshotId() != newest) {
        expiry.expireSnapshotId(snapshot.snapshotId());
      }
    }
    expiry.commit();
    assertThat(catalog.loadTable(TABLE).snapshots()).extracting(Snapshot::snapshotId)
        .containsExactly(newest);

    assertThat(held.toString()).as("its list not made yet").contains("not yet made");
    assertThat(held.allManifests(old.io())).extracting(org.apache.iceberg.ManifestFile::path)
        .containsExactlyElementsOf(manifests);
    readsAsAFreshCatalog(catalog, mode);
  }

  @Test
  void aPathAddedAgainKeepsItsEntryAndTheListsMadeFromIt() {
    LogCatalog catalog = catalog(LocalCatalogMode.APPEND_ML);
    catalog.createNamespace(Namespace.of("ns"));
    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    for (int i = 0; i < 4; i++) {
      append(table);
    }
    CatalogState state = catalog.log().read().state();
    int tblId = state.tableId(TABLE);
    java.util.List<Snapshot> parsed = current(catalog.loadTable(TABLE)).snapshots();
    LogCatalog.InlineSnapshots made = new LogCatalog.InlineSnapshots();
    java.util.List<Snapshot> first = made.wrap(state, tblId, parsed, true);
    java.util.List<Snapshot> again = made.wrap(state, tblId, parsed, true);
    for (int i = 0; i < first.size(); i++) {
      assertThat(again.get(i)).isSameAs(first.get(i));
    }

    // An equal entry for a path the pool holds keeps the pool's entry, so every list made from it
    // still holds: a pooled path's entry never changes
    ManifestFile entry = state.manifestPool(tblId).values().iterator().next();
    CatalogState readded =
        state.toBuilder()
            .addManifestToPool(tblId, org.apache.iceberg.GenericManifestFile.copyOf(entry).build())
            .build();
    assertThat(readded.manifestPool(tblId).get(entry.path())).isSameAs(entry);
    java.util.List<Snapshot> kept = made.wrap(readded, tblId, parsed, true);
    for (int i = 0; i < first.size(); i++) {
      assertThat(kept.get(i)).isSameAs(first.get(i));
    }

    // Another entry for the path would change every list naming it: replay does not apply a record
    // that sends one (TestPooledManifests), and under the replay check reaching the pool is a bug
    ManifestFile other =
        org.apache.iceberg.GenericManifestFile.copyOf(entry)
            .withSnapshotId(entry.snapshotId() + 1)
            .build();
    assertThat(state.toBuilder().restatesPooledManifest(tblId, entry.path(), () -> other))
        .isTrue();
    assertThat(state.toBuilder().restatesPooledManifest(tblId, entry.path(), () -> entry))
        .isFalse();
    assertThatThrownBy(() -> state.toBuilder().addManifestToPool(tblId, other))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("restates pooled manifest " + entry.path());
  }

  /**
   * Two wraps of one state's lists hold the same snapshots, however many copies of pool entries
   * earlier states left: a writer that decodes each checkpoint anew (no memo) reads every pooled
   * path with a new entry, and the copies of the entries before pile up to a bound. Past it, a
   * wrap dropped every snapshot the table had made, so the second of two wraps of one state, right
   * after the first made its snapshots, made them again: a commit's adoption and the load the
   * replay check holds it to, which found them other snapshots (Bug 192 (cache bound dropped
   * adoption)). The copies stay bounded.
   */
  @Test
  void twoWrapsOfOneStateHoldTheSameSnapshotsWhateverEarlierPoolsLeft() {
    LogCatalog catalog = catalog(LocalCatalogMode.APPEND_ML);
    catalog.createNamespace(Namespace.of("ns"));
    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    for (int i = 0; i < 4; i++) {
      append(table);
    }
    CatalogState state = catalog.log().read().state();
    int tblId = state.tableId(TABLE);
    List<Snapshot> parsed = current(catalog.loadTable(TABLE)).snapshots();
    Map<Long, List<String>> lists = state.snapshotManifests(tblId);
    Map<String, ManifestFile> pool = state.manifestPool(tblId);
    int bound = 2 * pool.size() + 64;
    LogCatalog.InlineSnapshots made = new LogCatalog.InlineSnapshots();
    // Enough reads to pass the bound twice over, each making every list of new entries
    for (int read = 0; read < 2 * bound; read++) {
      Map<Long, List<String>> decodedLists = new java.util.HashMap<>();
      lists.forEach((id, paths) -> decodedLists.put(id, new java.util.ArrayList<>(paths)));
      Map<String, ManifestFile> decodedPool = new java.util.HashMap<>();
      pool.forEach((path, entry) ->
          decodedPool.put(path, org.apache.iceberg.GenericManifestFile.copyOf(entry).build()));
      List<Snapshot> first = made.wrap(tblId, decodedLists, decodedPool, parsed, false, false);
      List<Snapshot> again = made.wrap(tblId, decodedLists, decodedPool, parsed, false, false);
      for (int i = 0; i < first.size(); i++) {
        assertThat(again.get(i)).as("read %s, snapshot %s", read, i).isSameAs(first.get(i));
      }
      assertThat(made.copiesHeld(tblId)).isLessThanOrEqualTo(bound + pool.size());
    }
  }

  @ParameterizedTest
  @EnumSource(value = LocalCatalogMode.class, names = {"APPEND_ML", "CAS_ML", "COMPACT_ML"})
  void everyLoadReadsAsAFreshCatalogsLoad(LocalCatalogMode mode) {
    LogCatalog catalog = catalog(mode);
    catalog.createNamespace(Namespace.of("ns"));
    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    for (int i = 0; i < 8; i++) {
      append(table);
      if (i == 3) {
        table.expireSnapshots().retainLast(2).expireOlderThan(System.currentTimeMillis() + 1)
            .cleanExpiredFiles(false).commit();
      }
      if (i == 5) {
        table.newRewrite()
            .validateFromSnapshot(table.currentSnapshot().snapshotId())
            .rewriteFiles(
                java.util.Set.of(table.currentSnapshot().addedDataFiles(table.io()).iterator().next()),
                java.util.Set.of(DataFiles.builder(SPEC)
                    .withPath("mem:///data/r" + i + ".parquet")
                    .withFileSizeInBytes(10)
                    .withRecordCount(1)
                    .withPartitionPath("cat=" + ((files - 1) % 4))
                    .build()))
            .commit();
      }
      readsAsAFreshCatalog(catalog, mode);
    }
  }
}
