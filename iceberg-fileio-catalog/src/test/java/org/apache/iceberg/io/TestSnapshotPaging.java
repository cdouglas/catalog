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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.InlineTableMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.types.Types;
import org.intentlog.Replica;
import org.intentlog.memory.InMemorySharedLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** A catalog that pages its inline tables' old snapshots (docs/SNAPSHOT_PAGING.md). */
class TestSnapshotPaging {
  private static final String WAREHOUSE = "mem:///wh";
  private static final TableIdentifier TABLE = TableIdentifier.of("ns", "t");
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "cat", Types.IntegerType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("cat").build();

  private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

  private LogCatalog catalog(Map<String, String> properties) {
    return LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "paging", properties);
  }

  private static Map<String, String> paging(int block, int window) {
    return Map.of(
        LogCatalogProperties.SNAPSHOT_BLOCK, String.valueOf(block),
        LogCatalogProperties.SNAPSHOT_WINDOW, String.valueOf(window));
  }

  /**
   * The catalog's first record fixes its paging, as it does its conflict encoding: a catalog that
   * opens the log later uses the log's, whatever it is configured with, and a checkpoint keeps it.
   */
  @Test
  void theFirstRecordFixesThePaging() {
    LogCatalog first = catalog(paging(4, 8));
    CatalogState state = first.log().read().state();
    assertThat(state.snapshotBlock()).isEqualTo(4);
    assertThat(state.snapshotWindow()).isEqualTo(8);

    LogCatalog second = catalog(paging(256, 1024));
    assertThat(second.log().read().state().snapshotBlock()).isEqualTo(4);

    byte[] checkpoint = CatalogStateMachine.INSTANCE.encodeCheckpoint(state);
    CatalogState decoded = CatalogStateMachine.INSTANCE.decodeCheckpoint(checkpoint).build();
    assertThat(decoded.snapshotBlock()).isEqualTo(4);
    assertThat(decoded.snapshotWindow()).isEqualTo(8);
  }

  /** A catalog that pages nothing records nothing, and a later record cannot set its paging. */
  @Test
  void pagingIsSetOnlyOnANewCatalog() {
    LogCatalog unpaged = catalog(Map.of(LogCatalogProperties.SNAPSHOT_BLOCK, "0"));
    assertThat(unpaged.log().read().state().snapshotBlock()).isZero();
    unpaged.createNamespace(Namespace.of("ns"));
    unpaged.createTable(TABLE, SCHEMA);
    CatalogState.Builder builder = unpaged.log().read().state().toBuilder();
    assertThat(new ProtoCodec.SetSnapshotPagingAction(4, 8).verify(builder)).isFalse();

    CatalogState.Builder paged = CatalogState.builder().setSnapshotPaging(4, 8);
    assertThat(new ProtoCodec.SetSnapshotPagingAction(4, 8).verify(paged)).isFalse();
    // no writer sends a block of 0: it fails the read
    assertThatThrownBy(
            () -> new ProtoCodec.SetSnapshotPagingAction(0, 8).verify(CatalogState.builder()))
        .isInstanceOf(ProtoCodec.UndefinedValueException.class);
    assertThat(new ProtoCodec.SetSnapshotPagingAction(4, 8).verify(CatalogState.builder()))
        .isTrue();
  }

  private static TableMetadata current(Table table) {
    return ((HasTableOperations) table).operations().current();
  }

  private static void append(Table table, int i) {
    table.newFastAppend()
        .appendFile(DataFiles.builder(SPEC)
            .withPath("mem:///data/f" + i + ".parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartitionPath("cat=" + (i % 4))
            .build())
        .commit();
  }

  /**
   * At B = 4 and W = 8, a table of 40 fast appends keeps its newest snapshots inline and the rest
   * in sealed blocks; a fresh catalog's load, lazy or not, reads every snapshot, in order, with its
   * list, from the pages a compaction stored or, before one, from the pages its replay sealed.
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "COMPACT_ML", "CAS_TM", "COMPACT_TM", "MEMLOG_ML"})
  void sealedSnapshotsLoadFromTheirPages(LocalCatalogMode mode) throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "sealing", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    CatalogState state = writer.log().read().state();
    int tblId = state.tableId(TABLE);
    assertThat(state.sealedBlocks(tblId)).isNotEmpty();
    assertThat(state.inlineTable(tblId).fields().snapshots.size()).isLessThan(16);
    if (mode != LocalCatalogMode.APPEND_ML && mode != LocalCatalogMode.MEMLOG_ML) {
      // The root the catalog file holds names sealed blocks, and its compactor stored their pages
      // before writing it
      CatalogState root =
          CatalogTestSupport.decodeCheckpoint(io.bytes(WAREHOUSE + "/catalog-sealing")).build();
      assertThat(root.sealedBlocks(tblId)).isNotEmpty();
      List<String> stored = writer.log().pages().list();
      for (SnapshotPages.SealedBlock block : root.sealedBlocks(tblId).values()) {
        assertThat(stored).contains(block.pageName(tblId));
      }
    }

    for (String lazy : List.of("true", "false")) {
      Map<String, String> properties = new HashMap<>(paging(4, 8));
      properties.put(LogCatalog.LOAD_LAZY, lazy);
      Table loaded = mode.catalog(io, WAREHOUSE, "sealing", properties).loadTable(TABLE);
      TableMetadata metadata = current(loaded);
      assertThat(metadata.snapshots()).extracting(Snapshot::snapshotId)
          .as("lazy=%s", lazy)
          .containsExactlyElementsOf(ids);
      for (int i = 0; i < ids.size(); i++) {
        Snapshot snapshot = metadata.snapshot(ids.get(i));
        assertThat(snapshot.allManifests(loaded.io()))
            .extracting(ManifestFile::path)
            .containsExactlyElementsOf(
                table.snapshot(ids.get(i)).allManifests(table.io()).stream()
                    .map(ManifestFile::path)
                    .collect(Collectors.toList()));
      }
      try (CloseableIterable<FileScanTask> tasks = loaded.newScan().planFiles()) {
        assertThat(Iterables.size(tasks)).isEqualTo(40);
      }
      // Time travel to a sealed snapshot
      try (CloseableIterable<FileScanTask> tasks =
          loaded.newScan().useSnapshot(ids.get(2)).planFiles()) {
        assertThat(Iterables.size(tasks)).isEqualTo(3);
      }
    }
  }

  private static org.apache.iceberg.DataFile file(int i) {
    return DataFiles.builder(SPEC)
        .withPath("mem:///data/f" + i + ".parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .withPartitionPath("cat=" + (i % 4))
        .build();
  }

  /**
   * A commit to a lazily loaded table makes no snapshot it does not add: neither the metadata it
   * was staged on nor the metadata it adopts calls its snapshots supplier, which would read every
   * sealed block's page (SNAPSHOT_PAGING.md, "Sizes": every merge append made the whole history,
   * and each client kept it). Merge and fast appends, an append to a branch, and a staged append,
   * whose producer then looks for its snapshot, which no ref targets, in the version it adopted. A
   * transaction is Iceberg's to make whole ({@code BaseTransaction} notes the snapshots it started
   * with, to clean up after a failure), so a branch's creation and transactions of two appends (on
   * the branch, where the second's parent is the first, which the base lacks, and on main) are
   * checked only for what they commit: a fresh catalog reads every snapshot each commit added, and
   * every file.
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "COMPACT_ML", "CAS_ML", "CAS_TM", "MEMLOG_ML"})
  void aCommitMakesNoSnapshotItDoesNotAdd(LocalCatalogMode mode) throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "commit", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    CatalogState state = writer.log().read().state();
    assertThat(state.sealedBlocks(state.tableId(TABLE))).isNotEmpty();

    Table loaded = mode.catalog(io, WAREHOUSE, "commit", paging(4, 8)).loadTable(TABLE);
    List<Runnable> commits = List.of(
        () -> loaded.newAppend().appendFile(file(100)).commit(),
        () -> loaded.newFastAppend().appendFile(file(101)).commit(),
        () -> loaded.manageSnapshots()
            .createBranch("b", loaded.currentSnapshot().snapshotId())
            .commit(),
        () -> loaded.newAppend().appendFile(file(102)).toBranch("b").commit(),
        () -> loaded.newFastAppend().appendFile(file(103)).stageOnly().commit(),
        () -> {
          org.apache.iceberg.Transaction txn = loaded.newTransaction();
          txn.newFastAppend().appendFile(file(104)).toBranch("b").commit();
          txn.newAppend().appendFile(file(105)).toBranch("b").commit();
          txn.commitTransaction();
        },
        () -> {
          org.apache.iceberg.Transaction txn = loaded.newTransaction();
          txn.newFastAppend().appendFile(file(106)).commit();
          txn.newAppend().appendFile(file(107)).commit();
          txn.commitTransaction();
        });
    int[] adds = {1, 1, 0, 1, 1, 2, 2};
    boolean[] lazy = {true, true, false, true, true, false, false};
    boolean[] adoptedLazy = {true, true, false, true, false, false, false};
    int expected = ids.size();
    for (int i = 0; i < commits.size(); i++) {
      TableMetadata base = current(loaded);
      if (lazy[i]) {
        assertThat(InlineTableMetadata.snapshotsLoaded(base)).as("commit %s's base", i).isFalse();
      }
      commits.get(i).run();
      expected += adds[i];
      if (lazy[i]) {
        assertThat(InlineTableMetadata.snapshotsLoaded(base))
            .as("commit %s made its base's snapshots", i)
            .isFalse();
      }
      if (adoptedLazy[i]) {
        assertThat(InlineTableMetadata.snapshotsLoaded(current(loaded)))
            .as("commit %s made the snapshots of the version it adopted", i)
            .isFalse();
      }
    }

    Table fresh = mode.catalog(io, WAREHOUSE, "commit", paging(4, 8)).loadTable(TABLE);
    List<Snapshot> snapshots = current(fresh).snapshots();
    assertThat(snapshots).hasSize(expected);
    assertThat(snapshots.subList(0, ids.size())).extracting(Snapshot::snapshotId)
        .containsExactlyElementsOf(ids);
    assertThat(snapshots).extracting(Snapshot::snapshotId)
        .containsExactlyInAnyOrderElementsOf(current(loaded).snapshots().stream()
            .map(Snapshot::snapshotId).collect(Collectors.toList()));
    try (CloseableIterable<FileScanTask> tasks = fresh.newScan().planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(44); // 40, two appends, a transaction's two
    }
    try (CloseableIterable<FileScanTask> tasks = fresh.newScan().useRef("b").planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(45); // main's 42 when branched, and its three
    }
  }

  /**
   * A load that asks for no history reads no page (SNAPSHOT_PAGING.md, "Loads"), counted at the
   * store: reads of the catalog object's {@code .committed/} prefix, or a shared log's page gets.
   * A fresh catalog loads a table whose root names sealed blocks; its schema, properties, refs,
   * current snapshot and snapshot log, scans of main, of a branch and of a tag made on snapshots
   * that were sealed (a ref moved onto one brings it back inline), a refresh, and merge and fast
   * appends through it read none. A load that asks for the history reads the pages, each once: a
   * scan of a sealed snapshot by id, then every snapshot.
   */
  @ParameterizedTest
  @EnumSource(names = {"CAS_TM", "COMPACT_ML", "COMPACT_TM", "MEMLOG_ML", "AZLOG_ML"})
  void aLoadThatAsksForNoHistoryReadsNoPage(LocalCatalogMode mode) throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "reads", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    CatalogState sealing = writer.log().read().state();
    int tblId = sealing.tableId(TABLE);
    assertThat(sealing.sealedBlockOf(tblId, ids.get(5))).isNotNull();
    assertThat(sealing.sealedBlockOf(tblId, ids.get(9))).isNotNull();
    table.manageSnapshots().createBranch("b", ids.get(5)).createTag("t", ids.get(9)).commit();
    for (int i = 40; i < 44; i++) {
      append(table, i);
    }
    if (mode.sharedLog) {
      writer.log().compact();
    }
    // The newest root names sealed blocks: what a fresh load finds there is in pages
    Replica<CatalogState> read = writer.log().read();
    assertThat(read.state().sealedBlocks(tblId)).isNotEmpty();
    int sealed = read.state().sealedBlocks(tblId).size();

    List<String> pageReads = new ArrayList<>();
    countPageReads(mode, "reads", pageReads);
    Table loaded = mode.catalog(io, WAREHOUSE, "reads", paging(4, 8)).loadTable(TABLE);
    assertThat(loaded.schema().columns()).hasSize(2);
    assertThat(loaded.properties()).isNotNull();
    assertThat(loaded.refs()).containsKeys("main", "b", "t");
    assertThat(loaded.currentSnapshot().snapshotId()).isEqualTo(
        table.currentSnapshot().snapshotId());
    assertThat(loaded.history()).hasSize(44);
    try (CloseableIterable<FileScanTask> tasks = loaded.newScan().planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(44);
    }
    try (CloseableIterable<FileScanTask> tasks = loaded.newScan().useRef("b").planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(6);
    }
    try (CloseableIterable<FileScanTask> tasks = loaded.newScan().useRef("t").planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(10);
    }
    loaded.refresh();
    loaded.newAppend().appendFile(file(100)).commit();
    loaded.newFastAppend().appendFile(file(101)).commit();
    assertThat(pageReads).as("reads of pages by a load that asks for no history").isEmpty();

    Table history = mode.catalog(io, WAREHOUSE, "reads", paging(4, 8)).loadTable(TABLE);
    try (CloseableIterable<FileScanTask> tasks =
        history.newScan().useSnapshot(ids.get(2)).planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(3);
    }
    assertThat(history.snapshots()).hasSize(46);
    assertThat(pageReads).as("reads of pages by a load that asks for the history").isNotEmpty();
    assertThat(new java.util.HashSet<>(pageReads))
        .as("pages read, each once (a page's lookup and its GET are one read)")
        .hasSizeLessThanOrEqualTo(sealed);
    assertThat(pageReads).hasSizeLessThanOrEqualTo(2 * sealed);
  }

  /**
   * After a commit, Iceberg's producer looks its snapshot up in the table its operations hold
   * ({@code SnapshotProducer.commit}: {@code ops.current().snapshot(id)}). A lazy load holds only
   * its refs' targets, so where another writer's record follows the commit's own in the replica it
   * landed in (a read through the append reads on to the log's end), the commit's snapshot is no
   * ref's head there, and the lookup read every snapshot, the sealed pages included: one history
   * read a commit, which a catalog's decoded forms kept. The load of the table a commit landed in
   * holds the snapshots it added.
   */
  @ParameterizedTest
  @EnumSource(names = {"MEMLOG_TM", "MEMLOG_ML"})
  void aCommitThatAnotherWritersRecordFollowsReadsNoPage(LocalCatalogMode mode) {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "follow", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    for (int i = 0; i < 40; i++) {
      append(table, i);
    }
    writer.log().compact();
    int tblId = writer.log().read().state().tableId(TABLE);
    assertThat(writer.log().read().state().sealedBlocks(tblId)).isNotEmpty();
    LogCatalog other = mode.catalog(io, WAREHOUSE, "follow", paging(4, 8));
    Table follower = other.loadTable(TABLE);
    InMemorySharedLog log = LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-follow");
    boolean[] armed = {true};
    boolean[] following = {false};
    // the log's hooks run on the threads Iceberg reads manifests with too
    List<String> pageReads = Collections.synchronizedList(new ArrayList<>());
    log.intercept(new InMemorySharedLog.Interceptor() {
      @Override
      public void afterLanding(InMemorySharedLog.Request request) {
        if (armed[0] && request == InMemorySharedLog.Request.APPEND) {
          armed[0] = false;
          // lands before the commit reads through its record
          following[0] = true;
          follower.refresh();
          append(follower, 101);
          following[0] = false;
        }
      }

      @Override
      public InMemorySharedLog.PageFault beforePage(
          InMemorySharedLog.Request request, String page) {
        if (request == InMemorySharedLog.Request.GET_PAGE && !following[0]) {
          pageReads.add(page);
        }
        return InMemorySharedLog.PageFault.NONE;
      }
    });

    append(table, 100);
    log.intercept(new InMemorySharedLog.Interceptor() {});

    assertThat(armed[0]).as("the other writer's commit ran").isFalse();
    TableMetadata landed = current(table);
    Snapshot head = landed.currentSnapshot();
    assertThat(head.addedDataFiles(table.io())).extracting(f -> f.location())
        .as("main's head is the other writer's, which follows this commit's")
        .containsExactly("mem:///data/f101.parquet");
    Snapshot own = landed.snapshot(head.parentId());
    assertThat(own.addedDataFiles(table.io())).extracting(f -> f.location())
        .containsExactly("mem:///data/f100.parquet");
    assertThat(pageReads).as("pages the commit read to find its own snapshot").isEmpty();
  }

  /**
   * Adds to {@code reads} the name of each page the catalog {@code name} reads from now on: on
   * the catalog object's store, each read request (a lookup or a GET) under its {@code .committed/}
   * prefix; on a shared log, each page get.
   */
  private void countPageReads(LocalCatalogMode mode, String name, List<String> reads) {
    String location = WAREHOUSE + "/catalog-" + name;
    if (mode.sharedLog) {
      LocalCatalogMode.sharedLog(io, location).intercept(new InMemorySharedLog.Interceptor() {
        @Override
        public InMemorySharedLog.PageFault beforePage(
            InMemorySharedLog.Request request, String page) {
          if (request == InMemorySharedLog.Request.GET_PAGE) {
            synchronized (reads) {
              reads.add(page);
            }
          }
          return InMemorySharedLog.PageFault.NONE;
        }
      });
    } else {
      io.injectReadFaults(at -> {
        if (at.startsWith(location + ".committed/")) {
          synchronized (reads) {
            reads.add(at);
          }
        }
        return InMemoryAtomicFileIO.ReadFault.NONE;
      });
    }
  }

  /**
   * Bug 133 (bring-back parent read as gone): a transaction that moves a ref onto a sealed
   * snapshot and stages a snapshot on it brings the sealed one back with its proof, and the staged
   * snapshot, whose parent it is, takes its parent's extra summary entries. Replay's check that
   * a delta's references resolve read the table before the record's bring-back, so it found the
   * parent gone and refused the record ({@code unresolved: the parent whose summary entries its
   * snapshot takes is gone}), on its base and with nothing racing it: an unpaged catalog commits
   * the transaction. Found by the paged twin of the rebase oracle and the paged differential
   * (rounds p26-r0, p27-s).
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "COMPACT_ML", "CAS_TM", "MEMLOG_ML"})
  void aTransactionStagesOnTheSealedSnapshotItBringsBack(LocalCatalogMode mode) throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "back", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    CatalogState state = writer.log().read().state();
    int tblId = state.tableId(TABLE);
    long rolledBack = ids.get(5);
    long branched = ids.get(9);
    assertThat(state.sealedBlockOf(tblId, rolledBack)).isNotNull();
    assertThat(state.sealedBlockOf(tblId, branched)).isNotNull();

    // main rolled back onto a sealed snapshot, and a snapshot staged on main
    org.apache.iceberg.Transaction txn = table.newTransaction();
    txn.manageSnapshots().rollbackTo(rolledBack).commit();
    txn.newFastAppend().appendFile(file(100)).stageOnly().commit();
    txn.commitTransaction();
    // a branch created at a sealed snapshot, and a snapshot staged on it
    txn = table.newTransaction();
    txn.manageSnapshots().createBranch("b", branched).commit();
    txn.newFastAppend().appendFile(file(101)).toBranch("b").stageOnly().commit();
    txn.commitTransaction();

    Table fresh = mode.catalog(io, WAREHOUSE, "back", paging(4, 8)).loadTable(TABLE);
    assertThat(fresh.currentSnapshot().snapshotId()).isEqualTo(rolledBack);
    assertThat(fresh.refs().get("b").snapshotId()).isEqualTo(branched);
    List<Snapshot> staged = current(fresh).snapshots().stream()
        .filter(s -> !ids.contains(s.snapshotId())).toList();
    assertThat(staged).extracting(Snapshot::parentId)
        .containsExactlyInAnyOrder(rolledBack, branched);
    // Bug 135 (brought-back parent's list added twice): each staged snapshot's list is its
    // parent's and its own manifest, once each; its writer had built it on no parent list (the
    // parent was sealed), and replay built it on the list the record brought back
    for (Snapshot snapshot : staged) {
      List<String> parent = fresh.snapshot(snapshot.parentId()).allManifests(fresh.io()).stream()
          .map(ManifestFile::path).toList();
      List<String> list = snapshot.allManifests(fresh.io()).stream()
          .map(ManifestFile::path).toList();
      assertThat(list).doesNotHaveDuplicates().hasSize(parent.size() + 1).containsAll(parent);
    }
  }

  /**
   * Bug 138 (staged on brought-back file list): a sealed snapshot whose list is a file (the table's
   * history while a pointer writer's commit had evicted it, its lists written to files) comes back
   * with its leaf naming the file, so replay holds no inline list for it. A snapshot a transaction
   * stages on it after rolling main back onto it carries its whole list, as on any parent whose
   * list is a file. Its writer sent it as changes of the parent's list (Bug 135's rule, for a
   * parent whose list comes back inline), and replay applied them to no list: the staged snapshot
   * listed only its own manifest. Found on a v3 table, whose staged list gave the parent's
   * manifests first row ids (a full update); here, as a delta and as a full update (the
   * transaction also removes a branch, which no delta does).
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "COMPACT_ML", "CAS_TM", "MEMLOG_ML"})
  void aTransactionStagesOnASealedFileListItBringsBack(LocalCatalogMode mode) throws Exception {
    stageOnASealedFileList(mode, false);
  }

  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "COMPACT_ML", "CAS_TM", "MEMLOG_ML"})
  void aFullUpdateStagesOnASealedFileListItBringsBack(LocalCatalogMode mode) throws Exception {
    stageOnASealedFileList(mode, true);
  }

  private void stageOnASealedFileList(LocalCatalogMode mode, boolean full) {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "back", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    // a pointer writer's commit evicts the table, its lists written to files; the inline writer's
    // next commit brings it back inline, those snapshots' lists still files
    LocalCatalogMode pointerMode =
        mode == LocalCatalogMode.MEMLOG_ML ? LocalCatalogMode.MEMLOG : LocalCatalogMode.APPEND;
    Table pointerTable = pointerMode.catalog(io, WAREHOUSE, "back", paging(4, 8)).loadTable(TABLE);
    append(pointerTable, 6);
    ids.add(pointerTable.currentSnapshot().snapshotId());
    table.refresh();
    for (int i = 7; i < 30; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    table.manageSnapshots().createBranch("x", ids.get(29)).commit();
    CatalogState state = writer.log().read().state();
    int tblId = state.tableId(TABLE);
    long rolledBack = ids.get(5);
    assertThat(state.sealedBlockOf(tblId, rolledBack)).isNotNull();

    org.apache.iceberg.Transaction txn = table.newTransaction();
    txn.manageSnapshots().rollbackTo(rolledBack).commit();
    txn.newFastAppend().appendFile(file(100)).stageOnly().commit();
    if (full) {
      txn.manageSnapshots().removeBranch("x").commit();
    }
    txn.commitTransaction();

    Table fresh = mode.catalog(io, WAREHOUSE, "back", paging(4, 8)).loadTable(TABLE);
    assertThat(fresh.currentSnapshot().snapshotId()).isEqualTo(rolledBack);
    assertThat(fresh.refs().containsKey("x")).isEqualTo(!full);
    Snapshot staged = current(fresh).snapshots().stream()
        .filter(s -> !ids.contains(s.snapshotId())).findFirst().orElseThrow();
    assertThat(staged.parentId()).isEqualTo(rolledBack);
    List<String> parent = fresh.snapshot(rolledBack).allManifests(fresh.io()).stream()
        .map(ManifestFile::path).toList();
    List<String> list = staged.allManifests(fresh.io()).stream()
        .map(ManifestFile::path).toList();
    assertThat(parent).hasSize(6);
    assertThat(list).doesNotHaveDuplicates().hasSize(parent.size() + 1).containsAll(parent);
  }

  /**
   * Bug 139 (ref move read as a sealed window): a transaction that appends to main and
   * fast-forwards a branch onto the new snapshot moves the branch onto a snapshot built on main's
   * head, not on its own. Replay walked the branch's history on the landing table from its head
   * back to the new snapshot's parent, the window a merging encoding reads when a record lands on
   * a later version; on the version the record read there is no window, and from the branch's
   * head the walk never meets main's head, which comes after it. Unpaged it ran off the root and
   * found nothing; paged it met a sealed snapshot first and refused the record ({@code sealed:
   * window reaches ...}), on its base and with nothing racing it, on every retry. Found by the
   * paged twin of the rebase oracle (soak p28-s).
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "COMPACT_ML", "CAS_TM", "MEMLOG_ML"})
  void aTransactionFastForwardingABranchOntoItsAppendCommits(LocalCatalogMode mode)
      throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "forward", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    // Nothing races the commit: its first attempt must land
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC)
        .withProperty(org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES, "0").create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    // The branch's head is inline, its parent sealed
    CatalogState state = writer.log().read().state();
    int tblId = state.tableId(TABLE);
    long head = -1;
    for (int k = 1; k < ids.size() && head < 0; k++) {
      if (state.sealedBlockOf(tblId, ids.get(k)) == null
          && state.sealedBlockOf(tblId, ids.get(k - 1)) != null) {
        head = ids.get(k);
      }
    }
    assertThat(head).as("an inline snapshot whose parent is sealed").isNotEqualTo(-1L);
    table.manageSnapshots().createBranch("b", head).commit();

    org.apache.iceberg.Transaction txn = table.newTransaction();
    txn.newFastAppend().appendFile(file(100)).commit();
    txn.manageSnapshots().fastForwardBranch("b", "main").commit();
    txn.commitTransaction();

    Table fresh = mode.catalog(io, WAREHOUSE, "forward", paging(4, 8)).loadTable(TABLE);
    long appended = fresh.currentSnapshot().snapshotId();
    assertThat(fresh.currentSnapshot().parentId()).isEqualTo(ids.get(ids.size() - 1));
    assertThat(fresh.refs().get("b").snapshotId()).isEqualTo(appended);
  }

  /**
   * Bug 172 (sealed parent not brought back): a transaction that creates a branch at a sealed
   * snapshot, or rolls main back onto one, and commits a snapshot on it moves the ref on past the
   * sealed snapshot, which is then no ref's target but the parent of a snapshot the commit adds.
   * Its writer brought back only its refs' targets, so replay refused the record ({@code sealed:
   * parent ...}) on its base, with nothing racing it, on every retry; an unpaged catalog commits
   * it. Found by the paged twin of the rebase oracle (round p54-r0p), in a catalog transaction.
   * Here in table and catalog transactions, by fast and merging appends, as a delta and as a full
   * update (the transaction also removes a branch, which no delta does), and with the sealed
   * snapshot expired in the same transaction, which its metadata then lacks: its writer must build
   * the new list on the list the record brings back, as replay does, not send it whole. Each new
   * snapshot's list is its parent's and its own manifest, or one manifest of every file where it
   * merged.
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "COMPACT_ML", "CAS_TM", "MEMLOG_ML"})
  void aTransactionCommitsOnTheSealedSnapshotItMovesARefOnto(LocalCatalogMode mode)
      throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "onto", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    // Nothing races the commits: each first attempt must land. A merging append merges the
    // parent's manifests and its own into one
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC)
        .withProperty(org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES, "0")
        .withProperty(org.apache.iceberg.TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
        .create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    table.manageSnapshots().createBranch("x", ids.get(29)).commit();
    int tblId = writer.log().read().state().tableId(TABLE);

    // a branch created at a sealed snapshot and appended to, in a table transaction
    long branched = sealed(writer, tblId, ids.get(3));
    org.apache.iceberg.Transaction txn = table.newTransaction();
    txn.manageSnapshots().createBranch("b", branched).commit();
    txn.newFastAppend().appendFile(file(100)).toBranch("b").commit();
    txn.commitTransaction();
    // main rolled back onto a sealed snapshot and a merging append on it
    long rolledBack = sealed(writer, tblId, ids.get(7));
    table.refresh();
    txn = table.newTransaction();
    txn.manageSnapshots().rollbackTo(rolledBack).commit();
    txn.newAppend().appendFile(file(101)).commit();
    txn.commitTransaction();
    // a branch created at a sealed snapshot and appended to, in a catalog transaction
    long caught = sealed(writer, tblId, ids.get(11));
    org.apache.iceberg.catalog.CatalogTransaction catalogTxn = writer.createTransaction(
        org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SERIALIZABLE);
    Table inTxn = catalogTxn.asCatalog().loadTable(TABLE);
    inTxn.manageSnapshots().createBranch("c", caught).commit();
    inTxn.newFastAppend().appendFile(file(102)).toBranch("c").commit();
    catalogTxn.commitTransaction();
    // as a full update: the transaction also removes a branch
    long full = sealed(writer, tblId, ids.get(15));
    table.refresh();
    txn = table.newTransaction();
    txn.manageSnapshots().createBranch("d", full).commit();
    txn.newFastAppend().appendFile(file(103)).toBranch("d").commit();
    txn.manageSnapshots().removeBranch("x").commit();
    txn.commitTransaction();
    // the sealed snapshot expired in the transaction that branches at it and appends there
    long expired = sealed(writer, tblId, ids.get(19));
    table.refresh();
    txn = table.newTransaction();
    txn.manageSnapshots().createBranch("e", expired).commit();
    txn.newFastAppend().appendFile(file(104)).toBranch("e").commit();
    txn.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false).commit();
    txn.commitTransaction();

    Table fresh = mode.catalog(io, WAREHOUSE, "onto", paging(4, 8)).loadTable(TABLE);
    assertThat(fresh.refs()).doesNotContainKey("x");
    assertThat(fresh.snapshot(expired)).isNull();
    Map<String, Long> parents =
        Map.of("b", branched, "main", rolledBack, "c", caught, "d", full, "e", expired);
    for (Map.Entry<String, Long> ref : parents.entrySet()) {
      Snapshot head = fresh.snapshot(fresh.refs().get(ref.getKey()).snapshotId());
      assertThat(head.parentId()).as(ref.getKey()).isEqualTo(ref.getValue());
      // each of the first 30 snapshots added one manifest of one file
      int parentFiles = ids.indexOf(ref.getValue()) + 1;
      List<String> list = head.allManifests(fresh.io()).stream()
          .map(ManifestFile::path).toList();
      if (ref.getKey().equals("main")) {
        assertThat(list).as(ref.getKey()).hasSize(1);
      } else {
        assertThat(list).as(ref.getKey()).doesNotHaveDuplicates().hasSize(parentFiles + 1);
      }
      if (!ref.getKey().equals("e")) {
        List<String> parent = fresh.snapshot(ref.getValue()).allManifests(fresh.io()).stream()
            .map(ManifestFile::path).toList();
        assertThat(parent).as(ref.getKey()).hasSize(parentFiles);
        if (ref.getKey().equals("main")) {
          assertThat(list).as(ref.getKey()).doesNotContainAnyElementsOf(parent);
        } else {
          assertThat(list).as(ref.getKey()).containsAll(parent);
        }
      }
      List<String> files = new ArrayList<>();
      try (CloseableIterable<FileScanTask> tasks =
          fresh.newScan().useRef(ref.getKey()).planFiles()) {
        tasks.forEach(task -> files.add(task.file().location()));
      }
      assertThat(files).as(ref.getKey()).doesNotHaveDuplicates().hasSize(parentFiles + 1);
    }
    CheckpointRoundTrip.assertEveryWrite(io);
  }

  /** {@code id}, checked to be sealed in the table {@code tblId} as {@code writer} reads it. */
  private static long sealed(LogCatalog writer, int tblId, long id) {
    assertThat(writer.log().read().state().sealedBlockOf(tblId, id)).as("sealed").isNotNull();
    return id;
  }

  /**
   * A rollback to a sealed snapshot, and a tag on one, bring it back inline with its proof: the
   * table then reads as its writer committed it, through a fresh catalog, and the snapshot leaves
   * its block's live ids. A proof for another place, or a forged leaf, proves nothing.
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "COMPACT_ML", "CAS_TM", "MEMLOG_ML"})
  void aRefMovedOntoASealedSnapshotBringsItBack(LocalCatalogMode mode) throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "back", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    CatalogState state = writer.log().read().state();
    int tblId = state.tableId(TABLE);
    long tagged = ids.get(1);
    long rolledBack = ids.get(5);
    assertThat(state.sealedBlockOf(tblId, tagged)).isNotNull();
    assertThat(state.sealedBlockOf(tblId, rolledBack)).isNotNull();

    table.manageSnapshots().createTag("old", tagged).commit();
    table.manageSnapshots().rollbackTo(rolledBack).commit();

    state = writer.log().read().state();
    assertThat(state.sealedBlockOf(tblId, tagged)).isNull();
    assertThat(state.sealedBlockOf(tblId, rolledBack)).isNull();
    assertThat(state.inlineTable(tblId).fields().snapshot(rolledBack)).isNotNull();
    Table fresh = mode.catalog(io, WAREHOUSE, "back", paging(4, 8)).loadTable(TABLE);
    assertThat(fresh.currentSnapshot().snapshotId()).isEqualTo(rolledBack);
    assertThat(fresh.refs().get("old").snapshotId()).isEqualTo(tagged);
    assertThat(current(fresh).snapshots()).extracting(Snapshot::snapshotId)
        .containsExactlyElementsOf(ids);
    try (CloseableIterable<FileScanTask> tasks = fresh.newScan().planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(6);
    }
    // The next commit on main builds on the brought-back snapshot's list
    append(table, 100);
    Table again = mode.catalog(io, WAREHOUSE, "back", paging(4, 8)).loadTable(TABLE);
    try (CloseableIterable<FileScanTask> tasks = again.newScan().planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(7);
    }

    // A proof proves only its own leaf at its own place
    SnapshotPages.SealedBlock block = state.sealedBlocks(tblId).values().iterator().next();
    long live = block.liveIds[0];
    String prefix = state.allManifestPrefixes().getOrDefault(tblId, "");
    SnapshotPages.Page page = SnapshotPages.read(writer.log().pages(), tblId, block, prefix);
    SnapshotPages.BroughtBack proof = SnapshotPages.bringBack(page, live, prefix);
    assertThat(proof.proves(block, prefix)).isTrue();
    assertThat(new SnapshotPages.BroughtBack(
            live, block.block, proof.index ^ 1, proof.leaf, proof.proof).proves(block, prefix))
        .isFalse();
    byte[] forged = proof.leaf.clone();
    forged[forged.length - 1] ^= 1;
    assertThat(new SnapshotPages.BroughtBack(
            live, block.block, proof.index, forged, proof.proof).proves(block, prefix))
        .isFalse();
  }

  /**
   * An expiry that empties sealed blocks drops their pages, which the compaction that writes the
   * root without them deletes; the other blocks' pages stay, and the table reads its remaining
   * snapshots. A sweep deletes an orphan page of a version the root has reached, and keeps one of a
   * later version (a compactor ahead may write a root that names it).
   */
  @ParameterizedTest
  @EnumSource(names = {"CAS_ML", "CAS_TM"})
  void anExpiryThatEmptiesBlocksDropsTheirPages(LocalCatalogMode mode) throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "gc", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    int tblId = writer.log().read().state().tableId(TABLE);
    // The root a commit writes is the state before its own record: compare with roots
    java.util.SortedMap<Long, SnapshotPages.SealedBlock> before = root("gc").sealedBlocks(tblId);
    assertThat(before.size()).isGreaterThan(2);
    org.intentlog.PageStore pages = writer.log().pages();
    for (SnapshotPages.SealedBlock block : before.values()) {
      assertThat(pages.list()).contains(block.pageName(tblId));
    }

    // Expire the first twelve snapshots: the oldest blocks empty
    long cutoff = table.snapshot(ids.get(12)).timestampMillis();
    table.expireSnapshots().expireOlderThan(cutoff).retainLast(1).cleanExpiredFiles(false)
        .commit();
    append(table, 40); // a compaction after the expiry (CAS: every commit)

    CatalogState state = root("gc");
    java.util.SortedMap<Long, SnapshotPages.SealedBlock> after = state.sealedBlocks(tblId);
    List<String> stored = pages.list();
    for (SnapshotPages.SealedBlock block : before.values()) {
      SnapshotPages.SealedBlock kept = after.get(block.block);
      if (kept == null) {
        assertThat(stored).doesNotContain(block.pageName(tblId));
      } else {
        assertThat(stored).contains(kept.pageName(tblId));
      }
    }
    assertThat(after.size()).isLessThan(before.size());
    Table fresh = mode.catalog(io, WAREHOUSE, "gc", paging(4, 8)).loadTable(TABLE);
    List<Long> remaining = current(fresh).snapshots().stream()
        .map(Snapshot::snapshotId).collect(Collectors.toList());
    assertThat(remaining).doesNotContainAnyElementsOf(ids.subList(0, 12));
    assertThat(remaining).containsAll(ids.subList(13, 40));

    // Orphans: one sealed at a version the root has reached, one at a later version
    int version = state.tableVersion(tblId);
    byte[] digest = new byte[SnapshotPages.DIGEST_BYTES];
    String old = SnapshotPages.pageName(tblId, version - 1, 0, digest);
    String ahead = SnapshotPages.pageName(tblId, version + 5, 99, digest);
    pages.put(old, new byte[] {1});
    pages.put(ahead, new byte[] {2});
    assertThat(writer.deleteOrphanPages()).contains(old).doesNotContain(ahead);
    after = writer.log().read().state().sealedBlocks(tblId);
    for (SnapshotPages.SealedBlock block : root("gc").sealedBlocks(tblId).values()) {
      assertThat(pages.list()).contains(block.pageName(tblId));
    }
    assertThat(pages.list()).doesNotContain(old).contains(ahead);
  }

  /**
   * Pages a compaction's root dropped, whose deletes failed (review F7): only the replicas that
   * replayed the drop know of them, a root does not, so a writer that reads the catalog from a
   * later root runs commits and compactions and leaves them. {@link LogCatalog#deleteOrphanPages},
   * the maintenance call, deletes them, keeps every page a root names, and the catalog still loads
   * the table, every snapshot of it.
   */
  @ParameterizedTest
  @EnumSource(names = {"CAS_ML", "CAS_TM"})
  void deleteOrphanPagesDeletesWhatAFailedCompactionLeft(LocalCatalogMode mode) throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "orphans", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    int tblId = writer.log().read().state().tableId(TABLE);
    org.intentlog.PageStore pages = writer.log().pages();
    // The root a commit writes is the state before its own record: its pages are stored
    List<String> sealed = pageNames(root("orphans"), tblId);
    assertThat(sealed.size()).isGreaterThan(2);

    // An expiry empties the oldest blocks; the deletes of the compaction that drops their pages fail
    long cutoff = table.snapshot(ids.get(12)).timestampMillis();
    table.expireSnapshots().expireOlderThan(cutoff).retainLast(1).cleanExpiredFiles(false)
        .commit();
    io.injectPlainFaults((request, location) ->
        request == InMemoryAtomicFileIO.PlainRequest.DELETE && location.contains("/snap.")
            ? InMemoryAtomicFileIO.Fault.FAIL_BEFORE
            : InMemoryAtomicFileIO.Fault.NONE);
    try {
      append(table, 40); // a compaction after the expiry (CAS: every commit)
    } finally {
      io.injectPlainFaults((request, location) -> InMemoryAtomicFileIO.Fault.NONE);
    }
    List<String> named = pageNames(writer.log().read().state(), tblId);
    List<String> orphans = sealed.stream().filter(name -> !named.contains(name))
        .collect(Collectors.toList());
    assertThat(orphans).isNotEmpty();
    assertThat(pages.list()).containsAll(orphans);

    // The writer is gone; another reads the catalog from the root and commits and compacts
    LogCatalog other = mode.catalog(io, WAREHOUSE, "orphans", paging(4, 8));
    for (int i = 41; i < 50; i++) {
      append(other.loadTable(TABLE), i);
    }
    assertThat(pages.list()).as("left by every compaction since").containsAll(orphans);

    List<String> deleted = other.deleteOrphanPages();

    assertThat(deleted).containsAll(orphans);
    assertThat(pages.list()).doesNotContainAnyElementsOf(orphans)
        .containsAll(pageNames(root("orphans"), tblId));
    CheckpointRoundTrip.assertPagesExist(io);
    Table fresh = mode.catalog(io, WAREHOUSE, "orphans", paging(4, 8)).loadTable(TABLE);
    List<Long> remaining = current(fresh).snapshots().stream()
        .map(Snapshot::snapshotId).collect(Collectors.toList());
    assertThat(remaining).doesNotContainAnyElementsOf(ids.subList(0, 12))
        .containsAll(ids.subList(13, 40));
    try (CloseableIterable<FileScanTask> tasks = fresh.newScan().planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(50);
    }
    assertThat(other.deleteOrphanPages()).as("nothing left").isEmpty();
  }

  /** The pages of {@code tblId}'s sealed blocks in {@code state}. */
  private static List<String> pageNames(CatalogState state, int tblId) {
    List<String> names = new ArrayList<>();
    for (SnapshotPages.SealedBlock block : state.sealedBlocks(tblId).values()) {
      names.add(block.pageName(tblId));
    }
    return names;
  }

  /** The state the catalog file's checkpoint holds: the root its last compaction wrote. */
  private CatalogState root(String name) {
    return CatalogTestSupport.decodeCheckpoint(io.bytes(WAREHOUSE + "/catalog-" + name)).build();
  }

  /**
   * A handle loaded before its table's pages were collected reads its version's snapshots from
   * the table as it is now (SNAPSHOT_PAGING.md, "Page GC"), as a REST catalog's lazy load does:
   * all of them after the table was evicted to a pointer and its pages went (fault round, B = 2,
   * W = 1, where a stale handle's schema update staged on such metadata), those not expired since
   * after an expiry emptied their blocks (round sp5-r0: a stale handle's history, before an expiry
   * and before any command of the differential test's), and none once the table is dropped: the
   * table does not exist (Bug 93). A commit staged on it fails as stale, which a refresh cures. A
   * page the table still names that the store lost is never taken for collected.
   */
  @ParameterizedTest
  @EnumSource(names = {"CAS_TM", "CAS_ML"})
  void aStaleHandleReadsCollectedPagesAsTheTableIsNow(LocalCatalogMode mode) throws Exception {
    // The writer keeps what it reads (docs/CLIENT_MEMORY.md): its drop at the end writes the
    // version it drops to a file, whose history is in the pages the test deletes as lost
    Map<String, String> keeping = new java.util.HashMap<>(paging(2, 1));
    keeping.put(LogCatalogProperties.DECODED_BUDGET, "-1");
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "stale", keeping);
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    Table stale = mode.catalog(io, WAREHOUSE, "stale", paging(2, 1)).loadTable(TABLE);
    int tblId = writer.log().read().state().tableId(TABLE);
    List<String> named = new ArrayList<>();
    for (SnapshotPages.SealedBlock block : root("stale").sealedBlocks(tblId).values()) {
      named.add(block.pageName(tblId));
    }
    assertThat(named).isNotEmpty();

    LogCatalog pointer = LocalCatalogMode.CAS.catalog(io, WAREHOUSE, "stale", paging(2, 1));
    append(pointer.loadTable(TABLE), 12); // evicts the table
    append(pointer.loadTable(TABLE), 13); // a root without its blocks: their pages go
    assertThat(writer.log().pages().list()).doesNotContainAnyElementsOf(named);

    assertThat(ids(current(stale).snapshots())).containsExactlyElementsOf(ids);
    // A schema update commits on the metadata it was made from (a properties update refreshes)
    assertThatThrownBy(
            () -> stale.updateSchema().addColumn("c", Types.IntegerType.get()).commit())
        .isInstanceOf(org.apache.iceberg.exceptions.CommitFailedException.class);
    stale.refresh();
    stale.updateSchema().addColumn("c", Types.IntegerType.get()).commit();
    assertThat(writer.loadTable(TABLE).schema().findField("c")).isNotNull();
    assertThat(Iterables.size(writer.loadTable(TABLE).snapshots())).isEqualTo(14);

    // An expiry that empties blocks: their snapshots are gone, the others read as they are now
    for (int i = 14; i < 20; i++) {
      append(writer.loadTable(TABLE), i);
    }
    Table before = mode.catalog(io, WAREHOUSE, "stale", paging(2, 1)).loadTable(TABLE);
    List<Long> held = ids(writer.loadTable(TABLE).snapshots());
    List<String> sealedThen = new ArrayList<>();
    for (SnapshotPages.SealedBlock block : root("stale").sealedBlocks(tblId).values()) {
      sealedThen.add(block.pageName(tblId));
    }
    Table expiring = writer.loadTable(TABLE);
    expiring.expireSnapshots().expireOlderThan(expiring.snapshot(held.get(6)).timestampMillis())
        .retainLast(1).cleanExpiredFiles(false).commit();
    append(writer.loadTable(TABLE), 20); // a root after the expiry (CAS: every commit)
    assertThat(writer.log().pages().list()).doesNotContainAnyElementsOf(sealedThen.subList(0, 1));
    List<Long> left = ids(writer.loadTable(TABLE).snapshots());
    assertThat(ids(current(before).snapshots()))
        .containsExactlyElementsOf(held.stream().filter(left::contains)
            .collect(Collectors.toList()))
        .doesNotContainAnyElementsOf(held.subList(0, 6));

    // Lost, not collected: the table still names the page
    CatalogState state = writer.log().read().state();
    assertThat(state.sealedBlocks(tblId)).isNotEmpty();
    Table loaded = mode.catalog(io, WAREHOUSE, "stale", paging(2, 1)).loadTable(TABLE);
    for (SnapshotPages.SealedBlock block : state.sealedBlocks(tblId).values()) {
      if (block.pending == null) {
        writer.log().pages().delete(block.pageName(tblId));
      }
    }
    assertThatThrownBy(() -> current(loaded).snapshots())
        .isInstanceOf(SnapshotPages.MissingPage.class);

    // A dropped table's are gone
    Table dropped = mode.catalog(io, WAREHOUSE, "stale", paging(2, 1)).loadTable(TABLE);
    writer.dropTable(TABLE, false);
    append(writer.buildTable(TableIdentifier.of("ns", "other"), SCHEMA)
        .withPartitionSpec(SPEC).create(), 0); // a root without the table
    assertThatThrownBy(() -> current(dropped).snapshots())
        .isInstanceOf(org.apache.iceberg.exceptions.NoSuchTableException.class)
        .hasMessageContaining("Table does not exist: " + TABLE);
  }

  private static List<Long> ids(Iterable<Snapshot> snapshots) {
    List<Long> ids = new ArrayList<>();
    snapshots.forEach(snapshot -> ids.add(snapshot.snapshotId()));
    return ids;
  }

  /**
   * A copy of a paged table for a worker (SerializableTable, by Java serialization and by Kryo)
   * ships the snapshots its load holds and where the sealed blocks' pages are (with the bytes of
   * those no compactor has stored yet): the copy reads every snapshot from them, plans the files,
   * time-travels to a sealed snapshot, and the original's history stays unloaded.
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "CAS_ML", "CAS_TM"})
  void aCopyForAWorkerReadsTheHistoryFromThePages(LocalCatalogMode mode) throws Exception {
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "copies", paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    Table loaded = mode.catalog(io, WAREHOUSE, "copies", paging(4, 8)).loadTable(TABLE);
    TableMetadata lazy = current(loaded);

    List<Table> copies = List.of(
        org.apache.iceberg.TestHelpers.roundTripSerialize(
            org.apache.iceberg.SerializableTable.copyOf(loaded)),
        TestSerializableInlineTable.kryoRoundTrip(
            org.apache.iceberg.SerializableTable.copyOf(loaded)));
    assertThat(lazy).extracting("snapshotsLoaded").isEqualTo(false);
    for (Table copy : copies) {
      TableMetadata metadata = current(copy);
      assertThat(metadata)
          .extracting("snapshots")
          .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.list(Snapshot.class))
          .hasSizeLessThan(ids.size());
      assertThat(metadata.snapshots()).extracting(Snapshot::snapshotId)
          .containsExactlyElementsOf(ids);
      try (CloseableIterable<FileScanTask> tasks = copy.newScan().planFiles()) {
        assertThat(Iterables.size(tasks)).isEqualTo(40);
      }
      try (CloseableIterable<FileScanTask> tasks =
          copy.newScan().useSnapshot(ids.get(2)).planFiles()) {
        assertThat(Iterables.size(tasks)).isEqualTo(3);
      }
    }
    assertThat(lazy).extracting("snapshotsLoaded").isEqualTo(false);
  }

  /** A pointer table of {@code count} fast appends, written by a catalog that does not inline. */
  private List<Long> pointerTable(LocalCatalogMode mode, String name, int count) {
    LocalCatalogMode pointer = mode.sharedLog ? LocalCatalogMode.MEMLOG : LocalCatalogMode.APPEND;
    LogCatalog writer = pointer.catalog(io, WAREHOUSE, name, paging(4, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    List<Long> ids = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      append(table, i);
      ids.add(table.currentSnapshot().snapshotId());
    }
    return ids;
  }

  /**
   * A pointer table 40 snapshots deep comes back inline at B = 4, W = 8 ("Re-inlining"):
   * its history behind the sealing line goes to import pages, stored before the record, which
   * holds the head with the rest. A fresh catalog reads every snapshot with its list file, plans
   * the files and time-travels into an imported block; a rollback brings an imported snapshot
   * back; later commits seal on above the imported blocks.
   */
  @ParameterizedTest
  @EnumSource(names = {"APPEND_ML", "CAS_ML", "CAS_TM", "COMPACT_TM", "MEMLOG_ML"})
  void aDeepPointerTableComesBackInlineWithImportPages(LocalCatalogMode mode) throws Exception {
    List<Long> ids = pointerTable(mode, "reinline", 40);
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "reinline", paging(4, 8));
    Table before = writer.loadTable(TABLE);
    int tblId = writer.log().read().state().tableId(TABLE);
    assertThat(writer.log().read().state().isInlineTable(tblId)).isFalse();

    assertThat(writer.reinline(TABLE)).isTrue();
    CatalogState state = writer.log().read().state();
    assertThat(state.isInlineTable(tblId)).isTrue();
    java.util.SortedMap<Long, SnapshotPages.SealedBlock> sealed = state.sealedBlocks(tblId);
    // Through sequence number 40, blocks 0-7 ([0, 32)) are behind the line
    assertThat(sealed.keySet()).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L);
    List<String> stored = writer.log().pages().list();
    List<Long> imported = new ArrayList<>();
    for (SnapshotPages.SealedBlock block : sealed.values()) {
      assertThat(block.version).isEqualTo(state.tableVersion(tblId));
      assertThat(block.pending).as("an import page is stored before its record").isNull();
      assertThat(stored).contains(block.pageName(tblId));
      for (long id : block.liveIds) {
        imported.add(id);
      }
    }
    List<Long> inline = new ArrayList<>();
    for (Snapshot snapshot : state.inlineTable(tblId).fields().snapshots) {
      inline.add(snapshot.snapshotId());
    }
    assertThat(inline).containsExactlyElementsOf(ids.subList(31, 40));
    assertThat(imported).containsExactlyInAnyOrderElementsOf(ids.subList(0, 31));
    assertThat(writer.reinline(TABLE)).as("an inline table stays as it is").isTrue();

    for (String lazy : List.of("true", "false")) {
      Map<String, String> properties = new HashMap<>(paging(4, 8));
      properties.put(LogCatalog.LOAD_LAZY, lazy);
      Table loaded = mode.catalog(io, WAREHOUSE, "reinline", properties).loadTable(TABLE);
      TableMetadata metadata = current(loaded);
      assertThat(metadata.snapshots()).extracting(Snapshot::snapshotId)
          .as("lazy=%s", lazy)
          .containsExactlyElementsOf(ids);
      for (long id : ids) {
        assertThat(metadata.snapshot(id).manifestListLocation())
            .isEqualTo(before.snapshot(id).manifestListLocation());
      }
      try (CloseableIterable<FileScanTask> tasks = loaded.newScan().planFiles()) {
        assertThat(Iterables.size(tasks)).isEqualTo(40);
      }
      try (CloseableIterable<FileScanTask> tasks =
          loaded.newScan().useSnapshot(ids.get(2)).planFiles()) {
        assertThat(Iterables.size(tasks)).isEqualTo(3);
      }
    }

    // A rollback into an imported block brings the snapshot back with its proof
    Table table = writer.loadTable(TABLE);
    table.manageSnapshots().rollbackTo(ids.get(5)).commit();
    state = writer.log().read().state();
    assertThat(state.sealedBlockOf(tblId, ids.get(5))).isNull();
    assertThat(state.inlineTable(tblId).fields().snapshot(ids.get(5))).isNotNull();
    for (int i = 40; i < 60; i++) {
      append(table, i);
    }
    state = writer.log().read().state();
    assertThat(state.sealedBlocks(tblId).values())
        .as("blocks sealed by replay after the import")
        .anyMatch(block -> block.version > sealed.get(0L).version);
    Table fresh = mode.catalog(io, WAREHOUSE, "reinline", paging(4, 8)).loadTable(TABLE);
    try (CloseableIterable<FileScanTask> tasks = fresh.newScan().planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(6 + 20);
    }
    List<Long> every = new ArrayList<>(ids);
    for (Snapshot snapshot : table.snapshots()) {
      if (!every.contains(snapshot.snapshotId())) {
        every.add(snapshot.snapshotId());
      }
    }
    assertThat(current(fresh).snapshots()).extracting(Snapshot::snapshotId)
        .containsExactlyElementsOf(every);
  }

  /**
   * Errata D22: the first commit after an upgrade to v3 gives the manifests it keeps row ids,
   * which would restate pooled entries, so it evicts an inline-ML table. The table's next commit
   * through an inline writer brings it back: a pointer table has no pool, so its lists' entries
   * start one anew, with row ids. In a catalog that pages, its history goes to import pages.
   */
  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints = {0, 4})
  void aTableUpgradedToV3ComesBackInline(int block) throws Exception {
    LogCatalog writer = LocalCatalogMode.CAS_ML.catalog(
        io, WAREHOUSE, "v3-" + block, paging(block, 8));
    writer.createNamespace(Namespace.of("ns"));
    Table table = writer.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC)
        .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2").create();
    for (int i = 0; i < 30; i++) {
      append(table, i);
    }
    int tblId = writer.log().read().state().tableId(TABLE);
    table.updateProperties().set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3").commit();
    assertThat(writer.log().read().state().isInlineTable(tblId)).isTrue();
    append(table, 30);
    assertThat(writer.log().read().state().isInlineTable(tblId)).as("evicted (D22)").isFalse();
    append(table, 31);
    CatalogState state = writer.log().read().state();
    assertThat(state.isInlineTable(tblId)).as("back inline").isTrue();
    assertThat(state.sealedBlocks(tblId).isEmpty()).isEqualTo(block == 0);
    append(table, 32);
    assertThat(writer.log().read().state().isInlineTable(tblId)).isTrue();
    Table fresh = LocalCatalogMode.CAS_ML.catalog(io, WAREHOUSE, "v3-" + block, Map.of())
        .loadTable(TABLE);
    assertThat(current(fresh).snapshots()).hasSize(33);
    try (CloseableIterable<FileScanTask> tasks = fresh.newScan().planFiles()) {
      assertThat(Iterables.size(tasks)).isEqualTo(33);
    }
  }

  /**
   * An import whose record never lands leaves pages a sweep deletes once the table's version
   * passes theirs; a record staged on a version another commit has passed does not apply.
   */
  @ParameterizedTest
  @EnumSource(names = {"CAS_ML", "MEMLOG_TM"})
  void anImportThatDoesNotLandLeavesGarbage(LocalCatalogMode mode) throws Exception {
    pointerTable(mode, "lost", 40);
    LogCatalog writer = mode.catalog(io, WAREHOUSE, "lost", paging(4, 8));
    org.intentlog.Replica<CatalogState> read = writer.log().read();
    int tblId = read.state().tableId(TABLE);
    LogCatalog.FileIOTableOperations ops = writer.newTableOps(TABLE, read);
    CatalogMutation mut = new CatalogMutation(read);
    assertThat(ops.stageUpdate(mut, ops.current(), ops.current(), false)).isTrue();
    org.intentlog.PageStore pages = writer.log().pages();
    List<String> put = pages.list().stream()
        .filter(name -> name.startsWith("snap.")).collect(Collectors.toList());
    assertThat(put).hasSize(8);

    // A sweep while the record may still land keeps its pages
    assertThat(writer.deleteOrphanPages()).doesNotContainAnyElementsOf(put);
    assertThat(pages.list()).containsAll(put);

    // Another commit passes the version the import was staged for
    LogCatalog other = LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "lost", paging(4, 8));
    if (mode.sharedLog) {
      other = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "lost", paging(4, 8));
    }
    append(other.loadTable(TABLE), 40);
    assertThatThrownBy(() -> mut.commit(writer.log()))
        .isInstanceOf(org.apache.iceberg.exceptions.CommitFailedException.class);
    assertThat(writer.log().read().state().isInlineTable(tblId)).isFalse();
    assertThat(writer.deleteOrphanPages()).containsAll(put);
    assertThat(pages.list()).doesNotContainAnyElementsOf(put);
  }

  /**
   * Replay takes an import's pages on the writer's word, but checks what it can: blocks of the
   * version the update makes, apart from each other and from the head, with no ref on them.
   */
  @Test
  void anImportIsCheckedAgainstItsHead() {
    List<Long> ids = pointerTable(LocalCatalogMode.CAS_ML, "checked", 40);
    LogCatalog writer = LocalCatalogMode.CAS_ML.catalog(io, WAREHOUSE, "checked", paging(4, 8));
    org.intentlog.Replica<CatalogState> read = writer.log().read();
    LogCatalog.FileIOTableOperations ops = writer.newTableOps(TABLE, read);
    CatalogMutation mut = new CatalogMutation(read);
    assertThat(ops.stageUpdate(mut, ops.current(), ops.current(), false)).isTrue();
    ProtoCodec.UpdateTableInlineAction action = mut.intention().actions().stream()
        .filter(ProtoCodec.UpdateTableInlineAction.class::isInstance)
        .map(ProtoCodec.UpdateTableInlineAction.class::cast)
        .findFirst()
        .orElseThrow();
    CatalogState.Builder builder = read.state().toBuilder();
    assertThat(action.explain(builder)).isNull();

    SnapshotPages.SealedBlock first = action.imported.get(0);
    action.importing(List.of(first, first));
    assertThat(action.explain(builder)).contains("out of order");
    action.importing(List.of(relive(first, first.version + 1, first.liveIds)));
    assertThat(action.explain(builder)).contains("is not of version");
    action.importing(List.of(relive(first, first.version, new long[] {ids.get(39)})));
    assertThat(action.explain(builder)).contains("both imported and inline");
    action.importing(List.of(first, new SnapshotPages.SealedBlock(first.block + 1, first.version,
        first.digest, first.merkleRoot, first.leaves, first.liveIds, null)));
    assertThat(action.explain(builder)).contains("in two blocks");
  }

  private static SnapshotPages.SealedBlock relive(
      SnapshotPages.SealedBlock block, int version, long[] live) {
    return new SnapshotPages.SealedBlock(
        block.block, version, block.digest, block.merkleRoot, block.leaves, live, null);
  }
}
