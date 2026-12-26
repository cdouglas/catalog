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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.statistics.Statistics;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;

/**
 * An inline catalog reads like a pointer catalog. A generated schedule ({@link TableScript}) runs
 * step by step on a table in a catalog that keeps table metadata in metadata files and manifest
 * lists in Avro files, and on one in a catalog in an inline mode (inline metadata, with inline
 * manifest lists or not; appends, CAS or compaction; a small inline update limit that moves the
 * table out of inline storage and back; either inline codec). STALE commands run on a handle from a
 * second catalog on the same storage: on the inline side, in any mode, pointer included, with
 * either codec. No faults: each step must commit in both or neither, and after each a fresh reader
 * must see the same table in both: its format version, sequence numbers and next row id, schemas,
 * specs, sort orders and properties, its snapshots (sequence number, parent, operation, summary,
 * schema, first row id and added rows) with their manifest lists entry by entry, its refs and
 * snapshot log, and the live data and delete files of every ref with their partitions, sequence
 * numbers and row ids. Snapshot ids, UUIDs, timestamps and file names of manifests and metadata
 * differ between the two runs, so snapshots are compared by position and manifests by content.
 * Once the wall clock steps during a try, the metadata-table columns Iceberg derives from the
 * order of timestamps ({@link ClockSteps#CLOCK_ORDERED}) are not compared for the rest of it.
 *
 * <p>Every catalog's commits refresh before their first attempt, as Iceberg's producers do
 * ({@code fileio.catalog.commit.refresh} always, where the test JVM sets never), so each arm
 * stages each commit on the table as it is. Staged on what its handle holds, a commit whose table
 * another handle changed since (a stale handle's, a catalog transaction's) lands in a pointer
 * catalog only by Iceberg's retry on a fresh read, and in an inline one may merge where it lands,
 * as its encoding admits: what the retry would commit, but not in the retry's layout (its summary's
 * manifest counts are its writer's, and its list keeps the order and the manifests of the list it
 * was staged on, a manifest with only deleted entries too). The rebase oracle compares a merge
 * with the retry by what the table holds ({@link TableViews#logical}); this comparison is of
 * layouts.
 *
 * <p>Before each step, each arm's catalog reads the table. An inline catalog serves a handle the
 * manifest content of the version it loaded only while the catalog's newest read reaches it, where
 * a pointer catalog's handle meets another writer's cleanup at once, and between the runner's steps
 * nothing else reads through its catalog. A handle reads its current snapshot's manifest list as
 * it loads (a stale step's handle) and at the end of each step (the runner's handle): an inline-ML
 * catalog's handle holds its lists, and a pointer catalog's holds a list once it has read it, as a
 * handle that scanned does. After a step rejected as a stale read, the runner's handle refreshes
 * first, as the step's commit would have before a rejection in the other catalog.
 *
 * <p>A paged catalog reads like one that never pages, the same way ({@link
 * #aPagedCatalogReadsLikeOneThatNeverPages}).
 */
class TestInlineDifferentialProperties {

  private static final String WAREHOUSE = "mem:///warehouse";

  @Property(tries = 200)
  void inlineCatalogReadsLikeAPointerCatalog(
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineModes") LocalCatalogMode mode,
      @ForAll("maxUpdateSizes") int maxUpdateSize,
      @ForAll boolean gzip,
      @ForAll("otherModes") LocalCatalogMode otherMode,
      @ForAll boolean otherGzip,
      @ForAll("schedules") List<TableScript.Cmd> schedule) {
    readsLikeAPointerCatalog(formatVersion, partitioned, mode, maxUpdateSize, gzip, otherMode,
        otherGzip, schedule, Map.of());
  }

  /**
   * {@link #inlineCatalogReadsLikeAPointerCatalog}, with {@code extra} properties for the inline
   * arm's catalogs that inline manifest lists (an example's manifest content, which a round turns
   * on for every such catalog).
   */
  private void readsLikeAPointerCatalog(
      int formatVersion, boolean partitioned, LocalCatalogMode mode, int maxUpdateSize,
      boolean gzip, LocalCatalogMode otherMode, boolean otherGzip,
      List<TableScript.Cmd> schedule, Map<String, String> extra) {
    Map<String, String> inlineProperties = with(properties(maxUpdateSize, gzip), extra);
    ClockSteps clock = new ClockSteps();
    InMemoryAtomicFileIO pointerIo = new InMemoryAtomicFileIO();
    InMemoryAtomicFileIO inlineIo = new InMemoryAtomicFileIO();
    LogCatalog pointer = LocalCatalogMode.APPEND.catalog(pointerIo, WAREHOUSE, "c", REFRESHING);
    LogCatalog inline = mode.catalog(inlineIo, WAREHOUSE, "c", inlineProperties);
    pointer.createNamespace(Namespace.of("ns"));
    inline.createNamespace(Namespace.of("ns"));
    StringBuilder trace =
        new StringBuilder(String.format(
            "v%d %s, %s, max update size %d, %s codec; stale handles from %s, %s codec%n",
            formatVersion, partitioned ? "partitioned" : "unpartitioned", mode, maxUpdateSize,
            gzip ? "gzip" : "structural", otherMode, otherGzip ? "gzip" : "structural"));
    TableScript.Runner p =
        new TableScript.Runner(pointer,
            LocalCatalogMode.APPEND.catalog(pointerIo, WAREHOUSE, "c", REFRESHING),
            formatVersion, partitioned, new StringBuilder());
    LogCatalog inlineOther =
        otherMode.catalog(inlineIo, WAREHOUSE, "c",
            with(properties(maxUpdateSize, otherGzip), otherMode.inlineML ? extra : Map.of()));
    TableScript.Runner i =
        new TableScript.Runner(inline, inlineOther, formatVersion, partitioned, trace);
    compare(pointerIo, inlineIo, POINTER, trace, clockStepped(clock, trace), rejected(p, i));
    for (List<TableScript.Cmd> step : TableScript.steps(schedule)) {
      readTheTable(pointer);
      RuntimeException pointerRejected = p.run(step);
      clock.stepped();
      readTheTable(inline);
      RuntimeException inlineRejected = i.run(step);
      if (pointerRejected == null && i.rejectedAsStale(inlineRejected)) {
        // A stale handle's read of a manifest an expiry removed, which the pointer catalog's
        // expiry kept the file of (no cleanup): the inline catalog's content went with the
        // snapshots, as the file would have with the cleanup (Bug 163 (stale handle served
        // expired content)). The catalogs differ from here on: the run ends, each catalog's
        // files checked
        Statistics.label("stale read of content an expiry removed").collect("ended the run");
        CheckpointRoundTrip.assertEveryWrite(pointerIo);
        CheckpointRoundTrip.assertEveryWrite(inlineIo);
        return;
      }
      // Rejected alike: a stale handle's read of a list the pointer catalog's expiry deleted
      // rejects a step the inline catalog, which keeps the list inline, rejects otherwise, or
      // the reverse (round p24-r0)
      if ((pointerRejected == null) != (inlineRejected == null)
          || (pointerRejected != null && pointerRejected.getClass() != inlineRejected.getClass()
              && !p.rejectedAsStale(pointerRejected) && !i.rejectedAsStale(inlineRejected))) {
        throw new AssertionError(String.format(
            "the step %s in the pointer catalog and %s in the inline one%ntrace:%n%s",
            pointerRejected == null ? "committed" : "was rejected (" + pointerRejected + ")",
            inlineRejected == null ? "committed" : "was rejected (" + inlineRejected + ")",
            trace));
      }
      Statistics.label("step")
          .collect(step.get(0).kind + (pointerRejected == null ? "" : " rejected"));
      compare(pointerIo, inlineIo, POINTER, trace, clockStepped(clock, trace), rejected(p, i));
    }
    Statistics.label("wall clock")
        .collect(clock.stepped() ? "stepped: clock-ordered columns not compared" : "steady");
    if (LocalCatalogMode.MANIFEST_CONTENT && mode.inlineML) {
      // Floors at about a third of what runs reach (2026-12-04, round p45-im-r0's diff shards, of
      // the runs that hold content: inlined 77%, the pool 27-34%, pointer tables 11-12%, removed
      // schemas 15-19%, list files 7%). The dropped pools, an expiry's cleanup, which the files
      // held compare, at about a fifth: 4.7% of the 12,583 runs of 36 soak shards (2026-12-22,
      // main15cim-ae4b-s-3 to main15cim-a3f5-s-2), but the shards spread wider than their runs'
      // count gives (a standard deviation of 1.45 points against 1.14), 1.2 to 7.1%, so a floor
      // of 1.4% failed one of them; 1%, judged from 300 runs, is the lowest floor every shard
      // (326 to 369 runs) is judged at
      InlineManifestReach.collect(List.of(inline, inlineOther), Map.of(
          InlineManifests.Counts.EXPORTED_SCHEMA, 3.0,
          InlineManifests.Counts.INLINED, 25.0,
          InlineManifests.Counts.SERVED_POOL, 12.0,
          InlineManifests.Counts.EXPORTED_POINTER, 4.0,
          InlineManifests.Counts.EXPORTED_LIST_FILE, 2.0,
          InlineManifests.Counts.SERVED_DROPPED, 1.0));
    }
    // Every catalog file either catalog wrote conforms to catalog.proto and survives a checkpoint.
    CheckpointRoundTrip.assertEveryWrite(pointerIo);
    CheckpointRoundTrip.assertEveryWrite(inlineIo);
  }

  /**
   * Has {@code catalog} read the table as it is, as its runner's next step would find it: a load
   * that no handle keeps. An inline catalog serves its handles the manifest content of the
   * versions they loaded only while its newest read reaches it (INLINE_MANIFESTS.md MD1), and
   * nothing reads for the runner's handle between its steps; a pointer catalog's handle finds a
   * manifest another writer's expiry deleted gone at once. Read first, the inline catalog's content
   * goes when the file does.
   */
  private static void readTheTable(LogCatalog catalog) {
    try {
      catalog.loadTable(TableScript.ID);
    } catch (org.apache.iceberg.exceptions.NoSuchTableException gone) {
      // nothing to read
    }
  }

  /**
   * The files under {@code mem:///data/} that {@code io} holds, those the steps wrote, but for the
   * {@code rejected} steps': no commit took them, and how far a rejected step got before it was
   * rejected differs between catalogs (a stale handle's read in one, a validation in the other).
   */
  private static String dataFiles(
      InMemoryAtomicFileIO io, java.util.function.Predicate<String> rejected) {
    java.util.Set<String> held = new java.util.TreeSet<>();
    for (org.apache.iceberg.io.FileInfo file : io.listPrefix("mem:///data/")) {
      if (!rejected.test(file.location())) {
        held.add(file.location());
      }
    }
    return held.toString();
  }

  /** The files a rejected step of either runner may have written. */
  private static java.util.function.Predicate<String> rejected(
      TableScript.Runner a, TableScript.Runner b) {
    return path -> a.writtenByARejectedStep(path) || b.writtenByARejectedStep(path);
  }

  /** The arms of {@link #inlineCatalogReadsLikeAPointerCatalog}, as {@link #compare} names them. */
  private static final String[] POINTER = {"pointer", "inline"};

  /** The arms of {@link #aPagedCatalogReadsLikeOneThatNeverPages}. */
  private static final String[] PAGED = {"unpaged", "paged"};

  /**
   * The snapshot paging the paged arm draws, block and window: every snapshot behind the newest
   * sealed at once (1, 0), and blocks that seal one, two or three commits behind.
   */
  private static final int[][] PAGINGS = {{1, 0}, {1, 1}, {2, 1}, {3, 2}};

  /**
   * A paged catalog reads like a catalog that never pages (SNAPSHOT_PAGING.md, "Testing"). A
   * generated schedule runs on two catalogs alike but for snapshot paging, in an inline mode with
   * its stale handles from a second catalog as above: one pages at a drawn block and window,
   * whatever the run's {@code fileio.catalog.test.snapshot.block}, the reference never does. Each
   * step must end alike in both, and the tables read the same after it ({@link #compare}, the
   * paged table also as a worker reads it, from its pages). The reference's replay checks each
   * delta against the builder, which replay skips on a table with sealed blocks. The producers
   * refresh before they commit, as Iceberg's do, so a record that needs a sealed snapshot it lacks
   * is rare here; {@link TestRebaseProperties} compares the admission of one that lands behind a
   * window, paged and not.
   */
  @Property(tries = 200)
  void aPagedCatalogReadsLikeOneThatNeverPages(
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineModes") LocalCatalogMode mode,
      @ForAll("maxUpdateSizes") int maxUpdateSize,
      @ForAll boolean gzip,
      @ForAll("otherModes") LocalCatalogMode otherMode,
      @ForAll boolean otherGzip,
      @ForAll @IntRange(min = 0, max = 3) int pagingIndex,
      @ForAll("schedules") List<TableScript.Cmd> schedule) {
    int block = PAGINGS[pagingIndex][0];
    int window = PAGINGS[pagingIndex][1];
    ClockSteps clock = new ClockSteps();
    InMemoryAtomicFileIO referenceIo = new InMemoryAtomicFileIO();
    InMemoryAtomicFileIO pagedIo = new InMemoryAtomicFileIO();
    LogCatalog reference = mode.catalog(
        referenceIo, WAREHOUSE, "c", paging(properties(maxUpdateSize, gzip), 0, 0));
    LogCatalog paged = mode.catalog(
        pagedIo, WAREHOUSE, "c", paging(properties(maxUpdateSize, gzip), block, window));
    reference.createNamespace(Namespace.of("ns"));
    paged.createNamespace(Namespace.of("ns"));
    StringBuilder trace =
        new StringBuilder(String.format(
            "v%d %s, %s, max update size %d, %s codec, paged at block %d, window %d; stale handles"
                + " from %s, %s codec%n",
            formatVersion, partitioned ? "partitioned" : "unpartitioned", mode, maxUpdateSize,
            gzip ? "gzip" : "structural", block, window, otherMode,
            otherGzip ? "gzip" : "structural"));
    LogCatalog referenceOther = otherMode.catalog(
        referenceIo, WAREHOUSE, "c", paging(properties(maxUpdateSize, otherGzip), 0, 0));
    LogCatalog pagedOther = otherMode.catalog(
        pagedIo, WAREHOUSE, "c", paging(properties(maxUpdateSize, otherGzip), block, window));
    TableScript.Runner r = new TableScript.Runner(
        reference, referenceOther, formatVersion, partitioned, new StringBuilder());
    TableScript.Runner p =
        new TableScript.Runner(paged, pagedOther, formatVersion, partitioned, trace);
    compare(referenceIo, pagedIo, PAGED, trace, clockStepped(clock, trace), rejected(r, p));
    int sealed = 0;
    for (List<TableScript.Cmd> step : TableScript.steps(schedule)) {
      RuntimeException referenceRejected = r.run(step);
      clock.stepped();
      RuntimeException pagedRejected = p.run(step);
      if ((referenceRejected == null) != (pagedRejected == null)
          || (referenceRejected != null
              && referenceRejected.getClass() != pagedRejected.getClass()
              && !r.rejectedAsStale(referenceRejected) && !p.rejectedAsStale(pagedRejected))) {
        throw new AssertionError(String.format(
            "the step %s in the unpaged catalog and %s in the paged one%ntrace:%n%s",
            referenceRejected == null ? "committed" : "was rejected (" + referenceRejected + ")",
            pagedRejected == null ? "committed" : "was rejected (" + pagedRejected + ")",
            trace));
      }
      sealed = Math.max(sealed, sealedBlocks(pagedIo));
      compare(referenceIo, pagedIo, PAGED, trace, clockStepped(clock, trace), rejected(r, p));
    }
    Statistics.label("paging").collect("block " + block + ", window " + window);
    Statistics.label("most sealed blocks of a table").collect(Math.min(sealed, 4));
    CheckpointRoundTrip.assertEveryWrite(referenceIo);
    CheckpointRoundTrip.assertEveryWrite(pagedIo);
  }

  /**
   * A paged arm that writes a metadata file at another step than the unpaged one reads alike: its
   * log, which leaves out the inline versions before the file, is the shorter (7 entries to 8);
   * a sample of the property, from round p40's differential job (fileio 3f23d54).
   */
  /**
   * A soak round's failure (p46b-s-3, seed 8788056792253537831), shrunk: a stale handle's expiry
   * removes a snapshot the runner's own handle still holds, and the runner's next plain step picks
   * a snapshot for its partition statistics from that handle. Its lazy history is its version's in
   * the unpaged catalog, and its version's less what expired since in the paged one, whose pages
   * the expiry collected: each picks among the snapshots the table still has, as a stale step does.
   */
  @Example
  void aPlainStepAfterAStaleExpiryPicksAmongTheSnapshotsTheTableStillHas() {
    aPagedCatalogReadsLikeOneThatNeverPages(
        2, false, LocalCatalogMode.CAS_ML, 8192, false, LocalCatalogMode.CAS_ML, true, 3,
        schedule("FAST_APPEND(2,2,2) LONG_OVERWRITE(2,4,10) LONG_OVERWRITE(10,10,0)"
            + " REPLACE_PARTITIONS(9,6,2) FAST_APPEND(11,1,2) LONG_OVERWRITE(0,2,7)"
            + " MERGE_ROW_DELTA(5,7,10) STALE(11,10,10) EXPIRE_SNAPSHOTS(9,2,5) STALE(1,3,7)"
            + " CHECKPOINT_APPEND(5,6,8) PARTITION_STATISTICS(0,8,10)"));
  }

  /**
   * A soak round's failure (main15c-a3f5-s-5, seed -5543520796581324742), shrunk: a stale handle,
   * loaded before an expiry removed main's older ancestor, cherry-picks a snapshot off main's
   * history. The root behind that ancestor is still in the table, the branch's retention keeping
   * it: the unpaged handle still holds the ancestor and walks on to the root, the paged one's lazy
   * history lacks it, so its walk stops there and the root counted as off main, and the two picked
   * different snapshots. Each walks main's history through the snapshots the table still has, as
   * it picks among them: both count the root off main and reject its pick alike.
   */
  @Example
  void aStaleCherryPickWalksMainsHistoryThroughTheSnapshotsTheTableStillHas() {
    aPagedCatalogReadsLikeOneThatNeverPages(
        2, false, LocalCatalogMode.COMPACT_TM, 8192, false, LocalCatalogMode.COMPACT_TM, false, 0,
        schedule("INSERT_ROW_DELTA(0,0,0) BRANCH_APPEND(0,0,0) FAST_APPEND(0,0,0)"
            + " CHERRY_PICK(0,0,0) FAST_APPEND(0,0,0) STALE(0,0,0) EXPIRE_SNAPSHOTS(0,1,0)"
            + " SET_PROPERTY(0,0,0) ADD_COLUMN(0,0,0) STALE(0,0,0) CHERRY_PICK(0,0,0)"));
  }

  /**
   * A transaction's commit after a replace holds the properties its builder made, which iterate in
   * another order than the catalog's form of the table: the replay check compares an adopted head
   * with the load it replaces as JSON values, since no order of a map is part of a table (the
   * module suite's paged differential failure on the adoption commit, shrunk).
   */
  @Example
  void aCommitHoldingItsPropertiesInAnotherOrderReadsAlike() {
    aPagedCatalogReadsLikeOneThatNeverPages(
        3, false, LocalCatalogMode.CAS_TM, 8192, false, LocalCatalogMode.CAS_ML, false, 2,
        schedule("STALE(0,10,0) LONG_OVERWRITE(7,10,11) REMOVE_PROPERTY(8,0,10)"
            + " FAST_APPEND(11,11,0) STALE(2,1,1) CATALOG_TXN(1,2,6) FAST_APPEND(0,0,11)"
            + " PARTITION_STATISTICS(1,0,11) ADD_PARTITION_FIELD(10,11,6) MERGE_APPEND(9,3,4)"
            + " EQUALITY_DELETE(0,2,6) TRANSACTION(4,0,1) BIG_PROPERTY(6,1,1) MERGE_APPEND(0,5,6)"
            + " STALE(2,1,2) REPLACE(11,9,1) CATALOG_TXN(1,8,0) DELETE_COLUMN(4,0,5)"));
  }

  @Example
  void aPagedArmThatWritesAFileAtAnotherStepReadsAlike() {
    aPagedCatalogReadsLikeOneThatNeverPages(
        2, true, LocalCatalogMode.APPEND_ML, 2048, false, LocalCatalogMode.COMPACT, true, 3,
        schedule("PARTITION_STATISTICS(6,2,6) FAST_APPEND(2,10,1) BRANCH_APPEND(4,2,9)"
            + " UPGRADE(6,11,2) STALE(11,2,1) STALE(11,11,11) MERGE_APPEND(10,10,4)"
            + " ROLLBACK(7,0,10) FAST_APPEND(0,0,1) CHECKPOINT_APPEND(7,9,3) STALE(4,11,7)"
            + " FAST_APPEND(0,11,11) TRANSACTION(1,6,9) INSERT_ROW_DELTA(9,6,8)"
            + " REMOVE_PROPERTY(10,7,2) STALE(10,10,0) STALE(0,11,1) FAST_APPEND(11,2,0)"
            + " STALE(2,10,1) UPGRADE(7,11,4) DELETE_PARTITION(9,1,7) STALE(2,2,11)"
            + " FAST_APPEND(8,5,11) DELETE_COLUMN(5,0,7) FAST_APPEND(10,1,2) STALE(1,2,1)"
            + " REMOVE_PARTITION_FIELD(1,2,0) BRANCH_APPEND(6,10,5) FAST_APPEND(11,11,2)"));
  }

  /**
   * A staged snapshot expired in a catalog transaction that appended to its table first is
   * cleaned up as the pointer catalog's is: the inline catalog's cleanup could not read the
   * transaction's manifest and kept the staged snapshot's file (Bug 162 (txn cleanup lost its
   * manifests)); soak p41-im-s's differential failures, shrunk (p41-im-s-2's diff.4 and
   * p41-im-s-4's diff.2, fileio 8cbb3c4, run with manifests' content).
   */
  @Example
  void aStagedSnapshotExpiredInACatalogTransactionIsCleanedUpAlike() {
    inlineCatalogReadsLikeAPointerCatalog(
        2, true, LocalCatalogMode.APPEND_ML, 2048, true, LocalCatalogMode.APPEND, true,
        schedule("STAGED_APPEND(0,0,0) CATALOG_TXN(1,0,0) FAST_APPEND(0,0,0) FAST_APPEND(0,0,0)"
            + " EXPIRE_SNAPSHOTS(0,0,2)"));
    inlineCatalogReadsLikeAPointerCatalog(
        2, true, LocalCatalogMode.APPEND_ML, 2048, true, LocalCatalogMode.APPEND, true,
        schedule("STAGED_APPEND(0,0,0) FAST_APPEND(0,0,0) FAST_APPEND(0,0,0) CATALOG_TXN(1,0,0)"
            + " FAST_APPEND(0,0,0) OVERWRITE_PARTITION(9,4,4) EXPIRE_SNAPSHOTS(7,2,7)"
            + " FAST_APPEND(1,1,1) ADD_COLUMN(0,0,0) FAST_APPEND(1,1,1) EXPIRE_SNAPSHOTS(0,0,0)"));
  }

  /**
   * A handle loaded before an expiry with cleanup runs a position delete on a data file the expiry
   * deleted, reading its snapshot's manifests, which the expiry removed: the pointer catalog's
   * cleanup deleted their files, and the inline catalog, whose stale handle served their content,
   * committed (Bug 163 (stale handle served expired content)); soak p41-im-s-1's diff.5, shrunk
   * (fileio 8cbb3c4, run with manifests' content). Both now reject it as a stale read.
   */
  @Example
  void aStaleHandleReadsNoManifestAnExpiryRemoved() {
    inlineCatalogReadsLikeAPointerCatalog(
        2, true, LocalCatalogMode.APPEND_ML, 2048, true, LocalCatalogMode.APPEND, true,
        schedule(STALE_WRITER.formatted(2)));
  }

  /**
   * As {@link #aStaleHandleReadsNoManifestAnExpiryRemoved}, but the expiry keeps its files. Where
   * the stale handle's catalog wrote the table out (a pointer writer, which writes its manifests to
   * their files), the inline catalog's handle reads those files, as the pointer catalog's does,
   * and both commit. Where it keeps the table's manifests inline, the content went with the
   * snapshots: the inline catalog rejects the step as a stale read where the pointer catalog
   * commits, which ends the run.
   */
  @Example
  void aStaleHandleOfAnExpiryWithoutCleanupReadsOnlyFiles() {
    inlineCatalogReadsLikeAPointerCatalog(
        2, true, LocalCatalogMode.APPEND_ML, 2048, true, LocalCatalogMode.APPEND, true,
        schedule(STALE_WRITER.formatted(0)));
    inlineCatalogReadsLikeAPointerCatalog(
        2, true, LocalCatalogMode.APPEND_ML, 2048, true, LocalCatalogMode.APPEND_ML, true,
        schedule(STALE_WRITER.formatted(0)));
  }

  // The soak's stale writer, with its expiry's c (2: cleans up files; 0: keeps them)
  private static final String STALE_WRITER =
      "FAST_APPEND(0,0,0) FAST_APPEND(0,0,0) FAST_APPEND(0,0,0) FAST_APPEND(0,0,0)"
          + " STALE(0,0,0) FAST_APPEND(6,5,7) FAST_APPEND(0,1,0) ADD_PARTITION_FIELD(2,5,0)"
          + " CREATE_BRANCH(7,9,6) DELETE_FILE(5,2,7) OVERWRITE_PARTITION(11,7,11)"
          + " REPLACE(8,10,4) FAST_APPEND(1,1,1) ADD_COLUMN(0,0,0) FAST_APPEND(1,1,1)"
          + " EXPIRE_SNAPSHOTS(0,0,%d) STALE(11,10,10) POSITION_DELETE(9,1,9)";

  /**
   * A commit through a handle whose table another handle changed since stages on a refresh in
   * every arm. Round p59-r0's differential failures (fileio bef68c2d, where the test JVM's commits
   * first stage on what their handles hold), shrunk: the first, diff.5's, an equality delete
   * through the runner's handle, which holds the table as its append left it, after a stale
   * handle's delete of every row: staged there, the inline catalog's record merged onto the delete,
   * keeping the manifest of its deleted entries, which the pointer catalog's retry dropped; the
   * second, diff.1's, an equality delete through a stale handle, which the unpaged catalog merged
   * and the paged one, its parent sealed, retried ({@code sealed: parent}): manifest counts and
   * order. Each arm read alike by what its table holds.
   */
  @Example
  void aCommitThroughAHandleAnotherChangedStagesOnARefreshInEveryArm() {
    inlineCatalogReadsLikeAPointerCatalog(
        2, false, LocalCatalogMode.COMPACT_ML, InlineDeltaCodec.APPEND_LIMIT, true,
        LocalCatalogMode.APPEND_ML, true,
        schedule("FAST_APPEND(2,1,1) STALE(0,0,0) DELETE_FILE(3,0,9) EQUALITY_DELETE(8,4,6)"));
    aPagedCatalogReadsLikeOneThatNeverPages(
        3, false, LocalCatalogMode.COMPACT_ML, 2048, false, LocalCatalogMode.CAS_ML, false, 2,
        schedule("OVERWRITE(1,10,11) FAST_APPEND(11,1,0) DELETE_PARTITION(8,0,10) STALE(0,0,0)"
            + " REMOVE_PROPERTY(5,9,8) POSITION_DELETE(9,10,4) CHECKPOINT_APPEND(7,7,9)"
            + " STALE(0,0,0) EQUALITY_DELETE(11,0,0)"));
  }

  /**
   * The runner's own handle, left behind by a stale handle's append and expiry, scans as a handle
   * that scanned does in both catalogs. Its fast append read nothing back, so the pointer catalog's
   * handle had never read its snapshot's list, which the expiry then removed and deleted, where the
   * inline catalog's handle holds its lists with the version it loaded: a delete by name planned on
   * in the inline catalog and failed in the pointer catalog as a stale read (round p60-r0's diff.3,
   * shrunk). The runner reads its handle's list at the end of each step, as {@code loadStale} reads
   * a stale handle's, and both commit the delete.
   */
  @Example
  void theRunnersHandleScansAsAHandleThatScannedDoes() {
    inlineCatalogReadsLikeAPointerCatalog(
        2, false, LocalCatalogMode.COMPACT_ML, 8192, false, LocalCatalogMode.COMPACT_ML, false,
        schedule("FAST_APPEND(0,0,0) STALE(0,0,0) MERGE_APPEND(0,0,0) STALE(0,0,0)"
            + " EXPIRE_SNAPSHOTS(0,0,2) DELETE_BY_NAME(0,0,0)"));
  }

  /**
   * As {@link #theRunnersHandleScansAsAHandleThatScannedDoes}, but a stale handle's delete removed
   * the appended file before the expiry, which removed its manifest: the runner's scan, on the
   * list it holds, reads that manifest, which neither catalog serves (the pointer catalog's cleanup
   * deleted its file; an inline catalog holding its content serves it no longer once it has read
   * the expiry, Bug 163 (stale handle served expired content)), and both reject the step as a
   * stale read. Unread since its own last commit, the inline catalog holding content served it
   * and committed, where the pointer catalog rejected the step: hence each arm's catalog reads the
   * table before each step ({@code readTheTable}).
   */
  @Example
  void theRunnersHandleReadsNoManifestAnExpiryRemoved() {
    inlineCatalogReadsLikeAPointerCatalog(
        2, false, LocalCatalogMode.COMPACT_ML, 8192, false, LocalCatalogMode.COMPACT_ML, false,
        schedule("FAST_APPEND(0,0,0) STALE(0,0,0) DELETE_FILE(0,0,0) STALE(0,0,0)"
            + " EXPIRE_SNAPSHOTS(0,0,2) DELETE_BY_NAME(0,0,0)"));
  }

  /**
   * A replace moved the table to a partitioned spec, a stale handle's expiry removed the snapshots
   * before it, and the runner's handle, loaded before the replace, read for a row delta a manifest
   * the expiry removed: in the pointer catalog, whose expiry kept the file, its commit refreshed
   * and its validation rejected it; in the inline catalog holding content, whose content went with
   * the snapshots, it was a stale read before the refresh. The runner's next append then built its
   * file on the partitioned spec in one catalog and the unpartitioned one in the other, though the
   * catalogs held the same table (round main8im-s-1's diff.5, which ran with manifest content):
   * the runner refreshes its handle after a stale read.
   */
  @Example
  void aStepRejectedAsAStaleReadLeavesTheHandleRefreshed() {
    readsLikeAPointerCatalog(
        3, false, LocalCatalogMode.COMPACT_ML, 2048, false, LocalCatalogMode.CAS_ML, false,
        schedule("CREATE_TAG(0,10,2) FAST_APPEND(11,0,10) LONG_OVERWRITE(4,6,7) SORT_ORDER(8,11,5)"
            + " REPLACE(8,11,11) STALE(2,0,2) EXPIRE_SNAPSHOTS(2,6,9) MERGE_ROW_DELTA(0,4,0)"
            + " FAST_APPEND(11,2,2) CREATE_BRANCH(4,10,11) REMOVE_PROPERTY(4,3,5) STALE(0,0,1)"
            + " OVERWRITE_PARTITION(5,9,7) REPLACE(10,3,0) CREATE_BRANCH(5,9,6)"
            + " EQUALITY_DELETE(5,10,11) STATISTICS(11,2,4) DELETE_FILE(2,5,3) ROLLBACK(7,5,5)"
            + " REMOVE_ROW_DELTA(10,10,11) ADD_COLUMN(5,9,11) SET_LOCATION(9,0,10)"
            + " UPDATE_COLUMN(7,11,3)"),
        Map.of(LogCatalog.INLINE_MANIFEST_CONTENT, "true"));
  }

  /**
   * A handle loaded before an expiry with cleanup reads, after the table moved to a metadata file,
   * a manifest the expiry removed before the move: the pointer catalog's cleanup deleted its file,
   * and the inline catalog's stale handle, its catalog's newest read holding no inline table to
   * judge by, served its content and committed (Bug 210 (evicted table served expired content));
   * soak main15dim-202f-s-3's diff.5, as printed (seed -3500631836936053666, try 137, manifests
   * held in the catalog). Both reject it as a stale read.
   */
  @Example
  void aStaleHandleReadsNoManifestAnExpiryRemovedBeforeTheTableMoved() {
    readsLikeAPointerCatalog(
        2, false, LocalCatalogMode.COMPACT_ML, 2048, true, LocalCatalogMode.COMPACT_TM, true,
        schedule("POSITION_DELETE(10,11,10) REMOVE_REF(10,7,1) REPLACE(5,4,1) STALE(11,1,0)"
            + " RENAME_COLUMN(3,11,11) UPGRADE(4,7,9) CHERRY_PICK(1,2,5) STAGED_APPEND(5,11,8)"
            + " OVERWRITE(3,2,5) FAST_APPEND(0,2,0) FAST_APPEND(1,1,11) STATISTICS(2,0,4)"
            + " RETENTION(11,5,6) STALE(10,10,2) CHERRY_PICK(8,7,4) ROLLBACK(6,10,2)"
            + " LONG_OVERWRITE(4,8,4) DELETE_PARTITION(3,6,10) EXPIRE_SNAPSHOTS(5,8,2)"
            + " BIG_PROPERTY(10,3,10) INSERT_ROW_DELTA(2,10,7) REPLACE(2,10,2) STALE(9,9,0)"
            + " REMOVE_ROW_DELTA(1,3,9) CHERRY_PICK(1,7,6) OVERWRITE_PARTITION(6,0,10)"
            + " MERGE_ROW_DELTA(11,10,11) RETENTION(1,9,3) EXPIRE_SNAPSHOTS(8,9,5)"),
        Map.of(LogCatalog.INLINE_MANIFEST_CONTENT, "true"));
  }

  /** A schedule as a trace prints it: {@code KIND(a,b,c)} for each command. */
  private static List<TableScript.Cmd> schedule(String trace) {
    List<TableScript.Cmd> schedule = new ArrayList<>();
    java.util.regex.Matcher command =
        java.util.regex.Pattern.compile("([A-Z_]+)\\((\\d+),(\\d+),(\\d+)\\)").matcher(trace);
    while (command.find()) {
      schedule.add(new TableScript.Cmd(
          TableScript.Kind.valueOf(command.group(1)), Integer.parseInt(command.group(2)),
          Integer.parseInt(command.group(3)), Integer.parseInt(command.group(4))));
    }
    return schedule;
  }

  private static Map<String, String> paging(Map<String, String> properties, int block, int window) {
    Map<String, String> paged = new java.util.HashMap<>(properties);
    paged.put(LogCatalogProperties.SNAPSHOT_BLOCK, String.valueOf(block));
    paged.put(LogCatalogProperties.SNAPSHOT_WINDOW, String.valueOf(window));
    return paged;
  }

  /** The most blocks the newest catalog in {@code io} seals of one of the script's tables. */
  private static int sealedBlocks(InMemoryAtomicFileIO io) {
    CatalogState state =
        LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", Map.of()).log().read().state();
    int most = 0;
    for (org.apache.iceberg.catalog.TableIdentifier id :
        List.of(TableScript.ID, TableScript.OTHER)) {
      if (state.isInlineTable(id)) {
        most = Math.max(most, state.sealedBlocks(state.tableId(id)).size());
      }
    }
    return most;
  }

  @Provide
  Arbitrary<LocalCatalogMode> inlineModes() {
    return Arbitraries.of(LocalCatalogMode.fileModes()).filter(m -> m.inlineTM);
  }

  @Provide
  Arbitrary<LocalCatalogMode> otherModes() {
    return Arbitraries.of(LocalCatalogMode.fileModes());
  }

  /** A commit's first attempt refreshes, as Iceberg's do: see the class's comment. */
  private static final Map<String, String> REFRESHING =
      Map.of(LogCatalogProperties.COMMIT_REFRESH, "always");

  private static Map<String, String> with(Map<String, String> base, Map<String, String> extra) {
    Map<String, String> merged = new java.util.HashMap<>(base);
    merged.putAll(extra);
    return merged;
  }

  private static Map<String, String> properties(int maxUpdateSize, boolean gzip) {
    return Map.of(
        FileIOCatalog.INLINE_MAX_UPDATE_SIZE, String.valueOf(maxUpdateSize),
        FileIOCatalog.INLINE_TM_CODEC, gzip ? "gzip" : "structural",
        LogCatalogProperties.COMMIT_REFRESH, "always");
  }

  @Provide
  Arbitrary<Integer> maxUpdateSizes() {
    return Arbitraries.of(2048, 8192, InlineDeltaCodec.APPEND_LIMIT);
  }

  @Provide
  Arbitrary<List<TableScript.Cmd>> schedules() {
    Arbitrary<List<TableScript.Cmd>> plain = TableScript.schedules();
    return Arbitraries.frequencyOf(
        net.jqwik.api.Tuple.of(3, plain),
        net.jqwik.api.Tuple.of(1, net.jqwik.api.Combinators.combine(
                plain, Arbitraries.integers().between(0, 30), Arbitraries.of(0, 2))
            .as(TestInlineDifferentialProperties::withTurnover)));
  }

  /**
   * {@code schedule} with a schema's turnover spliced in at {@code at}: an append, a column added,
   * another append, then an expiry that keeps one snapshot and removes the schemas no snapshot it
   * keeps names, cleaning up the expired snapshots' files too if {@code c} is 2. The first append's
   * manifest outlives the schema it was written with, which a catalog holding its content writes
   * to its file first (INLINE_MANIFESTS.md MD9); and the expiry's cleanup reads the manifests the
   * pool dropped. A schedule picks this sequence rarely by chance (2026-12-01: in no run of 200).
   */
  private static List<TableScript.Cmd> withTurnover(
      List<TableScript.Cmd> schedule, int at, int c) {
    List<TableScript.Cmd> spliced = new ArrayList<>(schedule);
    spliced.addAll(Math.min(at, schedule.size()), List.of(
        new TableScript.Cmd(TableScript.Kind.FAST_APPEND, 1, 1, 1),
        new TableScript.Cmd(TableScript.Kind.ADD_COLUMN, 0, 0, 0),
        new TableScript.Cmd(TableScript.Kind.FAST_APPEND, 1, 1, 1),
        new TableScript.Cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 0, 0, c)));
    return spliced;
  }

  /** Whether the wall clock has stepped in this try; notes the first step in the trace. */
  private static boolean clockStepped(ClockSteps clock, StringBuilder trace) {
    boolean noted = trace.indexOf(CLOCK_STEPPED) >= 0;
    boolean stepped = clock.stepped();
    if (stepped && !noted) {
      trace.append(CLOCK_STEPPED).append('\n');
    }
    return stepped;
  }

  private static Table roundTripJava(Table table) {
    try {
      return org.apache.iceberg.TestHelpers.roundTripSerialize(table);
    } catch (java.io.IOException | ClassNotFoundException e) {
      throw new AssertionError("the table does not serialize", e);
    }
  }

  private static final String CLOCK_STEPPED =
      "(the wall clock stepped: clock-ordered metadata columns are not compared from here on)";

  /**
   * Reads the tables from each storage with a fresh pointer-mode reader and compares, all but the
   * clock-ordered metadata columns if the wall clock has stepped; and the second arm's table
   * with what a worker reads of it, sent by SerializableTable (by Java serialization and by Kryo).
   * {@code arms} names the two in a difference.
   */
  private static void compare(
      InMemoryAtomicFileIO pointerIo, InMemoryAtomicFileIO inlineIo, String[] arms,
      StringBuilder trace, boolean clockStepped,
      java.util.function.Predicate<String> rejected) {
    try {
      compareTables(pointerIo, inlineIo, arms, trace, clockStepped, rejected);
    } catch (RuntimeException e) {
      // A table that cannot be read (a manifest neither inline nor a file: INLINE_MANIFESTS.md
      // MI2) fails the run with the steps that led to it
      throw new AssertionError(
          "reading the tables failed: " + e + String.format("%ntrace:%n%s", trace), e);
    }
  }

  private static void compareTables(
      InMemoryAtomicFileIO pointerIo, InMemoryAtomicFileIO inlineIo, String[] arms,
      StringBuilder trace, boolean clockStepped,
      java.util.function.Predicate<String> rejected) {
    LogCatalog pointerReader =
        LocalCatalogMode.APPEND.catalog(pointerIo, WAREHOUSE, "c", Map.of());
    LogCatalog inlineReader =
        LocalCatalogMode.APPEND.catalog(inlineIo, WAREHOUSE, "c", Map.of());
    Table referenceTable = pointerReader.loadTable(TableScript.ID);
    Map<String, String> expected = TableViews.physical(referenceTable, clockStepped);
    Table inlineTable = inlineReader.loadTable(TableScript.ID);
    Map<String, String> actual = TableViews.physical(inlineTable, clockStepped);
    // A worker sent the table (SerializableTable, as Spark and Flink send it) reads it as the table
    List<String> differences = new ArrayList<>();
    for (String serializer : List.of("java", "kryo")) {
      Table copy = org.apache.iceberg.SerializableTable.copyOf(inlineTable);
      Table shipped = serializer.equals("java") ? roundTripJava(copy)
          : TestSerializableInlineTable.kryoRoundTrip(copy);
      Map<String, String> view = TableViews.physical(shipped, clockStepped);
      java.util.Set<String> items = new java.util.TreeSet<>(actual.keySet());
      items.addAll(view.keySet());
      for (String item : items) {
        if (!java.util.Objects.equals(actual.get(item), view.get(item))) {
          differences.add(String.format("%s (shipped by %s):%n    table:   %s%n    shipped: %s",
              item, serializer, actual.get(item), view.get(item)));
        }
      }
    }
    Table inlineOther = inlineReader.loadTable(TableScript.OTHER);
    Table referenceOther = pointerReader.loadTable(TableScript.OTHER);
    TableViews.physical(referenceOther, clockStepped)
        .forEach((key, value) -> expected.put(TableScript.OTHER.name() + ": " + key, value));
    TableViews.physical(inlineOther, clockStepped)
        .forEach((key, value) -> actual.put(TableScript.OTHER.name() + ": " + key, value));
    if (arms == POINTER) {
      shorterLogOnceWritten(expected, actual, "", inlineTable, differences);
      shorterLogOnceWritten(
          expected, actual, TableScript.OTHER.name() + ": ", inlineOther, differences);
    } else {
      logsOnceEitherWritten(expected, actual, "", referenceTable, inlineTable);
      logsOnceEitherWritten(
          expected, actual, TableScript.OTHER.name() + ": ", referenceOther, inlineOther);
    }
    // The data, delete and statistics files each arm's storage still holds: a cleanup that keeps in
    // one what the other's deletes is a leak (an expiry's cleanup that cannot read the manifests of
    // the snapshots it removed: INLINE_MANIFESTS.md), one that deletes what the other keeps a loss
    expected.put("data files held", dataFiles(pointerIo, rejected));
    actual.put("data files held", dataFiles(inlineIo, rejected));
    java.util.Set<String> keys = new java.util.TreeSet<>(expected.keySet());
    keys.addAll(actual.keySet());
    for (String key : keys) {
      if (!java.util.Objects.equals(expected.get(key), actual.get(key))) {
        differences.add(String.format("%s:%n    %-8s %s%n    %-8s %s",
            key, arms[0] + ":", expected.get(key), arms[1] + ":", actual.get(key)));
      }
    }
    String stored =
        ((HasTableOperations) inlineTable).operations().current().metadataFileLocation();
    Statistics.label("inline table stored")
        .collect(stored != null && stored.startsWith("inline://") ? "inline" : "metadata file");
    if (!differences.isEmpty()) {
      throw new AssertionError("the " + arms[1] + " catalog reads differently:\n  "
          + String.join("\n  ", differences.subList(0, Math.min(4, differences.size())))
          + "\ntrace:\n" + trace);
    }
  }
  /**
   * A metadata file the inline catalog writes for a table names in its log none of the versions
   * the table kept inline (docs/ENGINE_INTEGRATION.md E7), so from the first one the inline
   * catalog writes for a table, its log may be shorter than the pointer catalog's, never longer:
   * each later version adds one entry to both, trimmed to the same bound. While the inline log is
   * shorter, the file is the table's metadata or an entry of its log, since a trim drops the
   * oldest entries first and reaches it only once the log is at the bound, as the pointer
   * catalog's is. So while the table is inline and its log names only inline versions, the two
   * are compared as every other item is; otherwise this takes the log's items ({@code prefix}
   * naming the table) out of both views and records a longer inline log in {@code differences}.
   */
  private static void shorterLogOnceWritten(
      Map<String, String> pointer, Map<String, String> inline, String prefix,
      Table inlineTable, List<String> differences) {
    boolean written = written(inlineTable);
    Statistics.label("inline table's log names a file").collect(written);
    if (!written) {
      return;
    }
    int pointerLength = Integer.parseInt(pointer.get(prefix + TableViews.METADATA_LOG_LENGTH));
    int inlineLength = Integer.parseInt(inline.get(prefix + TableViews.METADATA_LOG_LENGTH));
    if (inlineLength > pointerLength) {
      differences.add(String.format(
          "%smetadata log longer than the pointer catalog's: %d > %d",
          prefix, inlineLength, pointerLength));
    }
    for (String item : TableViews.METADATA_LOG) {
      pointer.remove(prefix + item);
      inline.remove(prefix + item);
    }
  }

  /**
   * Two inline catalogs, one paged and one not, write a table's metadata files at different steps
   * (paging changes what a record holds, so when an update is too large to keep inline), and each
   * leaves out of a file it writes the versions the table kept inline before it (E7): from the
   * first file either writes for a table, either log may be the shorter. Past a file's write, an
   * arm's log holds that write and what followed, as the other's ends; so once the arm's log no
   * longer names the file, a trim has dropped it, the log is at its bound and the two agree again.
   * So while neither arm's table is a metadata file or names one in its log, the two logs are
   * compared as every other item is; otherwise this takes the log's items ({@code prefix} naming
   * the table) out of both views.
   */
  private static void logsOnceEitherWritten(
      Map<String, String> unpaged, Map<String, String> paged, String prefix,
      Table unpagedTable, Table pagedTable) {
    boolean written = written(unpagedTable) || written(pagedTable);
    Statistics.label("either arm's log names a file").collect(written);
    if (written) {
      for (String item : TableViews.METADATA_LOG) {
        unpaged.remove(prefix + item);
        paged.remove(prefix + item);
      }
    }
  }

  /** Whether {@code table} is stored in a metadata file or its log names one. */
  private static boolean written(Table table) {
    TableMetadata metadata = ((HasTableOperations) table).operations().current();
    return !isInline(metadata.metadataFileLocation())
        || metadata.previousFiles().stream().anyMatch(entry -> !isInline(entry.file()));
  }

  private static boolean isInline(String location) {
    return location != null && location.startsWith("inline://");
  }


}
