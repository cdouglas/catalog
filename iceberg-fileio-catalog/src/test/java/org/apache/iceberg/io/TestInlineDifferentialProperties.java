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
    Map<String, String> inlineProperties = properties(maxUpdateSize, gzip);
    ClockSteps clock = new ClockSteps();
    InMemoryAtomicFileIO pointerIo = new InMemoryAtomicFileIO();
    InMemoryAtomicFileIO inlineIo = new InMemoryAtomicFileIO();
    LogCatalog pointer = LocalCatalogMode.APPEND.catalog(pointerIo, WAREHOUSE, "c", Map.of());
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
            LocalCatalogMode.APPEND.catalog(pointerIo, WAREHOUSE, "c", Map.of()),
            formatVersion, partitioned, new StringBuilder());
    TableScript.Runner i =
        new TableScript.Runner(inline,
            otherMode.catalog(inlineIo, WAREHOUSE, "c", properties(maxUpdateSize, otherGzip)),
            formatVersion, partitioned, trace);
    compare(pointerIo, inlineIo, POINTER, trace, clockStepped(clock, trace));
    for (List<TableScript.Cmd> step : TableScript.steps(schedule)) {
      RuntimeException pointerRejected = p.run(step);
      clock.stepped();
      RuntimeException inlineRejected = i.run(step);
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
      compare(pointerIo, inlineIo, POINTER, trace, clockStepped(clock, trace));
    }
    Statistics.label("wall clock")
        .collect(clock.stepped() ? "stepped: clock-ordered columns not compared" : "steady");
    // Every catalog file either catalog wrote conforms to catalog.proto and survives a checkpoint.
    CheckpointRoundTrip.assertEveryWrite(pointerIo);
    CheckpointRoundTrip.assertEveryWrite(inlineIo);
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
   * delta against the builder, which replay skips on a table with sealed blocks. Iceberg's
   * producers refresh before they commit, so a record that needs a sealed snapshot it lacks is
   * rare here; {@link TestRebaseProperties} compares the admission of one that lands behind a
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
    compare(referenceIo, pagedIo, PAGED, trace, clockStepped(clock, trace));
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
      compare(referenceIo, pagedIo, PAGED, trace, clockStepped(clock, trace));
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

  private static Map<String, String> properties(int maxUpdateSize, boolean gzip) {
    return Map.of(
        FileIOCatalog.INLINE_MAX_UPDATE_SIZE, String.valueOf(maxUpdateSize),
        FileIOCatalog.INLINE_TM_CODEC, gzip ? "gzip" : "structural");
  }

  @Provide
  Arbitrary<Integer> maxUpdateSizes() {
    return Arbitraries.of(2048, 8192, InlineDeltaCodec.APPEND_LIMIT);
  }

  @Provide
  Arbitrary<List<TableScript.Cmd>> schedules() {
    return TableScript.schedules();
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
      StringBuilder trace, boolean clockStepped) {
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
