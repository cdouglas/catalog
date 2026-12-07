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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.statistics.Statistics;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.intentlog.Replay;
import org.intentlog.memory.InMemorySharedLog;
import org.intentlog.wire.LogEnvelope;
import org.junit.jupiter.api.Test;

/**
 * The contract every conflict encoding meets ({@link ConflictEncoding}), which each encoding's
 * test extends, as a log provider's test extends {@code SharedLogContract}.
 *
 * <p>A generated schedule ({@link TableScript}) builds a table on a catalog under the encoding,
 * on a shared log. Then an operation R runs, and just before its first record is appended a
 * window of other commands commits through another catalog, so R's record lands on a table that
 * may have changed since R read it. The record is kept. After R, an extension of further commands
 * runs, which can take the table anywhere: expiry, rollbacks, schema and partition-spec changes
 * that reuse ids, eviction from inline storage and re-inlining (with a small inline update limit),
 * renames away and back, and R's own retry, whose snapshot and manifests R's record names too.
 * The window's and the extension's writers may store tables otherwise than R's (pointer, inline TM
 * or inline ML), and {@link #aRecordPastAListFileWritersCommitIsJudgedAlike} runs C1's race. Each
 * try checks that:
 *
 * <ul>
 *   <li>judging R's record where it landed, on a replay of the log up to it, is what the log's
 *       replay did with it (deterministic, S1), and so is a second judgment, with the same state
 *       after an admitted apply;
 *   <li>a record the encoding rejected where it landed is rejected again at every point of the
 *       extension, where a copy of it could land later (stable, S2);
 *   <li>a copy the encoding admits anywhere applies without throwing (total: admits implies the
 *       merge), and every replay of the log, through each observe, succeeds;
 *   <li>where R's record applies, each table it updates moves one past its version there (S3,
 *       which the stamps' stability rests on);
 *   <li>an action the encoding cannot see into (a pointer table's, a full or location payload, a
 *       read pin, a pinned update) is admitted only on its base version (coarsens when blind);
 *   <li>the witness of each of its table actions, where it landed and wherever a copy is judged,
 *       reads only stamps the encoding's state keeps ({@link ConcernStamps.Layout}): one it does
 *       not keep no change moves.
 * </ul>
 *
 * And a read witness, a serializable catalog transaction's read of a table's refs (errata D12),
 * judged after each command of an extension, is admitted only where each ref it read names the
 * snapshot it did and the table's schema, which a branch's scan reads with, is the one it read
 * (Bug 120), once rejected stays rejected (S2), and reads only stamps the encoding keeps.
 *
 * Whether an admitted record is what its operation would commit is {@code TestRebaseProperties}'s
 * to check.
 */
abstract class ConflictEncodingContract {

  private static final String WAREHOUSE = "mem:///warehouse";
  private static final String LOCATION = WAREHOUSE + "/catalog-c";
  private static final TableIdentifier AWAY = TableIdentifier.of("ns", "away");

  /** The name of the encoding under test. */
  abstract String encoding();

  /** The stamps the encoding under test keeps of a table; 0 for an encoding that keeps none. */
  final int stamps() {
    ConflictEncoding<?> encoding = ConflictEncodings.byName(encoding());
    return encoding instanceof ConcernEncoding ? ((ConcernEncoding) encoding).layout().size() : 0;
  }

  /**
   * A state with every stamp the encoding keeps at 1 is one packed field: a tag, a length, a
   * varint each; a state with none moved is no bytes; both decode as they were.
   */
  @Test
  void itsStateIsOnePackedField() {
    EncodingState.Codec codec = ConflictEncodings.byName(encoding()).stateCodec();
    EncodingState empty = codec.empty();
    assertThat(codec.encode(empty)).isEmpty();
    assertThat(codec.decode(new byte[0])).isEqualTo(empty);
    if (!(empty instanceof ConcernStamps)) {
      assertThat(stamps()).isZero();
      return;
    }
    ConcernStamps stamps = (ConcernStamps) empty.copy();
    stamps.stampAll(1);
    byte[] bytes = codec.encode(stamps);
    int n = stamps();
    int length = n < 128 ? 1 : 2;
    assertThat(bytes).hasSize(1 + length + n);
    assertThat(bytes[0]).isEqualTo((byte) 0x0a); // field 1, length-delimited
    for (int i = 1 + length; i < bytes.length; i++) {
      assertThat(bytes[i]).isEqualTo((byte) 1);
    }
    assertThat(codec.decode(bytes)).isEqualTo(stamps);
    assertThat(codec.decode(bytes)).isNotEqualTo(empty);
  }

  /**
   * The catalogs and log of a try, after its prefix: R's writer, the racer's, which commits the
   * window, and the extender's, which commits the extension. If {@code merging}, the tables merge
   * manifests ({@code commit.manifest.min-count-to-merge} 2) and data commands add one to three
   * files (C2 (retry oracle never merges manifests)), so records remove and write manifests that
   * keep older files. The racer and the extender store tables in the modes {@code windowWriter}
   * and {@code extensionWriter} (null: R's {@code mode}), drawn apart from R's (C1 (list-file
   * snapshots stamp nothing)): a writer that does not inline manifest lists commits a snapshot
   * with a list file, which sends no manifests.
   */
  private final class Fixture {
    final LogCatalog catalog;
    final LogCatalog other;
    final InMemorySharedLog log;
    final TableScript.Runner writer;
    final TableScript.Runner racer;
    final TableScript.Runner extender;

    Fixture(int formatVersion, boolean partitioned, LocalCatalogMode mode,
        LocalCatalogMode windowWriter, LocalCatalogMode extensionWriter,
        boolean smallInlineUpdates, boolean merging, List<TableScript.Cmd> prefix,
        StringBuilder trace) {
      Map<String, String> properties = new HashMap<>();
      properties.put(LogCatalogProperties.CONFLICT_ENCODING, encoding());
      properties.put(
          CatalogProperties.TABLE_DEFAULT_PREFIX + TableProperties.COMMIT_MIN_RETRY_WAIT_MS, "0");
      if (smallInlineUpdates) {
        properties.put(LogCatalog.INLINE_MAX_UPDATE_SIZE, "2048");
      }
      if (merging) {
        properties.put(
            CatalogProperties.TABLE_DEFAULT_PREFIX + TableProperties.MANIFEST_MIN_MERGE_COUNT, "2");
      }
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      this.catalog = mode.catalog(io, WAREHOUSE, "c", properties);
      this.log = LocalCatalogMode.sharedLog(io, LOCATION);
      catalog.createNamespace(Namespace.of("ns"));
      this.writer = new TableScript.Runner(catalog, formatVersion, partitioned, trace)
          .severalFiles(merging);
      for (List<TableScript.Cmd> step : TableScript.steps(prefix)) {
        writer.run(step);
      }
      LocalCatalogMode window = windowWriter != null ? windowWriter : mode;
      LocalCatalogMode extension = extensionWriter != null ? extensionWriter : mode;
      this.other = window.catalog(io, WAREHOUSE, "c", properties);
      this.racer = new TableScript.Runner(other, "w", trace).severalFiles(merging);
      this.extender = extension == window ? racer
          : new TableScript.Runner(extension.catalog(io, WAREHOUSE, "c", properties), "x", trace)
              .severalFiles(merging);
    }
  }

  @Property(tries = 150)
  void anEncodingIsDeterministicStableAndTotal(
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("modes") LocalCatalogMode mode,
      @ForAll boolean smallInlineUpdates,
      @ForAll("prefixes") List<TableScript.Cmd> prefix,
      @ForAll("windows") List<TableScript.Cmd> window,
      @ForAll("operations") TableScript.Cmd r,
      @ForAll("extensions") List<TableScript.Cmd> extension,
      @ForAll @IntRange(min = -1, max = 5) int renameAt,
      @ForAll boolean merging,
      @ForAll("writers") LocalCatalogMode windowWriter,
      @ForAll("writers") LocalCatalogMode extensionWriter,
      @ForAll("branchExtensions") List<TableScript.Cmd> branchExtension) {
    race(formatVersion, partitioned, mode, windowWriter, extensionWriter, smallInlineUpdates,
        merging, prefix, window, r, extension, renameAt, branchExtension);
  }

  /**
   * C1's race (C1 (list-file snapshots stamp nothing), Bug 97 (list-file writers stamp no
   * partition)): on a partitioned table, R, by a writer that inlines manifest lists, commits on main
   * in partition p (validating there, or adding data there); just before its record, a writer that
   * does not inline lists (inline TM) commits data on main in p, whose snapshot has a list file and
   * sends no manifests; the extension starts with an append to another partition by a writer that
   * does, which gives the branch an inline head list again. A record rejected where it landed (on a
   * head whose list is a file, or a change in p) must stay rejected after it (S2): a writer that
   * read past the rejection retries, and a copy of the record in flight must not apply too.
   */
  @Property(tries = 150)
  void aRecordPastAListFileWritersCommitIsJudgedAlike(
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll("prefixes") List<TableScript.Cmd> prefix,
      @ForAll("listFileRaces") List<TableScript.Cmd> race,
      @ForAll("extensions") List<TableScript.Cmd> extension,
      @ForAll boolean merging) {
    List<TableScript.Cmd> extended = new ArrayList<>();
    extended.add(race.get(2));
    extended.addAll(extension);
    race(formatVersion, true, LocalCatalogMode.MEMLOG_ML, LocalCatalogMode.MEMLOG_TM,
        LocalCatalogMode.MEMLOG_ML, false, merging, prefix, List.of(race.get(1)), race.get(0),
        extended, -1, null);
  }

  /** Whether the encoding under test merges a blind record onto its branch's head. */
  private boolean mergesBlindRecords() {
    return !encoding().equals(LamportEncoding.NAME)
        && !encoding().equals(LamportMinusPropertiesEncoding.NAME)
        && !encoding().equals(ConcernVectorEncoding.NAME);
  }

  /**
   * An append whose parent an expiry kept, the expiry removing only older snapshots (and, a
   * branch's case, after an append to its branch): every encoding that merges it there does, and
   * the copy applies. A removal of snapshots its record does not build on changes nothing it
   * reads.
   */
  @Test
  void aRecordWhoseParentOutlivesAnExpiryOfOlderSnapshotsMerges() {
    for (boolean appended : new boolean[] {false, true}) {
      Stale stale = new Stale(encoding(), LocalCatalogMode.MEMLOG_ML);
      stale.race(() -> {
        if (appended) {
          stale.other.loadTable(Stale.ID).newFastAppend().appendFile(Stale.file("w")).commit();
        }
        stale.other.loadTable(Stale.ID).expireSnapshots().expireOlderThan(Long.MAX_VALUE)
            .retainLast(appended ? 2 : 1).cleanExpiredFiles(false).commit();
      });
      boolean merges = appended ? mergesBlindRecords()
          : !encoding().equals(LamportEncoding.NAME)
              && !encoding().equals(LamportMinusPropertiesEncoding.NAME);
      String why = stale.judgedWhereItLanded();
      assertThat(why == null)
          .as("%s, %s: %s", encoding(), appended ? "after an append" : "alone", why)
          .isEqualTo(merges);
      assertThat(stale.parentKept()).isTrue();
    }
  }

  /**
   * An append whose parent an expiry removed, after an append to its branch: every encoding
   * rejects it, and a copy of it stays rejected after further appends and expiries (S2). Its
   * delta is a change of its parent's list.
   */
  @Test
  void aRecordWhoseParentWasRemovedIsRejected() {
    Stale stale = new Stale(encoding(), LocalCatalogMode.MEMLOG_ML);
    stale.race(() -> {
      stale.other.loadTable(Stale.ID).newFastAppend().appendFile(Stale.file("w")).commit();
      stale.other.loadTable(Stale.ID).expireSnapshots().expireOlderThan(Long.MAX_VALUE)
          .retainLast(1).cleanExpiredFiles(false).commit();
    });
    assertThat(stale.parentKept()).isFalse();
    String why = stale.judgedWhereItLanded();
    assertThat(why).isNotNull();
    if (mergesBlindRecords()) {
      assertThat(why).isEqualTo("removal: its parent");
    }
    stale.other.loadTable(Stale.ID).newFastAppend().appendFile(Stale.file("x")).commit();
    stale.assertCopyRejected();
    stale.other.loadTable(Stale.ID).expireSnapshots().expireOlderThan(Long.MAX_VALUE)
        .retainLast(1).cleanExpiredFiles(false).commit();
    stale.assertCopyRejected();
  }

  /**
   * A record rejected where it landed stays rejected once its retry's snapshot is removed (S2):
   * R's append, by a writer that inlines manifest lists, lands past a commit by one that does not
   * (its branch's head has a list file, which the merge cannot build on), and its retry commits
   * the same snapshot id and manifest (Iceberg's producers keep them across retries). Appends
   * then give main an inline head and merge R's manifest into another, and an expiry removes R's
   * retry's snapshot and the next, a tag keeping R's parent. A copy of R's record landing there
   * must not add R's files a second time: the snapshot its retry added since its base is gone.
   */
  @Test
  void aRejectedRecordStaysRejectedOnceItsRetrysSnapshotIsRemoved() {
    Stale stale = new Stale(encoding(), LocalCatalogMode.MEMLOG_ML);
    stale.writer.loadTable(Stale.ID).manageSnapshots().createTag("keep", stale.parent).commit();
    LogCatalog listFiles = LocalCatalogMode.MEMLOG_TM.catalog(
        stale.io, WAREHOUSE, "c", Stale.properties(encoding()));
    stale.race(() -> listFiles.loadTable(Stale.ID).newFastAppend().appendFile(Stale.file("w"))
        .commit());
    assertThat(stale.judgedWhereItLanded()).isNotNull();
    long retried = stale.writer.loadTable(Stale.ID).currentSnapshot().snapshotId();
    stale.other.loadTable(Stale.ID).newFastAppend().appendFile(Stale.file("y")).commit();
    long next = stale.other.loadTable(Stale.ID).currentSnapshot().snapshotId();
    stale.assertCopyRejected();
    stale.other.loadTable(Stale.ID).newAppend().appendFile(Stale.file("z")).commit(); // merges
    stale.assertCopyRejected();
    stale.other.loadTable(Stale.ID).expireSnapshots().expireSnapshotId(retried)
        .cleanExpiredFiles(false).commit();
    stale.assertCopyRejected();
    stale.other.loadTable(Stale.ID).expireSnapshots().expireSnapshotId(next)
        .cleanExpiredFiles(false).commit();
    assertThat(stale.parentKept()).isTrue();
    stale.assertCopyRejected();
  }

  /**
   * A table with two appends on a shared log, an append R staged on its head by {@code writer},
   * and R's first record kept as it is appended, just after a race by other writers.
   */
  private static final class Stale {
    static final TableIdentifier ID = TableIdentifier.of("ns", "s");
    final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    final InMemorySharedLog log = LocalCatalogMode.sharedLog(io, LOCATION);
    final LogCatalog writer;
    final LogCatalog other;
    final long parent;
    byte[] record;
    int position = -1;

    Stale(String encoding, LocalCatalogMode mode) {
      Map<String, String> properties = properties(encoding);
      this.writer = mode.catalog(io, WAREHOUSE, "c", properties);
      writer.createNamespace(Namespace.of("ns"));
      writer.createTable(ID,
          new org.apache.iceberg.Schema(org.apache.iceberg.types.Types.NestedField.required(
              1, "id", org.apache.iceberg.types.Types.LongType.get())),
          org.apache.iceberg.PartitionSpec.unpartitioned(),
          Map.of(TableProperties.FORMAT_VERSION, "2"));
      writer.loadTable(ID).newFastAppend().appendFile(file("a")).commit();
      writer.loadTable(ID).newFastAppend().appendFile(file("b")).commit();
      this.parent = writer.loadTable(ID).currentSnapshot().snapshotId();
      this.other = mode.catalog(io, WAREHOUSE, "c", properties);
    }

    static Map<String, String> properties(String encoding) {
      Map<String, String> properties = new HashMap<>();
      properties.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      properties.put(
          CatalogProperties.TABLE_DEFAULT_PREFIX + TableProperties.COMMIT_MIN_RETRY_WAIT_MS, "0");
      properties.put(
          CatalogProperties.TABLE_DEFAULT_PREFIX + TableProperties.MANIFEST_MIN_MERGE_COUNT, "2");
      return properties;
    }

    static org.apache.iceberg.DataFile file(String name) {
      return org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
          .withPath("mem:///data/" + name + ".parquet").withFileSizeInBytes(10)
          .withRecordCount(1).build();
    }

    /** Commits R, an append staged on the table's head, with {@code window} run just before. */
    void race(Runnable window) {
      boolean[] in = {false};
      boolean[] landing = {false};
      log.intercept(new InMemorySharedLog.Interceptor() {
        @Override
        public InMemorySharedLog.WriteFault beforeWrite(
            InMemorySharedLog.Request request, byte[] payload) {
          if (request == InMemorySharedLog.Request.APPEND && record == null && !in[0]) {
            record = payload;
            in[0] = true;
            try {
              window.run();
            } finally {
              in[0] = false;
            }
            landing[0] = true;
          }
          return InMemorySharedLog.WriteFault.NONE;
        }

        @Override
        public void afterLanding(InMemorySharedLog.Request request) {
          if (landing[0] && request == InMemorySharedLog.Request.APPEND) {
            landing[0] = false;
            position = log.records().size() - 1;
          }
        }
      });
      try {
        writer.loadTable(ID).newFastAppend().appendFile(file("r")).commit();
      } finally {
        log.intercept(new InMemorySharedLog.Interceptor() {});
      }
      assertThat(record).isNotNull();
    }

    /** Why R's record was rejected where it landed; null if it applied there. */
    String judgedWhereItLanded() {
      CatalogState.Builder there = replay(log, position, null).builder();
      String why = intention(record).explain(there);
      boolean applied = replay(log, position + 1, LogEnvelope.decodeRecord(record).id())
          .outcome() == Replay.Outcome.APPLIED;
      assertThat(applied).as("the log's replay, against the judgment %s", why)
          .isEqualTo(why == null);
      return why;
    }

    /** Checks that a copy of R's record landing at the log's tail is rejected. */
    void assertCopyRejected() {
      CatalogState.Builder tail = replay(log, log.records().size(), null).builder();
      assertThat(intention(record).explain(tail)).as("a copy of R's record at the tail")
          .isNotNull();
    }

    /** Whether the table has R's parent at the log's tail. */
    boolean parentKept() {
      return other.loadTable(ID).snapshot(parent) != null;
    }
  }

  /**
   * One try of the contract's race: R on the table the prefix built, the window committed by the
   * racer just before R's first record, the extension by the extender after it ({@link Fixture}),
   * the table renamed away and back before the extension's {@code renameAt}-th command.
   */
  private void race(int formatVersion, boolean partitioned, LocalCatalogMode mode,
      LocalCatalogMode windowWriter, LocalCatalogMode extensionWriter, boolean smallInlineUpdates,
      boolean merging, List<TableScript.Cmd> prefix, List<TableScript.Cmd> window,
      TableScript.Cmd r, List<TableScript.Cmd> extension, int renameAt,
      List<TableScript.Cmd> branchExtension) {
    StringBuilder trace = new StringBuilder(String.format(
        "%s v%d %s, %s%s%s%nprefix %s%nwindow %s%s%nR %s%nextension %s%s, rename at %d%n",
        encoding(), formatVersion, partitioned ? "partitioned" : "unpartitioned", mode,
        smallInlineUpdates ? ", small inline updates" : "",
        merging ? ", merging manifests of several files" : "", prefix, window,
        windowWriter != null ? " by " + windowWriter : "", r, extension,
        extensionWriter != null ? " by " + extensionWriter : "", renameAt));
    Fixture fixture = new Fixture(formatVersion, partitioned, mode, windowWriter, extensionWriter,
        smallInlineUpdates, merging, prefix, trace);
    InMemorySharedLog log = fixture.log;
    LogCatalog other = fixture.other;
    TableScript.Runner writer = fixture.writer;
    TableScript.Runner racer = fixture.racer;

    Capture capture = new Capture(log, racer, window, trace);
    log.intercept(capture);
    try {
      trace.append("R:\n");
      writer.run(List.of(r));
    } finally {
      log.intercept(new InMemorySharedLog.Interceptor() {});
    }
    if (capture.record == null) {
      Statistics.label("R's record").collect("none");
      return;
    }

    // Judged where it landed: as the log's replay did, twice alike.
    UUID id = LogEnvelope.decodeRecord(capture.record).id();
    int at = capture.position;
    Replay.Result<CatalogState.Builder> landed = replay(log, at + 1, id);
    boolean applied = landed.outcome() == Replay.Outcome.APPLIED;
    CatalogState.Builder first = replay(log, at, null).builder();
    CatalogState.Builder second = replay(log, at, null).builder();
    boolean admitted = judge(capture.record, first, trace);
    readsKeptStamps(capture.record, first, trace);
    if (admitted != applied || judge(capture.record, second, trace) != admitted) {
      throw new AssertionError(String.format(
          "R's record judged %s where it landed, but the log's replay %s it%n%s",
          admitted ? "admitted" : "rejected", applied ? "applied" : "rejected", trace));
    }
    boolean stale = coarse(capture.record, first, admitted, trace);
    if (admitted) {
      Map<Integer, Integer> versions = new HashMap<>();
      for (ProtoCodec.Action action : intention(capture.record).actions()) {
        TableAction table = tableAction(action);
        if (table != null && table.kind() != TableAction.Kind.READ) {
          versions.put(table.tableId(), first.tableVersion(table.tableId()));
        }
      }
      intention(capture.record).apply(first);
      intention(capture.record).apply(second);
      // S3: each table it updates moves one past its version where the record landed (a version
      // set from the one the writer read would go back, and let a rejected record apply later)
      versions.forEach(
          (table, version) -> {
            if (first.tableVersion(table) != version + 1) {
              throw new AssertionError(String.format(
                  "table %d went from version %d to %d where R's record landed%n%s",
                  table, version, first.tableVersion(table), trace));
            }
          });
      String a = state(first);
      if (!a.equals(state(second)) || !a.equals(state(landed.builder()))) {
        throw new AssertionError("R's record applies differently on equal states\n" + trace);
      }
    }
    Statistics.label("R's record where it landed")
        .collect(admitted ? (stale ? "admitted on a changed table" : "admitted on its base")
            : "rejected");
    // A record the merge refused (Landing.unmergeable) is judged against copies landing past
    // commits on main, R's branch but for a branch append's: what moves the head, the parents
    // and the lists those refusals read (the review's C6, gap plan 2.8). Its rejection must stay
    // one (S2)
    String reason = admitted ? null : intention(capture.record).explain(first);
    if (reason != null && reason.startsWith("merge:") && branchExtension != null) {
      extension = branchExtension;
      trace.append("rejected (").append(reason).append("): extension on main ")
          .append(extension).append('\n');
      Statistics.label("extension").collect("on main, after " + reason);
    } else {
      Statistics.label("extension").collect("drawn");
    }

    // Every later point a copy of it could land at.
    int judged = 0;
    for (int i = 0; i <= extension.size(); i++) {
      if (i == renameAt) {
        trace.append("rename away and back\n");
        other.renameTable(TableScript.ID, AWAY);
        other.renameTable(AWAY, TableScript.ID);
        judged += judgeCopy(log, capture.record, admitted, trace);
      }
      if (i < extension.size()) {
        fixture.extender.run(List.of(extension.get(i)));
        judged += judgeCopy(log, capture.record, admitted, trace);
      }
    }
    Statistics.label("copies judged").collect(judged);
    CheckpointRoundTrip.assertEveryCheckpoint(log);
  }

  /**
   * A serializable catalog transaction read the table's refs after a generated schedule (a read
   * witness of all of them, and one of each alone: the record's {@code ReadTable} at the version it
   * read). After each command of an extension, which can take the table anywhere (renames away and
   * back included), each witness is admitted only where the table is at that version or each ref
   * it read names the snapshot it did then and the table's schema is the one a scan of a branch
   * read with then (Bug 120 (schema change escaped read witness)), and once rejected it stays
   * rejected (S2).
   */
  @Property(tries = 200)
  void aReadWitnessHoldsOnlyWhileItsRefsDo(
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("modes") LocalCatalogMode mode,
      @ForAll boolean smallInlineUpdates,
      @ForAll("prefixes") List<TableScript.Cmd> prefix,
      @ForAll("refExtensions") List<TableScript.Cmd> extension,
      @ForAll @IntRange(min = -1, max = 5) int renameAt,
      @ForAll boolean merging,
      @ForAll("writers") LocalCatalogMode extensionWriter) {
    StringBuilder trace = new StringBuilder(String.format(
        "%s v%d %s, %s%s%s%nprefix %s%nextension %s%s, rename at %d%n", encoding(), formatVersion,
        partitioned ? "partitioned" : "unpartitioned", mode,
        smallInlineUpdates ? ", small inline updates" : "",
        merging ? ", merging manifests of several files" : "", prefix, extension,
        extensionWriter != null ? " by " + extensionWriter : "", renameAt));
    Fixture fixture = new Fixture(formatVersion, partitioned, mode, null, extensionWriter,
        smallInlineUpdates, merging, prefix, trace);
    CatalogState base = replay(fixture.log, fixture.log.records().size(), null).builder().build();
    Integer tableId = base.tableId(TableScript.ID);
    if (tableId == null) {
      Statistics.label("read witness").collect("no table");
      return;
    }
    Map<String, Long> read = new TreeMap<>();
    org.apache.iceberg.TableMetadata atRead =
        ((HasTableOperations) fixture.catalog.loadTable(TableScript.ID)).operations().current();
    atRead.refs().forEach((name, ref) -> read.put(name, ref.snapshotId()));
    if (read.isEmpty()) {
      Statistics.label("read witness").collect("no refs");
      return;
    }
    Witnesses witnesses = new Witnesses(
        tableId, base.tableVersion(tableId), read, atRead.schema().asStruct(), trace);
    for (int i = 0; i <= extension.size(); i++) {
      if (i == renameAt) {
        trace.append("rename away and back\n");
        fixture.other.renameTable(TableScript.ID, AWAY);
        fixture.other.renameTable(AWAY, TableScript.ID);
        witnesses.judge(fixture.log);
      }
      if (i < extension.size()) {
        fixture.extender.run(List.of(extension.get(i)));
        witnesses.judge(fixture.log);
      }
    }
  }

  /** Read witnesses of a table's refs at one version, each judged at the tail of a log. */
  private static final class Witnesses {
    private final int tableId;
    private final int version;
    private final Map<String, Long> read;
    /** The table's schema where they read: a branch's scan reads with it. */
    private final org.apache.iceberg.types.Types.StructType schema;
    private final List<List<String>> refs = new ArrayList<>();
    private final boolean[] rejected;
    private final StringBuilder trace;

    Witnesses(int tableId, int version, Map<String, Long> read,
        org.apache.iceberg.types.Types.StructType schema, StringBuilder trace) {
      this.tableId = tableId;
      this.version = version;
      this.read = read;
      this.schema = schema;
      this.trace = trace;
      refs.add(List.copyOf(read.keySet()));
      if (read.size() > 1) {
        read.keySet().forEach(ref -> refs.add(List.of(ref)));
      }
      this.rejected = new boolean[refs.size()];
    }

    void judge(InMemorySharedLog log) {
      CatalogState.Builder builder = replay(log, log.records().size(), null).builder();
      ReplayView landing = ReplayView.of(builder, tableId);
      for (int w = 0; w < refs.size(); w++) {
        ProtoCodec.ReadTableAction witness =
            new ProtoCodec.ReadTableAction(tableId, version, refs.get(w));
        readsKeptStamps(witness.table(), builder, trace);
        boolean admitted;
        try {
          admitted = witness.verify(builder);
        } catch (RuntimeException e) {
          throw new AssertionError("judging a read witness of " + refs.get(w) + " throws\n"
              + trace, e);
        }
        if (!admitted) {
          rejected[w] = true;
          Statistics.label("read witness").collect("rejected");
          continue;
        } else if (rejected[w]) {
          throw new AssertionError("a read witness of " + refs.get(w)
              + ", rejected earlier, is admitted later (S2)\n" + trace);
        } else if (landing.version() == version) {
          Statistics.label("read witness").collect("admitted on its version");
          continue;
        } else if (!landing.inline()) {
          throw new AssertionError("a read witness of " + refs.get(w)
              + " is admitted on a pointer table at another version\n" + trace);
        }
        for (String ref : refs.get(w)) {
          SnapshotRef now = landing.table().ref(ref);
          if (now == null || now.snapshotId() != read.get(ref)) {
            throw new AssertionError(String.format(
                "a read witness of %s is admitted, but %s moved from %s to %s%n%s", refs.get(w),
                ref, read.get(ref), now, trace));
          }
        }
        org.apache.iceberg.types.Types.StructType now = landing.metadata().schema().asStruct();
        if (!now.equals(schema)) {
          throw new AssertionError(String.format(
              "a read witness of %s is admitted, but the schema changed from %s to %s%n%s",
              refs.get(w), schema, now, trace));
        }
        Statistics.label("read witness").collect("admitted on a changed table");
      }
    }
  }

  /**
   * Judges a copy of {@code record} landing at the tail of {@code log}: rejected if the record
   * was ({@code admitted} false), and if admitted, applied without throwing.
   */
  private static int judgeCopy(
      InMemorySharedLog log, byte[] record, boolean admitted, StringBuilder trace) {
    CatalogState.Builder builder = replay(log, log.records().size(), null).builder();
    readsKeptStamps(record, builder, trace);
    boolean again = judge(record, builder, trace);
    if (again && !admitted) {
      throw new AssertionError(
          "R's record, rejected where it landed, is admitted later (S2)\n" + trace);
    }
    if (again) {
      try {
        intention(record).apply(builder);
      } catch (RuntimeException e) {
        throw new AssertionError("a copy of R's record is admitted but does not apply\n" + trace,
            e);
      }
    }
    return 1;
  }

  /**
   * Checks that the witness the catalog's encoding gives each table action of {@code record} on
   * {@code builder} reads only stamps the encoding keeps of the table.
   */
  private static void readsKeptStamps(
      byte[] record, CatalogState.Builder builder, StringBuilder trace) {
    for (ProtoCodec.Action action : intention(record).actions()) {
      TableAction table = tableAction(action);
      if (table != null) {
        readsKeptStamps(table, builder, trace);
      }
    }
  }

  /**
   * Checks that the witness the catalog's encoding gives {@code action} on {@code builder} reads
   * only stamps the encoding keeps of the table ({@link ConcernStamps.Layout}).
   */
  private static void readsKeptStamps(
      TableAction action, CatalogState.Builder builder, StringBuilder trace) {
    ConflictEncoding<?> encoding = builder.conflictEncoding();
    ReplayView landing = ReplayView.of(builder, action.tableId());
    if (!(encoding instanceof ConcernEncoding) || !landing.exists()) {
      return;
    }
    ConcernEncoding concerns = (ConcernEncoding) encoding;
    ConcernEncoding.Witness witness = concerns.witness(action, landing);
    String unkept = concerns.unkept(witness);
    if (unkept != null) {
      throw new AssertionError(String.format(
          "the witness %s of %s reads %s, which %s does not keep (%s)%n%s", witness, action,
          unkept, encoding.name(), concerns.layout(), trace));
    }
    Statistics.label("witness reads").collect(witness.whole ? "the version" : "kept stamps");
  }

  /** Whether {@code record}'s intention verifies on {@code builder}, which it does not change. */
  private static boolean judge(byte[] record, CatalogState.Builder builder, StringBuilder trace) {
    try {
      return intention(record).verify(builder);
    } catch (RuntimeException e) {
      throw new AssertionError("judging R's record throws\n" + trace, e);
    }
  }

  /**
   * Checks that each table action of {@code record} it cannot see into was admitted only on its
   * base version; returns whether any action was admitted on a version other than its base.
   */
  private static boolean coarse(
      byte[] record, CatalogState.Builder landing, boolean admitted, StringBuilder trace) {
    boolean stale = false;
    for (ProtoCodec.Action action : intention(record).actions()) {
      TableAction table = tableAction(action);
      if (table == null || !admitted) {
        continue;
      }
      boolean moved = landing.tableVersion(table.tableId()) != table.baseVersion();
      if (moved && (table.coarse() || table.pinned())) {
        throw new AssertionError(table + " is admitted on version "
            + landing.tableVersion(table.tableId()) + ", but the encoding cannot see into it\n"
            + trace);
      }
      stale |= moved;
    }
    return stale;
  }

  private static TableAction tableAction(ProtoCodec.Action action) {
    if (action instanceof ProtoCodec.UpdateTableInlineAction) {
      return ((ProtoCodec.UpdateTableInlineAction) action).table();
    } else if (action instanceof ProtoCodec.UpdateTableLocationAction) {
      return ((ProtoCodec.UpdateTableLocationAction) action).table();
    } else if (action instanceof ProtoCodec.ReadTableAction) {
      return ((ProtoCodec.ReadTableAction) action).table();
    }
    return null;
  }

  /** A fresh decode of {@code record}'s intention. */
  private static ProtoCodec.CatalogIntention intention(byte[] record) {
    return ProtoCodec.decodeIntention(LogEnvelope.decodeRecord(record).intention());
  }

  /** The replay of {@code log}'s first {@code records} records, watching {@code watch}. */
  private static Replay.Result<CatalogState.Builder> replay(
      InMemorySharedLog log, int records, UUID watch) {
    return Replay.replay(CatalogStateMachine.INSTANCE, log.checkpoints().get(0L),
        log.records().subList(0, records), watch);
  }

  private static String state(CatalogState.Builder builder) {
    return Arrays.toString(CatalogStateMachine.INSTANCE.encodeCheckpoint(builder.build()));
  }

  /**
   * Keeps R's first record, and runs the window just before it is appended; then notes where it
   * landed.
   */
  private static final class Capture implements InMemorySharedLog.Interceptor {
    private final InMemorySharedLog log;
    private final TableScript.Runner racer;
    private final List<TableScript.Cmd> window;
    private final StringBuilder trace;
    private boolean inWindow = false;
    private boolean landing = false;
    byte[] record;
    int position = -1;

    Capture(InMemorySharedLog log, TableScript.Runner racer, List<TableScript.Cmd> window,
        StringBuilder trace) {
      this.log = log;
      this.racer = racer;
      this.window = window;
      this.trace = trace;
    }

    @Override
    public InMemorySharedLog.WriteFault beforeWrite(
        InMemorySharedLog.Request request, byte[] payload) {
      if (request == InMemorySharedLog.Request.APPEND && record == null && !inWindow) {
        record = payload;
        inWindow = true;
        trace.append("window, just before R's first record:\n");
        List<String> results = new ArrayList<>();
        try {
          for (List<TableScript.Cmd> step : TableScript.steps(window)) {
            results.add(racer.run(step) == null ? "ok" : "rejected");
          }
        } finally {
          inWindow = false;
        }
        trace.append("window ").append(results).append('\n');
        landing = true;
      }
      return InMemorySharedLog.WriteFault.NONE;
    }

    @Override
    public void afterLanding(InMemorySharedLog.Request request) {
      if (landing && request == InMemorySharedLog.Request.APPEND) {
        landing = false;
        position = log.records().size() - 1; // R's record's index
      }
    }
  }

  @Provide
  Arbitrary<LocalCatalogMode> modes() {
    return Arbitraries.of(LocalCatalogMode.sharedLogModes());
  }

  /**
   * The mode a racer or extender stores tables in, drawn apart from R's: null (R's mode) half the
   * time.
   */
  @Provide
  Arbitrary<LocalCatalogMode> writers() {
    return Arbitraries.of(LocalCatalogMode.sharedLogModes()).injectNull(0.5);
  }

  /**
   * C1's race, as R, the window's command and the extension's first: R on main in partition p, a
   * data commit on main in p, an append to another partition.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> listFileRaces() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    return Combinators.combine(Arbitraries.of(IN_A_PARTITION), Arbitraries.of(IN_A_PARTITION),
            small, small, Arbitraries.integers().between(0, 3),
            Arbitraries.integers().between(1, 3),
            Arbitraries.of(TableScript.Kind.FAST_APPEND, TableScript.Kind.MERGE_APPEND))
        .as((rKind, kind, a, b, p, offset, append) -> List.of(
            new TableScript.Cmd(rKind, a, b, p), new TableScript.Cmd(kind, b, a, p),
            new TableScript.Cmd(append, a, a, (p + offset) % 4)))
        .withoutEdgeCases();
  }

  /**
   * Commits on main whose files, or the rows they validate or remove, are in partition {@code c %
   * 4}.
   */
  private static final List<TableScript.Kind> IN_A_PARTITION =
      List.of(TableScript.Kind.FAST_APPEND, TableScript.Kind.MERGE_APPEND,
          TableScript.Kind.INSERT_ROW_DELTA, TableScript.Kind.EQUALITY_DELETE,
          TableScript.Kind.OVERWRITE_PARTITION, TableScript.Kind.REPLACE_PARTITIONS,
          TableScript.Kind.DELETE_PARTITION, TableScript.Kind.LONG_OVERWRITE,
          TableScript.Kind.REMOVE_ROW_DELTA);

  @Provide
  Arbitrary<List<TableScript.Cmd>> prefixes() {
    return TableScript.commands(kind -> kind != TableScript.Kind.STALE).withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(10);
  }

  @Provide
  Arbitrary<List<TableScript.Cmd>> windows() {
    return TableScript.windowCommands(ConflictEncodingContract::single).withoutEdgeCases()
        .list().ofMinSize(0).ofMaxSize(3);
  }

  @Provide
  Arbitrary<TableScript.Cmd> operations() {
    return TableScript.commands(ConflictEncodingContract::single).withoutEdgeCases();
  }

  @Provide
  Arbitrary<List<TableScript.Cmd>> extensions() {
    return TableScript.commands(ConflictEncodingContract::single).withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(6);
  }

  /**
   * Commands that commit on main: what moves a branch's head, its snapshots' parents and lists,
   * which the merge's refusals read ({@link Landing#unmergeable}).
   */
  private static final java.util.Set<TableScript.Kind> BRANCH_COMMITS = java.util.EnumSet.of(
      TableScript.Kind.FAST_APPEND, TableScript.Kind.MERGE_APPEND, TableScript.Kind.DELETE_FILE,
      TableScript.Kind.EQUALITY_DELETE, TableScript.Kind.POSITION_DELETE,
      TableScript.Kind.REWRITE_FILES, TableScript.Kind.OVERWRITE,
      TableScript.Kind.REPLACE_PARTITIONS, TableScript.Kind.OVERWRITE_PARTITION,
      TableScript.Kind.MERGE_ROW_DELTA, TableScript.Kind.REMOVE_ROW_DELTA,
      TableScript.Kind.STAGED_APPEND, TableScript.Kind.CHERRY_PICK, TableScript.Kind.ROLLBACK);

  /** Extensions after a "merge:" rejection: commits on main ({@link #BRANCH_COMMITS}). */
  @Provide
  Arbitrary<List<TableScript.Cmd>> branchExtensions() {
    return TableScript.commands(BRANCH_COMMITS::contains).withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(6);
  }

  /**
   * Commands that change a table's refs or its schema (which a branch's scan reads with), or
   * change it leaving them alone.
   */
  private static final java.util.Set<TableScript.Kind> REF_CHANGES = java.util.EnumSet.of(
      TableScript.Kind.BRANCH_APPEND, TableScript.Kind.CREATE_BRANCH, TableScript.Kind.CREATE_TAG,
      TableScript.Kind.REMOVE_REF, TableScript.Kind.FAST_FORWARD, TableScript.Kind.ROLLBACK,
      TableScript.Kind.CHERRY_PICK, TableScript.Kind.RETENTION, TableScript.Kind.EXPIRE_SNAPSHOTS,
      TableScript.Kind.SET_PROPERTY, TableScript.Kind.ADD_COLUMN, TableScript.Kind.RENAME_COLUMN,
      TableScript.Kind.UPDATE_COLUMN);

  /**
   * Extensions for a read witness: half of their commands change refs or the schema, or leave
   * them alone.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> refExtensions() {
    return Arbitraries.oneOf(
            TableScript.commands(ConflictEncodingContract::single).withoutEdgeCases(),
            TableScript.commands(REF_CHANGES::contains).withoutEdgeCases())
        .list().ofMinSize(1).ofMaxSize(6);
  }

  /** A kind that runs as one command, on a handle of its own. */
  private static boolean single(TableScript.Kind kind) {
    return kind != TableScript.Kind.TRANSACTION && kind != TableScript.Kind.CATALOG_TXN
        && kind != TableScript.Kind.STALE;
  }
}
