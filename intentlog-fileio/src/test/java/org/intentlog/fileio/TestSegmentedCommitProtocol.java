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
package org.intentlog.fileio;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.statistics.Statistics;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.intentlog.azure.InMemoryAppendBlobStore;
import org.intentlog.memory.InMemorySegmentStore;
import org.intentlog.segments.SegmentStore;
import org.intentlog.testkit.CommitProtocol;

/**
 * The testkit's commit-protocol fuzzer on {@link SegmentedLog} (docs/LOG_SEGMENTS.md "Testing"):
 * faults on every request of both stores (the segments' in memory, or Azure Append Blobs in memory
 * through AppendBlobSegments), small record limits and block limits (segments end by
 * their limit, by seal frames and at the block limit), Installs ahead, copies near a segment's
 * end, appends delayed until after an end, one to three instances with stale catalog objects, each
 * given its own segment prefix, the default or none (the catalog object's wins: D13), its own K
 * up to the block limit, its own install-ahead margin, and copying or not, as writers' properties
 * set them, and sweeps at a retirement TTL of 0. At the drain, every read must read on to the
 * log's end.
 */
class TestSegmentedCommitProtocol {

  /**
   * Instances given a prefix their catalog object overrides warn once each (D13), which would be
   * thousands of lines a run; held here, as a level set on a logger nothing holds may be lost.
   */
  private static final java.util.logging.Logger QUIET = quiet();

  private static java.util.logging.Logger quiet() {
    java.util.logging.Logger jul = java.util.logging.Logger.getLogger(SegmentedLog.class.getName());
    jul.setLevel(java.util.logging.Level.SEVERE);
    return jul;
  }

  @Property(tries = 2000)
  void commitsAreHonestAndCopiesNeverApply(
      @ForAll("limits") long limit,
      @ForAll("blocks") long extraBlocks,
      @ForAll boolean copies,
      @ForAll("ownLimits") List<Long> ownLimits,
      @ForAll @IntRange(min = 0, max = 7) int otherCopiers,
      @ForAll("margins") List<Long> margins,
      @ForAll("stores") String stores,
      @ForAll("instances") int instances,
      @ForAll("prefixes") String prefixes,
      @ForAll("ttls") long ttl,
      @ForAll("listings") boolean listable,
      @ForAll boolean catalogAppends,
      @ForAll long seed,
      @ForAll("settings") CommitProtocol.Settings settings,
      @ForAll("schedules") List<CommitProtocol.Cmd> schedule) {
    Statistics.label("catalog object").collect(catalogAppends ? "Append Blob" : "Block Blob");
    run(limit, extraBlocks, copies, ownLimits, otherCopiers, margins, stores, instances, prefixes,
        ttl, listable, catalogAppends, seed, settings, schedule);
  }

  static void run(long limit, long extraBlocks, boolean copies, List<Long> ownLimits,
      int otherCopiers, List<Long> margins, String stores, int instances, String prefixes,
      long ttl, boolean listable, long seed, CommitProtocol.Settings settings,
      List<CommitProtocol.Cmd> schedule) {
    run(limit, extraBlocks, copies, ownLimits, otherCopiers, margins, stores, instances, prefixes,
        ttl, listable, true, seed, settings, schedule);
  }

  /**
   * A run on segments of {@code limit + extraBlocks} blocks. Each instance's Installs set its own
   * K, as a writer's properties do ({@code fileio.catalog.log.segment.records}): {@code limit}, or
   * {@code ownLimits.get(i)} where that is not 0, at most the block limit; and each copies an
   * append near its segment's end to the next as {@code copies} says, or the other way if bit
   * {@code i} of {@code otherCopiers} is set; and each installs ahead in a margin of
   * {@code margins.get(i)} indices (0: the default). The catalog object takes appends where
   * {@code catalogAppends} (an Append Blob), else none (a Block Blob, which a catalog on Azure
   * keeps it as: each Install is a replace that extends it; errata D58 (Block Blob catalog
   * object)).
   */
  static void run(long limit, long extraBlocks, boolean copies, List<Long> ownLimits,
      int otherCopiers, List<Long> margins, String stores, int instances, String prefixes,
      long ttl, boolean listable, boolean catalogAppends, long seed,
      CommitProtocol.Settings settings, List<CommitProtocol.Cmd> schedule) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO(catalogAppends);
    SegmentedLogHarness.Segments segments = stores.equals("segments")
        ? SegmentedLogHarness.Segments.of(
            new InMemorySegmentStore(limit + extraBlocks, 1L << 20, 64L << 20))
        : SegmentedLogHarness.Segments.of(
            new InMemoryAppendBlobStore((int) (limit + extraBlocks), () -> 0L),
            stores.equals("blobs"));
    SegmentStore store = segments.store();
    SplittableRandom random = new SplittableRandom(seed);
    String defaultPrefix = prefixes.equals("configured") ? null : "segments";
    SegmentedLogHarness.Clock clock = new SegmentedLogHarness.Clock();
    List<SegmentedLog> logs = new ArrayList<>();
    // the writers' instances, then the oracle's, which installs nothing
    long blockLimit = limit + extraBlocks;
    for (int i = 0; i <= instances; i++) {
      long own = i < instances && ownLimits.get(i) > 0 ? Math.min(ownLimits.get(i), blockLimit)
          : limit;
      boolean copying = i < instances && (otherCopiers >> i & 1) == 1 ? !copies : copies;
      long margin = i < instances ? margins.get(i) : 0;
      if (i < instances) {
        Statistics.label("instance K").collect(own == limit ? "the run's" : "its own");
        Statistics.label("instance copies").collect(copying == copies ? "the run's" : "its own");
        Statistics.label("instance margin").collect(margin == 0 ? "the default" : margin);
      }
      AtomicFileLog catalog =
          AtomicFileLog.segmented(io, "mem:///log", random.split()::nextLong, false);
      String prefix = switch (prefixes) {
        case "configured" -> "segments";
        case "default" -> null;
        default -> new String[] {"segments", null, "elsewhere-" + i}[random.nextInt(3)];
      };
      logs.add(new SegmentedLog(catalog, store, prefix, defaultPrefix,
          SegmentedLog.Options.defaults().withLimit(own).withRetireTtlMs(ttl)
              .withClock(clock).withCopies(copying).withAheadMargin(margin)));
    }
    SegmentedLog oracle = logs.remove(instances);
    CommitProtocol.run(new SegmentedLogHarness(io, segments, "mem:///log", "segments",
        defaultPrefix, logs, oracle, clock, ttl, listable, random.nextLong(),
        CommitProtocol.MACHINE),
        settings, schedule);
  }

  /**
   * A record in a segment after one that hasn't ended counts once that one ends (D11), and the
   * duplicate's oracle took one a copy let count so for the copy's doing: a writer behind the log
   * sent a GC record to the newest segment, installed ahead while the one before had room, and
   * its read through failed; the copy then filled the one before, and the GC record moved the
   * horizon. The harness settles the log before the oracle reads it (found by this fuzzer once
   * its instances drew their margins, try 10,481 of 20,000).
   */
  @Example
  void aCopyIsJudgedApartFromTheRecordsItLetsCount() {
    run(3, 0, false, List.of(0L, 0L, 0L), 0, List.of(2L, 0L, 0L), "segments", 3, "mixed", 0, true,
        412, new CommitProtocol.Settings(2, true, 0, 0, -1, -1, 24, 0),
        List.of(new CommitProtocol.Cmd(CommitProtocol.Step.BEGIN, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.COMMIT, 1, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.DUPLICATE, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.COMPACT, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.DUPLICATE, 0, 0, 0, 0, 0, 0, 0)));
  }

  /**
   * As {@link #aCopyIsJudgedApartFromTheRecordsItLetsCount}, for a split compaction's PageOut that
   * lands late: its oracle took a GC record held back in a segment after one that hasn't ended,
   * which the PageOut's read through let count, for the PageOut's doing ("a PageOut of the oldest
   * block left floor ... horizon ... (was 0)"). The harness settles the log before the oracle reads
   * it here too (found by round p55-r0's azure job, 9 of 12 shards, at tries 4,990 to 16,707 of
   * 83,334; shrunk from shard 8's seed).
   */
  @Example
  void aPageOutIsJudgedApartFromTheRecordsItLetsCount() {
    run(2, 0, false, List.of(0L, 0L, 0L), 0, List.of(0L, 0L, 2L), "segments", 3, "mixed", 0, true,
        1344672, new CommitProtocol.Settings(2, true, 0, 0, -1, 0, 48, 0),
        List.of(new CommitProtocol.Cmd(CommitProtocol.Step.DUPLICATE, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.SPLIT, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.SWEEP, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.COMPACT, 0, 0, 0, 0, 0, 0, 0)));
  }

  /**
   * A commit that no write raced since its read may still be raced on this log: a record in a
   * segment after one that hasn't ended counts once that one ends (D11), and the commit's read
   * through ends it. Here a compactor stopped after its GC record, which its instance, behind the
   * log, sent to the newest segment installed, past one with room; the commit's instance, behind
   * too, sent its record to the segment after that, and its read through let the GC record count
   * first: the horizon passed the commit's id (stamped between the floor, 0, and the oldest id),
   * and replay rejected it beyond the horizon, as every reader would. The solo rule took the
   * commit for unraced, as the GC record landed before its read; a commit staged on a read taken
   * while the log holds records back is raced now, as one on a read that lags ({@code
   * LogHarness#holdsBack}) (found by soak round p64-s-1's azure job, shard 4 of 12, at try 55,696
   * of 83,334; shrunk by hand).
   */
  @Example
  void aRecordHeldBackRacesTheCommitThatLetsItCount() {
    run(3, 0, true, List.of(0L, 0L, 0L), 0, List.of(2L, 2L, 2L), "segments", 3, "configured", 0,
        true, 508598, new CommitProtocol.Settings(2, false, 50, 0, -1, 0, 48, 1019798),
        List.of(new CommitProtocol.Cmd(CommitProtocol.Step.SPLIT, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.DUPLICATE, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.DUPLICATE, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.SPLIT, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.LOOKUP, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.SWEEP, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.COMPACT, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.BEGIN, 1, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.BEGIN, 0, 0, 0, 0, 0, 0, 0),
            new CommitProtocol.Cmd(CommitProtocol.Step.COMMIT, 0, 0, 0, 0, 4, 8, 0)));
  }

  /**
   * The retirement TTL: 0, or a few or many of the schedule's steps (each advances its clock by
   * 1 ms or more), so that a retired segment may outlive a read of it or not.
   */
  @Provide
  Arbitrary<Long> ttls() {
    return Arbitraries.of(0L, 20L, 200L);
  }

  /** Whether the store lists, three times in four (one that does not: a SAS without list). */
  @Provide
  Arbitrary<Boolean> listings() {
    return Arbitraries.frequency(Tuple.of(3, true), Tuple.of(1, false));
  }

  /**
   * How the instances are given the segments' prefix (D13): each {@code segments} and no default
   * (the catalog object records it); none, and the default {@code segments} (it records none); or
   * the default and each its own, the default or none, so that whichever creates the log, the
   * others keep its segments where its catalog object says.
   */
  @Provide
  Arbitrary<String> prefixes() {
    return Arbitraries.of("configured", "default", "mixed");
  }

  /**
   * The segments' store: in memory, or Azure Append Blobs in memory whose appends say their block
   * count or don't.
   */
  @Provide
  Arbitrary<String> stores() {
    return Arbitraries.of("segments", "blobs", "uncounted-blobs");
  }

  /** K: segments of one record, a few, or many (the store's block limit is K or more). */
  @Provide
  Arbitrary<Long> limits() {
    return Arbitraries.of(1L, 2L, 3L, 5L, 1000L);
  }

  /**
   * Each instance's own K, where not 0 (the run's), in two runs of three: as writers whose
   * properties set other limits install segments of other lengths into one log.
   */
  @Provide
  Arbitrary<List<Long>> ownLimits() {
    return Arbitraries.frequencyOf(
        Tuple.of(1, Arbitraries.just(List.of(0L, 0L, 0L))),
        Tuple.of(2, Arbitraries.of(0L, 1L, 2L, 3L, 1000L).list().ofSize(3)));
  }

  /**
   * Each instance's install-ahead margin (LOG_SEGMENTS.md "Installing"): the default (1% of K, one
   * index at the run's small limits), two, or the whole segment, so that a segment is installed
   * while the one before has room; instances whose margins differ install at their own indices,
   * and race.
   */
  @Provide
  Arbitrary<List<Long>> margins() {
    return Arbitraries.of(0L, 2L, 1000L).list().ofSize(3);
  }

  /** Blocks past K a segment holds: none (K is the block limit), or room for void appends. */
  @Provide
  Arbitrary<Long> blocks() {
    return Arbitraries.of(0L, 1L, 4L);
  }

  /** Logs of one catalog in several processes, each with its own catalog object and views. */
  @Provide
  Arbitrary<Integer> instances() {
    return Arbitraries.of(1, 2, 3);
  }

  @Provide
  Arbitrary<CommitProtocol.Settings> settings() {
    return CommitProtocol.settings();
  }

  @Provide
  Arbitrary<List<CommitProtocol.Cmd>> schedules() {
    return CommitProtocol.schedules();
  }
}
