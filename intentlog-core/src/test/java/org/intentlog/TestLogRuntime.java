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
package org.intentlog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.intentlog.ScriptedLog.Fault;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.UuidV7;
import org.junit.jupiter.api.Test;

/**
 * The commit loop of {@link LogRuntime}, branch by branch, on a scripted log laid out as one
 * object (a checkpoint and the records after it). Each test names the branch it drives; the TLA+
 * model's action of the same name is in brackets.
 */
class TestLogRuntime {

  private static final long NO_GC = Long.MAX_VALUE;

  private static RuntimeConfig config(int maxRecords, long retentionMs) {
    return config(maxRecords, retentionMs, 0L);
  }

  private static RuntimeConfig config(int maxRecords, long retentionMs, long raceMinWaitMs) {
    return new RuntimeConfig(4, 3, 0L, raceMinWaitMs, retentionMs,
        CompactionPolicy.limits(maxRecords, 1 << 20), java.time.Duration.ZERO,
        System::currentTimeMillis);
  }

  private final ScriptedLog log = new ScriptedLog();
  private LogRuntime<Map<String, Integer>, ToyMachine.Versions, ToyMachine.Bump> runtime =
      runtime(10, NO_GC);

  private LogRuntime<Map<String, Integer>, ToyMachine.Versions, ToyMachine.Bump> runtime(
      int maxRecords, long retentionMs) {
    return new LogRuntime<>(log, ToyMachine.INSTANCE, config(maxRecords, retentionMs));
  }

  /**
   * The runtime compacting at {@code maxRecords}: after a commit at the points {@code draws} give
   * (the last repeated), sending a compaction that lost to appends again on a draw below 1/2; or
   * fused with the commit.
   */
  private void compactingAt(int maxRecords, boolean after, double... draws) {
    int[] next = {0};
    CompactionPolicy policy = CompactionPolicy.limits(maxRecords, 1 << 20)
        .withDraws(() -> draws[Math.min(next[0]++, draws.length - 1)]);
    runtime = new LogRuntime<>(log, ToyMachine.INSTANCE,
        config(maxRecords, NO_GC).withCompaction(policy).withCompactionAfterCommit(after));
  }

  /** The runtime reading the log whole, and probing after a lost append race (tail reads off). */
  private void readWhole() {
    runtime = new LogRuntime<>(log, ToyMachine.INSTANCE, config(10, NO_GC).withTailReads(false));
  }

  private Replica<Map<String, Integer>> bump(Replica<Map<String, Integer>> base, String key) {
    return runtime.commit(base, ToyMachine.Bump.of(base.state(), key));
  }

  /** Another writer's commit, appended directly: a bump of {@code key} from the live state. */
  private void otherWriterBumps(String key) {
    Replica<Map<String, Integer>> live = runtime.read();
    log.appendDirectly(LogEnvelope.encodeRecord(UuidV7.newUuidV7(),
        ToyMachine.INSTANCE.encodeIntention(ToyMachine.Bump.of(live.state(), key))));
  }

  private Replica<Map<String, Integer>> created() {
    return bump(runtime.empty(), "init");
  }

  @Test
  void case0CreatesTheLog() {
    Replica<Map<String, Integer>> created = created();
    assertThat(created.state()).containsEntry("init", 1);
    assertThat(created.intentionRecords()).isEqualTo(1);
    assertThat(log.calls).containsExactly("probe", "replace", "readThrough");
  }

  @Test
  void case0ThatLostTheCreateIsRejected() {
    Replica<Map<String, Integer>> before = runtime.empty();
    created(); // another writer created the log first
    assertThatThrownBy(() -> runtime.commit(before, ToyMachine.Bump.of(before.state(), "k")))
        .isInstanceOfSatisfying(CommitRejectedException.class,
            e -> assertThat(e.reason()).isEqualTo(CommitRejectedException.Reason.CREATE_LOST));
  }

  @Test
  void emptyIsTheStateBeforeTheLogExists() {
    Replica<Map<String, Integer>> empty = runtime.empty();
    assertThat(empty.state()).isEmpty();
    assertThat(empty.tail().exists()).isFalse();
    created();
    assertThatThrownBy(runtime::empty).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void bootstrapCreatesTheLogOnce() {
    runtime.bootstrap(ToyMachine.Bump.of(Map.of(), "init"));
    runtime.bootstrap(ToyMachine.Bump.of(Map.of(), "init"));
    assertThat(runtime.read().state()).containsEntry("init", 1);
    assertThat(log.versionCount()).isEqualTo(1);
  }

  @Test
  void bootstrapThatAnotherWriterBeatFindsItsLog() {
    log.beforeNextWrite(this::created);
    runtime.bootstrap(ToyMachine.Bump.of(Map.of(), "mine"));
    assertThat(runtime.read().state()).containsEntry("init", 1).doesNotContainKey("mine");
  }

  @Test
  void bootstrapThatCreatedNothingFails() {
    log.faults(Fault.LOST_REQUEST);
    assertThatThrownBy(() -> runtime.bootstrap(ToyMachine.Bump.of(Map.of(), "init")))
        .isInstanceOf(CommitOutcomeUnknownException.class);
    log.faults(Fault.NOT_SENT);
    assertThatThrownBy(() -> runtime.bootstrap(ToyMachine.Bump.of(Map.of(), "init")))
        .isInstanceOfSatisfying(CommitRejectedException.class,
            e -> assertThat(e.reason()).isEqualTo(CommitRejectedException.Reason.NOT_SENT));
    assertThat(log.probe().exists()).isFalse();
  }

  @Test
  void case0WhoseReplyWasLostLanded() {
    log.faults(Fault.LOST_REPLY);
    assertThat(created().state()).containsEntry("init", 1);
  }

  @Test
  void appendsWhileThePolicyAllows() { // [Write(APPEND), ReadBack]
    Replica<Map<String, Integer>> r = bump(bump(created(), "a"), "b");
    assertThat(r.state()).containsEntry("a", 1).containsEntry("b", 1);
    assertThat(r.intentionRecords()).isEqualTo(3);
    assertThat(log.calls).containsSubsequence("append", "readThrough", "append", "readThrough");
  }

  @Test
  void aCommitFoldsTheRecordItReadsBackOntoItsBase() {
    Replica<Map<String, Integer>> base = created();
    int folds = ToyMachine.FOLDS.get();
    Replica<Map<String, Integer>> r = bump(base, "a");
    assertThat(ToyMachine.FOLDS.get() - folds).isEqualTo(1);
    assertThat(r.state()).containsEntry("init", 1).containsEntry("a", 1);
    assertThat(r.intentionRecords()).isEqualTo(2);
  }

  @Test
  void aReadThatContinuesTheFloorFoldsOnlyTheRecordsAppended() {
    Replica<Map<String, Integer>> floor = created();
    otherWriterBumps("a");
    otherWriterBumps("b");
    int folds = ToyMachine.FOLDS.get();
    Replica<Map<String, Integer>> r = runtime.read(floor);
    assertThat(ToyMachine.FOLDS.get() - folds).isEqualTo(1);
    assertThat(r.state()).containsEntry("init", 1).containsEntry("a", 1).containsEntry("b", 1);
    assertThat(r.intentionRecords()).isEqualTo(3);
    assertThat(r.tail().continues(floor.tail())).isTrue();
  }

  /**
   * A fold's replica holds the ids of its view's intention records, as a whole replay of the view
   * finds them.
   */
  @Test
  void aFoldKnowsTheIdsOfTheRecordsItsViewHolds() {
    Replica<Map<String, Integer>> floor = created();
    otherWriterBumps("a");
    otherWriterBumps("b");
    Replica<Map<String, Integer>> folded = runtime.read(floor);
    Replica<Map<String, Integer>> whole = runtime.read();
    assertThat(folded.view()).isNotNull();
    assertThat(folded.intentionIds()).isNotNull();
    assertThat(folded.intentionIds().agrees(whole.intentionIds())).isTrue();
    assertThat(folded.intentionIds().size()).isEqualTo(folded.intentionRecords());
  }

  /**
   * A commit looks for its own record only among the ids of the records it read since it staged:
   * the ids of the replica it staged on cannot be one, and under the replay check a copy there
   * fails the check (the premise, docs/LOG.md "Unconditional appends").
   */
  @Test
  void aCommitLooksForItsRecordOnlyPastTheIdsItStagedOn() {
    Replica<Map<String, Integer>> base = created();
    otherWriterBumps("a");
    Replica<Map<String, Integer>> read = runtime.read(base);
    UUID staged = LogEnvelope.decodeRecord(read.view().records().get(0)).id();
    UUID since = LogEnvelope.decodeRecord(read.view().records().get(1)).id();
    long clean = base.intentionIds().size();
    assertThat(clean).isEqualTo(1);
    assertThat(LogRuntime.holds(read, since, clean)).isTrue();
    assertThat(LogRuntime.holds(read, UuidV7.newUuidV7(), clean)).isFalse();
    assertThat(LogRuntime.holds(read, staged, 0)).isTrue();
    if (LogRuntime.CHECK) {
      assertThatThrownBy(() -> LogRuntime.holds(read, staged, clean))
          .isInstanceOf(ReplayCheckError.class)
          .hasMessageContaining(staged.toString());
    } else {
      assertThat(LogRuntime.holds(read, staged, clean)).isFalse();
    }
  }

  @Test
  void aReadOfALogReplacedSinceTheFloorReplaysItWhole() {
    Replica<Map<String, Integer>> floor = created();
    Replica<Map<String, Integer>> live = runtime.read();
    log.replaceDirectly(
        LogEnvelope.encodeCheckpoint(live.logId(), live.committed().bytes(),
            ToyMachine.INSTANCE.encodeCheckpoint(live.state())),
        List.of());
    otherWriterBumps("a");
    int folds = ToyMachine.FOLDS.get();
    Replica<Map<String, Integer>> r = runtime.read(floor);
    assertThat(ToyMachine.FOLDS.get() - folds).isZero();
    assertThat(r.state()).containsEntry("init", 1).containsEntry("a", 1);
    assertThat(r.intentionRecords()).isEqualTo(1);
  }

  @Test
  void aReadOntoAReplicaHoldingItsOwnRecordReplaysWhole() {
    // A commit adopts a read that holds its own record, rejected where it landed; a fold onto that
    // read would not see the record, and could not say what replay did with it. (The probe
    // path: a tail read would read the resend's landing before the replace.)
    readWhole();
    log.limitSegments(3);
    Replica<Map<String, Integer>> base = created();
    int[] writes = {0};
    log.beforeEveryWrite(() -> {
      writes[0]++;
      if (writes[0] == 1) {
        otherWriterBumps("k"); // the first append loses; the resend lands after this, rejected
      } else if (writes[0] == 4) {
        otherWriterBumps("other"); // the replace loses; the read after it holds the record
      }
    });
    // The resend lands and reports a conflict; the next append finds the log full, and the
    // commit replaces it on a read that holds its rejected record
    log.faults(Fault.NONE, Fault.LANDED_CONFLICT);
    int folds = ToyMachine.FOLDS.get();
    assertThatThrownBy(() -> bump(base, "k"))
        .isInstanceOfSatisfying(CommitRejectedException.class,
            e -> assertThat(e.reason()).isEqualTo(CommitRejectedException.Reason.CONFLICT));
    assertThat(ToyMachine.FOLDS.get() - folds).isEqualTo(1); // the read before the replace
    assertThat(log.calls).containsSubsequence("append", "append", "append", "read", "replace",
        "read");
  }

  @Test
  void aLostAppendRaceToAnAppendResendsWithoutReading() { // [Refresh]
    readWhole();
    Replica<Map<String, Integer>> base = created();
    log.beforeNextWrite(() -> otherWriterBumps("other"));
    log.calls.clear();
    Replica<Map<String, Integer>> r = bump(base, "mine");
    assertThat(r.state()).containsEntry("other", 1).containsEntry("mine", 1);
    // The racer's read runs inside this writer's first append.
    assertThat(log.calls).containsExactly("append", "read", "probe", "append", "readThrough");
  }

  @Test
  void aLostRaceBacksOffBeforeItProbes() {
    runtime = new LogRuntime<>(log, ToyMachine.INSTANCE,
        config(10, NO_GC, 5L).withTailReads(false));
    Replica<Map<String, Integer>> base = created();
    log.beforeNextWrite(() -> otherWriterBumps("other"));
    log.calls.clear();
    Replica<Map<String, Integer>> r = bump(base, "mine");
    assertThat(r.state()).containsEntry("other", 1).containsEntry("mine", 1);
    assertThat(log.calls).containsExactly("append", "read", "probe", "append", "readThrough");
  }

  /**
   * By latency (errata D14), a lost race's wait is drawn below 4 of the writes' observed latency,
   * doubled with each race the commit lost, up to 64 of them; with the fixed basis, below
   * raceMinWaitMs, doubled up to 1 s. raceMinWaitMs 0 waits for neither.
   */
  @Test
  void aLostRaceWaitsByTheWritesLatency() {
    long ms = 1_000_000L;
    RuntimeConfig byLatency = config(10, NO_GC, 100L);
    RuntimeConfig fixed = byLatency.withRaceByLatency(false);
    long[] latency = new long[6];
    long[] constant = new long[6];
    for (int lost = 1; lost <= 6; lost++) {
      latency[lost - 1] = LogRuntime.raceBoundNanos(byLatency, 22 * ms, lost) / ms;
      constant[lost - 1] = LogRuntime.raceBoundNanos(fixed, 22 * ms, lost) / ms;
    }
    assertThat(latency).containsExactly(88, 176, 352, 704, 1408, 1408);
    assertThat(constant).containsExactly(100, 200, 400, 800, 1000, 1000);
    // an append that loses in 2 s (Azure's conditional append): 8 s first, at most 128 s
    assertThat(LogRuntime.raceBoundNanos(byLatency, 2_000 * ms, 1) / ms).isEqualTo(8_000);
    assertThat(LogRuntime.raceBoundNanos(byLatency, 2_000 * ms, 9) / ms).isEqualTo(128_000);
    assertThat(LogRuntime.raceBoundNanos(config(10, NO_GC, 0L), 22 * ms, 1)).isZero();
    assertThat(LogRuntime.raceBoundNanos(config(10, NO_GC, 0L).withRaceByLatency(false),
        22 * ms, 1)).isZero();
  }

  /**
   * The runtime times each write it sends, landed or lost, and the wait after a lost race follows:
   * an append that takes 30 ms to lose bounds the wait at 4 times as long or more.
   */
  @Test
  void aSlowStoresLostRaceWaitsLonger() {
    runtime = new LogRuntime<>(log, ToyMachine.INSTANCE, config(10, NO_GC, 5L));
    Replica<Map<String, Integer>> base = created();
    long before = runtime.writeLatencyNanos();
    byte[] other = LogEnvelope.encodeRecord(UuidV7.newUuidV7(),
        ToyMachine.INSTANCE.encodeIntention(ToyMachine.Bump.of(base.state(), "other")));
    log.beforeNextWrite(() -> {
      try {
        Thread.sleep(30);
      } catch (InterruptedException e) {
        throw new IllegalStateException(e);
      }
      log.appendDirectly(other);
    });
    CommitTrace.open();
    try {
      bump(base, "mine");
      CommitTrace.Event backoff = CommitTrace.drain().stream()
          .filter(e -> e.kind() == CommitTrace.Kind.BACKOFF).findFirst().orElseThrow();
      // the creation's write and the lost append, averaged 1/8 when the race was lost: at least
      // 30 ms / 8 + 7/8 of the first; the bound is 4 of them, the wait below it
      long average = before + (30_000_000L - before) / 8;
      assertThat(backoff.b()).isGreaterThanOrEqualTo(4 * average / 1_000_000L);
      assertThat(backoff.a()).isLessThanOrEqualTo(backoff.b());
    } finally {
      CommitTrace.close();
    }
  }

  @Test
  void anInterruptWhileBackingOffLeavesTheCommitUnknown() {
    // a fixed bound of 10^6 ms: the wait drawn below it is 0 (no sleep) once in a million
    runtime = new LogRuntime<>(log, ToyMachine.INSTANCE,
        config(10, NO_GC, 1_000_000L).withRaceByLatency(false));
    Replica<Map<String, Integer>> base = created();
    log.beforeNextWrite(() -> {
      otherWriterBumps("other");
      Thread.currentThread().interrupt();
    });
    try {
      // the write that lost may have landed (a transport retry of one that did fails too)
      assertThatThrownBy(() -> bump(base, "mine"))
          .isInstanceOf(CommitOutcomeUnknownException.class);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void aLostAppendRaceToAReplaceReadsAgain() { // [Shrink]
    readWhole();
    Replica<Map<String, Integer>> base = created();
    log.beforeNextWrite(() -> {
      Replica<Map<String, Integer>> live = runtime.read();
      log.replaceDirectly(
          LogEnvelope.encodeCheckpoint(live.logId(), live.committed().bytes(),
              ToyMachine.INSTANCE.encodeCheckpoint(Map.of("init", 1, "compacted", 1))),
          List.of());
    });
    log.calls.clear();
    Replica<Map<String, Integer>> r = bump(base, "mine");
    assertThat(r.state()).containsEntry("compacted", 1).containsEntry("mine", 1);
    assertThat(log.calls).containsSubsequence("append", "probe", "read", "append", "readThrough");
  }

  @Test
  void aFullLogIsReplacedOnAFreshRead() { // [Write with SegOK false, FreshForCAS] (Bug 66)
    log.limitSegments(2);
    Replica<Map<String, Integer>> r = bump(bump(created(), "a"), "b");
    assertThat(r.state()).containsEntry("a", 1).containsEntry("b", 1);
    assertThat(r.intentionRecords()).isEqualTo(1); // compacted: only its own record follows
    // the fresh read reads what followed the replica the commit holds (a tail read)
    assertThat(log.calls).containsSubsequence("append", "readAfter", "replace", "readThrough");
  }

  @Test
  void aRecordLargerThanAnAppendStoresIsReplaced() { // (Bug 71)
    Replica<Map<String, Integer>> base = created();
    log.limitRecordBytes(1);
    log.calls.clear();
    Replica<Map<String, Integer>> r = bump(base, "a");
    assertThat(r.state()).containsEntry("a", 1);
    assertThat(r.intentionRecords()).isEqualTo(1); // compacted: only its own record follows
    assertThat(log.calls).containsExactly("replace", "readThrough");
  }

  @Test
  void aReadOfALogReplacedSinceTheFloorIsNewer() { // (Bug 72)
    Replica<Map<String, Integer>> floor = bump(bump(created(), "a"), "b");
    Replica<Map<String, Integer>> live = runtime.read();
    log.replaceDirectly(
        LogEnvelope.encodeCheckpoint(live.logId(), live.committed().bytes(),
            ToyMachine.INSTANCE.encodeCheckpoint(Map.of("init", 1, "a", 1, "b", 1, "c", 1))),
        List.of());
    // the replace's tail does not continue the floor's, and is newer: the log replaced itself
    assertThat(runtime.read(floor).state()).containsEntry("c", 1);
  }

  @Test
  void aReplaceThatLostToACompatibleChangeRebases() { // [Rebase]
    runtime = runtime(0, NO_GC); // replace on every commit
    Replica<Map<String, Integer>> base = created();
    log.beforeNextWrite(() -> otherWriterBumps("other"));
    Replica<Map<String, Integer>> r = bump(base, "mine");
    assertThat(r.state()).containsEntry("other", 1).containsEntry("mine", 1);
  }

  @Test
  void aReplaceThatLostToAConflictingChangeIsRejected() { // [Rebase, Judge]
    runtime = runtime(0, NO_GC);
    Replica<Map<String, Integer>> base = created();
    log.beforeNextWrite(() -> otherWriterBumps("k"));
    assertThatThrownBy(() -> bump(base, "k"))
        .isInstanceOfSatisfying(CommitRejectedException.class, e -> {
          assertThat(e.reason()).isEqualTo(CommitRejectedException.Reason.CONFLICT);
          assertThat(e.<Map<String, Integer>>state().state()).containsEntry("k", 1);
        });
  }

  @Test
  void anAppendRejectedWhereItLandedIsAConflict() { // [ReadBack, Judge]
    Replica<Map<String, Integer>> base = created();
    otherWriterBumps("k"); // after base was read
    assertThatThrownBy(() -> bump(base, "k"))
        .isInstanceOfSatisfying(CommitRejectedException.class,
            e -> assertThat(e.reason()).isEqualTo(CommitRejectedException.Reason.CONFLICT));
  }

  @Test
  void aWriteWhoseReplyWasLostIsSettledByAReadThatFindsIt() { // [Resolve]
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.LOST_REPLY);
    assertThat(bump(base, "k").state()).containsEntry("k", 1);
    assertThat(log.versionCount()).isEqualTo(2); // the commit was written once
  }

  @Test
  void aWriteLostInFlightIsRetriedWhenItStillHolds() { // [Resolve]
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.LOST_REQUEST);
    assertThat(bump(base, "k").state()).containsEntry("k", 1);
  }

  /**
   * Bug 113 (ambiguous resends never wait): a write whose outcome is unknown (here a request lost
   * in flight, as an error the log does not classify reads) is followed by a wait, as after a lost
   * race, before the read that says whether it landed and the resend; each doubles the bound. A
   * commit whose every write is lost so ends unknown, its sends spread out instead of following
   * one another at once.
   */
  @Test
  void anAmbiguousWriteWaitsBeforeItReadsAndResends() { // [Resolve]
    runtime = new LogRuntime<>(log, ToyMachine.INSTANCE,
        config(10, NO_GC, 5L).withRaceByLatency(false));
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.LOST_REQUEST, Fault.LOST_REQUEST, Fault.LOST_REQUEST, Fault.LOST_REQUEST);
    log.calls.clear();
    CommitTrace.open();
    try {
      assertThatThrownBy(() -> bump(base, "k")).isInstanceOf(CommitOutcomeUnknownException.class);
      List<CommitTrace.Event> events = CommitTrace.drain();
      // each of the 4 attempts: sent, ambiguous, a wait, then the read that settles it
      List<CommitTrace.Kind> kinds = events.stream().map(CommitTrace.Event::kind)
          .filter(k -> k == CommitTrace.Kind.SEND || k == CommitTrace.Kind.AMBIGUOUS
              || k == CommitTrace.Kind.BACKOFF || k == CommitTrace.Kind.READ)
          .toList();
      List<CommitTrace.Kind> attempt = List.of(CommitTrace.Kind.SEND,
          CommitTrace.Kind.AMBIGUOUS, CommitTrace.Kind.BACKOFF, CommitTrace.Kind.READ);
      assertThat(kinds).containsExactlyElementsOf(java.util.Collections.nCopies(4, attempt)
          .stream().flatMap(List::stream).toList());
      assertThat(events.stream().filter(e -> e.kind() == CommitTrace.Kind.BACKOFF)
          .mapToLong(CommitTrace.Event::b)).containsExactly(5L, 10L, 20L, 40L);
      // the races it lost: none
      assertThat(events.get(events.size() - 1).b()).isZero();
    } finally {
      CommitTrace.close();
    }
    assertThat(log.versionCount()).isEqualTo(1); // nothing landed
    assertThat(log.calls).containsExactly("append", "readAfter", "append", "readAfter",
        "append", "readAfter", "append", "readAfter");
  }

  /**
   * By latency, a runtime that has timed no write yet (none landed or lost a race: an ambiguous
   * send is not timed) waits by the fixed bound, {@code raceMinWaitMs}: a client that opens a log
   * and whose first writes fail does not resend at once (Bug 113).
   */
  @Test
  void anAmbiguousWriteBeforeAnyTimedWriteWaitsByTheFixedBound() {
    Replica<Map<String, Integer>> base = created();
    runtime = new LogRuntime<>(log, ToyMachine.INSTANCE, config(10, NO_GC, 5L));
    assertThat(runtime.writeLatencyNanos()).isZero();
    log.faults(Fault.LOST_REQUEST, Fault.LOST_REQUEST);
    CommitTrace.open();
    try {
      assertThat(bump(base, "k").state()).containsEntry("k", 1);
      assertThat(CommitTrace.drain().stream().filter(e -> e.kind() == CommitTrace.Kind.BACKOFF)
          .mapToLong(CommitTrace.Event::b)).containsExactly(5L, 10L);
    } finally {
      CommitTrace.close();
    }
    assertThat(LogRuntime.raceBoundNanos(config(10, NO_GC, 5L), 0L, 3))
        .isEqualTo(20_000_000L);
  }

  @Test
  void aWriteWhoseOutcomeNoReadCanSettleIsUnknown() { // [Resolve, Unreadable]
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.LOST_REPLY).failReads(1);
    assertThatThrownBy(() -> bump(base, "k")).isInstanceOf(CommitOutcomeUnknownException.class);
  }

  @Test
  void aReadFailureWithNoWriteOutstandingIsThrownAsItIs() { // [Unreadable]
    Replica<Map<String, Integer>> base = created();
    log.limitSegments(2);
    bump(base, "a");
    Replica<Map<String, Integer>> stale = runtime.read();
    log.failReads(1); // the fresh read the replace needs (the log is full) fails
    assertThatThrownBy(() -> bump(stale, "b"))
        .isInstanceOf(java.io.UncheckedIOException.class);
  }

  @Test
  void aLandedWriteReportedAsAConflictIsFoundByTheResend() { // [Write landedConflict]
    readWhole();
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.LANDED_CONFLICT);
    Replica<Map<String, Integer>> r = bump(base, "k");
    assertThat(r.state()).containsEntry("k", 1); // applied once, though written twice
    assertThat(r.intentionRecords()).isEqualTo(3);
  }

  // Tail reads (docs/TAIL_READS.md "The runtime and the catalog"): after a lost append race the
  // loop reads what followed the replica it holds, and appends at that tail knowing what the log
  // holds there.

  @Test
  void aLostAppendRaceToAnAppendReadsTheTailAndResends() { // [TailRead]
    Replica<Map<String, Integer>> base = created();
    log.beforeNextWrite(() -> otherWriterBumps("other"));
    log.calls.clear();
    Replica<Map<String, Integer>> r = bump(base, "mine");
    assertThat(r.state()).containsEntry("other", 1).containsEntry("mine", 1);
    assertThat(log.calls).containsExactly("append", "read", "readAfter", "append", "readThrough");
    assertThat(log.calls).doesNotContain("probe");
  }

  @Test
  void aTracedCommitReportsEachAttemptItsWritesAndReads() {
    Replica<Map<String, Integer>> base = created();
    // the other writer's record, staged now so that its read is not in this thread's trace
    byte[] other = LogEnvelope.encodeRecord(UuidV7.newUuidV7(),
        ToyMachine.INSTANCE.encodeIntention(ToyMachine.Bump.of(base.state(), "other")));
    log.beforeNextWrite(() -> log.appendDirectly(other));
    CommitTrace.open();
    try {
      bump(base, "mine");
      List<CommitTrace.Event> events = CommitTrace.drain();
      assertThat(events).extracting(CommitTrace.Event::kind).containsExactly(
          CommitTrace.Kind.COMMIT,
          CommitTrace.Kind.ATTEMPT, CommitTrace.Kind.SEND, CommitTrace.Kind.LOST,
          CommitTrace.Kind.READ, CommitTrace.Kind.VIEW, CommitTrace.Kind.REPLAYED,
          CommitTrace.Kind.ADOPTED,
          CommitTrace.Kind.ATTEMPT, CommitTrace.Kind.SEND, CommitTrace.Kind.LANDED,
          CommitTrace.Kind.REPLAYED,
          CommitTrace.Kind.END);
      // the second attempt appends; the scripted log's read after a tail is the whole log (the
      // creation's record and the other writer's), whose record after the replica's is folded;
      // one race lost
      assertThat(events.get(8).a()).isEqualTo(1);
      assertThat(events.get(8).b()).isZero();
      assertThat(events.get(5).a()).isEqualTo(1);
      assertThat(events.get(5).b()).isEqualTo(2);
      assertThat(events.get(6).a()).isEqualTo(1);
      assertThat(events.get(6).b()).isEqualTo(1);
      assertThat(events.get(12).a()).isZero();
      assertThat(events.get(12).b()).isEqualTo(1);
      assertThat(events).isSortedAccordingTo(
          java.util.Comparator.comparingLong(CommitTrace.Event::nanos));
      assertThat(CommitTrace.drain()).isEmpty();
    } finally {
      CommitTrace.close();
    }
    bump(base, "untraced");
    assertThat(CommitTrace.drain()).isEmpty();
  }

  @Test
  void aLostAppendRaceToAReplaceReadsTheReplaceWhole() { // [TailRead, replaced]
    Replica<Map<String, Integer>> base = created();
    log.beforeNextWrite(() -> {
      Replica<Map<String, Integer>> live = runtime.read();
      log.replaceDirectly(
          LogEnvelope.encodeCheckpoint(live.logId(), live.committed().bytes(),
              ToyMachine.INSTANCE.encodeCheckpoint(Map.of("init", 1, "compacted", 1))),
          List.of());
    });
    log.calls.clear();
    Replica<Map<String, Integer>> r = bump(base, "mine");
    assertThat(r.state()).containsEntry("compacted", 1).containsEntry("mine", 1);
    assertThat(log.calls).containsSubsequence("append", "readAfter", "append", "readThrough");
  }

  @Test
  void aLandedWriteReportedAsAConflictIsFoundByTheTailRead() { // [Write landedConflict]
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.LANDED_CONFLICT);
    Replica<Map<String, Integer>> r = bump(base, "k");
    assertThat(r.state()).containsEntry("k", 1);
    assertThat(r.intentionRecords()).as("written once: the read found it").isEqualTo(2);
  }

  @Test
  void aThrottledWriteIsSentAgain() { // [Write throttled]
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.THROTTLED, Fault.THROTTLED);
    assertThat(bump(base, "k").state()).containsEntry("k", 1);
  }

  @Test
  void aWriteThrottledUntilTheRetriesRunOutIsAmbiguous() { // [Write landedThrottled]
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.LANDED_THROTTLED, Fault.THROTTLED, Fault.THROTTLED);
    // The first attempt landed; the retries are throttled; a read settles it.
    assertThat(bump(base, "k").state()).containsEntry("k", 1);
  }

  @Test
  void aWriteNotSentIsRejected() {
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.NOT_SENT);
    assertThatThrownBy(() -> bump(base, "k"))
        .isInstanceOfSatisfying(CommitRejectedException.class,
            e -> assertThat(e.reason()).isEqualTo(CommitRejectedException.Reason.NOT_SENT));
  }

  /**
   * Bug 118 (refused writes reported unknown): a write the store refused with an error the same
   * write gets again (a client error: denied permissions, a malformed request) landed nowhere, and
   * a resend is refused too. The commit is rejected at once: one send, no wait, no read.
   */
  @Test
  void aRefusedWriteIsRejectedAtOnce() {
    Replica<Map<String, Integer>> base = created();
    runtime = new LogRuntime<>(log, ToyMachine.INSTANCE,
        config(10, NO_GC, 5L).withRaceByLatency(false));
    log.faults(Fault.REFUSED);
    log.calls.clear();
    CommitTrace.open();
    try {
      assertThatThrownBy(() -> bump(base, "k"))
          .isInstanceOfSatisfying(CommitRejectedException.class, e -> {
            assertThat(e.reason()).isEqualTo(CommitRejectedException.Reason.REFUSED);
            assertThat(e.getCause()).isInstanceOf(LogRefusedException.class);
          });
      assertThat(CommitTrace.drain()).extracting(CommitTrace.Event::kind)
          .doesNotContain(CommitTrace.Kind.BACKOFF, CommitTrace.Kind.AMBIGUOUS);
    } finally {
      CommitTrace.close();
    }
    assertThat(log.calls).containsExactly("append");
    assertThat(log.versionCount()).isEqualTo(1); // nothing landed
  }

  /** A refusal after a write that may have landed cannot say the commit did not land. */
  @Test
  void aRefusedWriteAfterOneThatMayHaveLandedIsUnknown() {
    Replica<Map<String, Integer>> base = created();
    log.faults(Fault.LOST_REQUEST, Fault.REFUSED);
    assertThatThrownBy(() -> bump(base, "k")).isInstanceOf(CommitOutcomeUnknownException.class);
    // a throttled send before the refused one, in the same write, may have landed too
    log.faults(Fault.THROTTLED, Fault.REFUSED, Fault.REFUSED);
    assertThatThrownBy(() -> bump(base, "k")).isInstanceOf(CommitOutcomeUnknownException.class);
  }

  @Test
  void aWriteNotSentAfterOneThatMayHaveLandedIsUnknown() {
    Replica<Map<String, Integer>> base = created();
    // A request lost in flight (it did not land, but the commit cannot know), then one not sent.
    log.faults(Fault.LOST_REQUEST, Fault.NOT_SENT);
    assertThatThrownBy(() -> bump(base, "k")).isInstanceOf(CommitOutcomeUnknownException.class);
  }

  @Test
  void aRecordBelowAHorizonARacerRaisedIsUnknownAfterALostRace() { // [Judge] (Bug 64 rule 4)
    Replica<Map<String, Integer>> base = created();
    log.beforeNextWrite(() -> {
      // Another writer's commit, minted an hour ahead, then a GC record that drops it and raises
      // the horizon above this writer's id. This writer's append loses the race, and its resend
      // lands at or below the horizon: replay rejects it, and the lost race may have been a
      // landing, so the outcome is unknown, not failed.
      long ahead = System.currentTimeMillis() + 3_600_000L;
      Replica<Map<String, Integer>> live = runtime.read();
      log.appendDirectly(LogEnvelope.encodeRecord(UuidV7.newUuidV7(ahead, new java.util.Random()),
          ToyMachine.INSTANCE.encodeIntention(ToyMachine.Bump.of(live.state(), "other"))));
      log.appendDirectly(LogEnvelope.encodeAdvanceHorizon(ahead));
    });
    assertThatThrownBy(() -> bump(base, "k")).isInstanceOf(CommitOutcomeUnknownException.class);
  }

  @Test
  void aRecordThatAppliedIsLandedThoughAGcDroppedItsId() { // the outcome rule
    Replica<Map<String, Integer>> base = created();
    // The append lands and its reply is lost; before the read that settles it, a compactor's GC
    // record drops its id (and every other). The committed set can no longer say; replay's
    // judgment of the record where it landed says it applied.
    log.faults(Fault.LOST_REPLY)
        .afterNextWrite(() -> log.appendDirectly(
            LogEnvelope.encodeAdvanceHorizon(System.currentTimeMillis() + 3_600_000L)));
    Replica<Map<String, Integer>> r = bump(base, "k");
    assertThat(r.state()).containsEntry("k", 1);
    assertThat(r.committed().ids()).isEmpty();
  }

  @Test
  void aCommitThatLosesEveryRaceRunsOutOfAttempts() { // [Exhaust, FinalRead]
    Replica<Map<String, Integer>> base = created();
    log.beforeEveryWrite(() -> otherWriterBumps("other"));
    assertThatThrownBy(() -> bump(base, "k"))
        .isInstanceOfSatisfying(CommitRejectedException.class,
            e -> assertThat(e.reason()).isEqualTo(CommitRejectedException.Reason.EXHAUSTED));
  }

  @Test
  void aReplaceWritesAGcRecordBelowItsOwnId() throws InterruptedException { // [CasPayload]
    runtime = runtime(0, 0L); // retention 0: every replace drops all ids older than its own
    Replica<Map<String, Integer>> created = created();
    Thread.sleep(5); // ids of different milliseconds: the watermark stays below the commit's own
    Replica<Map<String, Integer>> a = bump(created, "a");
    Thread.sleep(5);
    Replica<Map<String, Integer>> r = bump(a, "b");
    assertThat(r.state()).containsEntry("a", 1).containsEntry("b", 1);
    assertThat(r.committed().horizon()).isPositive();
    UUID own = r.committed().ids().iterator().next();
    assertThat(r.committed().horizon()).isLessThan(UuidV7.timestampMs(own));
  }

  @Test
  void pastTheLimitsACommitAppendsAndItsWriterCompacts() { // [Committed, Compact]
    compactingAt(2, true, 0.0);
    Replica<Map<String, Integer>> base = created();
    log.calls.clear();
    Replica<Map<String, Integer>> r = bump(base, "a");
    // the replica the commit landed in, which the compaction replaced with a checkpoint of it
    assertThat(r.intentionRecords()).isEqualTo(2);
    // and a read through the replace, of the version it left (on one object, as written: no
    // request)
    assertThat(log.calls).containsExactly("append", "readThrough", "replace", "readThrough");
    Replica<Map<String, Integer>> live = runtime.read();
    assertThat(live.state()).isEqualTo(r.state());
    assertThat(live.intentionRecords()).isZero();
    assertThat(live.committed().ids()).isEqualTo(r.committed().ids());
  }

  @Test
  void aCompactionThatLosesItsRaceIsDroppedAndTheCommitStands() { // [Compact, lost]
    compactingAt(2, true, 0.0, 0.75); // its point 1.0; not sent again
    Replica<Map<String, Integer>> base = created();
    log.afterNextWrite(() -> otherWriterBumps("other")); // lands before the compaction
    log.calls.clear();
    Replica<Map<String, Integer>> r = bump(base, "a");
    assertThat(r.state()).containsEntry("a", 1);
    assertThat(log.calls).containsSubsequence("append", "readThrough", "replace", "readAfter");
    assertThat(log.calls.stream().filter("replace"::equals).count()).isEqualTo(1);
    Replica<Map<String, Integer>> live = runtime.read();
    assertThat(live.state()).containsEntry("a", 1).containsEntry("other", 1);
    assertThat(live.intentionRecords()).isEqualTo(3); // not compacted
  }

  @Test
  void aCompactionThatLosesToAnAppendIsSentAgainWithItsRecord() { // [Compact, CompactRead]
    compactingAt(2, true, 0.0);
    Replica<Map<String, Integer>> base = created();
    log.afterNextWrite(() -> otherWriterBumps("other")); // lands before the compaction
    log.calls.clear();
    Replica<Map<String, Integer>> r = bump(base, "a");
    assertThat(r.intentionRecords()).isEqualTo(2);
    assertThat(log.calls).containsSubsequence(
        "append", "readThrough", "replace", "readAfter", "replace");
    // The checkpoint of the version the commit landed in, then the record that beat the
    // compaction, as it was written
    LogView view = log.read();
    assertThat(view.records()).hasSize(1);
    LogEnvelope.Record copied = LogEnvelope.decodeRecord(view.records().get(0));
    assertThat(copied.isIntention()).isTrue();
    Replica<Map<String, Integer>> live = runtime.read();
    assertThat(live.state()).containsEntry("a", 1).containsEntry("other", 1);
    assertThat(live.intentionRecords()).isEqualTo(1);
    assertThat(live.committed().ids()).contains(copied.id()).containsAll(r.committed().ids());
  }

  @Test
  void aCompactionThatLosesToAReplaceIsDropped() { // [CompactRead: replaced]
    compactingAt(2, true, 0.0);
    LogRuntime<Map<String, Integer>, ToyMachine.Versions, ToyMachine.Bump> fused =
        new LogRuntime<>(log, ToyMachine.INSTANCE,
            config(1, NO_GC).withCompactionAfterCommit(false));
    Replica<Map<String, Integer>> base = created();
    log.afterNextWrite(() -> { // another writer's commit replaces the log with its record
      Replica<Map<String, Integer>> live = fused.read();
      fused.commit(live, ToyMachine.Bump.of(live.state(), "other"));
    });
    log.calls.clear();
    bump(base, "a");
    assertThat(log.calls.get(log.calls.size() - 1)).isEqualTo("readAfter");
    Replica<Map<String, Integer>> live = runtime.read();
    assertThat(live.state()).containsEntry("a", 1).containsEntry("other", 1);
    assertThat(live.intentionRecords()).isEqualTo(1); // the other's record, after its checkpoint
  }

  @Test
  void aCompactionIsSentAgainAtMostFourTimes() { // [CompactResends]
    compactingAt(2, true, 0.0);
    Replica<Map<String, Integer>> base = created();
    int[] others = {0};
    // Once the commit landed, another append beats every write
    log.afterNextWrite(() -> log.beforeEveryWrite(() -> otherWriterBumps("other" + others[0]++)));
    log.calls.clear();
    bump(base, "a");
    assertThat(log.calls.stream().filter("replace"::equals).count())
        .isEqualTo(1 + LogRuntime.MAX_COMPACTION_RESENDS);
    Replica<Map<String, Integer>> live = runtime.read();
    assertThat(live.intentionRecords()).isEqualTo(2 + others[0]);
    assertThat(live.state()).containsKeys("a", "other0", "other" + (others[0] - 1));
  }

  @Test
  void aCompactionIsSentAgainWhenLessThanOneAppendIsExpected() { // CompactionPolicy.resend
    CompactionPolicy policy = CompactionPolicy.limits(100, 1 << 20);
    // 3 appends in 600 ms, at 5 a second: 0.5 expected over a 100 ms resend, 1.25 over 250 ms
    assertThat(policy.resend(3, 600_000_000L, 100_000_000L)).isTrue();
    assertThat(policy.resend(3, 600_000_000L, 250_000_000L)).isFalse();
    // At a knee: 50 appends over 3 s, against a 1 s send
    assertThat(policy.resend(50, 3_000_000_000L, 1_000_000_000L)).isFalse();
    assertThat(policy.resend(0, 600_000_000L, 1L)).isFalse();
    assertThat(policy.resend(1, 0L, 1L)).isFalse();
  }

  @Test
  void aWriterCompactsAtThePointItDrawsAndAfterALossWaitsTwiceAsLong() { // [CompactDue]
    compactingAt(4, true, 0.0, 0.75, 0.75, 0.25); // a point, no resend, the next, a point
    Replica<Map<String, Integer>> r = bump(bump(created(), "a"), "b"); // 3 records: not due
    assertThat(log.calls.stream().filter("replace"::equals).count()).isEqualTo(1); // the create
    log.afterNextWrite(() -> otherWriterBumps("other"));
    r = bump(r, "c"); // 4 records: its first point, 1.0; its compaction loses to the other's
    assertThat(runtime.read().intentionRecords()).isEqualTo(5);
    log.calls.clear();
    for (String key : List.of("d", "e", "f", "g")) { // up to 9 records, 2.25
      r = bump(r, key);
    }
    // short of its next point: 1.0 + 0.75, doubled for the loss
    assertThat(log.calls).doesNotContain("replace");
    r = bump(r, "h"); // 10 records, 2.5: at it
    assertThat(log.calls).containsSubsequence("append", "readThrough", "replace");
    assertThat(runtime.read().intentionRecords()).isZero();
    // compacted since: the point is drawn afresh at the next due commit, 1.0 + 0.25
    r = runtime.read();
    for (String key : List.of("i", "j", "k", "l")) {
      r = bump(r, key);
    }
    assertThat(runtime.read().intentionRecords()).isEqualTo(4);
    bump(r, "m"); // 5 records, 1.25
    assertThat(runtime.read().intentionRecords()).isZero();
    assertThat(runtime.read().state()).containsKeys("a", "c", "h", "m", "other");
  }

  /**
   * The writer whose compaction after a commit replaced the log knows the version it left, as it
   * wrote it: its next commit appends there at once, and a read folds only what followed it.
   */
  @Test
  void aWriterCommitsAndReadsOnTheVersionItsCompactionLeft() {
    compactingAt(4, true, 0.0);
    Replica<Map<String, Integer>> r = created();
    for (String key : List.of("a", "b", "c")) { // 4 records: it compacts after the last
      r = bump(r, key);
    }
    assertThat(log.calls).containsSubsequence("append", "readThrough", "replace");
    log.calls.clear();
    r = bump(r, "d");
    assertThat(log.calls).as("a commit after the compaction").containsExactly("append",
        "readThrough");
    assertThat(r.intentionRecords()).isEqualTo(1);
    assertThat(r.state()).containsKeys("init", "a", "b", "c", "d");
    log.calls.clear();
    compactingAt(4, true, 0.0);
    for (String key : List.of("e", "f", "g")) { // 4 again: it compacts after the last
      r = bump(r, key);
    }
    log.calls.clear();
    CommitTrace.open();
    try {
      CommitTrace.drain();
      Replica<Map<String, Integer>> read = runtime.read(r);
      assertThat(CommitTrace.drain()).as("a read after the compaction decodes no checkpoint")
          .noneMatch(e -> e.kind() == CommitTrace.Kind.REPLAYED && e.a() == 0);
      assertThat(read.state()).isEqualTo(runtime.read().state());
    } finally {
      CommitTrace.close();
    }
  }

  @Test
  void fusedPastTheLimitsACommitReplacesTheLogWithItsRecord() { // [Write(CAS)]
    compactingAt(2, false);
    Replica<Map<String, Integer>> r = bump(created(), "a");
    log.calls.clear();
    r = bump(r, "b");
    assertThat(log.calls).containsExactly("replace", "readThrough");
    assertThat(r.intentionRecords()).isEqualTo(1); // its own record follows the checkpoint
  }

  @Test
  void aPolicyDueOnALogWithNoRecordsReplacesOnEveryCommit() { // [MustCAS] (CAS only)
    compactingAt(0, true, 0.0);
    Replica<Map<String, Integer>> r = bump(created(), "a");
    log.calls.clear();
    r = bump(r, "b");
    assertThat(log.calls).containsExactly("replace", "readThrough");
    assertThat(r.intentionRecords()).isEqualTo(1);
  }

  /** An observer of compactions after commits that keeps what it was told, and the calls then. */
  private static final class Observed implements LogRuntime.CompactionObserver {
    final List<String> told = new java.util.ArrayList<>();
    final List<String> calls;
    int callsAtBegun = -1;
    int callsAtEnd = -1;

    Observed(List<String> calls) {
      this.calls = calls;
    }

    @Override
    public void begun() {
      told.add("begun");
      callsAtBegun = calls.size();
    }

    @Override
    public void ended(boolean landed, long nanos) {
      assertThat(nanos).isNotNegative();
      told.add(landed ? "landed" : "not landed");
      callsAtEnd = calls.size();
    }
  }

  @Test
  void anObserverIsToldOfTheCompactionAfterACommitAndItsRequestsAreBetween() {
    compactingAt(2, true, 0.0);
    Replica<Map<String, Integer>> base = created();
    Observed observed = new Observed(log.calls);
    runtime.observeCompactions(observed);
    log.calls.clear();
    bump(base, "a");
    assertThat(observed.told).containsExactly("begun", "landed");
    // the commit's own requests before it began, the compaction's replace between, and its read
    // through the replace (on one object, as written: no request)
    assertThat(log.calls.subList(0, observed.callsAtBegun)).containsExactly("append",
        "readThrough");
    assertThat(log.calls.subList(observed.callsAtBegun, observed.callsAtEnd))
        .containsExactly("replace", "readThrough");
    assertThat(observed.callsAtEnd).isEqualTo(log.calls.size());
  }

  @Test
  void anObserverIsToldOfACompactionThatLostItsRaceAsNotLanded() {
    compactingAt(2, true, 0.0, 0.75); // its point 1.0; not sent again
    Replica<Map<String, Integer>> base = created();
    Observed observed = new Observed(log.calls);
    runtime.observeCompactions(observed);
    log.afterNextWrite(() -> otherWriterBumps("other")); // lands before the compaction
    log.calls.clear();
    bump(base, "a");
    assertThat(observed.told).containsExactly("begun", "not landed");
    assertThat(log.calls.subList(observed.callsAtBegun, observed.callsAtEnd))
        .containsSubsequence("replace", "readAfter");
  }

  @Test
  void anObserverIsToldNothingOfACommitItsWriterDoesNotCompactAfter() {
    compactingAt(4, true, 0.0);
    Replica<Map<String, Integer>> base = created();
    Observed observed = new Observed(log.calls);
    runtime.observeCompactions(observed);
    bump(base, "a");
    assertThat(observed.told).isEmpty();
  }

  @Test
  void anObserverThatThrowsLeavesTheCommitAndItsCompactionStanding() {
    compactingAt(2, true, 0.0);
    Replica<Map<String, Integer>> base = created();
    runtime.observeCompactions(new LogRuntime.CompactionObserver() {
      @Override
      public void begun() {
        throw new IllegalStateException("an observer's bug");
      }

      @Override
      public void ended(boolean landed, long nanos) {
        throw new IllegalStateException("an observer's bug");
      }
    });
    Replica<Map<String, Integer>> r = bump(base, "a");
    assertThat(r.state()).containsEntry("a", 1);
    assertThat(runtime.read().intentionRecords()).isZero(); // compacted
  }

  @Test
  void aTracedCompactionFollowsItsCommit() {
    compactingAt(2, true, 0.0);
    Replica<Map<String, Integer>> base = created();
    CommitTrace.open();
    try {
      bump(base, "a");
      List<CommitTrace.Kind> kinds =
          CommitTrace.drain().stream().map(CommitTrace.Event::kind).toList();
      assertThat(kinds).containsSubsequence(CommitTrace.Kind.END, CommitTrace.Kind.COMPACT,
          CommitTrace.Kind.PREPARED, CommitTrace.Kind.SEND, CommitTrace.Kind.LANDED,
          CommitTrace.Kind.COMPACTED);
      assertThat(kinds.get(kinds.size() - 1)).isEqualTo(CommitTrace.Kind.COMPACTED);
    } finally {
      CommitTrace.close();
    }
  }
}
