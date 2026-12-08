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
package org.intentlog.testkit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.intentlog.Capabilities;
import org.intentlog.LogConflictException;
import org.intentlog.LogFullException;
import org.intentlog.LogNotSentException;
import org.intentlog.LogRefusedException;
import org.intentlog.LogTail;
import org.intentlog.LogView;
import org.intentlog.PageStore;
import org.intentlog.Receipt;
import org.intentlog.SharedLog;
import org.intentlog.TrimmedException;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.UuidV7;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * What every {@link SharedLog} provider must do (P1-P6, I11), through the SPI alone. A provider's
 * tests extend it with {@link #newLog}; the tests of what a provider cannot do (by its {@link
 * Capabilities}) are skipped.
 */
public abstract class SharedLogContract {

  private static final Duration WAIT = Duration.ofSeconds(1);
  private static final UUID LOG_ID = UuidV7.newUuidV7();

  protected SharedLog log;
  private int records = 0;

  /** A log that does not exist yet. */
  protected abstract SharedLog newLog();

  @BeforeEach
  void setUp() {
    log = newLog();
  }

  /** A checkpoint (opaque to the log); {@code n} tells checkpoints apart. */
  protected static byte[] checkpoint(int n) {
    return LogEnvelope.encodeCheckpoint(LOG_ID, new byte[0],
        ("state-" + n).getBytes(StandardCharsets.UTF_8));
  }

  /** A new intention record. */
  protected byte[] record() {
    return LogEnvelope.encodeRecord(UuidV7.newUuidV7(),
        ("intention-" + records++).getBytes(StandardCharsets.UTF_8));
  }

  /** Creates the log with {@code checkpoint}, as the runtime does by what the log can do. */
  protected void create(byte[] checkpoint) {
    LogTail absent = log.probe();
    if (log.capabilities().fusedReplace()) {
      log.replace(absent, checkpoint, List.of());
    } else {
      log.putCheckpoint(absent, checkpoint);
    }
  }

  /** Appends {@code record}, at the tail a probe finds if the log appends only conditionally. */
  protected Receipt append(byte[] record) {
    Capabilities caps = log.capabilities();
    return log.append(record, caps.conditionalAppend() && !appendsUnconditionally()
        ? log.probe() : null);
  }

  /** Whether the log takes an append without an expected tail. */
  protected boolean appendsUnconditionally() {
    return !log.capabilities().fusedReplace();
  }

  private void assumeAppends() {
    assumeThat(log.capabilities().append()).as("the log appends").isTrue();
  }

  private void assumeSeparateCheckpoints() {
    assumeThat(log.capabilities().separateCheckpoints())
        .as("the log keeps checkpoints apart").isTrue();
  }

  /**
   * The page store, if the log keeps one: a page put is read back, by name; a name never put, or
   * deleted, reads as none; the list names the pages stored; a second put of the same bytes is
   * the same page.
   */
  @Test
  void pagesAreStoredByName() {
    PageStore pages = log.pages();
    assumeThat(pages).as("the log keeps pages").isNotNull();
    create(checkpoint(0));
    String a = "4-12345-" + "0a".repeat(16);
    String b = "0-99-" + "0b".repeat(16);
    byte[] pageA = "page a".getBytes(StandardCharsets.UTF_8);
    assertThat(pages.get(a)).isEmpty();
    pages.put(a, pageA);
    pages.put(a, pageA);
    pages.put(b, "page b".getBytes(StandardCharsets.UTF_8));
    assertThat(pages.get(a)).hasValueSatisfying(p -> assertThat(p).isEqualTo(pageA));
    try {
      assertThat(pages.list()).containsExactlyInAnyOrder(a, b);
    } catch (UnsupportedOperationException e) {
      // a store that cannot list is not swept
    }
    pages.delete(b);
    pages.delete(b);
    assertThat(pages.get(b)).isEmpty();
    assertThat(pages.get(a)).isPresent();
  }

  /**
   * How many page puts of this log have written a page's bytes to its storage (created it), if
   * the test can tell; -1 if not.
   */
  protected long pageWrites() {
    return -1;
  }

  /**
   * A put of a page that is there writes nothing: its name is a content address, so the bytes
   * there are these, and a rewrite in place could show a reader part of them (Bug 116 (zonal page
   * re-put not atomic)). The page reads as it was.
   */
  @Test
  void aPageThereIsNotWrittenAgain() {
    PageStore pages = log.pages();
    assumeThat(pages).as("the log keeps pages").isNotNull();
    create(checkpoint(0));
    String a = "4-12345-" + "0c".repeat(16);
    byte[] page = "page c".getBytes(StandardCharsets.UTF_8);
    pages.put(a, page);
    long written = pageWrites();
    pages.put(a, page);
    pages.put(a, page);
    assertThat(pages.get(a)).hasValueSatisfying(p -> assertThat(p).isEqualTo(page));
    if (written >= 0) {
      assertThat(pageWrites()).as("page writes after re-puts").isEqualTo(written);
    }
  }

  /**
   * Two writers put one page at once (compactors sealing the same block): both return, and the
   * page holds its bytes, whole, written once where the test can tell.
   */
  @Test
  void twoWritersPutOnePageAtOnce() throws Exception {
    PageStore pages = log.pages();
    assumeThat(pages).as("the log keeps pages").isNotNull();
    create(checkpoint(0));
    long before = pageWrites();
    int names = 20;
    java.util.concurrent.ExecutorService writers =
        java.util.concurrent.Executors.newFixedThreadPool(2);
    try {
      for (int i = 0; i < names; i++) {
        String name = i + "-" + (1000 + i) + "-" + String.format("%032x", i);
        byte[] page = ("page " + i).getBytes(StandardCharsets.UTF_8);
        java.util.concurrent.CyclicBarrier together = new java.util.concurrent.CyclicBarrier(2);
        List<java.util.concurrent.Future<?>> puts = new ArrayList<>();
        for (int w = 0; w < 2; w++) {
          puts.add(writers.submit(() -> {
            together.await();
            pages.put(name, page);
            return null;
          }));
        }
        for (java.util.concurrent.Future<?> put : puts) {
          put.get(WAIT.toMillis() * 10, java.util.concurrent.TimeUnit.MILLISECONDS);
        }
        assertThat(pages.get(name)).as(name)
            .hasValueSatisfying(p -> assertThat(p).isEqualTo(page));
      }
    } finally {
      writers.shutdownNow();
    }
    if (before >= 0) {
      assertThat(pageWrites() - before).as("page writes").isEqualTo(names);
    }
  }

  /** How a provider can make the log's next write fail, before it lands anything (P6). */
  public enum Refusal {
    /** The store takes no more writes to the log's object: {@link LogFullException}. */
    FULL,
    /** The write was not sent: {@link LogNotSentException}. */
    NOT_SENT,
    /** The store refused it, as it would again: {@link LogRefusedException}. */
    REFUSED
  }

  /**
   * Makes the log's next append fail as {@code refusal}, before it lands anything; false if the
   * provider has no way to (the case is skipped).
   */
  protected boolean refuseNextWrite(Refusal refusal) {
    return false;
  }

  /**
   * P6: an append the log reports full, not sent or refused landed nothing: a read finds the
   * records before it, and no other.
   */
  @ParameterizedTest
  @EnumSource(Refusal.class)
  void anAppendFullNotSentOrRefusedLandedNothing(Refusal refusal) { // P6
    assumeAppends();
    create(checkpoint(0));
    byte[] first = record();
    append(first);
    assumeThat(refuseNextWrite(refusal)).as("the provider can refuse a write as " + refusal)
        .isTrue();
    byte[] refused = record();
    Class<? extends RuntimeException> expected =
        refusal == Refusal.FULL ? LogFullException.class
            : refusal == Refusal.REFUSED ? LogRefusedException.class : LogNotSentException.class;
    assertThatThrownBy(() -> append(refused)).isInstanceOf(expected);
    assertThat(log.read().records()).containsExactly(first);
  }

  @Test
  void aNewLogDoesNotExistUntilCreated() {
    assertThat(log.probe().exists()).isFalse();
    byte[] first = checkpoint(0);
    create(first);
    LogTail tail = log.probe();
    assertThat(tail.exists()).isTrue();
    LogView view = log.read();
    assertThat(view.checkpoint()).hasValueSatisfying(c -> assertThat(c).isEqualTo(first));
    assertThat(view.records()).isEmpty();
    assertThat(view.tail().exists()).isTrue();
  }

  @Test
  void aSecondCreateWithAnotherCheckpointFails() {
    LogTail absent = log.probe();
    create(checkpoint(0));
    assertThatThrownBy(() -> {
      if (log.capabilities().fusedReplace()) {
        log.replace(absent, checkpoint(1), List.of());
      } else {
        log.putCheckpoint(absent, checkpoint(1));
      }
    }).isInstanceOf(LogConflictException.class);
    assertThat(log.read().checkpoint().orElseThrow()).isEqualTo(checkpoint(0));
  }

  @Test
  void readsReturnACheckpointAndTheRecordsAfterItInOrder() { // P1
    assumeAppends();
    create(checkpoint(0));
    List<byte[]> appended = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      byte[] record = record();
      append(record);
      appended.add(record);
    }
    assertThat(log.read().records()).containsExactlyElementsOf(appended);
  }

  @Test
  void aReadThroughAWriteHasItsRecordAmongItsRecords() { // P3
    assumeAppends();
    create(checkpoint(0));
    byte[] first = record();
    byte[] second = record();
    append(first);
    Receipt receipt = append(second);
    append(record());
    List<byte[]> records = log.readThrough(receipt, WAIT).records();
    assertThat(records).startsWith(first, second);
  }

  @Test
  void ofTwoConditionalAppendsOnOneTailOneLands() { // P4
    assumeAppends();
    assumeThat(log.capabilities().conditionalAppend()).as("conditional appends").isTrue();
    create(checkpoint(0));
    LogTail tail = log.probe();
    byte[] first = record();
    log.append(first, tail);
    assertThatThrownBy(() -> log.append(record(), tail))
        .isInstanceOf(LogConflictException.class);
    assertThat(log.read().records()).containsExactly(first);
  }

  @Test
  void ofTwoReplacesOfOneTailOneLands() { // P4
    assumeThat(log.capabilities().fusedReplace()).as("fused replace").isTrue();
    create(checkpoint(0));
    LogTail tail = log.probe();
    log.replace(tail, checkpoint(1), List.of());
    assertThatThrownBy(() -> log.replace(tail, checkpoint(2), List.of()))
        .isInstanceOf(LogConflictException.class);
    assertThat(log.read().checkpoint().orElseThrow()).isEqualTo(checkpoint(1));
  }

  /** Where a conditional write's tail comes from: the ways the runtime finds one. */
  private enum TailSource {
    /** A probe, which reads no records. */
    PROBE,
    /** A read of the log. */
    READ,
    /** A read through the last write: the view a commit landed in, which compaction replaces. */
    READ_THROUGH
  }

  /**
   * A log of a checkpoint and one record, and its tail as {@code source} finds it: the tail an
   * append and a replace race on.
   */
  private LogTail raceTail(TailSource source, byte[] first) {
    assumeAppends();
    assumeThat(log.capabilities().conditionalAppend()).as("conditional appends").isTrue();
    assumeThat(log.capabilities().fusedReplace()).as("fused replace").isTrue();
    create(checkpoint(0));
    Receipt receipt = append(first);
    return switch (source) {
      case PROBE -> log.probe();
      case READ -> log.read().tail();
      case READ_THROUGH -> log.readThrough(receipt, WAIT).tail();
    };
  }

  /**
   * P4 across kinds of write: a replace lands only on the tail it names, so an append that landed
   * there first moved it (as another writer's commit may, while compaction after the commit
   * replaces the version its own commit landed in). The replace loses, and nothing of it is in the
   * log.
   */
  @ParameterizedTest
  @EnumSource(TailSource.class)
  void aReplaceOfATailAnAppendMovedLoses(TailSource source) { // P4
    byte[] first = record();
    LogTail tail = raceTail(source, first);
    byte[] appended = record();
    log.append(appended, tail);
    assertThatThrownBy(() -> log.replace(tail, checkpoint(1), List.of(record())))
        .isInstanceOf(LogConflictException.class);
    LogView view = log.read();
    assertThat(view.checkpoint().orElseThrow()).isEqualTo(checkpoint(0));
    assertThat(view.records()).containsExactly(first, appended);
  }

  /**
   * P4 across kinds of write, the other way: an append lands only on the tail it names, so a
   * replace that landed there first moved it. The append loses, and is not in the log.
   */
  @ParameterizedTest
  @EnumSource(TailSource.class)
  void anAppendToATailAReplaceMovedLoses(TailSource source) { // P4
    LogTail tail = raceTail(source, record());
    byte[] kept = record();
    log.replace(tail, checkpoint(1), List.of(kept));
    assertThatThrownBy(() -> log.append(record(), tail))
        .isInstanceOf(LogConflictException.class);
    LogView view = log.read();
    assertThat(view.checkpoint().orElseThrow()).isEqualTo(checkpoint(1));
    assertThat(view.records()).containsExactly(kept);
  }

  @Test
  void aLaterTailContinuesAnEarlierOne() {
    assumeAppends();
    create(checkpoint(0));
    LogTail before = log.probe();
    append(record());
    LogTail after = log.probe();
    assertThat(after.continues(before)).isTrue();
    assertThat(after.bytes()).isGreaterThan(before.bytes());
  }

  @Test
  void aReadStartsFromACheckpointThatCoversTheTrim() { // P5
    assumeSeparateCheckpoints();
    create(checkpoint(0));
    byte[] first = record();
    Receipt firstReceipt = append(first);
    append(record());
    LogTail through = log.read().tail();
    log.putCheckpoint(through, checkpoint(1));
    log.trim(through);
    byte[] third = record();
    Receipt thirdReceipt = append(third);
    LogView view = log.read();
    assertThat(view.checkpoint().orElseThrow()).isEqualTo(checkpoint(1));
    assertThat(view.records()).containsExactly(third);
    assertThat(log.readThrough(thirdReceipt, WAIT).records()).containsExactly(third);
    // Every checkpoint left holds the first record: a read through it cannot include it.
    assertThatThrownBy(() -> log.readThrough(firstReceipt, WAIT))
        .isInstanceOf(TrimmedException.class);
  }

  @Test
  void aTrimNoCheckpointCoversIsRefused() { // P5
    assumeSeparateCheckpoints();
    create(checkpoint(0));
    byte[] first = record();
    append(first);
    LogTail through = log.read().tail();
    assertThatThrownBy(() -> log.trim(through)).isInstanceOf(IllegalStateException.class);
    assertThat(log.read().records()).containsExactly(first);
  }

  @Test
  void checkpointsAtOnePositionAreTheSame() { // I11
    assumeSeparateCheckpoints();
    create(checkpoint(0));
    append(record());
    LogTail through = log.read().tail();
    log.putCheckpoint(through, checkpoint(1));
    log.putCheckpoint(through, checkpoint(1)); // idempotent
    assertThatThrownBy(() -> log.putCheckpoint(through, checkpoint(2)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(log.read().checkpoint().orElseThrow()).isEqualTo(checkpoint(1));
  }

  @Test
  void aReadAfterATailHasTheRecordsSince() {
    assumeAppends();
    create(checkpoint(0));
    append(record());
    LogTail since = log.read().tail();
    byte[] later = record();
    append(later);
    LogView after = log.readAfter(since);
    if (after.checkpoint().isPresent()) {
      assertThat(after.records()).endsWith(later); // a whole view, to replay afresh
    } else {
      assertThat(after.records()).containsExactly(later);
    }
  }

  /**
   * A read after a tail a trim passed is trimmed, or a whole view, or, from a log whose trim lags
   * behind its checkpoints and so still holds them (docs/KAFKA_LOG.md K7), every record after the
   * tail: never some of them.
   */
  @Test
  void aReadAfterATrimmedTailIsTrimmedWholeOrComplete() {
    assumeSeparateCheckpoints();
    create(checkpoint(0));
    LogTail since = log.read().tail();
    byte[] appended = record();
    append(appended);
    LogTail through = log.read().tail();
    log.putCheckpoint(through, checkpoint(1));
    log.trim(through);
    try {
      LogView after = log.readAfter(since);
      if (after.checkpoint().isEmpty()) {
        assertThat(after.start()).isEqualTo(since.position());
        assertThat(after.records()).containsExactly(appended);
      }
    } catch (TrimmedException expected) {
      // the records after since are gone
    }
  }

  /**
   * A read after a tail, and a read through a write, for a reader that would rather replay a newer
   * checkpoint than fold any record (a catch-up hint of 0; LOG.md "Catching up"), with a
   * checkpoint past the tail where the log keeps them apart: the records after the tail, saying
   * they follow it, or a whole view whose records follow its checkpoint, through the log's last
   * record and the write's (P3). Either continues the tail.
   */
  @Test
  void aReadThatWouldRatherCatchUpReadsAsAnyReadMay() { // P1, P3
    assumeAppends();
    create(checkpoint(0));
    LogTail since = log.read().tail();
    byte[] first = record();
    byte[] second = record();
    append(first);
    append(second);
    LogTail checkpointed = null;
    if (log.capabilities().separateCheckpoints()) {
      checkpointed = log.read().tail();
      log.putCheckpoint(checkpointed, checkpoint(1));
    }
    byte[] third = record();
    append(third);
    LogView after = log.readAfter(since, 0L);
    assertThat(after.tail().continues(since)).isTrue();
    if (after.checkpoint().isEmpty()) {
      assertThat(after.start()).isEqualTo(since.position());
      assertThat(after.records()).containsExactly(first, second, third);
    } else if (checkpointed != null && Arrays.equals(after.checkpoint().get(), checkpoint(1))) {
      assertThat(after.start()).isEqualTo(checkpointed.position());
      assertThat(after.records()).containsExactly(third);
    } else {
      assertThat(after.records()).endsWith(third);
    }
    byte[] mine = record();
    Receipt receipt = append(mine);
    LogView through = log.readThrough(receipt, since, 0L, WAIT);
    assertThat(through.tail().continues(since)).isTrue();
    if (through.checkpoint().isEmpty()) {
      assertThat(through.start()).isEqualTo(since.position());
      assertThat(through.records()).containsExactly(first, second, third, mine);
    } else if (checkpointed != null && Arrays.equals(through.checkpoint().get(), checkpoint(1))) {
      assertThat(through.start()).isEqualTo(checkpointed.position());
      assertThat(through.records()).containsExactly(third, mine);
    } else {
      assertThat(through.records()).endsWith(mine);
    }
  }

  /**
   * Positions (docs/TAIL_READS.md "Positions"): two tails at one position have equal positions,
   * and a tail after an append another; a tail a read returns has one.
   */
  @Test
  void aTailsPositionNamesWhereTheLogEnds() {
    assumeAppends();
    create(checkpoint(0));
    append(record());
    LogTail first = log.read().tail();
    LogTail again = log.read().tail();
    assertThat(first.position()).as("a read's tail has a position").isNotNull();
    assertThat(again.position()).isEqualTo(first.position());
    append(record());
    assertThat(log.read().tail().position()).isNotEqualTo(first.position());
  }

  /**
   * A read says where its records start: after the position its checkpoint covers, whatever
   * checkpoint and trim it starts from (S4). A log whose checkpoint and records are one write says
   * nothing, and its checkpoints name no position.
   */
  @Test
  void aReadsRecordsStartWhereItsCheckpointEnds() { // P1, S4
    assumeAppends();
    LogTail absent = log.probe();
    create(checkpoint(0));
    append(record());
    LogView before = log.read();
    if (!log.capabilities().separateCheckpoints()) {
      assertThat(before.start()).as("one write's joint is its provider's").isNull();
      return;
    }
    assertThat(before.start()).as("after the first checkpoint, where the log was created")
        .isEqualTo(absent.position());
    LogTail through = before.tail();
    log.putCheckpoint(through, checkpoint(1));
    log.trim(through);
    append(record());
    LogView after = log.read();
    assertThat(after.checkpoint().orElseThrow()).isEqualTo(checkpoint(1));
    assertThat(after.start()).isEqualTo(through.position());
  }

  /** Records read after a tail say they follow it: the runtime folds them only onto it. */
  @Test
  void aReadAfterATailSaysItFollowsIt() {
    assumeAppends();
    create(checkpoint(0));
    append(record());
    LogTail since = log.read().tail();
    append(record());
    LogView after = log.readAfter(since);
    if (after.checkpoint().isEmpty()) {
      assertThat(after.start()).isEqualTo(since.position());
    }
  }

  /**
   * A read through a write for a reader at a tail is the records after that tail through the
   * write's, which say they follow it, or a whole view whose records include them (P3); a log that
   * reads by position gives the records alone.
   */
  @Test
  void aReadThroughAWriteAfterATailHasTheRecordsSince() { // P3
    assumeAppends();
    create(checkpoint(0));
    append(record());
    LogTail since = log.read().tail();
    byte[] other = record();
    byte[] mine = record();
    append(other);
    Receipt receipt = append(mine);
    LogView through = log.readThrough(receipt, since, WAIT);
    if (through.checkpoint().isPresent()) {
      assertThat(log.capabilities().positionalReads()).as("reads by position").isFalse();
      assertThat(through.records()).endsWith(other, mine); // a whole view, to replay afresh
    } else {
      assertThat(through.records()).containsExactly(other, mine);
      assertThat(through.start()).isEqualTo(since.position());
      assertThat(through.tail().continues(since)).isTrue();
    }
  }

}
