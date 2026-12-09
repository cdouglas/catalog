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

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.LongSupplier;
import org.intentlog.LogTail;
import org.intentlog.LogView;
import org.intentlog.SharedLog;

/**
 * A {@link SharedLog} provider dressed for fuzzing: requests a fuzzer can fault and preempt, copies
 * of records it can append, and what an oracle needs to see that no trim or replace hides. Each
 * provider's tests implement one; {@link CommitProtocol} runs schedules on any of them.
 */
public interface LogHarness {

  /** A fault a write meets. A provider that cannot produce one acts as the nearest it can. */
  enum WriteFault {
    NONE,
    /** The request fails without landing. */
    FAIL_BEFORE,
    /** Nothing is sent ({@code LogNotSentException}). */
    NOT_SENT,
    /** The write lands; its reply is lost. */
    LOST_REPLY,
    /** The log throttles the write; nothing lands. */
    THROTTLED,
    /** The write lands; the log reports a throttle. */
    LANDED_THROTTLED,
    /** An append times out in flight and lands later ({@link #deliverDelayed}). */
    DELAYED,
    /** A conditional write lands; a transport retry of it fails its condition. */
    LANDED_AS_CONFLICT
  }

  /** A fault a read meets. */
  enum ReadFault {
    NONE,
    /** The read fails. */
    FAIL,
    /** The read is served stale: from an older checkpoint, lagging the tail, where it can be. */
    STALE,
    /**
     * A read through a write starts from a checkpoint that may hold its record already: a provider
     * that breaks P3, which the runtime must survive. Other reads, and providers that cannot, serve
     * it as {@link #NONE}.
     */
    PAST_RECORD,
    /**
     * The read is served with records missing after its checkpoint, or after the tail it reads
     * from, as a log that trimmed past its newest checkpoint or lost records would serve it; the
     * view says where its records start, and the runtime must fail the read (S4). Providers that
     * cannot serve one (one object, whose checkpoint and records are one write) serve it as {@link
     * #NONE}.
     */
    GAP
  }

  /** A request of the log's page store ({@link SharedLog#pages}). */
  enum PageRequest {
    PUT,
    GET,
    DELETE,
    LIST
  }

  /** A fault a page request meets. A provider that cannot produce one acts as the nearest it can. */
  enum PageFault {
    NONE,
    /** The request fails without effect: a put or delete does not land, a get or list reads nothing. */
    FAIL,
    /** A put or delete lands, and its reply is lost; a get or list fails. */
    LOST_REPLY,
    /** A get finds no page, as if GC had dropped it and its compactor deleted it; else FAIL. */
    MISSING
  }

  /** What the fuzzer decides of each request the log serves, before it serves it. */
  interface Hooks {
    WriteFault beforeWrite();

    ReadFault beforeRead();

    /** A request of the page store, of the page {@code name} (null for a listing). */
    default PageFault beforePage(PageRequest request, String name) {
      return PageFault.NONE;
    }
  }

  /** The log the runtime commits to. */
  SharedLog log();

  /** Routes every request of {@link #log} through {@code hooks}. */
  void hook(Hooks hooks);

  /**
   * How many writes that change what a read finds have landed (records appended, the log
   * replaced): a commit that sees this change since its snapshot was raced.
   */
  long landedWrites();

  /**
   * Whether the log holds back records that landed: records no read finds yet, which count once
   * an append the log takes later ends what holds them, ahead of that append's record (a segmented
   * log's records in a segment after one that hasn't ended, docs/LOG_SEGMENTS.md D11: an append's
   * read through ends that one). A read taken while the log holds records back misses them, as a
   * read that lags misses records that landed, and a commit staged on it may let them count
   * between its read and its record with no write landing since: they race it. False by default,
   * for a log that holds nothing back.
   */
  default boolean holdsBack() {
    return false;
  }

  /**
   * Every record that has landed (intentions, GC records, PageOuts), in order, including those a
   * trim or replace hid; each once.
   */
  List<byte[]> landedRecords();

  /**
   * Appends {@code record} at the tail, unfaulted: a copy of a record, as a writer's stray retry
   * would, or a record the fuzzer writes as a compactor would (a PageOut, a GC record).
   */
  void appendCopy(byte[] record);

  /**
   * Lets every record that landed count, unfaulted, where the log holds records back until an
   * append it takes later (a segmented log's records in a segment after one that hasn't ended,
   * docs/LOG_SEGMENTS.md D11: it ends that one, as a reader that needs those records would): so
   * that what an append changes, which the fuzzer judges by reads before and after it, is its own
   * record's doing. Nothing by default.
   */
  default void settle() {
  }

  /** The pages the log's page store holds now, by name, read without faults; empty if none. */
  Map<String, byte[]> storedPages();

  /** Lands the appends delayed so far; returns how many. */
  int deliverDelayed();

  /**
   * Checkpoints the log holds that are not the replay of the log through their position (I11), or
   * readers that would disagree; empty if none.
   */
  List<String> checkpointViolations();

  /**
   * Whether {@code view}, one a replica was replayed from, is a state the log held: a checkpoint
   * the log stored and the records after its position, none missing and none another's (P1; the
   * oracle that no replica holds a state the log never held, docs/TAIL_READS.md "Testing"). Read
   * without faults. True by default, for a harness that cannot tell.
   */
  default boolean held(LogView view) {
    return true;
  }

  /**
   * The log the fuzzer's oracle reads, apart from the writers' (where the harness has instances
   * of the log, one of its own, so that its reads leave theirs as stale as they were); the log by
   * default.
   */
  default SharedLog oracleLog() {
    return log();
  }

  /**
   * The schedule's clock, which the fuzzer gives the harness before it runs: what a log that
   * keeps time (a segmented log's retirement) reads. Ignored by default.
   */
  default void clock(LongSupplier now) {
  }

  /**
   * Whether {@link #viewAt} can say what the log held at a tail; false by default, for a harness
   * that cannot.
   */
  default boolean tracksTails() {
    return false;
  }

  /**
   * Whether a blind append may land void, past the end of the segment it went to, with nothing
   * telling its sender (docs/LOG_SEGMENTS.md D4): a compaction's PageOuts before the one it reads
   * through may then not land, and it seals fewer blocks than the paging rule. False by default.
   */
  default boolean appendsMayVoid() {
    return false;
  }

  /**
   * The log as it stood when a read or write ended at {@code tail}: a checkpoint the log stored
   * at or before it and the records after that through it, read without faults; null if the log
   * never ended there, or if the tail names no position ({@link LogTail#position}). Any checkpoint
   * at or before the tail will do, since each is the replay of the log through its position (I11).
   * The oracle that a replica is the log through its tail, a fold of records alone included, which
   * keeps no view for {@link #held} (the gap plan's 2.3). Only where {@link #tracksTails} says so.
   */
  default LogView viewAt(LogTail tail) {
    return null;
  }

  /** A view of {@code checkpoint} (null for none) and {@code records}, ending at {@code tail}. */
  static LogView view(byte[] checkpoint, List<byte[]> records, LogTail tail) {
    List<byte[]> held = List.copyOf(records);
    return new LogView() {
      @Override
      public LogTail tail() {
        return tail;
      }

      @Override
      public Optional<byte[]> checkpoint() {
        return Optional.ofNullable(checkpoint);
      }

      @Override
      public List<byte[]> records() {
        return held;
      }
    };
  }
}
