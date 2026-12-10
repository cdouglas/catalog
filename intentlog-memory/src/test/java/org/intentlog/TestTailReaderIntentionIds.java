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

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.intentlog.memory.InMemorySharedLog;
import org.intentlog.testkit.EntityVersionsMachine;
import org.intentlog.testkit.EntityVersionsMachine.State;
import org.intentlog.testkit.EntityVersionsMachine.Txn;
import org.junit.jupiter.api.Test;

/**
 * The intention ids a long-running client's replica keeps ({@link IntentionIds}), on a log that
 * keeps its checkpoints apart and reads by position (the segmented log, the stream log; here the
 * shared log in memory, read by position as the contention driver's log generator reads it). A
 * client that keeps up only ever folds what follows its replica, so it never replays a newer
 * checkpoint: its replica's ids are those of a read that replayed the log whole (a fresh read, or
 * one past a trim), then of every fold since. In package org.intentlog, for the ids.
 */
class TestTailReaderIntentionIds {

  private static final long NO_GC = Long.MAX_VALUE;
  private static final int COMMITS = 1_000;
  private static final int COMPACT_EVERY = 10;

  private final InMemorySharedLog shared = new InMemorySharedLog("log");
  private final SharedLog log = new ByPosition(shared);

  private LogRuntime<State, EntityVersionsMachine.Builder, Txn> runtime() {
    return new LogRuntime<>(log, EntityVersionsMachine.INSTANCE, new RuntimeConfig(4, 3, 0L, 0L,
        NO_GC, never -> false, Duration.ZERO, System::currentTimeMillis));
  }

  private static Txn txn(Replica<State> on, int i) {
    return Txn.on(on.state(), "t" + i, Set.of(), Set.of("e" + (i % 8)));
  }

  /** The ids a replica's intention ids hold. */
  private static long held(Replica<State> replica) {
    return replica.intentionIds().held();
  }

  /**
   * A reader that refreshes after each of another writer's commits, and commits now and then
   * itself, while a compactor checkpoints and trims behind it: its replica holds the ids of its
   * last read alone, however many records it folded since its first read.
   */
  @Test
  void aReaderThatKeepsUpHoldsTheIdsOfItsLastReadAlone() {
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> writer = runtime();
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> reader = runtime();
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> compactor = runtime();
    writer.bootstrap(new Txn("init", Map.of(), Set.of()));
    Replica<State> w = writer.read();
    Replica<State> r = reader.read();
    long most = 0;
    for (int i = 0; i < COMMITS; i++) {
      w = writer.commit(w, txn(w, i));
      r = i % 7 == 0 ? reader.commit(reader.refresh(r), txn(r, COMMITS + i)) : reader.refresh(r);
      most = Math.max(most, held(r));
      if (i % COMPACT_EVERY == COMPACT_EVERY - 1) {
        compactor.compact(); // checkpoints and trims through the reader's tail, never past it
      }
    }
    assertThat(r.view()).as("folded by position").isNull();
    assertThat(r.intentionRecords())
        .as("the reader never replayed a newer checkpoint than its first read's")
        .isGreaterThan(COMMITS);
    assertThat(r.intentionIds().size()).isEqualTo(r.intentionRecords());
    assertThat(r.state()).isEqualTo(writer.read().state());
    assertThat(most).as("the most ids the reader's replica held").isLessThanOrEqualTo(2);
  }

  /** A fresh read replays the newest checkpoint and the records after it: their ids alone. */
  @Test
  void aFreshReadHoldsTheIdsAfterTheNewestCheckpoint() {
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> writer = runtime();
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> compactor = runtime();
    writer.bootstrap(new Txn("init", Map.of(), Set.of()));
    Replica<State> w = writer.read();
    for (int i = 0; i < 3 * COMPACT_EVERY + 3; i++) {
      w = writer.commit(w, txn(w, i));
      if (i % COMPACT_EVERY == COMPACT_EVERY - 1) {
        compactor.compact();
      }
    }
    Replica<State> fresh = runtime().read();
    assertThat(fresh.intentionRecords()).isEqualTo(3);
    assertThat(held(fresh)).isEqualTo(3);
  }

  /** The shared log in memory, its reads after a tail folded by position. */
  private static final class ByPosition implements SharedLog {
    private final InMemorySharedLog log;

    ByPosition(InMemorySharedLog log) {
      this.log = log;
    }

    @Override
    public Capabilities capabilities() {
      Capabilities caps = log.capabilities();
      return new Capabilities(caps.append(), caps.conditionalAppend(), caps.fusedReplace(),
          caps.separateCheckpoints(), caps.maxRecordBytes(), true);
    }

    @Override
    public LogView read() {
      return log.read();
    }

    @Override
    public LogView readAfter(LogTail since) {
      return log.readAfter(since);
    }

    @Override
    public LogView readThrough(Receipt receipt, Duration wait) {
      return log.readThrough(receipt, wait);
    }

    /** The records after {@code since}: an append lands at once, so they end with receipt's. */
    @Override
    public LogView readThrough(Receipt receipt, LogTail since, Duration wait) {
      return log.readAfter(since);
    }

    @Override
    public LogTail probe() {
      return log.probe();
    }

    @Override
    public Receipt append(byte[] record, LogTail expected) {
      return log.append(record, expected);
    }

    @Override
    public void putCheckpoint(LogTail through, byte[] checkpoint) {
      log.putCheckpoint(through, checkpoint);
    }

    @Override
    public void trim(LogTail through) {
      log.trim(through);
    }

    @Override
    public PageStore pages() {
      return log.pages();
    }
  }
}
