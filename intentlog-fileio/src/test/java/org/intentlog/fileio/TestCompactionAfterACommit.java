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

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.intentlog.CommitTrace;
import org.intentlog.CompactionPolicy;
import org.intentlog.LogRuntime;
import org.intentlog.LogView;
import org.intentlog.Replica;
import org.intentlog.RuntimeConfig;
import org.intentlog.SharedLog;
import org.intentlog.memory.InMemoryRecordStreams;
import org.intentlog.memory.InMemorySegmentStore;
import org.intentlog.memory.InMemorySharedLog;
import org.intentlog.testkit.EntityVersionsMachine;
import org.intentlog.testkit.EntityVersionsMachine.State;
import org.intentlog.testkit.EntityVersionsMachine.Txn;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A compaction after a commit on a log that keeps its checkpoints apart (LOG.md "Compaction"):
 * the writer reads through its GC record from the replica its commit landed in, and folds only
 * what follows that replica (its GC record, and any record that landed between), decoding no
 * checkpoint; and the checkpoint it stores is the log through its position, as a fresh reader
 * replays it. On every such log: in memory, on a stream (Kafka's), on Append Blob segments.
 */
@SuppressWarnings("unchecked")
class TestCompactionAfterACommit {

  private static final EntityVersionsMachine MACHINE = EntityVersionsMachine.INSTANCE;
  private static final String LOCATION = "mem:///warehouse/catalog";
  // the records past its checkpoint at which the log compacts after a commit
  private static final int LIMIT = 10;

  /** The logs that keep their checkpoints apart. */
  enum Log {
    MEMORY,
    STREAM,
    SEGMENTED
  }

  /** A log and the requests made of its stores, by kind. */
  private static final class World {
    final SharedLog log;
    final Map<String, Integer> requests = new TreeMap<>();
    final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    InMemoryRecordStreams streams = null;
    InMemorySegmentStore segments = null;

    World(Log kind) {
      io.setReadsRecordVersion(true); // S3's and ADLS's reads: a GET reports its version
      io.injectReadFaults(location -> {
        count(location.equals(LOCATION) ? "object read" : "page read");
        return InMemoryAtomicFileIO.ReadFault.NONE;
      });
      io.injectFaults((location, strategy) -> {
        count(location.equals(LOCATION) ? "object write" : "page write");
        return InMemoryAtomicFileIO.Fault.NONE;
      });
      switch (kind) {
        case MEMORY:
          InMemorySharedLog memory = new InMemorySharedLog("log");
          memory.intercept(new InMemorySharedLog.Interceptor() {
            @Override
            public InMemorySharedLog.WriteFault beforeWrite(
                InMemorySharedLog.Request request, byte[] payload) {
              count(request.name());
              return InMemorySharedLog.WriteFault.NONE;
            }

            @Override
            public InMemorySharedLog.ReadShape beforeRead(InMemorySharedLog.Request request) {
              count(request.name());
              return InMemorySharedLog.ReadShape.NORMAL;
            }
          });
          log = memory;
          break;
        case STREAM:
          streams = new InMemoryRecordStreams(1L << 20, 3L);
          streams.intercept((op, name) -> {
            count("stream " + op);
            return InMemoryRecordStreams.Fault.NONE;
          });
          log = new StreamLog(AtomicFileLog.streamed(io, LOCATION, () -> 7L, false), streams,
              StreamLog.Options.defaults());
          break;
        default:
          segments = new InMemorySegmentStore(1_000, 1 << 16, 1 << 24);
          segments.intercept((op, name) -> {
            count("segment " + op);
            return InMemorySegmentStore.Fault.NONE;
          });
          log = anotherSegmentedLog();
          break;
      }
    }

    /** Another client of the stream log: an instance of its own on the same stores. */
    StreamLog anotherStreamLog() {
      return new StreamLog(AtomicFileLog.streamed(io, LOCATION, () -> 7L, false), streams,
          StreamLog.Options.defaults());
    }

    /** Another client of the segmented log: an instance of its own on the same stores. */
    SegmentedLog anotherSegmentedLog() {
      return new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false), segments,
          "segs", SegmentedLog.Options.defaults().withLimit(500).withRetireTtlMs(0)
              .withClock(() -> 0L));
    }

    synchronized void count(String kind) {
      requests.merge(kind, 1, Integer::sum);
    }

    synchronized Map<String, Integer> take() {
      Map<String, Integer> taken = new TreeMap<>(requests);
      requests.clear();
      return taken;
    }
  }

  private String tailCheck;

  /** Requests as a deployment sends them: without the suites' check of each tail read. */
  @BeforeEach
  void noTailReadCheck() {
    tailCheck = System.clearProperty(AtomicFileLog.CHECK_TAIL_READS);
  }

  @AfterEach
  void restoreTailReadCheck() {
    if (tailCheck != null) {
      System.setProperty(AtomicFileLog.CHECK_TAIL_READS, tailCheck);
    }
  }

  private static LogRuntime<State, EntityVersionsMachine.Builder, Txn> runtime(SharedLog log,
      AtomicLong clock) {
    return new LogRuntime<>(log, MACHINE, new RuntimeConfig(4, 3, 0L, 0L, 60_000L,
        CompactionPolicy.limits(LIMIT, 1L << 30).withDraws(() -> 0.0), Duration.ZERO,
        clock::get));
  }

  private static LogRuntime<State, EntityVersionsMachine.Builder, Txn> runtime(SharedLog log,
      AtomicLong clock, CompactionPolicy policy) {
    return new LogRuntime<>(log, MACHINE,
        new RuntimeConfig(4, 3, 0L, 0L, 60_000L, policy, Duration.ZERO, clock::get));
  }

  private static Replica<State> commit(
      LogRuntime<State, EntityVersionsMachine.Builder, Txn> runtime, Replica<State> on,
      String tag) {
    return runtime.commit(on, Txn.on(on.state(), tag, Set.of(), Set.of(tag)));
  }

  /**
   * On the stream log, a writer whose compaction follows another client's (whose checkpoint
   * replaced the catalog object this writer holds) reads the object once: whole, for its
   * checkpoint's condition. Reading the log whole through its GC record, it read the object after
   * the one it held (replaced: its last 20 bytes, then the object whole), and again for the
   * checkpoint (unchanged since: 20 bytes): three GETs; then, reading through its GC record from
   * its replica, two for the checkpoint's tail read. The two clients commit in turn, so neither
   * falls behind its catch-up hint and reads the object that way.
   */
  @SuppressWarnings("unchecked")
  @org.junit.jupiter.api.Test
  void onTheStreamLogACompactionAfterAnotherClientsReadsTheCatalogObjectOnce() {
    World w = new World(Log.STREAM);
    AtomicLong clock = new AtomicLong(System.currentTimeMillis());
    List<LogRuntime<State, EntityVersionsMachine.Builder, Txn>> writers = List.of(
        runtime(w.log, clock), runtime(w.anotherStreamLog(), clock));
    writers.get(0).bootstrap(new Txn("init", Map.of(), Set.of()));
    Replica<State>[] replicas =
        new Replica[] {writers.get(0).read(), writers.get(1).read()};
    int lastCompactor = -1;
    int skips = 0;
    Map<String, Integer> requests = null;
    for (int i = 0; requests == null && i < 6 * LIMIT; i++) {
      int at = (i + skips) % 2;
      CommitTrace.open();
      try {
        CommitTrace.drain();
        w.take();
        replicas[at] = commit(writers.get(at), replicas[at], "c" + i);
        boolean compacted = CommitTrace.drain().stream()
            .anyMatch(e -> e.kind() == CommitTrace.Kind.COMPACT);
        Map<String, Integer> taken = w.take();
        if (compacted) {
          if (lastCompactor >= 0 && lastCompactor != at) {
            requests = taken;
          }
          lastCompactor = at;
          skips++; // the other writer's turn comes at the next count's end

        }
      } finally {
        CommitTrace.close();
      }
    }
    assertThat(requests).as("a compaction after another client's").isNotNull();
    assertThat(requests).containsEntry("object read", 1).containsEntry("object write", 1);
    assertThat(((StreamLog) w.log).catchUpLooks()).isZero();
  }

  /**
   * An observer of the runtime's compactions after commits is told of each on the committing
   * thread, inside the commit, as it begins and ends: the requests before it began are the
   * commit's own (its append, no checkpoint), those until it ended the compaction's (its
   * checkpoint's write among them), and none follow inside the commit.
   */
  @ParameterizedTest
  @EnumSource(Log.class)
  void anObserverTellsTheCompactionsRequestsFromTheCommitsOwn(Log kind) {
    World w = new World(kind);
    AtomicLong clock = new AtomicLong(System.currentTimeMillis());
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> writer = runtime(w.log, clock);
    List<String> told = new java.util.ArrayList<>();
    Map<String, Integer>[] split = new Map[2];
    Thread committing = Thread.currentThread();
    writer.observeCompactions(new LogRuntime.CompactionObserver() {
      @Override
      public void begun() {
        assertThat(Thread.currentThread()).isSameAs(committing);
        told.add("begun");
        split[0] = w.take();
      }

      @Override
      public void ended(boolean landed, long nanos) {
        told.add(landed ? "landed" : "not landed");
        assertThat(nanos).isPositive();
        split[1] = w.take();
      }
    });
    writer.bootstrap(new Txn("init", Map.of(), Set.of()));
    Replica<State> r = writer.read();
    for (int i = 0; told.isEmpty() && i < 2 * LIMIT; i++) {
      w.take();
      r = commit(writer, r, "t" + i);
    }
    assertThat(told).containsExactly("begun", "landed");
    Map<String, Integer> after = w.take();
    String append = switch (kind) {
      case MEMORY -> "APPEND";
      case STREAM -> "stream APPEND";
      case SEGMENTED -> "segment APPEND";
    };
    String checkpoint = kind == Log.MEMORY ? "PUT_CHECKPOINT" : "object write";
    System.out.printf("COMPACTION-OBSERVED %s: the commit's %s; the compaction's %s%n", kind,
        split[0], split[1]);
    assertThat(split[0]).as("the commit's own requests").containsKey(append)
        .doesNotContainKey(checkpoint);
    assertThat(split[1]).as("the compaction's requests").containsEntry(checkpoint, 1);
    assertThat(after).as("requests after it ended, inside the commit").isEmpty();
  }

  @ParameterizedTest
  @EnumSource(Log.class)
  void aCompactionAfterACommitFoldsOnlyWhatFollowsTheReplicaItLandedIn(Log kind) {
    World w = new World(kind);
    AtomicLong clock = new AtomicLong(System.currentTimeMillis());
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> writer = runtime(w.log, clock);
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> other = runtime(w.log, clock);
    writer.bootstrap(new Txn("init", Map.of(), Set.of()));
    Replica<State> r = writer.read();
    // another writer's record, which the writer's next commit reads with its own
    Replica<State> theirs = other.read();
    commit(other, theirs, "theirs");
    // the writer commits until a commit takes the log to the limit, and it compacts after it
    List<CommitTrace.Event> events = List.of();
    Map<String, Integer> requests = Map.of();
    int compact = -1;
    CommitTrace.open();
    try {
      for (int i = 0; compact < 0 && i < 2 * LIMIT; i++) {
        CommitTrace.drain();
        w.take();
        r = commit(writer, r, "t" + i);
        events = CommitTrace.drain();
        requests = w.take();
        for (int e = 0; e < events.size(); e++) {
          if (events.get(e).kind() == CommitTrace.Kind.COMPACT) {
            compact = e;
          }
        }
      }
    } finally {
      CommitTrace.close();
    }
    assertThat(compact).as("a commit at the limit compacts after it").isNotNegative();
    List<CommitTrace.Event> replays = events.subList(compact, events.size()).stream()
        .filter(e -> e.kind() == CommitTrace.Kind.REPLAYED).toList();
    long decoded = replays.stream().filter(e -> e.a() == 0).count();
    long folded = replays.stream().mapToLong(CommitTrace.Event::b).sum();
    System.out.printf("COMPACTION-AFTER-COMMIT %s: requests %s; checkpoints decoded %d, records"
        + " replayed %d%n", kind, requests, decoded, folded);
    assertThat(decoded).as("checkpoints the compaction decoded").isZero();
    assertThat(folded).as("records it folded: its GC record").isEqualTo(1L);

    // the checkpoint it stored is the log through its position, as a fresh reader replays it
    LogView fresh = w.log.read();
    assertThat(fresh.records()).as("the checkpoint covers the GC record").isEmpty();
    Replica<State> read = runtime(w.log, clock).read();
    assertThat(read.state()).isEqualTo(r.state());
    assertThat(read.state().history()).contains("theirs", "t0");
    assertThat(read.committed().bytes()).isEqualTo(writer.read().committed().bytes());
  }

  /**
   * On the segmented log, which compacts by a share of its checkpoint ({@link
   * CompactionPolicy#share}, as on Azure), a writer that follows the log by its tail replays
   * another writer's GC record but never reads its checkpoint: it compacts at a share of the
   * newest checkpoint, as the log says, not of the one it last read, from before the catalog grew.
   */
  @org.junit.jupiter.api.Test
  void onTheSegmentedLogAWriterFollowingTheTailCompactsAtAShareOfTheNewestCheckpoint() {
    World w = new World(Log.SEGMENTED);
    AtomicLong clock = new AtomicLong(System.currentTimeMillis());
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> grower =
        runtime(w.log, clock, log -> false);
    LogRuntime<State, EntityVersionsMachine.Builder, Txn> follower = runtime(
        w.anotherSegmentedLog(), clock,
        CompactionPolicy.share(1.0, 64, 1L << 30, 1 << 20).withDraws(() -> 0.0));
    AtomicInteger compactions = new AtomicInteger();
    follower.observeCompactions(new LogRuntime.CompactionObserver() {
      @Override
      public void begun() {
        compactions.incrementAndGet();
      }

      @Override
      public void ended(boolean landed, long nanos) {}
    });
    grower.bootstrap(new Txn("init", Map.of(), Set.of()));
    Replica<State> f = follower.read();
    long first = f.checkpointBytes();
    Replica<State> g = grower.read();
    String padding = "-".repeat(40);
    for (int i = 0; i < 200; i++) { // the catalog grows, and the follower keeps up
      g = commit(grower, g, "grow" + i + padding);
      f = follower.refresh(f);
    }
    grower.compact();
    f = follower.refresh(f); // the compaction's GC record, by the follower's tail
    assertThat(f.recordsSinceGc()).isZero();
    long newest = w.log.read().checkpoint().orElseThrow().length;
    assertThat(newest).isGreaterThan(20 * Math.max(64, first));
    int commits = 0;
    while (f.bytesSinceGc() < newest / 2) { // many times a share of the checkpoint it read
      f = commit(follower, f, "f" + commits++);
    }
    assertThat(compactions).as("compactions short of a share of the newest checkpoint")
        .hasValue(0);
    while (compactions.get() == 0 && f.bytesSinceGc() < 2 * newest) {
      f = commit(follower, f, "f" + commits++);
    }
    assertThat(compactions).as("compactions at a share of the newest checkpoint").hasValue(1);
  }
}
