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

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.function.LongSupplier;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.intentlog.Capabilities;
import org.intentlog.CommittedSet;
import org.intentlog.Intention;
import org.intentlog.LogTail;
import org.intentlog.LogView;
import org.intentlog.PageStore;
import org.intentlog.Receipt;
import org.intentlog.Replay;
import org.intentlog.SharedLog;
import org.intentlog.StateMachine;
import org.intentlog.memory.InMemoryRecordStreams;
import org.intentlog.testkit.LogHarness;
import org.intentlog.wire.LogEnvelope;

/**
 * A {@link StreamLog} over an {@link InMemoryRecordStreams} (its records) and an {@link
 * InMemoryAtomicFileIO} (its catalog object and pages), for the commit-protocol fuzzer: one to
 * three instances, each with its own trim lag and its own stale catalog object, take requests in
 * turn; the oracle reads through an instance of its own.
 *
 * <p>Faults: an append meets the write's (Kafka reports no throttle, so the throttles act as none;
 * a delayed append lands at {@link #deliverDelayed}); a fetch meets the read's (a stale read lags
 * the high watermark by a record; a gap skips one); a trim the write's; the catalog object's reads
 * and conditional writes theirs; pages theirs. The oracles read every record that landed, trimmed
 * ones included, and every catalog object written.
 */
final class StreamLogHarness implements LogHarness {

  private final InMemoryAtomicFileIO io;
  private final InMemoryRecordStreams streams;
  private final String location;
  private final String pages;
  private final StateMachine<?, ?, ?> machine;
  private final RoundRobin log;
  private final StreamLog oracle;
  private final Clock clock;
  private Hooks hooks = null;

  StreamLogHarness(InMemoryAtomicFileIO io, InMemoryRecordStreams streams, String location,
      List<StreamLog> logs, StreamLog oracle, Clock clock, long seed,
      StateMachine<?, ?, ?> machine) {
    this.io = io;
    this.streams = streams;
    this.location = location;
    this.pages = location + ".committed/";
    this.machine = machine;
    this.log = new RoundRobin(logs, seed);
    this.oracle = oracle;
    this.clock = clock;
    streams.clock(clock);
    streams.intercept(this::streamFault);
    io.injectFaults((loc, strategy) -> hooks == null ? InMemoryAtomicFileIO.Fault.NONE
        : ioFault(hooks.beforeWrite()));
    io.injectReadFaults(loc -> {
      if (hooks == null) {
        return InMemoryAtomicFileIO.ReadFault.NONE;
      }
      boolean fails = loc.startsWith(pages)
          ? hooks.beforePage(PageRequest.GET, loc.substring(pages.length())) != PageFault.NONE
          : hooks.beforeRead() == ReadFault.FAIL;
      return fails ? InMemoryAtomicFileIO.ReadFault.FAIL : InMemoryAtomicFileIO.ReadFault.NONE;
    });
    io.injectPlainFaults((request, loc) -> {
      if (hooks == null || !loc.startsWith(pages)) {
        return InMemoryAtomicFileIO.Fault.NONE;
      }
      PageRequest page = request == InMemoryAtomicFileIO.PlainRequest.PUT ? PageRequest.PUT
          : request == InMemoryAtomicFileIO.PlainRequest.DELETE ? PageRequest.DELETE
          : PageRequest.LIST;
      switch (hooks.beforePage(page, page == PageRequest.LIST ? null
          : loc.substring(pages.length()))) {
        case NONE:
          return InMemoryAtomicFileIO.Fault.NONE;
        case LOST_REPLY:
          return InMemoryAtomicFileIO.Fault.LOST_REPLY;
        default:
          return InMemoryAtomicFileIO.Fault.FAIL_BEFORE;
      }
    });
  }

  private InMemoryRecordStreams.Fault streamFault(InMemoryRecordStreams.Op op, String name) {
    if (hooks == null) {
      return InMemoryRecordStreams.Fault.NONE;
    }
    switch (op) {
      case APPEND:
        switch (hooks.beforeWrite()) {
          case FAIL_BEFORE:
            return InMemoryRecordStreams.Fault.FAIL_BEFORE;
          case NOT_SENT:
            return InMemoryRecordStreams.Fault.REFUSED;
          case LOST_REPLY:
          case LANDED_AS_CONFLICT:
            return InMemoryRecordStreams.Fault.LOST_REPLY;
          case DELAYED:
            return InMemoryRecordStreams.Fault.DELAYED;
          default:
            return InMemoryRecordStreams.Fault.NONE; // Kafka delays a throttled reply
        }
      case FETCH:
        switch (hooks.beforeRead()) {
          case FAIL:
            return InMemoryRecordStreams.Fault.FAIL_BEFORE;
          case STALE:
            return InMemoryRecordStreams.Fault.LAGGING;
          case GAP:
            return InMemoryRecordStreams.Fault.GAP;
          default:
            return InMemoryRecordStreams.Fault.NONE;
        }
      case DELETE_BEFORE:
        switch (hooks.beforeWrite()) {
          case FAIL_BEFORE:
          case NOT_SENT:
            return InMemoryRecordStreams.Fault.FAIL_BEFORE;
          case LOST_REPLY:
          case LANDED_AS_CONFLICT:
          case LANDED_THROTTLED:
            return InMemoryRecordStreams.Fault.LOST_REPLY;
          default:
            return InMemoryRecordStreams.Fault.NONE;
        }
      default:
        return InMemoryRecordStreams.Fault.NONE;
    }
  }

  private static InMemoryAtomicFileIO.Fault ioFault(WriteFault fault) {
    switch (fault) {
      case LOST_REPLY:
        return InMemoryAtomicFileIO.Fault.LOST_REPLY;
      case THROTTLED:
        return InMemoryAtomicFileIO.Fault.THROTTLED;
      case LANDED_THROTTLED:
        return InMemoryAtomicFileIO.Fault.LANDED_THROTTLED;
      case LANDED_AS_CONFLICT:
        return InMemoryAtomicFileIO.Fault.LANDED_AS_CONFLICT;
      case FAIL_BEFORE:
      case NOT_SENT:
      case DELAYED:
        return InMemoryAtomicFileIO.Fault.FAIL_BEFORE;
      default:
        return InMemoryAtomicFileIO.Fault.NONE;
    }
  }

  @Override
  public SharedLog log() {
    return log;
  }

  /**
   * How many of the writers' reads looked for a checkpoint past their reader's position, and how
   * many read from one (docs/KAFKA_LOG.md "Catching up").
   */
  long[] catchUps() {
    long looks = 0L;
    long jumps = 0L;
    for (StreamLog l : log.logs) {
      looks += l.catchUpLooks();
      jumps += l.catchUps();
    }
    return new long[] {looks, jumps};
  }

  @Override
  public SharedLog oracleLog() {
    return oracle;
  }

  @Override
  public void hook(Hooks newHooks) {
    this.hooks = newHooks;
  }

  @Override
  public void clock(LongSupplier now) {
    clock.source = now;
  }

  /** The stream the log's catalog object names; null before the log exists. */
  private String streamName() {
    Hooks was = hooks;
    hooks = null;
    try {
      byte[] object = io.bytes(location);
      if (object == null) {
        return null;
      }
      return StreamLog.parse(AtomicFileLog.decode(object)).stream().name();
    } finally {
      hooks = was;
    }
  }

  /** Every record of the log's stream that landed, by offset, trimmed ones included. */
  private List<byte[]> stream() {
    String name = streamName();
    TreeMap<Long, byte[]> byOffset = new TreeMap<>();
    if (name != null) {
      for (InMemoryRecordStreams.Landed l : streams.landed()) {
        if (l.name().equals(name)) {
          byOffset.put(l.offset(), l.value());
        }
      }
    }
    List<byte[]> records = new ArrayList<>(byOffset.values());
    if (!byOffset.isEmpty() && byOffset.lastKey() != records.size() - 1) {
      throw new IllegalStateException("the stream's offsets are not contiguous from 0");
    }
    return records;
  }

  @Override
  public long landedWrites() {
    return stream().size();
  }

  @Override
  public List<byte[]> landedRecords() {
    Set<ByteBuffer> seen = new LinkedHashSet<>();
    for (byte[] record : stream()) {
      seen.add(ByteBuffer.wrap(record));
    }
    List<byte[]> records = new ArrayList<>();
    seen.forEach(b -> records.add(b.array()));
    return records;
  }

  @Override
  public void appendCopy(byte[] record) {
    Hooks was = hooks;
    hooks = null;
    try {
      streams.append(streamName(), record);
    } finally {
      hooks = was;
    }
  }

  @Override
  public Map<String, byte[]> storedPages() {
    Hooks was = hooks;
    hooks = null;
    try {
      Map<String, byte[]> stored = new TreeMap<>();
      for (FileInfo file : io.listPrefix(pages)) {
        byte[] page = io.bytes(file.location());
        if (page != null) {
          stored.put(file.location().substring(pages.length()), page);
        }
      }
      return stored;
    } finally {
      hooks = was;
    }
  }

  @Override
  public int deliverDelayed() {
    return streams.deliverDelayed();
  }

  /** Every checkpoint the catalog object held, in order, by the position each covers. */
  private List<Map.Entry<Long, byte[]>> checkpoints() {
    List<Map.Entry<Long, byte[]>> out = new ArrayList<>();
    for (InMemoryAtomicFileIO.Write w : io.history()) {
      if (w.location().equals(location) && w.after() != null) {
        StreamLog.Cat c = StreamLog.parse(AtomicFileLog.decode(w.after()));
        out.add(Map.entry(c.through(), c.checkpoint()));
      }
    }
    return out;
  }

  @Override
  public List<String> checkpointViolations() {
    return violations(machine);
  }

  private <S, B extends StateMachine.Builder<S>, I extends Intention<B>> List<String> violations(
      StateMachine<S, B, I> sm) {
    List<String> violations = new ArrayList<>();
    List<Map.Entry<Long, byte[]>> checkpoints = checkpoints();
    if (checkpoints.isEmpty()) {
      return violations;
    }
    List<byte[]> records = stream();
    byte[] first = checkpoints.get(0).getValue();
    long last = -1L;
    for (Map.Entry<Long, byte[]> c : checkpoints) {
      long at = c.getKey();
      if (at > records.size()) {
        violations.add("a checkpoint covers position " + at + " of a stream of " + records.size());
        continue;
      }
      if (at < last) {
        violations.add("the catalog object went back from position " + last + " to " + at);
      }
      last = at;
      // each checkpoint is the replay of the log through its position (I11), and names it
      byte[] replayed = checkpoint(sm, Replay.replay(sm, first,
          records.subList(0, (int) at), null), at);
      if (!Arrays.equals(replayed, c.getValue())) {
        violations.add("the checkpoint at position " + at + " is not the replay through it");
      }
    }
    // a reader of the catalog object as it is agrees with a replay of the whole stream (P5: the
    // trim deleted no record after the checkpoint)
    Map.Entry<Long, byte[]> now = checkpoints.get(checkpoints.size() - 1);
    Hooks was = hooks;
    hooks = null;
    try {
      long start = streams.startOffset(streamName());
      if (start > now.getKey()) {
        violations.add("the stream starts at " + start + ", past its checkpoint's position "
            + now.getKey() + " (P5)");
      }
    } finally {
      hooks = was;
    }
    return violations;
  }

  private static <S, B extends StateMachine.Builder<S>, I extends Intention<B>> byte[] checkpoint(
      StateMachine<S, B, I> sm, Replay.Result<B> result, long position) {
    CommittedSet committed = result.committed().build();
    return LogEnvelope.encodeCheckpoint(result.logId(), committed.bytes(),
        sm.encodeCheckpoint(result.builder().build()), StreamLog.encode(position));
  }

  /**
   * A view is a state the log held if its checkpoint is one the catalog object held, at the
   * position it names, and its records the stream's after that position, in order, none missing;
   * and a view of records alone holds the stream's records after the position it says it follows.
   */
  @Override
  public boolean held(LogView view) {
    List<byte[]> records = stream();
    long position;
    byte[] checkpoint = view.checkpoint().orElse(null);
    if (checkpoint != null) {
      byte[] through = LogEnvelope.checkpointThrough(checkpoint);
      if (through == null) {
        return false;
      }
      position = StreamLog.decode(through);
      boolean stored = false;
      for (Map.Entry<Long, byte[]> c : checkpoints()) {
        stored |= c.getKey() == position && Arrays.equals(c.getValue(), checkpoint);
      }
      if (!stored) {
        return false;
      }
    } else {
      byte[] start = view.start();
      if (start == null) {
        return false;
      }
      position = StreamLog.decode(start);
    }
    List<byte[]> after = view.records();
    if (position + after.size() > records.size()) {
      return false;
    }
    for (int i = 0; i < after.size(); i++) {
      if (!Arrays.equals(after.get(i), records.get((int) position + i))) {
        return false;
      }
    }
    return true;
  }

  @Override
  public boolean tracksTails() {
    return true;
  }

  /**
   * The newest checkpoint the catalog object held at or before the tail's position, and the
   * stream's records after it through the tail.
   */
  @Override
  public LogView viewAt(LogTail tail) {
    byte[] at = tail.position();
    if (at == null || at.length != Long.BYTES) {
      return null;
    }
    long position = StreamLog.decode(at);
    List<byte[]> records = stream();
    if (position < 0 || position > records.size()) {
      return null;
    }
    Map.Entry<Long, byte[]> best = null;
    for (Map.Entry<Long, byte[]> c : checkpoints()) {
      if (c.getKey() <= position && (best == null || c.getKey() >= best.getKey())) {
        best = c;
      }
    }
    int from = best == null ? 0 : best.getKey().intValue();
    return LogHarness.view(best == null ? null : best.getValue(),
        records.subList(from, (int) position), tail);
  }

  /** The schedule's clock, once the fuzzer gives it ({@link #clock(LongSupplier)}). */
  static final class Clock implements LongSupplier {
    private volatile LongSupplier source = () -> 0L;

    @Override
    public long getAsLong() {
      return source.getAsLong();
    }
  }

  /** The instances in turn, a request each, as writers that share the log do. */
  private static final class RoundRobin implements SharedLog {
    private final List<StreamLog> logs;
    private final SplittableRandom random;

    RoundRobin(List<StreamLog> logs, long seed) {
      this.logs = List.copyOf(logs);
      this.random = new SplittableRandom(seed);
    }

    private synchronized StreamLog next() {
      return logs.get(random.nextInt(logs.size()));
    }

    @Override
    public Capabilities capabilities() {
      return logs.get(0).capabilities();
    }

    @Override
    public LogView read() {
      return next().read();
    }

    @Override
    public LogView readThrough(Receipt receipt, Duration wait) {
      return next().readThrough(receipt, wait);
    }

    @Override
    public LogView readThrough(Receipt receipt, LogTail since, Duration wait) {
      return next().readThrough(receipt, since, wait);
    }

    @Override
    public LogView readThrough(Receipt receipt, LogTail since, long catchUp, Duration wait) {
      return next().readThrough(receipt, since, catchUp, wait);
    }

    @Override
    public LogView readAfter(LogTail since) {
      return next().readAfter(since);
    }

    @Override
    public LogView readAfter(LogTail since, long catchUp) {
      return next().readAfter(since, catchUp);
    }

    @Override
    public LogTail probe() {
      return next().probe();
    }

    @Override
    public Receipt append(byte[] record, LogTail expected) {
      return next().append(record, expected);
    }

    @Override
    public void putCheckpoint(LogTail through, byte[] checkpoint) {
      next().putCheckpoint(through, checkpoint);
    }

    @Override
    public void trim(LogTail through) {
      next().trim(through);
    }

    @Override
    public PageStore pages() {
      return logs.get(0).pages();
    }

    @Override
    public String toString() {
      return logs.get(0).toString();
    }
  }
}
