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
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.apache.iceberg.exceptions.NotFoundException;
import org.intentlog.Capabilities;
import org.intentlog.LogConflictException;
import org.intentlog.LogGapException;
import org.intentlog.LogLagException;
import org.intentlog.LogNotSentException;
import org.intentlog.LogRefusedException;
import org.intentlog.LogTail;
import org.intentlog.LogView;
import org.intentlog.PageStore;
import org.intentlog.Receipt;
import org.intentlog.SharedLog;
import org.intentlog.TrimmedException;
import org.intentlog.streams.RecordStreams;
import org.intentlog.streams.RecordStreams.Fetched;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.RecordStreamRef;

/**
 * docs/KAFKA_LOG.md's log: records in a stream of a {@link RecordStreams} store (a Kafka topic's
 * partition 0), appended blind, and the checkpoint in a catalog object, an {@link AtomicFileLog} in
 * format 5 ({@link AtomicFileLog#streamed}): the checkpoint, the position it covers ({@code
 * checkpoint_through}) and the stream ({@code stream}). Only a checkpoint replaces the object.
 *
 * <p>To the runtime it is a log of blind appends and separate checkpoints that reads by position:
 * a position is the stream's offset after the last record a read took (8 bytes, big-endian). A
 * stream holds this log's records alone (K1), from offset 0, contiguously: a read whose offsets
 * skip fails ({@link LogGapException}). The catalog object holds only the newest checkpoint, which
 * bounds what a whole read replays (K13). By default the log deletes no record; given a lag T, a
 * trim deletes records only before the smaller of the newest checkpoint's position and the offset
 * the stream appended at T ago (K7), so that readers in flight still read by position.
 *
 * <p>A reader that finds more records after its position than it would rather fold (the runtime's
 * hint, {@link #readAfter(LogTail, long)}: as many as the compaction policy lets the log grow past
 * a checkpoint) reads the catalog object, and replays its checkpoint if that is past its position,
 * instead of folding them all (docs/KAFKA_LOG.md "Catching up"). It learns how far behind it is
 * from the fetch it sends anyway ({@link RecordStreams#fetch(String, long, Duration, long)}), so a
 * reader that keeps up sends no request more; one that finds no checkpoint past its position looks
 * for none again until the stream has grown by another hint's records.
 */
public final class StreamLog implements SharedLog {

  private static final System.Logger LOG = System.getLogger(StreamLog.class.getName());

  /**
   * How many times a whole read reads the catalog object again when the stream no longer holds the
   * position its checkpoint covers (a compactor replaced the object and trimmed in between), and a
   * checkpoint stores itself again after losing the object's race.
   */
  static final int ATTEMPTS = 10;

  /** A trim lag that never deletes a record: the default (K7). */
  public static final long NEVER = Long.MAX_VALUE;

  /**
   * The log's settings, none recorded: the prefix of a new log's stream name (K1), or the stream
   * to create the log in instead (which must never have been written to); the trim's lag T, in ms
   * ({@link #NEVER}, the default, deletes nothing; K7); the clock the trim reads T against; and
   * how long a fetch resumes after transient failures (K9).
   */
  public record Options(
      String streamPrefix, String stream, long trimLagMs, LongSupplier clock,
      Duration fetchPatience) {

    public static Options defaults() {
      return new Options("batavia-", null, NEVER, System::currentTimeMillis,
          Duration.ofSeconds(10));
    }

    public Options withStreamPrefix(String prefix) {
      return new Options(prefix, stream, trimLagMs, clock, fetchPatience);
    }

    public Options withStream(String name) {
      return new Options(streamPrefix, name, trimLagMs, clock, fetchPatience);
    }

    public Options withTrimLagMs(long lagMs) {
      return new Options(streamPrefix, stream, lagMs, clock, fetchPatience);
    }

    public Options withClock(LongSupplier now) {
      return new Options(streamPrefix, stream, trimLagMs, now, fetchPatience);
    }

    public Options withFetchPatience(Duration patience) {
      return new Options(streamPrefix, stream, trimLagMs, clock, patience);
    }
  }

  /** The catalog object as read: its view, the checkpoint, the position it covers, the stream. */
  record Cat(LogView view, byte[] checkpoint, long through, RecordStreamRef stream) {}

  private final AtomicFileLog catalog;
  private final RecordStreams store;
  private final Options options;
  private volatile Cat cached = null;
  // whether this log checked the stream's id against the one the catalog object records (K10)
  private volatile boolean streamChecked = false;
  // the largest record the log's stream takes, as the store described it when this log checked
  // or created the stream (0: not yet described)
  private volatile long streamLimit = 0L;
  // the high watermark from which a reader far behind looks for a checkpoint past it: one that
  // looked at a lower one found none, so the next is not due until the stream grows further
  private volatile long lookAgainAt = 0L;
  private final AtomicLong looks = new AtomicLong();
  private final AtomicLong jumps = new AtomicLong();

  public StreamLog(AtomicFileLog catalog, RecordStreams store, Options options) {
    this.catalog = catalog;
    this.store = store;
    this.options = options;
  }

  /**
   * Records as large as the stream takes, as the store described it once this log checked or
   * created it, and as this client sends (its producer's request size): the smaller. Before (Bug
   * 195), the client's alone: on a stream created with a lower limit (by another client, or one
   * named by the catalog's properties) or altered since, a record past the stream's limit was
   * sent, refused, and failed its commit, where the runtime refuses it as too large before it is
   * sent, and the catalog falls back from a record that large.
   */
  @Override
  public Capabilities capabilities() {
    long limit = streamLimit;
    long max = limit > 0 ? Math.min(limit, store.maxRecordBytes()) : store.maxRecordBytes();
    return new Capabilities(true, false, false, true, max, true);
  }

  @Override
  public PageStore pages() {
    return catalog.pages();
  }

  @Override
  public String toString() {
    return "StreamLog(" + catalog + ")";
  }

  // ============================================================
  // Positions
  // ============================================================

  /** A position: the offset after the last record taken, 8 bytes big-endian (K4). */
  static byte[] encode(long offset) {
    return ByteBuffer.allocate(8).putLong(offset).array();
  }

  static long decode(byte[] position) {
    if (position == null || position.length != 8) {
      throw new IllegalStateException("A stream log's position is 8 bytes");
    }
    return ByteBuffer.wrap(position).getLong();
  }

  /**
   * A tail: whether the log existed, the offset after the last record read, the bytes of the
   * checkpoint and the records after it (as far as a read knows them), and the stream's id.
   */
  private static final class Tail implements LogTail {
    final boolean exists;
    final long offset;
    final long bytes;
    final byte[] streamId;

    Tail(boolean exists, long offset, long bytes, byte[] streamId) {
      this.exists = exists;
      this.offset = offset;
      this.bytes = bytes;
      this.streamId = streamId;
    }

    @Override
    public boolean exists() {
      return exists;
    }

    @Override
    public long bytes() {
      return bytes;
    }

    @Override
    public boolean continues(LogTail earlier) {
      return earlier instanceof Tail e && exists && e.exists
          && Arrays.equals(streamId, e.streamId) && offset >= e.offset;
    }

    @Override
    public byte[] position() {
      return encode(offset);
    }

    @Override
    public String toString() {
      return exists ? "@" + offset : "(absent)";
    }
  }

  /** A receipt: the offset the record landed at. */
  private record Offset(long offset) implements Receipt {
    @Override
    public String toString() {
      return "@" + offset;
    }
  }

  private static Tail tailOf(LogTail tail) {
    if (!(tail instanceof Tail t)) {
      throw new IllegalArgumentException("Not a stream log's tail: " + tail);
    }
    return t;
  }

  private static long offsetOf(Receipt receipt) {
    if (!(receipt instanceof Offset o)) {
      throw new IllegalArgumentException("Not a stream log's receipt: " + receipt);
    }
    return o.offset();
  }

  // ============================================================
  // The catalog object
  // ============================================================

  /**
   * The catalog object's replay: the first record is the position the checkpoint covers, the
   * second the stream; any other record fails it (the object is never appended to).
   */
  static Cat parse(LogView v) {
    byte[] checkpoint = v.checkpoint().orElseThrow(
        () -> new IllegalStateException("A catalog object without a checkpoint"));
    List<byte[]> frames = v.records();
    if (frames.size() != 2) {
      throw new IllegalStateException("A stream log's catalog object holds " + frames.size()
          + " records after its checkpoint, not its position and its stream");
    }
    byte[] through = LogEnvelope.decodeRecord(frames.get(0)).checkpointThrough();
    RecordStreamRef stream = LogEnvelope.decodeRecord(frames.get(1)).stream();
    if (through == null || stream == null) {
      throw new IllegalStateException("A stream log's catalog object names no position for its"
          + " checkpoint, or no stream");
    }
    return new Cat(v, checkpoint, decode(through), stream);
  }

  /** Keeps {@code c} if it is not older than the catalog object held; returns the newer. */
  private synchronized Cat adopt(Cat c) {
    Cat was = cached;
    if (was == null || !was.stream().equals(c.stream()) || c.through() >= was.through()) {
      cached = c;
      return c;
    }
    return was;
  }

  /**
   * A fresh read of the catalog object; null if none exists. The object is only ever replaced (by
   * a checkpoint), so a tail read after the one held costs one GET of its last 20 bytes where it
   * is unchanged, and two where it was replaced: those 20 bytes, which name another incarnation or
   * none, then the object whole. A read of it whole is one GET either way (where the store's reads
   * report their version: S3, ADLS; a lookup first elsewhere). So a read that looks for a newer
   * checkpoint than the one held ({@code whole}: a checkpoint's, a catch-up's, a trim's) reads it
   * whole, and the log's whole reads, which a client that reads whole sends more often than the
   * log compacts, read after the one held.
   */
  private Cat readCat(boolean whole) {
    Cat held = cached;
    LogView v;
    try {
      v = held == null || whole ? catalog.read() : catalog.readAfter(held.view().tail());
    } catch (NotFoundException e) {
      return null;
    }
    if (v.checkpoint().isEmpty()) {
      if (!v.records().isEmpty()) {
        throw new IllegalStateException("A stream log's catalog object was appended to");
      }
      return held; // unchanged
    }
    Cat c = parse(v);
    checkStream(c);
    return adopt(c);
  }

  /** The catalog object as it is now, read after the one held ({@link #readCat}). */
  private Cat existing() {
    return orFail(readCat(false));
  }

  /** The catalog object as it is now, read whole: by a read that expects it replaced. */
  private Cat latest() {
    return orFail(readCat(true));
  }

  private Cat orFail(Cat c) {
    if (c == null) {
      throw new IllegalStateException(this + " does not exist");
    }
    return c;
  }

  private Cat held() {
    Cat c = cached;
    return c != null ? c : existing();
  }

  /**
   * Checks, once, that the stream the catalog object names is the one it recorded, not another
   * created since under its name (K10).
   */
  private void checkStream(Cat c) {
    if (streamChecked) {
      return;
    }
    RecordStreams.Description d = store.describe(c.stream().name());
    if (d == null) {
      throw new IllegalStateException("The stream " + c.stream().name() + " of " + this
          + " does not exist");
    }
    if (!Arrays.equals(d.id(), c.stream().id())) {
      throw new IllegalStateException("The stream " + c.stream() + " of " + this + " was created"
          + " again: its id is now " + java.util.HexFormat.of().formatHex(d.id()));
    }
    streamLimit = d.maxRecordBytes();
    streamChecked = true;
  }

  // ============================================================
  // Reads
  // ============================================================

  /**
   * Records fetched from an offset: their bytes, where they end, their size; and the high
   * watermark of a fetch that stopped short of it as its reader asked, more records past the
   * offset than the reader takes ({@link #stopPast}), else -1.
   */
  private record Took(List<byte[]> records, long next, long bytes, long behind) {
    /** None yet, from {@code from}. */
    static Took from(long from) {
      return new Took(new ArrayList<>(), from, 0L, -1L);
    }
  }

  /**
   * The records of {@code c}'s stream from {@code from}: to the high watermark, and if {@code
   * through} is not negative, through that offset at least, waiting up to {@code wait} for it to
   * be readable ({@link LogLagException} after).
   *
   * @throws RecordStreams.Trimmed if the stream no longer holds {@code from}
   */
  private Took fetch(Cat c, long from, long through, Duration wait) {
    return fetch(c, Took.from(from), through, wait, Long.MAX_VALUE);
  }

  /**
   * The records of {@code c}'s stream after {@code sofar}'s, as {@link #fetch(Cat, long, long,
   * Duration)} takes them from {@code sofar.next()}; but if the store finds the stream holds more
   * than {@code stopPast} records past there, before it took them (a catch-up), the records so far
   * and that high watermark ({@link Took#behind}).
   */
  private Took fetch(Cat c, Took sofar, long through, Duration wait, long stopPast) {
    String name = c.stream().name();
    List<byte[]> records = new ArrayList<>(sofar.records());
    long from = sofar.next();
    long next = from;
    long bytes = sofar.bytes();
    long deadline = System.nanoTime() + wait.toNanos();
    long pause = 1L;
    boolean first = true;
    while (true) {
      Fetched f = store.fetch(name, next, options.fetchPatience(),
          first ? stopPast : Long.MAX_VALUE);
      if (f.highWatermark() < next) {
        throw new IllegalStateException("The stream " + c.stream() + " of " + this + " ends at "
            + f.highWatermark() + ", before " + next + ", which this log read: it was created"
            + " again");
      }
      long expected = next;
      for (RecordStreams.Record r : f.records()) {
        if (r.offset() != expected) {
          throw new LogGapException("The stream " + c.stream() + " of " + this + " served offset "
              + r.offset() + " after " + expected);
        }
        records.add(r.value());
        bytes += r.value().length;
        expected++;
      }
      if (f.next() != expected) {
        throw new LogGapException("A fetch of " + c.stream() + " from " + next + " took "
            + f.records().size() + " records and ends at " + f.next());
      }
      next = f.next();
      boolean caughtUp = next >= f.highWatermark();
      if (first && !caughtUp && f.highWatermark() - from > stopPast) {
        return new Took(records, next, bytes, f.highWatermark());
      }
      first = false;
      if (through < 0 ? caughtUp : next > through && caughtUp) {
        return new Took(records, next, bytes, -1L);
      }
      if (caughtUp) {
        // the record read through is not readable yet
        if (System.nanoTime() >= deadline) {
          throw new LogLagException("A read through offset " + through + " of " + this
              + " found the stream at " + next + " after " + wait);
        }
        sleep(pause);
        pause = Math.min(50L, pause * 2);
      }
    }
  }

  private static void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted", e);
    }
  }

  private LogView view(Cat c, boolean withCheckpoint, long from, long sinceBytes, Took took) {
    Tail tail = new Tail(true, took.next(), sinceBytes + took.bytes(), c.stream().id());
    Optional<byte[]> checkpoint = withCheckpoint ? Optional.of(c.checkpoint()) : Optional.empty();
    List<byte[]> records = List.copyOf(took.records());
    byte[] start = encode(from);
    return new LogView() {
      @Override
      public LogTail tail() {
        return tail;
      }

      @Override
      public Optional<byte[]> checkpoint() {
        return checkpoint;
      }

      @Override
      public List<byte[]> records() {
        return records;
      }

      @Override
      public byte[] start() {
        return start.clone();
      }
    };
  }

  @Override
  public LogView read() {
    for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
      Cat c = existing();
      try {
        Took took = fetch(c, c.through(), -1L, Duration.ZERO);
        return view(c, true, c.through(), c.checkpoint().length, took);
      } catch (RecordStreams.Trimmed e) {
        // a compactor replaced the catalog object and trimmed after this read of it: read again
      }
    }
    throw new IllegalStateException(this + " trimmed the position of its checkpoint under "
        + ATTEMPTS + " reads in a row");
  }

  @Override
  public LogView readAfter(LogTail since) {
    return readAfter(since, Long.MAX_VALUE);
  }

  /**
   * The records after {@code since}; or, where the stream holds more than {@code catchUp} of them
   * and the catalog object a checkpoint past {@code since}, that checkpoint and the records after
   * it (docs/KAFKA_LOG.md "Catching up").
   */
  @Override
  public LogView readAfter(LogTail since, long catchUp) {
    Tail s = tailOf(since);
    Cat c = held();
    if (!s.exists || !Arrays.equals(s.streamId, c.stream().id())) {
      return read();
    }
    try {
      Took took = fetch(c, Took.from(s.offset), -1L, Duration.ZERO, stopPast(s.offset, catchUp));
      if (took.behind() >= 0) {
        Cat newer = newerCheckpoint(s, took.behind(), catchUp, Long.MAX_VALUE);
        if (newer != null) {
          return view(newer, true, newer.through(), newer.checkpoint().length,
              fetch(newer, newer.through(), -1L, Duration.ZERO));
        }
        took = fetch(c, took, -1L, Duration.ZERO, Long.MAX_VALUE);
      }
      return view(c, false, s.offset, s.bytes, took);
    } catch (RecordStreams.Trimmed e) {
      return read(); // the records after since are gone: a whole view, to replay afresh
    }
  }

  /**
   * What a fetch from {@code from} stops past for a reader whose hint is {@code catchUp}: that
   * many records, or more while the stream has not grown past where a look found no checkpoint
   * past its reader ({@link #lookAgainAt}); no bound for a reader with none.
   */
  private long stopPast(long from, long catchUp) {
    if (catchUp == Long.MAX_VALUE) {
      return Long.MAX_VALUE;
    }
    return Math.max(Math.max(0L, catchUp), lookAgainAt - 1 - from);
  }

  /**
   * A catalog object whose checkpoint covers a position past {@code since}'s and at most {@code
   * atMost} (a read through a write's: the record at {@code atMost} follows it, P3), for a reader
   * that found the stream holding records to {@code highWatermark}, more than {@code catchUp} past
   * its position; else null. The one this log holds, if it leaves the reader no more than {@code
   * catchUp} records to fold (its own compaction's, say); else the object, read whole (one GET:
   * it has likely been replaced). If no checkpoint is past since, none is looked for again until
   * the stream holds {@code catchUp} records past {@code highWatermark}: a log whose compactions
   * lag or fail costs a reader far behind one read of the object as it grows by that many, not
   * one a read.
   */
  private Cat newerCheckpoint(Tail since, long highWatermark, long catchUp, long atMost) {
    Cat held = cached;
    if (held != null && past(held, since, atMost) && highWatermark - held.through() <= catchUp) {
      jumps.incrementAndGet();
      return held;
    }
    looks.incrementAndGet();
    Cat c = latest();
    if (!Arrays.equals(c.stream().id(), since.streamId)) {
      return null;
    }
    if (past(c, since, atMost)) {
      jumps.incrementAndGet();
      return c;
    }
    if (c.through() <= since.offset) {
      long again = catchUp > Long.MAX_VALUE - highWatermark ? Long.MAX_VALUE
          : highWatermark + Math.max(0L, catchUp);
      lookAgainAt = Math.max(lookAgainAt, again);
    }
    return null;
  }

  /** Whether {@code c}'s checkpoint is of since's stream, past since and at most {@code atMost}. */
  private static boolean past(Cat c, Tail since, long atMost) {
    return Arrays.equals(c.stream().id(), since.streamId) && c.through() > since.offset
        && c.through() <= atMost;
  }

  /**
   * How many reads looked for a checkpoint past their reader's position with a read of the catalog
   * object ({@link #readAfter(LogTail, long)}), since this log was opened.
   */
  public long catchUpLooks() {
    return looks.get();
  }

  /**
   * How many reads read from a checkpoint past their reader's position: one they found, or one
   * this log held that left them few enough records to fold.
   */
  public long catchUps() {
    return jumps.get();
  }

  @Override
  public LogView readThrough(Receipt receipt, Duration wait) {
    long r = offsetOf(receipt);
    for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
      Cat c = existing();
      if (c.through() > r) {
        // the only checkpoint holds the record already, and cannot say whether it applied (P3)
        throw new TrimmedException("The checkpoint of " + this + " covers " + c.through()
            + ", past the record at " + r);
      }
      try {
        Took took = fetch(c, c.through(), r, wait);
        return view(c, true, c.through(), c.checkpoint().length, took);
      } catch (RecordStreams.Trimmed e) {
        // a compactor replaced the catalog object and trimmed after this read of it: read again
      }
    }
    throw new IllegalStateException(this + " trimmed the position of its checkpoint under "
        + ATTEMPTS + " reads in a row");
  }

  @Override
  public LogView readThrough(Receipt receipt, LogTail since, Duration wait) {
    return readThrough(receipt, since, Long.MAX_VALUE, wait);
  }

  /**
   * The records after {@code since} through {@code receipt}'s; or, where the stream holds more than
   * {@code catchUp} of them (the receipt's record among them, which says so with no request) and
   * the catalog object a checkpoint past {@code since} and not past the receipt's record, that
   * checkpoint and the records after it, through the receipt's (P3). A checkpoint past the record
   * cannot say whether it applied: the read takes the records after {@code since} then.
   */
  @Override
  public LogView readThrough(Receipt receipt, LogTail since, long catchUp, Duration wait) {
    long r = offsetOf(receipt);
    Tail s = tailOf(since);
    Cat c = held();
    if (!s.exists || !Arrays.equals(s.streamId, c.stream().id()) || r < s.offset) {
      return readThrough(receipt, wait);
    }
    try {
      long stop = stopPast(s.offset, catchUp);
      Took took = r + 1 - s.offset > stop
          ? new Took(new ArrayList<>(), s.offset, 0L, r + 1)
          : fetch(c, Took.from(s.offset), r, wait, stop);
      if (took.behind() >= 0) {
        Cat newer = newerCheckpoint(s, Math.max(took.behind(), r + 1), catchUp, r);
        if (newer != null) {
          return view(newer, true, newer.through(), newer.checkpoint().length,
              fetch(newer, newer.through(), r, wait));
        }
        took = fetch(c, took, r, wait, Long.MAX_VALUE);
      }
      return view(c, false, s.offset, s.bytes, took);
    } catch (RecordStreams.Trimmed e) {
      return readThrough(receipt, wait);
    }
  }

  @Override
  public LogTail probe() {
    if (!catalog.probe().exists()) {
      return new Tail(false, 0L, 0L, null);
    }
    return read().tail();
  }

  // ============================================================
  // Writes
  // ============================================================

  @Override
  public Receipt append(byte[] record, LogTail expected) {
    if (expected != null) {
      throw new IllegalArgumentException(this + " appends unconditionally");
    }
    Cat c = held();
    try {
      return new Offset(store.append(c.stream().name(), record));
    } catch (RecordStreams.Refused e) {
      throw new LogRefusedException("The stream store refused an append to " + this, e);
    } catch (RecordStreams.NotFound e) {
      throw new LogRefusedException("The stream " + c.stream() + " of " + this
          + " does not exist", e);
    }
  }

  @Override
  public void putCheckpoint(LogTail through, byte[] checkpoint) {
    Tail t = tailOf(through);
    if (!t.exists) {
      create(checkpoint);
      return;
    }
    for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
      // another writer's compaction has likely replaced the object since this log read it
      Cat c = latest();
      if (!Arrays.equals(c.stream().id(), t.streamId)) {
        throw new IllegalStateException("A checkpoint of another stream than " + c.stream()
            + "'s, for " + this);
      }
      if (c.through() > t.offset) {
        return; // a newer checkpoint covers more
      }
      if (c.through() == t.offset) {
        if (!Arrays.equals(c.checkpoint(), checkpoint)) {
          throw new IllegalStateException("I11: two checkpoints at " + t.offset + " of " + this
              + " differ");
        }
        return; // this checkpoint, again
      }
      List<byte[]> records = List.of(
          LogEnvelope.encodeCheckpointThrough(encode(t.offset)),
          LogEnvelope.encodeStream(c.stream()));
      try {
        Receipt r = catalog.replace(c.view().tail(), checkpoint, records);
        adopt(parse(catalog.readThrough(r, Duration.ZERO)));
        return;
      } catch (LogConflictException e) {
        // another checkpoint landed: read again
      }
    }
    throw new LogNotSentException(this + " could not store a checkpoint in " + ATTEMPTS
        + " attempts", null);
  }

  /**
   * Creates the log (docs/KAFKA_LOG.md "Creating the log"): its stream, named after the log's id
   * unless this log was given one, which must never have been written to; then the catalog object
   * if absent, with the first checkpoint at offset 0 and the stream. One of the same checkpoint is
   * this creation, retried; another is another writer's log, and this creation deletes the stream it
   * created, which no catalog object names.
   */
  private void create(byte[] checkpoint) {
    LogTail absent = catalog.probe();
    if (absent.exists()) {
      created(checkpoint, null);
      return;
    }
    UUID logId = LogEnvelope.decodeCheckpoint(checkpoint).logId();
    boolean given = options.stream() != null;
    String name = given ? options.stream() : options.streamPrefix() + logId;
    boolean made = store.create(name);
    RecordStreams.Description d = store.describe(name);
    if (d == null) {
      throw new IllegalStateException("The stream " + name + " of " + this + " was deleted as it"
          + " was created");
    }
    streamLimit = d.maxRecordBytes();
    if (store.endOffset(name) != 0L) {
      throw new IllegalStateException("The stream " + name + " has records: a log is created in a"
          + " stream no one has written to");
    }
    RecordStreamRef stream = new RecordStreamRef(name, d.id());
    List<byte[]> records = List.of(
        LogEnvelope.encodeCheckpointThrough(encode(0L)), LogEnvelope.encodeStream(stream));
    try {
      Receipt r = catalog.replace(absent, checkpoint, records);
      adopt(parse(catalog.readThrough(r, Duration.ZERO)));
    } catch (LogConflictException e) {
      if (made && !given) {
        try {
          store.delete(name);
        } catch (RuntimeException deleting) {
          LOG.log(System.Logger.Level.WARNING, "Could not delete the stream " + name
              + ", which no catalog object names", deleting);
        }
      }
      created(checkpoint, e);
    }
  }

  /**
   * Settles a creation that found the catalog object created: this creation, if it holds {@code
   * checkpoint}, else another writer's ({@link LogConflictException}).
   */
  private void created(byte[] checkpoint, RuntimeException cause) {
    Cat c = latest();
    if (!Arrays.equals(c.checkpoint(), checkpoint)) {
      throw new LogConflictException(this + " was created by another writer", cause);
    }
  }

  @Override
  public void trim(LogTail through) {
    Tail t = tailOf(through);
    Cat c = held();
    if (c.through() < t.offset) {
      c = latest();
    }
    if (c.through() < t.offset) {
      throw new IllegalStateException("P5: no checkpoint of " + this + " covers position "
          + t.offset);
    }
    if (options.trimLagMs() == NEVER) {
      return; // checkpoints bound read time; the stream keeps every record (K7)
    }
    String name = c.stream().name();
    long lagged = store.offsetAt(name, options.clock().getAsLong() - options.trimLagMs());
    long before = Math.min(t.offset, lagged);
    if (before > 0L) {
      store.deleteBefore(name, before);
    }
  }

  /** The stream this log's records are in, as its catalog object names it. */
  public RecordStreamRef stream() {
    return held().stream();
  }
}
