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
package org.intentlog.memory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.LongSupplier;
import org.intentlog.streams.RecordStreams;

/**
 * {@link RecordStreams} in memory, with a Kafka partition's semantics (docs/KAFKA_LOG.md): offsets
 * from 0, contiguous; a fetch from an offset before the start fails as {@link Trimmed}; the high
 * watermark is the end (every record is durable as it lands); a stream deleted and created again
 * starts at offset 0 with a new id. Each record's append time is the store's clock.
 *
 * <p>Test hooks fault any request ({@link #intercept}), and it keeps every record that landed,
 * deleted ones included, for oracles ({@link #landed}).
 */
public final class InMemoryRecordStreams implements RecordStreams {

  /** A request, as the hooks see it. */
  public enum Op {
    CREATE,
    DESCRIBE,
    APPEND,
    FETCH,
    START,
    END,
    OFFSET_AT,
    DELETE_BEFORE,
    DELETE
  }

  /** What happens to a request. Faults that do not apply to it act as {@link #FAIL_BEFORE}. */
  public enum Fault {
    NONE,
    /** It fails without effect (an exception of unknown outcome; a read fails). */
    FAIL_BEFORE,
    /** The store refuses an append; nothing lands ({@link Refused}). */
    REFUSED,
    /** It lands; its reply is lost. */
    LOST_REPLY,
    /** An append times out still in flight: it lands later, at {@link #deliverDelayed}. */
    DELAYED,
    /**
     * A fetch or an end offset is served from a broker that lags: the high watermark it reports,
     * and the records a fetch takes, stop one record short of the stream's (never before the
     * offset fetched from).
     */
    LAGGING,
    /**
     * A fetch skips the first record after the offset it fetches from, as a store that lost a
     * record would serve it; another request fails.
     */
    GAP
  }

  /** Test hooks, called on the requesting thread before the store serves the request. */
  public interface Interceptor {
    Fault before(Op op, String name);
  }

  /** A record that landed: the stream, its offset and value. */
  public record Landed(String name, long offset, byte[] value) {}

  private static final class Stream {
    final byte[] id;
    // the records the stream holds, from its start offset on
    final List<Record> records = new ArrayList<>();
    long start = 0L;
    long end = 0L;
    // the largest record it takes: the store's, unless set apart (limit)
    long maxRecordBytes;

    Stream(byte[] id, long maxRecordBytes) {
      this.id = id;
      this.maxRecordBytes = maxRecordBytes;
    }
  }

  private record Delayed(String name, byte[] value) {}

  private final Map<String, Stream> streams = new TreeMap<>();
  private final List<Landed> landed = new ArrayList<>();
  private final List<Delayed> delayed = new ArrayList<>();
  private final long maxRecordBytes;
  private final Random ids;
  private LongSupplier clock = System::currentTimeMillis;
  private Interceptor interceptor = (op, name) -> Fault.NONE;

  /** A store whose streams take records of up to {@code maxRecordBytes}, ids drawn from {@code seed}. */
  public InMemoryRecordStreams(long maxRecordBytes, long seed) {
    if (maxRecordBytes < 1) {
      throw new IllegalArgumentException("A store's record limit is positive");
    }
    this.maxRecordBytes = maxRecordBytes;
    this.ids = new Random(seed);
  }

  /** A store with Kafka's default record limit (1 MiB). */
  public InMemoryRecordStreams() {
    this(1L << 20, 0L);
  }

  /** Installs test hooks (null: none). */
  public synchronized InMemoryRecordStreams intercept(Interceptor hooks) {
    this.interceptor = hooks != null ? hooks : (op, name) -> Fault.NONE;
    return this;
  }

  /** The clock the store stamps appends with (the broker's {@code LogAppendTime}). */
  public synchronized InMemoryRecordStreams clock(LongSupplier now) {
    this.clock = now;
    return this;
  }

  @Override
  public long maxRecordBytes() {
    return maxRecordBytes;
  }

  @Override
  public synchronized boolean create(String name) {
    Fault fault = before(Op.CREATE, name);
    if (streams.containsKey(name)) {
      after(fault, Op.CREATE, name);
      return false;
    }
    byte[] id = new byte[16];
    ids.nextBytes(id);
    streams.put(name, new Stream(id, maxRecordBytes));
    after(fault, Op.CREATE, name);
    return true;
  }

  @Override
  public synchronized Description describe(String name) {
    before(Op.DESCRIBE, name);
    Stream s = streams.get(name);
    return s == null ? null : new Description(s.id, s.maxRecordBytes);
  }

  /**
   * Has the stream {@code name} take records of up to {@code bytes}, whatever this store creates
   * streams with: as a stream another client created with a setting of its own, or one altered
   * since (Kafka's {@code max.message.bytes}).
   */
  public synchronized void limit(String name, long bytes) {
    Stream s = streams.get(name);
    if (s == null) {
      throw new IllegalArgumentException("No stream " + name);
    }
    s.maxRecordBytes = bytes;
  }

  @Override
  public synchronized long append(String name, byte[] record) {
    Fault fault = before(Op.APPEND, name);
    if (fault == Fault.REFUSED) {
      throw new Refused("The store refused an append to " + name, null);
    }
    Stream s = existing(name);
    // the stream's limit, and the store's own (a Kafka producer's max.request.size)
    if (record.length > Math.min(maxRecordBytes, s.maxRecordBytes)) {
      throw new Refused("A record of " + record.length + " bytes is larger than " + name
          + " takes", null);
    }
    if (fault == Fault.DELAYED) {
      delayed.add(new Delayed(name, record.clone()));
      throw new UncheckedIOException(new IOException("An append to " + name + " timed out"));
    }
    long offset = land(s, name, record);
    after(fault, Op.APPEND, name);
    return offset;
  }

  private long land(Stream s, String name, byte[] record) {
    long offset = s.end++;
    s.records.add(new Record(offset, clock.getAsLong(), record.clone()));
    landed.add(new Landed(name, offset, record.clone()));
    return offset;
  }

  /**
   * Lands every append delayed so far whose stream still exists, in the order they were sent, as a
   * timed-out request does when it reaches the store after all. Returns how many landed.
   */
  public synchronized int deliverDelayed() {
    int n = 0;
    for (Delayed d : delayed) {
      Stream s = streams.get(d.name());
      if (s != null) {
        land(s, d.name(), d.value());
        n++;
      }
    }
    delayed.clear();
    return n;
  }

  /** Appends delayed and not yet delivered. */
  public synchronized int delayedCount() {
    return delayed.size();
  }

  @Override
  public Fetched fetch(String name, long from, Duration patience) {
    return fetch(name, from, patience, Long.MAX_VALUE);
  }

  /**
   * A fetch that knows the high watermark before it takes a record, as Kafka's does from the end
   * offset it asks: past {@code stopPast} records from {@code from}, it returns none.
   */
  @Override
  public synchronized Fetched fetch(String name, long from, Duration patience, long stopPast) {
    Fault fault = before(Op.FETCH, name);
    Stream s = existing(name);
    if (from < s.start) {
      throw new Trimmed("A fetch of " + name + " from " + from + ", which starts at " + s.start,
          s.start);
    }
    long hw = fault == Fault.LAGGING ? Math.max(Math.min(from, s.end), s.end - 1) : s.end;
    if (hw - from > stopPast) {
      return new Fetched(List.of(), from, hw);
    }
    List<Record> took = new ArrayList<>();
    boolean skipped = fault != Fault.GAP;
    for (Record r : s.records) {
      if (r.offset() >= from && r.offset() < hw) {
        if (!skipped) {
          skipped = true;
          continue;
        }
        took.add(r);
      }
    }
    long next = took.isEmpty() ? from : took.get(took.size() - 1).offset() + 1;
    if (fault == Fault.GAP && took.isEmpty() && hw > from) {
      next = hw; // it skipped the only record there was
    }
    // a stream that holds less than from (one created again) reports a high watermark before it
    return new Fetched(List.copyOf(took), next, hw);
  }

  @Override
  public synchronized long startOffset(String name) {
    before(Op.START, name);
    return existing(name).start;
  }

  @Override
  public synchronized long endOffset(String name) {
    Fault fault = before(Op.END, name);
    Stream s = existing(name);
    return fault == Fault.LAGGING ? Math.max(s.start, s.end - 1) : s.end;
  }

  @Override
  public synchronized long offsetAt(String name, long timestampMs) {
    before(Op.OFFSET_AT, name);
    Stream s = existing(name);
    for (Record r : s.records) {
      if (r.appendedMs() >= timestampMs) {
        return r.offset();
      }
    }
    return s.end;
  }

  @Override
  public synchronized void deleteBefore(String name, long offset) {
    Fault fault = before(Op.DELETE_BEFORE, name);
    Stream s = existing(name);
    long to = Math.min(offset, s.end);
    if (to > s.start) {
      s.records.removeIf(r -> r.offset() < to);
      s.start = to;
    }
    after(fault, Op.DELETE_BEFORE, name);
  }

  @Override
  public synchronized void delete(String name) {
    Fault fault = before(Op.DELETE, name);
    streams.remove(name);
    after(fault, Op.DELETE, name);
  }

  /** Every record that landed in order, deleted ones included. */
  public synchronized List<Landed> landed() {
    return List.copyOf(landed);
  }

  /** The names of the streams that exist. */
  public synchronized List<String> names() {
    return List.copyOf(streams.keySet());
  }

  private Stream existing(String name) {
    Stream s = streams.get(name);
    if (s == null) {
      throw new NotFound("No stream " + name);
    }
    return s;
  }

  private Fault before(Op op, String name) {
    Fault fault = interceptor.before(op, name);
    boolean applies = fault == Fault.NONE || fault == Fault.FAIL_BEFORE
        || (fault == Fault.REFUSED && op == Op.APPEND)
        || (fault == Fault.DELAYED && op == Op.APPEND)
        || (fault == Fault.LOST_REPLY
            && (op == Op.APPEND || op == Op.CREATE || op == Op.DELETE_BEFORE || op == Op.DELETE))
        || (fault == Fault.LAGGING && (op == Op.FETCH || op == Op.END))
        || (fault == Fault.GAP && op == Op.FETCH);
    if (!applies || fault == Fault.FAIL_BEFORE) {
      throw new UncheckedIOException(new IOException("A " + op + " of " + name + " failed"));
    }
    return fault;
  }

  private static void after(Fault fault, Op op, String name) {
    if (fault == Fault.LOST_REPLY) {
      throw new UncheckedIOException(
          new IOException("The reply to a " + op + " of " + name + " was lost"));
    }
  }

  @Override
  public String toString() {
    return "InMemoryRecordStreams";
  }
}
