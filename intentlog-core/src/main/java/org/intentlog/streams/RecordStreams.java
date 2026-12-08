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
package org.intentlog.streams;

import java.time.Duration;
import java.util.List;

/**
 * Where a stream log keeps its records (docs/KAFKA_LOG.md): named streams, each a totally ordered
 * sequence of records at increasing offsets, appended blind, read from an offset up to the high
 * watermark (what the store holds durably), and deleted from the start. A Kafka topic's partition 0
 * is the first; {@code InMemoryRecordStreams} has its semantics in memory.
 *
 * <p>Offsets increase along a stream but need not be contiguous. A position is the offset after
 * the last record a read took: where the next fetch starts.
 *
 * <p>Failures are the exceptions below, by what they say of a write: {@link Refused} and {@link
 * NotFound} mean nothing landed; any other exception leaves a write's outcome unknown, and means a
 * read failed. A store retries a write itself only where a retry cannot land a record twice (Kafka's
 * idempotent producer, within one producer's session).
 */
public interface RecordStreams extends AutoCloseable {

  /**
   * A stream as the store describes it: the id it gave the stream, which a stream deleted and
   * created again under the same name does not share, and the largest record it takes.
   */
  record Description(byte[] id, long maxRecordBytes) {
    public Description {
      id = id.clone();
    }

    @Override
    public byte[] id() {
      return id.clone();
    }
  }

  /** A record at its offset, with the store's time of its append. */
  record Record(long offset, long appendedMs, byte[] value) {}

  /**
   * The records a fetch took from an offset, in order; {@code next}, the offset after the last of
   * them (the offset fetched from if none), where a later fetch starts; and the high watermark the
   * store reported: at or after {@code next}, unless the stream holds less than the offset fetched
   * from (it was created again, and its offsets restarted).
   */
  record Fetched(List<Record> records, long next, long highWatermark) {}

  /**
   * Creates the stream {@code name}, empty, unless one of that name exists. Returns whether this
   * call created it. A creator that names its zone may place the stream's leader there (K12).
   */
  boolean create(String name);

  /** The stream {@code name}; null if it does not exist. */
  Description describe(String name);

  /**
   * Appends {@code record} to the stream {@code name}, blind.
   *
   * @return the offset it landed at
   * @throws Refused if the store refused it (too large, not allowed); nothing landed
   * @throws NotFound if the stream does not exist; nothing landed
   */
  long append(String name, byte[] record);

  /**
   * The records of {@code name} from offset {@code from} up to the high watermark the store
   * reports during the call, resuming after transient failures (a leader change, a dropped
   * connection) for up to {@code patience}, and failing after it.
   *
   * @throws Trimmed if the stream no longer holds {@code from}: it deleted the records before an
   *     offset past it
   * @throws NotFound if the stream does not exist
   */
  Fetched fetch(String name, long from, Duration patience);

  /**
   * As {@link #fetch(String, long, Duration)}, for a reader that would rather not take more than
   * {@code stopPast} records from {@code from} (docs/KAFKA_LOG.md "Catching up"): a store that
   * learns, before it has taken them all and from no request of its own (the end offset a fetch
   * asks first, its own acknowledged appends, a fetch's response), that the stream holds records
   * more than {@code stopPast} past {@code from} may return then, with the records it took (none if
   * it learned it first), {@code next} after them, and as the high watermark the offset it learned
   * the stream holds records up to. By default it takes them all.
   */
  default Fetched fetch(String name, long from, Duration patience, long stopPast) {
    return fetch(name, from, patience);
  }

  /** The first offset the stream {@code name} still holds: records before it were deleted. */
  long startOffset(String name);

  /** The stream's high watermark: the offset after the last record it holds durably. */
  long endOffset(String name);

  /**
   * The first offset of {@code name} whose record the store appended at {@code timestampMs} or
   * later, by its own clock; the high watermark if none was.
   */
  long offsetAt(String name, long timestampMs);

  /** Deletes the records of {@code name} before {@code offset}; a later or equal start stays. */
  void deleteBefore(String name, long offset);

  /** Deletes the stream {@code name}, if it exists. */
  void delete(String name);

  /** The largest record a stream this store creates takes. */
  long maxRecordBytes();

  @Override
  default void close() {}

  /** The store refused the request; nothing landed. */
  final class Refused extends RuntimeException {
    public Refused(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /** The stream does not exist; nothing landed. */
  final class NotFound extends RuntimeException {
    public NotFound(String message) {
      super(message);
    }
  }

  /** A fetch asked for an offset the stream no longer holds. */
  final class Trimmed extends RuntimeException {
    private final long startOffset;

    public Trimmed(String message, long startOffset) {
      super(message);
      this.startOffset = startOffset;
    }

    /** The stream's start offset, as the store reported it. */
    public long startOffset() {
      return startOffset;
    }
  }
}
