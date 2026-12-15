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

import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;

/**
 * A totally ordered log of records, opened by a checkpoint: the storage a {@link LogRuntime}
 * replicates a state machine through. Records and checkpoints are opaque bytes (log.proto's
 * envelopes); the provider stores and orders them, and says what it can do ({@link
 * Capabilities}).
 *
 * <p>Obligations:
 *
 * <ul>
 *   <li>P1: one total order of records, and every read returns a checkpoint and a prefix of the
 *       records after it.
 *   <li>P2: an acknowledged write (append, replace, checkpoint) is durable.
 *   <li>P3: {@link #readThrough} returns a view whose records (after its checkpoint) include the
 *       receipt's record, or fails: a view whose checkpoint already holds the record cannot say
 *       whether it applied once the committed set's GC drops its id.
 *   <li>P4: a conditional write (an append or a replace naming a tail) lands only if the log's
 *       tail is the one it names when it lands, whatever moved it since, an append or a replace:
 *       of several conditional writes on one tail, at most one lands.
 *   <li>P5: no trim before a durable checkpoint covers the records trimmed.
 *   <li>P6: {@link LogFullException} and {@link LogNotSentException} mean nothing landed.
 * </ul>
 *
 * <p>Failures: a write throws {@link LogConflictException} when its condition does not hold (which
 * is no proof that it did not land: a transport retry of a write that landed fails its
 * condition), {@link LogThrottledException} under backpressure (it may have landed; the same
 * write may be sent again), and {@link LogFullException} or {@link LogNotSentException} when
 * nothing landed ({@link LogRefusedException}, a {@link LogNotSentException}, when the store
 * refused it with an error the same write gets again). Any other exception from a write leaves
 * its outcome unknown; any exception from a read or probe means the log could not be read.
 */
public interface SharedLog {

  Capabilities capabilities();

  /** The latest checkpoint and every record after it, at a fresh read. */
  LogView read();

  /**
   * A view whose records include the one {@code receipt} acknowledged (P3): for a log whose reads
   * lag its appends, waiting up to {@code wait} for it ({@link LogLagException} after). A log that
   * trimmed the record, so that every checkpoint it keeps already holds it, throws {@link
   * TrimmedException}. Any exception leaves the write's outcome unknown.
   */
  LogView readThrough(Receipt receipt, Duration wait);

  /**
   * The tail of the log, without its records: the precondition for a conditional write. If the
   * log does not exist yet, a tail that says so ({@link LogTail#exists} is false), which a {@link
   * #replace} that creates the log names.
   */
  LogTail probe();

  /**
   * Appends {@code record}. With {@code expected} (which needs {@link
   * Capabilities#conditionalAppend}), only while the log's tail is {@code expected}.
   */
  Receipt append(byte[] record, LogTail expected);

  /**
   * Replaces the log at {@code expected} with {@code checkpoint} and {@code records} after it, in
   * one write, if its tail is still {@code expected}; creates the log if {@code expected} does not
   * {@link LogTail#exists}. Needs {@link Capabilities#fusedReplace}.
   */
  default Receipt replace(LogTail expected, byte[] checkpoint, List<byte[]> records) {
    throw new UnsupportedOperationException("This log cannot replace itself");
  }

  /**
   * Stores {@code checkpoint}, the state of the log through {@code through}, apart from the
   * records. Idempotent: every checkpoint at one position is the same (I11). If {@code through}
   * says the log does not exist ({@link LogTail#exists}), creates the log with {@code checkpoint}
   * as its first, unless it exists with another ({@link LogConflictException}). Needs {@link
   * Capabilities#separateCheckpoints}.
   */
  default void putCheckpoint(LogTail through, byte[] checkpoint) {
    throw new UnsupportedOperationException("This log stores no separate checkpoints");
  }

  /** Drops the records a durable checkpoint at or after {@code through} covers (P5). */
  default void trim(LogTail through) {}

  /**
   * The records after the tail {@code since}, as a view without a checkpoint to fold onto the
   * replica read at {@code since}; or a whole view (with a checkpoint) to replay afresh. May throw
   * {@link TrimmedException} if the log dropped them. By default, a fresh {@link #read}.
   */
  default LogView readAfter(LogTail since) {
    return read();
  }

  /**
   * As {@link #readAfter(LogTail)}, for a reader that would rather replay a newer checkpoint than
   * fold more than {@code catchUp} records: where more than that many follow {@code since}, a log
   * that keeps its checkpoints apart may return a whole view from a checkpoint past {@code since}
   * (LOG.md "Catching up"). A hint, which changes no obligation: any read after a tail may return a
   * whole view. By default {@link #readAfter(LogTail)}.
   */
  default LogView readAfter(LogTail since, long catchUp) {
    return readAfter(since);
  }

  /**
   * A view whose records include {@code receipt}'s (P3), as {@link #readThrough(Receipt,
   * Duration)}, for a reader that holds the replica read at {@code since}, a tail this log
   * returned: the records after {@code since} through {@code receipt}'s, as a view without a
   * checkpoint to fold onto that replica (its {@link LogView#start} is {@code since}'s position);
   * or a whole view to replay afresh. By default the whole view.
   */
  default LogView readThrough(Receipt receipt, LogTail since, Duration wait) {
    return readThrough(receipt, wait);
  }

  /**
   * As {@link #readThrough(Receipt, LogTail, Duration)}, for a reader that would rather replay a
   * newer checkpoint than fold more than {@code catchUp} records: where more than that many follow
   * {@code since}, a log that keeps its checkpoints apart may return a whole view from a checkpoint
   * past {@code since}, and not past the receipt's record, through that record (P3; LOG.md
   * "Catching up"). A hint, which changes no obligation. By default {@link #readThrough(Receipt,
   * LogTail, Duration)}.
   */
  default LogView readThrough(Receipt receipt, LogTail since, long catchUp, Duration wait) {
    return readThrough(receipt, since, wait);
  }

  /**
   * The size of the newest checkpoint the log stores, by a request that reads none of it nor any
   * record (a HEAD of the object that holds it), if the log can say: what a writer that replayed a
   * GC record since the checkpoint it read compacts by, on a policy that compacts by a share of
   * the checkpoint ({@link CompactionPolicy#share}). Empty by default: such a writer counts from
   * the checkpoint it read.
   */
  default OptionalLong newestCheckpointBytes() {
    return OptionalLong.empty();
  }

  /**
   * Where the log keeps the pages of its committed set (docs/COMMITTED_PAGING.md), or null if it
   * keeps none: the runtime then never pages.
   */
  default PageStore pages() {
    return null;
  }
}
