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

import java.util.Arrays;
import java.util.UUID;

/**
 * The ids of a view's intention records, in log order, as replay decoded them: what a fold looks
 * a commit's record up in among those a replica already holds, without decoding them again
 * (errata D25). Immutable. It holds the ids of the records its replica's last read replayed alone
 * (a whole view's, after its checkpoint; a fold's, after the replica it followed), and says where
 * they start among the intention records after the checkpoint ({@link #start}, {@link #size}): a
 * commit looks for its record only among the ids it read since it staged, which its own reads
 * replayed (LogRuntime#holds), so the ids of earlier reads are never looked at. A replica that
 * only ever folds what follows it (a client keeping up with a log that keeps its checkpoints
 * apart, which never replays a newer checkpoint) holds one read's ids, however long it runs.
 */
final class IntentionIds {
  static final IntentionIds EMPTY = new IntentionIds(new long[0], 0, 0L);

  // Each held id as two longs, most significant first
  private final long[] bits;
  // How many ids it holds
  private final int held;
  // How many intention records after the checkpoint precede the first it holds
  private final long start;

  private IntentionIds(long[] bits, int held, long start) {
    this.bits = bits;
    this.held = held;
    this.start = start;
  }

  /** The intention records after the checkpoint, through the last whose id this holds. */
  long size() {
    return start + held;
  }

  /** How many intention records after the checkpoint precede the first whose id this holds. */
  long start() {
    return start;
  }

  /** How many ids this holds. */
  int held() {
    return held;
  }

  /** Whether this holds the ids of the intention records from the {@code from}th on. */
  boolean covers(long from) {
    return from >= start;
  }

  /**
   * Whether {@code id} is among the ids of the intention records from the {@code from}th on (the
   * newest first), which this must hold ({@link #covers}): a commit looks for its own record only
   * among the ids read since it staged (LogRuntime#holds).
   */
  boolean containsFrom(UUID id, long from) {
    if (!covers(from)) {
      throw new IllegalArgumentException(
          "Ids from " + from + " are not held: these start at " + start);
    }
    long most = id.getMostSignificantBits();
    long least = id.getLeastSignificantBits();
    long first = Math.min(from - start, held);
    for (int i = 2 * (held - 1); i >= 2 * first; i -= 2) {
      if (bits[i] == most && bits[i + 1] == least) {
        return true;
      }
    }
    return false;
  }

  /**
   * The ids of a fold: {@code after}'s (a replay's, from the first record after the checkpoint
   * it followed), placed after these. These are not kept: no commit looks at them.
   */
  IntentionIds plus(IntentionIds after) {
    if (after.start != 0) {
      throw new IllegalArgumentException("Not a replay's ids: they start at " + after.start);
    }
    return after.held == 0 ? this : new IntentionIds(after.bits, after.held, size());
  }

  /**
   * Whether these and {@code other} are ids of the same intention records after a checkpoint: as
   * many, and the same where both hold them (a fold's and a whole replay's of its view).
   */
  boolean agrees(IntentionIds other) {
    if (size() != other.size()) {
      return false;
    }
    long from = Math.max(start, other.start);
    int at = (int) (from - start);
    int otherAt = (int) (from - other.start);
    int count = (int) (size() - from);
    return Arrays.equals(bits, 2 * at, 2 * (at + count),
        other.bits, 2 * otherAt, 2 * (otherAt + count));
  }

  /** Ids added in log order. */
  static final class Builder {
    private long[] bits = new long[16];
    private int size = 0;
    // Whether ids built hold bits: then the builder writes no more there
    private boolean built = false;

    void add(UUID id) {
      if (2 * size == bits.length || built) {
        bits = Arrays.copyOf(bits, Math.max(16, 2 * bits.length));
        built = false;
      }
      bits[2 * size] = id.getMostSignificantBits();
      bits[2 * size + 1] = id.getLeastSignificantBits();
      size += 1;
    }

    IntentionIds build() {
      if (size == 0) {
        return EMPTY;
      }
      built = true;
      return new IntentionIds(bits, size, 0L);
    }
  }
}
