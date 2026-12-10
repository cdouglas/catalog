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
 * (errata D25). Immutable. A fold's ids extend its replica's in place, as {@link GrowingList}
 * extends a list: the ids of one lineage share an array, each a prefix of it, so a fold costs the
 * ids it adds, not a copy of those the replica holds.
 */
final class IntentionIds {
  static final IntentionIds EMPTY = new IntentionIds(new long[0], 0, new Lineage(0));

  // Each id as two longs, most significant first
  private final long[] bits;
  private final int size;
  private final Lineage lineage;

  /** How many ids of the lineage's newest array its instances hold. Guarded by itself. */
  private static final class Lineage {
    private int used;

    Lineage(int used) {
      this.used = used;
    }
  }

  private IntentionIds(long[] bits, int size, Lineage lineage) {
    this.bits = bits;
    this.size = size;
    this.lineage = lineage;
  }

  int size() {
    return size;
  }

  boolean contains(UUID id) {
    return containsFrom(id, 0);
  }

  /**
   * Whether {@code id} is among these ids from the {@code from}th on (the newest first): a commit
   * looks for its own record only among the ids read since it staged (LogRuntime#holds).
   */
  boolean containsFrom(UUID id, int from) {
    long most = id.getMostSignificantBits();
    long least = id.getLeastSignificantBits();
    for (int i = 2 * (size - 1); i >= 2 * Math.max(from, 0); i -= 2) {
      if (bits[i] == most && bits[i + 1] == least) {
        return true;
      }
    }
    return false;
  }

  /**
   * These ids, then {@code after}'s: in place if these are their lineage's newest, else copied
   * into a lineage of their own.
   */
  IntentionIds plus(IntentionIds after) {
    if (after.size == 0) {
      return this;
    }
    if (size == 0) {
      return after;
    }
    int grown = size + after.size;
    synchronized (lineage) {
      if (lineage.used == size) {
        // The lineage's newest ids: no instance holds the bits past them, so write there
        long[] target = 2 * grown <= bits.length ? bits : Arrays.copyOf(bits, capacity(grown));
        System.arraycopy(after.bits, 0, target, 2 * size, 2 * after.size);
        lineage.used = grown;
        return new IntentionIds(target, grown, lineage);
      }
    }
    // Others extended these ids: the bits past them are not these ids' to extend
    long[] joined = new long[capacity(grown)];
    System.arraycopy(bits, 0, joined, 0, 2 * size);
    System.arraycopy(after.bits, 0, joined, 2 * size, 2 * after.size);
    return new IntentionIds(joined, grown, new Lineage(grown));
  }

  /** The longs an array for {@code ids} ids holds, with room for as many again. */
  private int capacity(int ids) {
    return 2 * Math.max(ids, Math.max(8, 2 * size));
  }

  /** Whether {@code other} is of these ids' lineage: one extends the other in place (tests). */
  boolean sameLineage(IntentionIds other) {
    return lineage == other.lineage;
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof IntentionIds)) {
      return false;
    }
    IntentionIds that = (IntentionIds) other;
    return size == that.size
        && Arrays.equals(bits, 0, 2 * size, that.bits, 0, 2 * that.size);
  }

  @Override
  public int hashCode() {
    int hash = size;
    for (int i = 0; i < 2 * size; i++) {
      hash = 31 * hash + Long.hashCode(bits[i]);
    }
    return hash;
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
      return new IntentionIds(bits, size, new Lineage(size));
    }
  }
}
