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
package org.apache.iceberg.io;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Which tables a catalog keeps decoded forms of, within a budget of estimated bytes
 * (docs/CLIENT_MEMORY.md, rule 2): a segmented LRU. A table enters probation on its first use; a
 * second use while it is held promotes it to protected, which takes at most {@link
 * #PROTECTED_PERCENT} of the budget, its least recent table going back to probation; a touch moves
 * a table to the most recent end of its segment. While it holds more than its budget it gives up
 * probation's least recent table, then protected's. It only decides: each call returns the tables
 * it gave up, for the caller to drop outside its lock.
 */
final class DecodedResidency {
  /** The share of the budget protected tables may take. */
  static final int PROTECTED_PERCENT = 80;

  enum Segment {
    PROBATION,
    PROTECTED
  }

  private static final class Entry {
    private long weight;
    private Segment segment = Segment.PROBATION;
  }

  // Least recent first: each use or touch removes a table and puts it back at the end
  private final LinkedHashMap<Integer, Entry> probation = new LinkedHashMap<>();
  private final LinkedHashMap<Integer, Entry> protectedTables = new LinkedHashMap<>();
  private long probationWeight = 0;
  private long protectedWeight = 0;
  // Negative: no bound
  private volatile long budget;

  DecodedResidency(long budget) {
    this.budget = budget;
  }

  void budget(long newBudget) {
    this.budget = newBudget;
  }

  long budget() {
    return budget;
  }

  /**
   * A use of table {@code tblId}, which now weighs {@code weight}: a new handle's first load. Held,
   * it is promoted; else it enters probation. Returns the tables given up.
   */
  synchronized List<Integer> use(int tblId, long weight) {
    Entry entry = remove(tblId);
    if (entry == null) {
      entry = new Entry();
    } else {
      entry.segment = Segment.PROTECTED;
    }
    entry.weight = Math.max(0, weight);
    add(tblId, entry);
    if (entry.segment == Segment.PROTECTED) {
      demote();
    }
    return giveUp();
  }

  /**
   * A touch of table {@code tblId}, which now weighs {@code weight}: a handle's refresh or commit,
   * a history read. It moves to the most recent end of its segment (probation's if not held).
   * Returns the tables given up.
   */
  synchronized List<Integer> touch(int tblId, long weight) {
    Entry entry = remove(tblId);
    if (entry == null) {
      entry = new Entry();
    }
    entry.weight = Math.max(0, weight);
    add(tblId, entry);
    if (entry.segment == Segment.PROTECTED) {
      demote();
    }
    return giveUp();
  }

  /** Forgets table {@code tblId} (dropped, or no longer inline). */
  synchronized void forget(int tblId) {
    remove(tblId);
  }

  /** The segment table {@code tblId} is in, or null if it is not held. */
  synchronized Segment segment(int tblId) {
    Entry entry = probation.get(tblId);
    if (entry == null) {
      entry = protectedTables.get(tblId);
    }
    return entry != null ? entry.segment : null;
  }

  /** The estimated bytes it holds. */
  synchronized long held() {
    return probationWeight + protectedWeight;
  }

  /** The tables it holds, least recent first, probation's before protected's (tests). */
  synchronized List<Integer> tables() {
    List<Integer> tables = new ArrayList<>(probation.keySet());
    tables.addAll(protectedTables.keySet());
    return tables;
  }

  private Entry remove(int tblId) {
    Entry entry = probation.remove(tblId);
    if (entry != null) {
      probationWeight -= entry.weight;
      return entry;
    }
    entry = protectedTables.remove(tblId);
    if (entry != null) {
      protectedWeight -= entry.weight;
    }
    return entry;
  }

  private void add(int tblId, Entry entry) {
    if (entry.segment == Segment.PROTECTED) {
      protectedTables.put(tblId, entry);
      protectedWeight += entry.weight;
    } else {
      probation.put(tblId, entry);
      probationWeight += entry.weight;
    }
  }

  /** Moves protected's least recent tables to probation while protected takes over its share. */
  private void demote() {
    long bound = budget;
    if (bound < 0) {
      return;
    }
    long share = bound / 100 * PROTECTED_PERCENT + bound % 100 * PROTECTED_PERCENT / 100;
    Iterator<Map.Entry<Integer, Entry>> eldest = protectedTables.entrySet().iterator();
    // the table just promoted, the most recent, stays: over the share alone, it is given up in turn
    while (protectedWeight > share && protectedTables.size() > 1 && eldest.hasNext()) {
      Map.Entry<Integer, Entry> next = eldest.next();
      eldest.remove();
      Entry entry = next.getValue();
      protectedWeight -= entry.weight;
      entry.segment = Segment.PROBATION;
      probation.put(next.getKey(), entry);
      probationWeight += entry.weight;
    }
  }

  /** Gives up probation's least recent tables, then protected's, while over the budget. */
  private List<Integer> giveUp() {
    long bound = budget;
    if (bound < 0 || probationWeight + protectedWeight <= bound) {
      return List.of();
    }
    List<Integer> given = new ArrayList<>();
    for (LinkedHashMap<Integer, Entry> segment : List.of(probation, protectedTables)) {
      Iterator<Map.Entry<Integer, Entry>> eldest = segment.entrySet().iterator();
      while (probationWeight + protectedWeight > bound && eldest.hasNext()) {
        Map.Entry<Integer, Entry> next = eldest.next();
        eldest.remove();
        if (segment == probation) {
          probationWeight -= next.getValue().weight;
        } else {
          protectedWeight -= next.getValue().weight;
        }
        given.add(next.getKey());
      }
    }
    return given;
  }
}
