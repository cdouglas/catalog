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

import java.util.AbstractList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.RandomAccess;

/**
 * An immutable list that a longer one may extend in place. The lists of one lineage share an
 * array, each list a prefix of it, so extending the lineage's newest list by k items costs O(k),
 * amortized, rather than a copy of every item it holds. Extending a list that another list of its
 * lineage already extended copies it into a lineage of its own.
 *
 * <p>A log's views keep their records this way: a view that a read or a write extends from a view
 * a replica holds shares that view's records, so a fold onto the replica knows that the view
 * continues the replica's without comparing them ({@link #continues}), and the view costs what
 * the read found, not the records the replica already had.
 *
 * <p>Thread safe: a list reads only its own prefix, which no extension writes, and its fields are
 * final, so another thread that is handed the list sees the items written before it was made.
 */
public final class GrowingList<T> extends AbstractList<T> implements RandomAccess {
  private final Lineage lineage;
  private final Object[] items;
  private final int size;

  /** How many items of the lineage's newest array its lists hold. Guarded by itself. */
  private static final class Lineage {
    private int used;

    Lineage(int used) {
      this.used = used;
    }
  }

  private GrowingList(Lineage lineage, Object[] items, int size) {
    this.lineage = lineage;
    this.items = items;
    this.size = size;
  }

  /** A list of {@code items}, in a lineage of its own. */
  public static <T> GrowingList<T> of(List<? extends T> items) {
    Object[] copy = items.toArray();
    for (Object item : copy) {
      Objects.requireNonNull(item, "item");
    }
    return new GrowingList<>(new Lineage(copy.length), copy, copy.length);
  }

  /**
   * {@code base} then {@code more}: in place if {@code base} is the newest list of its lineage,
   * else (or if it is no {@code GrowingList}) copied into a lineage of its own.
   */
  public static <T> GrowingList<T> extend(List<? extends T> base, List<? extends T> more) {
    if (base instanceof GrowingList) {
      @SuppressWarnings("unchecked")
      GrowingList<T> growing = (GrowingList<T>) base;
      return growing.plus(more);
    }
    return GrowingList.<T>of(base).plus(more);
  }

  /**
   * Whether {@code list}'s first {@code prefix.size()} items are {@code prefix}'s, the same objects,
   * because one extends the other in one lineage. False says nothing: the lists may still be equal.
   */
  public static boolean continues(List<?> list, List<?> prefix) {
    return list instanceof GrowingList
        && prefix instanceof GrowingList
        && ((GrowingList<?>) list).lineage == ((GrowingList<?>) prefix).lineage
        && prefix.size() <= list.size();
  }

  /** This list then {@code more}. */
  public GrowingList<T> plus(List<? extends T> more) {
    if (more.isEmpty()) {
      return this;
    }
    Object[] added = more.toArray();
    for (Object item : added) {
      Objects.requireNonNull(item, "item");
    }
    int grown = size + added.length;
    synchronized (lineage) {
      if (lineage.used == size) {
        // The lineage's newest list: no list holds the items past it, so write them in place
        Object[] target = grown <= items.length ? items : Arrays.copyOf(items, capacity(grown));
        System.arraycopy(added, 0, target, size, added.length);
        lineage.used = grown;
        return new GrowingList<>(lineage, target, grown);
      }
    }
    // Another list extended this one: its items past this list's are not this list's to extend
    Object[] copy = new Object[capacity(grown)];
    System.arraycopy(items, 0, copy, 0, size);
    System.arraycopy(added, 0, copy, size, added.length);
    return new GrowingList<>(new Lineage(grown), copy, grown);
  }

  private int capacity(int needed) {
    return Math.max(needed, Math.max(16, 2 * size));
  }

  @Override
  @SuppressWarnings("unchecked")
  public T get(int index) {
    Objects.checkIndex(index, size);
    return (T) items[index];
  }

  @Override
  public int size() {
    return size;
  }
}
