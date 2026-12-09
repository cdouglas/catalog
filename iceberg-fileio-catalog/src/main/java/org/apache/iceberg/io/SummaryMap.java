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

import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;

/**
 * A snapshot's summary as a replica keeps it (docs/CLIENT_MEMORY.md "Snapshot summaries"): read
 * only, its keys shared by every summary with the same keys in the same order ({@link Keys}), and
 * each value that is an integer, as the structural codec types one (text that reads back as the
 * same text), held as a long and made into its text when read: a row of a snapshot block's summary
 * columns ({@link Columns#row}), every snapshot decoded from the block sharing the columns the
 * decode read.
 *
 * <p>It is the Map that Iceberg's {@code ImmutableMap} of the same entries in the same order
 * is: its iteration order, {@code equals}, {@code hashCode} and {@code toString} are that map's, it
 * refuses every change, and Java serialization writes it as that ImmutableMap.
 */
abstract class SummaryMap extends AbstractMap<String, String> implements Serializable {
  private static final long serialVersionUID = 1L;

  private SummaryMap() {}

  /** The keys, shared by every summary with these keys in this order. */
  abstract Keys keys();

  /** Whether the value of the {@code k}th key is held as a long. */
  abstract boolean isLong(int k);

  /** The value of the {@code k}th key, which {@link #isLong} holds as a long. */
  abstract long longValue(int k);

  /** The value of the {@code k}th key. */
  abstract String value(int k);

  @Override
  public int size() {
    return keys().names.length;
  }

  @Override
  public boolean isEmpty() {
    return keys().names.length == 0;
  }

  @Override
  public String get(Object key) {
    int k = keys().indexOf(key);
    return k < 0 ? null : value(k);
  }

  @Override
  public boolean containsKey(Object key) {
    return keys().indexOf(key) >= 0;
  }

  @Override
  public Set<String> keySet() {
    return keys().set;
  }

  @Override
  public Set<Map.Entry<String, String>> entrySet() {
    return new AbstractSet<>() {
      @Override
      public Iterator<Map.Entry<String, String>> iterator() {
        return new Iterator<>() {
          private int next = 0;

          @Override
          public boolean hasNext() {
            return next < keys().names.length;
          }

          @Override
          public Map.Entry<String, String> next() {
            if (next >= keys().names.length) {
              throw new NoSuchElementException();
            }
            int k = next++;
            return new AbstractMap.SimpleImmutableEntry<>(keys().names[k], value(k));
          }
        };
      }

      @Override
      public int size() {
        return keys().names.length;
      }
    };
  }

  @Override
  public boolean equals(Object other) {
    if (other == this) {
      return true;
    }
    if (other instanceof SummaryMap && ((SummaryMap) other).keys() == keys()) {
      // the same keys in the same order: compare the values, as longs where both hold one
      SummaryMap that = (SummaryMap) other;
      for (int k = 0; k < keys().names.length; k++) {
        if (isLong(k) && that.isLong(k)) {
          if (longValue(k) != that.longValue(k)) {
            return false;
          }
        } else if (!value(k).equals(that.value(k))) {
          return false;
        }
      }
      return true;
    }
    return super.equals(other);
  }

  @Override
  public int hashCode() {
    int hash = 0;
    String[] names = keys().names;
    for (int k = 0; k < names.length; k++) {
      hash += names[k].hashCode() ^ value(k).hashCode();
    }
    return hash;
  }

  @Override
  public String put(String key, String value) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public String remove(Object key) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public void putAll(Map<? extends String, ? extends String> map) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public void clear() {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public void replaceAll(BiFunction<? super String, ? super String, ? extends String> function) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public String putIfAbsent(String key, String value) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public boolean remove(Object key, Object value) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public boolean replace(String key, String oldValue, String newValue) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public String replace(String key, String value) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public String computeIfAbsent(String key, Function<? super String, ? extends String> function) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public String computeIfPresent(
      String key, BiFunction<? super String, ? super String, ? extends String> function) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public String compute(
      String key, BiFunction<? super String, ? super String, ? extends String> function) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  @Override
  public String merge(
      String key, String value,
      BiFunction<? super String, ? super String, ? extends String> function) {
    throw new UnsupportedOperationException("a snapshot summary is read only");
  }

  /** Java serialization writes the summary as the ImmutableMap of its entries. */
  protected final Object writeReplace() {
    return ImmutableMap.copyOf(this);
  }

  private void readObject(ObjectInputStream in) throws InvalidObjectException {
    throw new InvalidObjectException("a SummaryMap is serialized as an ImmutableMap");
  }

  /**
   * A summary's keys in order, shared: {@link #of} gives every list of keys it is asked for the
   * same object while it has made fewer than {@link #INTERNED}. Looked up by hash.
   */
  static final class Keys {
    static final int INTERNED = 4096;
    private static final Map<List<String>, Keys> MADE = new ConcurrentHashMap<>();

    final String[] names;
    // Open addressing: a key's index plus one, 0 for none
    private final int[] slots;
    final Set<String> set;

    private Keys(String[] names) {
      this.names = names;
      int capacity = Integer.highestOneBit(Math.max(4, names.length * 2 - 1)) << 1;
      this.slots = new int[capacity];
      for (int k = 0; k < names.length; k++) {
        int at = spread(names[k].hashCode()) & (capacity - 1);
        while (slots[at] != 0) {
          if (names[slots[at] - 1].equals(names[k])) {
            throw new IllegalArgumentException("a key twice in a summary: " + names[k]);
          }
          at = (at + 1) & (capacity - 1);
        }
        slots[at] = k + 1;
      }
      this.set = new KeySet(this);
    }

    /** The keys {@code names}, which hold no key twice (else IllegalArgumentException). */
    static Keys of(String[] names) {
      Keys keys = MADE.get(Arrays.asList(names));
      if (keys != null) {
        return keys;
      }
      keys = new Keys(names.clone());
      if (MADE.size() < INTERNED) {
        Keys made = MADE.putIfAbsent(Arrays.asList(keys.names), keys);
        if (made != null) {
          return made;
        }
      }
      return keys;
    }

    /** Whether {@code names} holds a key twice. */
    static boolean repeats(String[] names) {
      java.util.Set<String> seen = new java.util.HashSet<>();
      for (String name : names) {
        if (!seen.add(name)) {
          return true;
        }
      }
      return false;
    }

    /** The index of {@code key}, or -1 if it is not one. */
    int indexOf(Object key) {
      if (!(key instanceof String)) {
        return -1;
      }
      int mask = slots.length - 1;
      int at = spread(key.hashCode()) & mask;
      while (true) {
        int slot = slots[at];
        if (slot == 0) {
          return -1;
        }
        if (names[slot - 1].equals(key)) {
          return slot - 1;
        }
        at = (at + 1) & mask;
      }
    }

    private static int spread(int hash) {
      return hash ^ (hash >>> 16);
    }
  }

  /** The keys of a summary as a read-only set, in their order. */
  private static final class KeySet extends AbstractSet<String> {
    private final Keys keys;

    KeySet(Keys keys) {
      this.keys = keys;
    }

    @Override
    public Iterator<String> iterator() {
      return Arrays.asList(keys.names).iterator(); // Arrays.asList's iterator refuses removal
    }

    @Override
    public int size() {
      return keys.names.length;
    }

    @Override
    public boolean contains(Object key) {
      return keys.indexOf(key) >= 0;
    }

    @Override
    public boolean removeAll(Collection<?> other) {
      throw new UnsupportedOperationException("a snapshot summary is read only");
    }
  }

  /**
   * A snapshot block's summaries as its columns: per key, every snapshot's value, a {@code long[]}
   * where the block types the key's values as integers and a {@code String[]} where it does not.
   */
  static final class Columns {
    private final Keys keys;
    private final long[][] ints;
    private final String[][] strings;

    /**
     * Columns of {@code keys}, each the {@code ints} column at its index if that is not null, else
     * the {@code strings} column. Null if {@code keys} holds a key twice.
     */
    static Columns of(String[] keys, long[][] ints, String[][] strings) {
      if (Keys.repeats(keys)) {
        return null;
      }
      return new Columns(Keys.of(keys), ints, strings);
    }

    private Columns(Keys keys, long[][] ints, String[][] strings) {
      this.keys = keys;
      this.ints = ints;
      this.strings = strings;
    }

    /** Whether the columns hold no key. */
    boolean isEmpty() {
      return keys.names.length == 0;
    }

    /** The {@code row}th snapshot's summary. */
    SummaryMap row(int row) {
      return new Row(this, row);
    }
  }

  /** A snapshot's summary as a row of its block's columns. */
  private static final class Row extends SummaryMap {
    private static final long serialVersionUID = 1L;
    private final Columns columns;
    private final int row;

    Row(Columns columns, int row) {
      this.columns = columns;
      this.row = row;
    }

    @Override
    Keys keys() {
      return columns.keys;
    }

    @Override
    boolean isLong(int k) {
      return columns.ints[k] != null;
    }

    @Override
    long longValue(int k) {
      return columns.ints[k][row];
    }

    @Override
    String value(int k) {
      long[] column = columns.ints[k];
      return column != null ? Long.toString(column[row]) : columns.strings[k][row];
    }
  }
}
