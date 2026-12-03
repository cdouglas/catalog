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

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * A {@link CatalogState.Builder}'s map: the map of the state the builder continues, shared until
 * the builder changes it, and then copied only where it changes.
 *
 * <p>The map keeps its entries in buckets by their keys' hashes, each a {@link HashMap}: at least
 * 256 buckets, a power of two, and twice as many whenever its entries pass 32 a bucket on average.
 * A state holds the map {@link #built}: its buckets, which nothing changes after. A builder that
 * continues the state {@link #share}s them; its first change copies the array of buckets, and its
 * first change to a bucket copies that bucket. So a record that changes k of a catalog's tables
 * copies, in each map it changes, the array (a reference a bucket) and k buckets of at most about
 * 32 entries each, however many tables the catalog has: a fold onto a replica of a large catalog
 * costs about what its records change. At 100,000 pointer tables (4,096 buckets) a pointer
 * update's apply takes about 2.6 us in a fold of 1,000 records (RecordCostProfile; 28.9 us in 256
 * buckets of about 390 entries), and a fold of one record about 2.2 us (ReplayBench; 5.1 us).
 * Consecutive ids land in different buckets, so a checkpoint's decode fills them out of order; it
 * sizes the table maps for the table rows the checkpoint holds ({@link #expect}), their buckets and
 * each bucket's capacity, so that nothing grows as they fill (ReplayBench's reread at 100,000
 * pointer tables: about 43 ms, 79 before these maps). A persistent map ({@link PersistentMap}, a
 * path copy per change) folded about as fast as 256 buckets did at 100,000 tables, and decoded
 * slower (FoldProfile).
 *
 * <p>A map built is read only, and so are a map's views; a change goes through the map. A view of
 * a builder's map is of the map as it is when the view is made: read it before changing the map.
 * Iteration is in no order a caller may rely on (as {@link HashMap}'s): encoders sort, so no byte
 * a writer writes depends on how many buckets a map has.
 */
final class SharedMap<K, V> extends AbstractMap<K, V> {
  /**
   * How many buckets a map has at least, a power of two: 256, or what the test property {@code
   * fileio.catalog.test.map.buckets} sets, read once for the JVM (the catalog's suites set 4, so
   * that their maps, of a few dozen entries, grow).
   */
  static final int BUCKETS =
      powerOfTwo(Integer.getInteger("fileio.catalog.test.map.buckets", 256));

  /**
   * The most entries a map holds a bucket on average before it doubles its buckets: 32, or what
   * {@code fileio.catalog.test.map.bucket.target} sets (the suites set 2). Fewer entries a bucket
   * copy less of a bucket per change, and clone a larger array per fold: at 100,000 pointer
   * tables, 16, 32 and 64 made a pointer update's apply in a fold of 1,000 records 1.7, 2.6 and
   * 4.5 us, and a fold of one record 3.3, 2.2 and 1.9 us.
   */
  static final int BUCKET_TARGET =
      Math.max(1, Integer.getInteger("fileio.catalog.test.map.bucket.target", 32));

  /** The entries a {@link HashMap} of its default capacity (16, load 0.75) holds before it grows. */
  static final int BUCKET_ENTRIES = 12;

  private static final HashMap<?, ?>[] NO_BUCKETS = new HashMap<?, ?>[BUCKETS];

  private final int minBuckets;
  private final int target;
  // Shared with what built them until this map changes: the empty map's until its first change
  private HashMap<K, V>[] buckets;
  private int size = 0;
  // Whether this builder made the array of buckets, and which buckets it made: what it may change
  // in place. Neither once built, nor anything it shares.
  private boolean ownsArray = false;
  private long[] ownsBucket;
  // The map as a state holds it, while the map is unchanged since
  private Built<K, V> built = null;
  // The capacity a bucket this map makes takes (0: HashMap's default), while it fills (expect)
  private int bucketCapacity = 0;

  SharedMap() {
    this(BUCKETS, BUCKET_TARGET);
  }

  /**
   * A map of at least {@code minBuckets} buckets (a power of two) that doubles them past {@code
   * target} entries a bucket on average (tests: the catalog's maps take {@link #BUCKETS} and
   * {@link #BUCKET_TARGET}).
   */
  SharedMap(int minBuckets, int target) {
    this.minBuckets = powerOfTwo(minBuckets);
    this.target = Math.max(1, target);
    this.buckets = emptyBuckets(this.minBuckets);
    this.ownsBucket = new long[words(this.minBuckets)];
  }

  /**
   * The bucket of {@code key} among {@code buckets}, a power of two: the top bits of its hash
   * times the golden ratio (Fibonacci hashing), so keys a {@link HashMap} spreads by their low
   * bits, such as consecutive ids, spread over the buckets and still differ in their low bits
   * within one.
   */
  static int bucket(Object key, int buckets) {
    return (Objects.hashCode(key) * 0x9E3779B9) >>> (Integer.numberOfLeadingZeros(buckets) + 1);
  }

  /** How many buckets a map of the catalog's holds {@code entries} entries in (tests). */
  static int bucketsFor(long entries) {
    return bucketsFor(entries, BUCKETS, BUCKET_TARGET);
  }

  /**
   * How many buckets a map of at least {@code minBuckets} buckets holds {@code entries} entries
   * in: the fewest, a power of two, that hold at most {@code target} entries each on average.
   */
  static int bucketsFor(long entries, int minBuckets, int target) {
    if (entries <= (long) minBuckets * target) {
      return minBuckets;
    }
    long wanted = (entries + target - 1) / target;
    return (int) Math.min(1 << 30, Long.highestOneBit(wanted - 1) << 1);
  }

  /** How many buckets this map has (tests). */
  int bucketCount() {
    return buckets.length;
  }

  /** Shares {@code shared}, a map a state holds ({@link #built}), which nothing changes. */
  void share(Map<K, V> shared) {
    if (!(shared instanceof Built)) {
      throw new IllegalArgumentException("Not a map a state holds: " + shared.getClass());
    }
    Built<K, V> map = (Built<K, V>) shared;
    this.buckets = map.buckets;
    this.size = map.size;
    this.ownsArray = false;
    resetOwnership(false);
    this.built = map;
    this.bucketCapacity = 0;
  }

  /** Marks no bucket of the current array owned, or every one. */
  private void resetOwnership(boolean owned) {
    int words = words(buckets.length);
    if (ownsBucket.length != words) {
      ownsBucket = new long[words];
    }
    Arrays.fill(ownsBucket, owned ? -1L : 0L);
  }

  /** How many longs hold a bit for each of {@code buckets} buckets. */
  private static int words(int buckets) {
    return Math.max(1, buckets / Long.SIZE);
  }

  /**
   * Sizes the buckets this empty map makes for about {@code entries} entries in all, as a
   * checkpoint's decode expects them, so that none grows (rehashing what it holds) as the map
   * fills; a bucket is made, at that size, by its first entry, so a map that stays empty costs
   * nothing. Only past what a bucket holds without growing ({@value #BUCKET_ENTRIES} entries on
   * average); and until the map is {@link #built}, shared or cleared. A map that is not empty
   * ignores it.
   */
  void expect(int entries) {
    if (size != 0) {
      return;
    }
    int count = bucketsFor(entries, minBuckets, target);
    if (count != buckets.length) {
      buckets = newBuckets(count);
      ownsArray = true;
      resetOwnership(false);
      built = null;
    }
    if (entries > (long) count * BUCKET_ENTRIES) {
      // HashMap's own sizing for an expected count, as HashMap.newHashMap (Java 19) does
      bucketCapacity = (int) Math.ceil(entries / (double) count / 0.75);
    }
  }

  /** The capacity this map's buckets take (tests): 0 for HashMap's default. */
  int bucketCapacity() {
    return bucketCapacity;
  }

  /**
   * The map as a state holds it, read only, which this builder no longer changes: a later change
   * copies what it changes again.
   */
  Map<K, V> built() {
    if (built == null) {
      built = new Built<>(buckets, size);
      ownsArray = false;
      resetOwnership(false);
    }
    bucketCapacity = 0;
    return built;
  }

  /** How many of this map's buckets are {@code other}'s, the same object (tests). */
  int bucketsSharedWith(Map<K, V> other) {
    HashMap<K, V>[] theirs = ((Built<K, V>) other).buckets;
    if (theirs.length != buckets.length) {
      return 0;
    }
    int shared = 0;
    for (int i = 0; i < buckets.length; i++) {
      shared += buckets[i] != null && buckets[i] == theirs[i] ? 1 : 0;
    }
    return shared;
  }

  private HashMap<K, V> writable(int index) {
    built = null;
    if (!ownsArray) {
      buckets = buckets.clone();
      ownsArray = true;
    }
    HashMap<K, V> bucket = buckets[index];
    int word = index / Long.SIZE;
    long bit = 1L << index;
    if (bucket == null || (ownsBucket[word] & bit) == 0) {
      bucket = bucket != null ? new HashMap<>(bucket)
          : bucketCapacity > 0 ? new HashMap<>(bucketCapacity) : new HashMap<>();
      buckets[index] = bucket;
      ownsBucket[word] |= bit;
    }
    return bucket;
  }

  @Override
  public int size() {
    return size;
  }

  @Override
  public boolean isEmpty() {
    return size == 0;
  }

  @Override
  public boolean containsKey(Object key) {
    return containsKey(buckets, key);
  }

  @Override
  public V get(Object key) {
    return get(buckets, key);
  }

  @Override
  public V getOrDefault(Object key, V defaultValue) {
    return getOrDefault(buckets, key, defaultValue);
  }

  @Override
  public V put(K key, V value) {
    HashMap<K, V> bucket = writable(bucket(key, buckets.length));
    int before = bucket.size();
    V previous = bucket.put(key, value);
    if (bucket.size() > before) {
      size += 1;
      if (size > (long) buckets.length * target) {
        grow();
      }
    }
    return previous;
  }

  /**
   * Doubles the buckets, each splitting in two (a key's bucket gains its hash's next top bit), so
   * that a change copies a bucket of at most about {@code target} entries however large the map
   * grows, as a catalog does that grows by its records rather than by a checkpoint's decode.
   */
  private void grow() {
    int count = buckets.length * 2;
    HashMap<K, V>[] grown = newBuckets(count);
    for (HashMap<K, V> bucket : buckets) {
      if (bucket != null) {
        bucket.forEach((key, value) -> {
          int index = bucket(key, count);
          HashMap<K, V> half = grown[index];
          if (half == null) {
            half = new HashMap<>();
            grown[index] = half;
          }
          half.put(key, value);
        });
      }
    }
    buckets = grown;
    ownsArray = true;
    resetOwnership(true);
    built = null;
  }

  @Override
  public V remove(Object key) {
    if (!containsKey(buckets, key)) {
      return null;
    }
    size -= 1;
    return writable(bucket(key, buckets.length)).remove(key);
  }

  @Override
  public void putAll(Map<? extends K, ? extends V> other) {
    if (size == 0 && other.size() >= BUCKETS) {
      fill(other);
      return;
    }
    for (Map.Entry<? extends K, ? extends V> entry : other.entrySet()) {
      put(entry.getKey(), entry.getValue());
    }
  }

  /** Fills this empty map with {@code other}'s entries, each bucket made at its size. */
  private void fill(Map<? extends K, ? extends V> other) {
    int count = bucketsFor(other.size(), minBuckets, target);
    int[] counts = new int[count];
    for (K key : other.keySet()) {
      counts[bucket(key, count)] += 1;
    }
    HashMap<K, V>[] filled = newBuckets(count);
    for (int i = 0; i < count; i++) {
      if (counts[i] > 0) {
        // HashMap's own sizing for an expected count, as HashMap.newHashMap (Java 19) does
        filled[i] = new HashMap<>((int) Math.ceil(counts[i] / 0.75));
      }
    }
    for (Map.Entry<? extends K, ? extends V> entry : other.entrySet()) {
      filled[bucket(entry.getKey(), count)].put(entry.getKey(), entry.getValue());
    }
    int total = 0;
    for (HashMap<K, V> bucket : filled) {
      total += bucket != null ? bucket.size() : 0;
    }
    buckets = filled;
    size = total;
    ownsArray = true;
    resetOwnership(true);
    built = null;
  }

  @Override
  public void clear() {
    if (size > 0 || buckets.length != minBuckets) {
      buckets = emptyBuckets(minBuckets);
      size = 0;
      ownsArray = false;
      resetOwnership(false);
      built = null;
    }
    bucketCapacity = 0;
  }

  @Override
  public Set<Map.Entry<K, V>> entrySet() {
    return new Entries<>(buckets, size);
  }

  @Override
  public void forEach(BiConsumer<? super K, ? super V> action) {
    forEach(buckets, action);
  }

  // AbstractMap's views clear through the map
  @Override
  public Set<K> keySet() {
    return Collections.unmodifiableSet(super.keySet());
  }

  @Override
  public Collection<V> values() {
    return Collections.unmodifiableCollection(super.values());
  }

  /** A map a state holds: buckets that nothing changes. */
  private static final class Built<K, V> extends AbstractMap<K, V> {
    private final HashMap<K, V>[] buckets;
    private final int size;

    private Built(HashMap<K, V>[] buckets, int size) {
      this.buckets = buckets;
      this.size = size;
    }

    @Override
    public int size() {
      return size;
    }

    @Override
    public boolean isEmpty() {
      return size == 0;
    }

    @Override
    public boolean containsKey(Object key) {
      return SharedMap.containsKey(buckets, key);
    }

    @Override
    public V get(Object key) {
      return SharedMap.get(buckets, key);
    }

    @Override
    public V getOrDefault(Object key, V defaultValue) {
      return SharedMap.getOrDefault(buckets, key, defaultValue);
    }

    @Override
    public Set<Map.Entry<K, V>> entrySet() {
      return new Entries<>(buckets, size);
    }

    @Override
    public void forEach(BiConsumer<? super K, ? super V> action) {
      SharedMap.forEach(buckets, action);
    }
  }

  /** The entries of a map's buckets, read only. */
  private static final class Entries<K, V> extends AbstractSet<Map.Entry<K, V>> {
    private final HashMap<K, V>[] buckets;
    private final int size;

    private Entries(HashMap<K, V>[] buckets, int size) {
      this.buckets = buckets;
      this.size = size;
    }

    @Override
    public int size() {
      return size;
    }

    @Override
    public boolean contains(Object other) {
      if (!(other instanceof Map.Entry)) {
        return false;
      }
      Map.Entry<?, ?> entry = (Map.Entry<?, ?>) other;
      HashMap<K, V> bucket = buckets[bucket(entry.getKey(), buckets.length)];
      return bucket != null && bucket.entrySet().contains(entry);
    }

    @Override
    public Iterator<Map.Entry<K, V>> iterator() {
      return new Iterator<>() {
        private int next = 0;
        private Iterator<Map.Entry<K, V>> entries = Collections.emptyIterator();

        @Override
        public boolean hasNext() {
          while (!entries.hasNext() && next < buckets.length) {
            HashMap<K, V> bucket = buckets[next++];
            if (bucket != null) {
              entries = bucket.entrySet().iterator();
            }
          }
          return entries.hasNext();
        }

        @Override
        public Map.Entry<K, V> next() {
          if (!hasNext()) {
            throw new NoSuchElementException();
          }
          return new AbstractMap.SimpleImmutableEntry<>(entries.next());
        }
      };
    }
  }

  private static <K, V> boolean containsKey(HashMap<K, V>[] buckets, Object key) {
    HashMap<K, V> bucket = buckets[bucket(key, buckets.length)];
    return bucket != null && bucket.containsKey(key);
  }

  private static <K, V> V get(HashMap<K, V>[] buckets, Object key) {
    HashMap<K, V> bucket = buckets[bucket(key, buckets.length)];
    return bucket != null ? bucket.get(key) : null;
  }

  private static <K, V> V getOrDefault(HashMap<K, V>[] buckets, Object key, V defaultValue) {
    HashMap<K, V> bucket = buckets[bucket(key, buckets.length)];
    return bucket != null ? bucket.getOrDefault(key, defaultValue) : defaultValue;
  }

  private static <K, V> void forEach(
      HashMap<K, V>[] buckets, BiConsumer<? super K, ? super V> action) {
    for (HashMap<K, V> bucket : buckets) {
      if (bucket != null) {
        bucket.forEach(action);
      }
    }
  }

  /** An empty array of {@code count} buckets: the catalog's maps share one, which none changes. */
  @SuppressWarnings("unchecked")
  private static <K, V> HashMap<K, V>[] emptyBuckets(int count) {
    return count == BUCKETS
        ? (HashMap<K, V>[]) NO_BUCKETS
        : (HashMap<K, V>[]) new HashMap<?, ?>[count];
  }

  /** The power of two at or above {@code n}, and at least 2 (a bucket's index is a shift). */
  private static int powerOfTwo(int n) {
    return Math.max(2, Integer.highestOneBit(Math.max(2, n) - 1) << 1);
  }

  @SuppressWarnings("unchecked")
  private static <K, V> HashMap<K, V>[] newBuckets(int count) {
    return (HashMap<K, V>[]) new HashMap<?, ?>[count];
  }
}
