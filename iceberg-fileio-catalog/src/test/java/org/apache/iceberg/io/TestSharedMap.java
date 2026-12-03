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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

/**
 * {@link SharedMap}: a builder's map is the map its changes make, a map built never changes, and a
 * builder that continues a built map copies only the buckets it changes (errata D25: a fold onto a
 * replica of a large catalog cost a copy of every table-keyed map its records changed).
 */
class TestSharedMap {

  /** A built map and the map it must stay. */
  private record Kept(Map<Integer, String> built, Map<Integer, String> expected) {}

  /**
   * Builders that change, build, and continue built maps, against a HashMap: each builder's map
   * is the HashMap's after every change, and every map built stays what it was when built.
   */
  @Property(tries = 300)
  void aBuilderIsTheMapItsChangesMakeAndABuiltMapNeverChanges(@ForAll long seed) {
    Random random = new Random(seed);
    // Keys from a small range or a large one: buckets of one entry, or of many
    int keys = random.nextBoolean() ? 50 : 20_000;
    // The catalog's buckets (256, 32 entries each at most), or few that grow often
    int[][] settings = {{SharedMap.BUCKETS, SharedMap.BUCKET_TARGET}, {256, 32}, {2, 1}, {4, 2}};
    int[] setting = settings[random.nextInt(settings.length)];
    SharedMap<Integer, String> map = new SharedMap<>(setting[0], setting[1]);
    Map<Integer, String> model = new HashMap<>();
    List<Kept> kept = new ArrayList<>();
    for (int step = 0; step < 400; step++) {
      int op = random.nextInt(100);
      Integer key = random.nextInt(keys);
      if (op < 50) {
        String value = "v" + random.nextInt(4);
        assertThat(map.put(key, value)).isEqualTo(model.put(key, value));
      } else if (op < 70) {
        assertThat(map.remove(key)).isEqualTo(model.remove(key));
      } else if (op < 75) {
        Map<Integer, String> more = new HashMap<>();
        // more than a map's buckets, into an empty map, fills it whole
        for (int i = random.nextInt(random.nextBoolean() ? 200 : 700); i > 0; i--) {
          more.put(random.nextInt(keys), "p" + random.nextInt(4));
        }
        map.putAll(more);
        model.putAll(more);
      } else if (op < 77) {
        map.clear();
        model.clear();
      } else if (op < 79) {
        // a size hint, which changes no entry, as a checkpoint's decode gives one
        map.expect(random.nextBoolean() ? random.nextInt(100) : random.nextInt(50_000));
      } else if (op < 90) {
        kept.add(new Kept(map.built(), new HashMap<>(model)));
      } else {
        // continue a map built earlier, as a builder continues a state
        Kept from = kept.isEmpty() ? new Kept(map.built(), new HashMap<>(model))
            : kept.get(random.nextInt(kept.size()));
        map = new SharedMap<>(setting[0], setting[1]);
        map.share(from.built());
        model = new HashMap<>(from.expected());
      }
      assertThat(map.size()).isEqualTo(model.size());
      assertThat(map.get(key)).isEqualTo(model.get(key));
      assertThat(map.containsKey(key)).isEqualTo(model.containsKey(key));
    }
    assertThat(map).isEqualTo(model);
    assertThat(map.entrySet()).isEqualTo(model.entrySet());
    assertThat(map.keySet()).isEqualTo(model.keySet());
    Map<Integer, String> each = new HashMap<>();
    map.forEach(each::put);
    assertThat(each).isEqualTo(model);
    assertThat(map.built()).isEqualTo(model).hasSameHashCodeAs(model);
    for (Kept k : kept) {
      assertThat(k.built()).isEqualTo(k.expected());
      assertThat(k.built().size()).isEqualTo(k.expected().size());
    }
  }

  @Test
  void aBuilderThatChangesOneKeyOfALargeMapSharesTheOtherBuckets() {
    SharedMap<Integer, String> map = new SharedMap<>();
    for (int id = 0; id < 100_000; id++) {
      map.put(id, "t" + id);
    }
    Map<Integer, String> state = map.built();

    SharedMap<Integer, String> fold = new SharedMap<>();
    fold.share(state);
    int buckets = fold.bucketCount();
    assertThat(buckets).isEqualTo(SharedMap.bucketsFor(100_000));
    // the buckets that hold an entry, all of them the state's
    int filled = map.bucketsSharedWith(state);
    assertThat(fold.bucketsSharedWith(state)).isEqualTo(filled);
    fold.put(17, "changed");
    fold.remove(99_999);
    int changed = SharedMap.bucket(17, buckets) == SharedMap.bucket(99_999, buckets) ? 1 : 2;
    assertThat(fold.bucketsSharedWith(state)).isEqualTo(filled - changed);
    assertThat(state.get(17)).isEqualTo("t17");
    assertThat(state).containsKey(99_999).hasSize(100_000);
    Map<Integer, String> next = fold.built();
    assertThat(next.get(17)).isEqualTo("changed");
    assertThat(next).doesNotContainKey(99_999).hasSize(99_999);

    // a change after building copies the bucket again: what was built stays as built
    fold.put(17, "again");
    assertThat(next.get(17)).isEqualTo("changed");
  }

  @Test
  void aMapFilledWholeIsTheMapItWasFilledWith() {
    Map<Integer, String> all = new HashMap<>();
    for (int id = 0; id < 10_000; id++) {
      all.put(id, "t" + id);
    }
    SharedMap<Integer, String> map = new SharedMap<>();
    map.putAll(all);
    assertThat(map).isEqualTo(all).hasSize(10_000);
    Map<Integer, String> state = map.built();
    map.put(3, "changed");
    map.remove(4);
    assertThat(state).isEqualTo(all);
    SharedMap<Integer, String> next = new SharedMap<>();
    next.share(map.built());
    assertThat(next.get(3)).isEqualTo("changed");
    assertThat(next).doesNotContainKey(4).hasSize(9_999);
  }

  /**
   * An empty map told to expect its entries makes as many buckets as hold them at its target, and
   * past what buckets of HashMap's default size hold makes each bucket at its share of them (so
   * that a checkpoint's decode grows nothing), until it is built: a builder that continues it
   * makes them at the default size again. With the catalog's settings, 256 buckets of at most 32.
   */
  @Test
  void anExpectationSizesTheBucketsAnEmptyMapMakesUntilItIsBuilt() {
    SharedMap<Integer, String> map = new SharedMap<>(256, 32);
    map.expect(256 * SharedMap.BUCKET_ENTRIES);
    assertThat(map.bucketCount()).isEqualTo(256);
    assertThat(map.bucketCapacity()).as("what buckets of the default size hold").isZero();
    map.expect(100_000);
    // 100,000 / 32 rounded up to a power of two, each bucket at 100,000 / 4,096 / 0.75
    assertThat(map.bucketCount()).isEqualTo(4_096);
    assertThat(map.bucketCapacity()).isEqualTo(33);
    for (int id = 0; id < 100_000; id++) {
      map.put(id, "t" + id);
    }
    assertThat(map.bucketCount()).as("filled without growing").isEqualTo(4_096);
    assertThat(map.bucketCapacity()).as("while it fills").isEqualTo(33);
    Map<Integer, String> state = map.built();
    assertThat(map.bucketCapacity()).as("once built").isZero();
    assertThat(state).hasSize(100_000).containsEntry(99_999, "t99999");

    SharedMap<Integer, String> filled = new SharedMap<>(256, 32);
    filled.put(1, "a");
    filled.expect(100_000);
    assertThat(filled.bucketCount()).as("a map that is not empty").isEqualTo(256);
    assertThat(filled.bucketCapacity()).isZero();
    SharedMap<Integer, String> cleared = new SharedMap<>(256, 32);
    cleared.expect(100_000);
    cleared.clear();
    assertThat(cleared.bucketCount()).as("cleared").isEqualTo(256);
    assertThat(cleared.bucketCapacity()).isZero();
  }

  /**
   * A map that grows past {@link SharedMap#BUCKET_TARGET} entries a bucket on average doubles its
   * buckets, so that a change copies a bucket of about that many entries however large it grows:
   * what it built before stays as built, and a builder continuing it shares all but what it
   * changes.
   */
  @Test
  void aMapThatGrowsDoublesItsBucketsAndKeepsWhatItBuilt() {
    SharedMap<Integer, String> map = new SharedMap<>();
    Map<Integer, String> model = new HashMap<>();
    int entries = SharedMap.BUCKETS * SharedMap.BUCKET_TARGET * 4 + 1;
    int half = entries / 2;
    Map<Integer, String> early = null;
    Map<Integer, String> earlyModel = null;
    for (int id = 0; id < entries; id++) {
      map.put(id, "t" + id);
      model.put(id, "t" + id);
      if (id == half) {
        early = map.built();
        earlyModel = new HashMap<>(model);
      }
    }
    assertThat(map.bucketCount()).isEqualTo(SharedMap.bucketsFor(entries))
        .isEqualTo(SharedMap.BUCKETS * 8);
    assertThat(map).isEqualTo(model);
    assertThat(early).isEqualTo(earlyModel);
    Map<Integer, String> state = map.built();
    assertThat(state).isEqualTo(model);

    SharedMap<Integer, String> fold = new SharedMap<>();
    fold.share(state);
    int buckets = map.bucketsSharedWith(state);
    fold.put(17, "changed");
    assertThat(fold.bucketsSharedWith(state)).isEqualTo(buckets - 1);
    assertThat(state.get(17)).isEqualTo("t17");
    assertThat(fold.get(17)).isEqualTo("changed");
  }

  @Test
  void consecutiveIdsSpreadOverTheBuckets() {
    int[] counts = new int[256];
    for (int id = 0; id < 100_000; id++) {
      counts[SharedMap.bucket(id, 256)]++;
    }
    int mean = 100_000 / 256;
    for (int count : counts) {
      assertThat(count).isBetween(mean - mean / 10, mean + mean / 10);
    }
  }

  @Test
  void aMapAndItsViewsAreReadOnly() {
    SharedMap<Integer, String> map = new SharedMap<>();
    map.put(1, "a");
    Map<Integer, String> built = map.built();
    assertThatThrownBy(() -> built.put(2, "b")).isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> built.entrySet().iterator().next().setValue("c"))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> map.entrySet().iterator().next().setValue("c"))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> map.keySet().remove(1))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> map.values().clear())
        .isInstanceOf(UnsupportedOperationException.class);
    assertThat(built).containsExactly(Map.entry(1, "a"));
    assertThat(map).containsExactly(Map.entry(1, "a"));
  }

  @Test
  void onlyABuiltMapIsShared() {
    SharedMap<Integer, String> map = new SharedMap<>();
    assertThatThrownBy(() -> map.share(new HashMap<>()))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
