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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@link PersistentMap} against a {@link HashMap}: random additions, replacements and removals
 * over keys whose hashes share bits at every level of the trie, and keys whose hashes are the same
 * in every bit; every map made along the way must still be the one it was.
 */
class TestPersistentMap {

  /** A key with a chosen hash. */
  private static final class Key {
    final int hash;
    final int id;

    Key(int hash, int id) {
      this.hash = hash;
      this.id = id;
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Key && ((Key) other).id == id;
    }

    @Override
    public String toString() {
      return "Key(" + Integer.toHexString(hash) + ", " + id + ")";
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8})
  void readsAsTheMapItWasMadeAs(long seed) {
    Random random = new Random(seed);
    List<Key> keys = new ArrayList<>();
    for (int i = 0; i < 400; i++) {
      int hash;
      switch (random.nextInt(4)) {
        case 0:
          hash = random.nextInt();
          break;
        case 1:
          // Low bits alike: deep tries
          hash = (random.nextInt() << 20) | 0x5A5A5;
          break;
        case 2:
          // Every bit alike: collision nodes
          hash = 0x12345678;
          break;
        default:
          hash = random.nextInt(64);
      }
      keys.add(new Key(hash, i));
    }
    List<PersistentMap<Key, Integer>> versions = new ArrayList<>();
    List<Map<Key, Integer>> expected = new ArrayList<>();
    PersistentMap<Key, Integer> map = PersistentMap.empty();
    Map<Key, Integer> reference = new HashMap<>();
    for (int step = 0; step < 4000; step++) {
      Key key = keys.get(random.nextInt(keys.size()));
      if (random.nextInt(3) == 0) {
        map = map.minus(key);
        reference.remove(key);
      } else {
        int value = random.nextInt(5);
        map = map.plus(key, value);
        reference.put(key, value);
      }
      assertThat(map.size()).isEqualTo(reference.size());
      if (step % 97 == 0) {
        versions.add(map);
        expected.add(new HashMap<>(reference));
      }
    }
    for (int i = 0; i < versions.size(); i++) {
      PersistentMap<Key, Integer> version = versions.get(i);
      Map<Key, Integer> want = expected.get(i);
      assertThat(version).isEqualTo(want);
      assertThat(new HashMap<>(version)).isEqualTo(want);
      for (Key key : keys) {
        assertThat(version.get(key)).isEqualTo(want.get(key));
        assertThat(version.containsKey(key)).isEqualTo(want.containsKey(key));
      }
    }
    for (Key key : keys) {
      map = map.minus(key);
    }
    assertThat(map).isEmpty();
    assertThat(map).isSameAs(PersistentMap.empty());
  }

  /**
   * {@link PersistentMap#diff} tells exactly the keys two maps map otherwise (to another object, or
   * only one of them at all), once each: between versions one change apart, which share all but a
   * path, between versions far apart, and between maps built apart, which share nothing.
   */
  @ParameterizedTest
  @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8})
  void aDiffTellsEveryKeyMappedOtherwise(long seed) {
    Random random = new Random(seed);
    List<Key> keys = new ArrayList<>();
    for (int i = 0; i < 300; i++) {
      int hash;
      switch (random.nextInt(4)) {
        case 0:
          hash = random.nextInt();
          break;
        case 1:
          hash = (random.nextInt() << 20) | 0x5A5A5;
          break;
        case 2:
          hash = 0x12345678;
          break;
        default:
          hash = random.nextInt(64);
      }
      keys.add(new Key(hash, i));
    }
    List<PersistentMap<Key, Object>> versions = new ArrayList<>();
    PersistentMap<Key, Object> map = PersistentMap.empty();
    versions.add(map);
    for (int step = 0; step < 1500; step++) {
      Key key = keys.get(random.nextInt(keys.size()));
      int change = random.nextInt(4);
      if (change == 0) {
        map = map.minus(key);
      } else if (change == 1 && map.get(key) != null) {
        map = map.plus(key, map.get(key)); // the same object: no change
      } else {
        map = map.plus(key, new Object());
      }
      versions.add(map);
    }
    // the same entries, built apart: no node shared
    PersistentMap<Key, Object> apart = PersistentMap.empty();
    for (Map.Entry<Key, Object> entry : new HashMap<>(map).entrySet()) {
      apart = apart.plus(entry.getKey(), entry.getValue());
    }
    versions.add(apart);
    for (int i = 0; i < 400; i++) {
      int at = random.nextInt(versions.size());
      PersistentMap<Key, Object> before = versions.get(at);
      PersistentMap<Key, Object> after = random.nextBoolean()
          ? versions.get(Math.min(versions.size() - 1, at + 1))
          : versions.get(random.nextInt(versions.size()));
      Map<Key, Object[]> want = new HashMap<>();
      for (Key key : keys) {
        Object was = before.get(key);
        Object now = after.get(key);
        if (was != now) {
          want.put(key, new Object[] {was, now});
        }
      }
      Map<Key, Object[]> told = new HashMap<>();
      PersistentMap.diff(before, after, (key, was, now) ->
          assertThat(told.put(key, new Object[] {was, now})).as("told once: %s", key).isNull());
      assertThat(told.keySet()).isEqualTo(want.keySet());
      told.forEach((key, pair) -> {
        assertThat(pair[0]).isSameAs(want.get(key)[0]);
        assertThat(pair[1]).isSameAs(want.get(key)[1]);
      });
    }
  }
}
