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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * {@link GrowingList}: what lets a fold onto a replica cost the records a read found, not every
 * record the replica's view holds. A view a log extended from another shares its records, so the
 * fold knows the view continues the replica's without comparing them.
 */
class TestGrowingList {

  @Test
  void extendingTheNewestListSharesItsItemsAndLeavesItAsItWas() {
    GrowingList<String> base = GrowingList.of(List.of("a", "b"));
    GrowingList<String> longer = base.plus(List.of("c"));
    GrowingList<String> longest = longer.plus(List.of("d", "e"));

    assertThat(base).containsExactly("a", "b");
    assertThat(longer).containsExactly("a", "b", "c");
    assertThat(longest).containsExactly("a", "b", "c", "d", "e");
    assertThat(GrowingList.continues(longer, base)).isTrue();
    assertThat(GrowingList.continues(longest, base)).isTrue();
    assertThat(GrowingList.continues(longest, longer)).isTrue();
    assertThat(GrowingList.continues(base, longer)).as("a prefix continues no longer list").isFalse();
    assertThat(GrowingList.continues(base, base)).isTrue();
  }

  @Test
  void manyExtensionsGrowTheArrayAndKeepEveryItem() {
    GrowingList<Integer> list = GrowingList.of(List.of());
    List<GrowingList<Integer>> each = new ArrayList<>();
    for (int i = 0; i < 1_000; i++) {
      list = list.plus(List.of(i));
      each.add(list);
    }
    for (int i = 0; i < each.size(); i++) {
      assertThat(each.get(i)).hasSize(i + 1).containsExactlyElementsOf(range(i + 1));
      assertThat(GrowingList.continues(list, each.get(i))).isTrue();
    }
  }

  @Test
  void extendingAListAnotherExtendedCopiesIt() {
    GrowingList<String> base = GrowingList.of(List.of("a"));
    GrowingList<String> first = base.plus(List.of("b"));
    GrowingList<String> second = base.plus(List.of("c", "d"));

    assertThat(first).containsExactly("a", "b");
    assertThat(second).containsExactly("a", "c", "d");
    assertThat(base).containsExactly("a");
    assertThat(GrowingList.continues(first, base)).isTrue();
    assertThat(GrowingList.continues(second, base))
        .as("a copy is a lineage of its own: false says nothing").isFalse();
    assertThat(second.get(0)).isSameAs(base.get(0));
    // each lineage extends in place from its newest list
    assertThat(GrowingList.continues(first.plus(List.of("e")), first)).isTrue();
    assertThat(GrowingList.continues(second.plus(List.of("f")), second)).isTrue();
  }

  @Test
  void equalListsOfOtherLineagesAreNotKnownToContinueEachOther() {
    GrowingList<String> a = GrowingList.of(List.of("x", "y"));
    GrowingList<String> b = GrowingList.of(List.of("x", "y"));
    assertThat(a).isEqualTo(b);
    assertThat(GrowingList.continues(a, b)).isFalse();
    assertThat(GrowingList.continues(a, List.of("x", "y"))).isFalse();
    assertThat(GrowingList.continues(List.of("x", "y"), a)).isFalse();
  }

  @Test
  void extendingAnotherListCopiesItIntoALineage() {
    List<String> plain = new ArrayList<>(List.of("a", "b"));
    GrowingList<String> grown = GrowingList.extend(plain, List.of("c"));
    plain.set(0, "z");
    assertThat(grown).containsExactly("a", "b", "c");
    assertThat(GrowingList.continues(GrowingList.extend(grown, List.of("d")), grown)).isTrue();
    assertThat(GrowingList.extend(grown, List.of())).isSameAs(grown);
  }

  @Test
  void aListIsReadOnlyAndHoldsNoNulls() {
    GrowingList<String> list = GrowingList.of(List.of("a"));
    assertThatThrownBy(() -> list.add("b")).isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> list.set(0, "b")).isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> list.get(1)).isInstanceOf(IndexOutOfBoundsException.class);
    assertThatThrownBy(() -> list.plus(Arrays.asList("b", null)))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> GrowingList.of(Arrays.asList((String) null)))
        .isInstanceOf(NullPointerException.class);
    assertThat(list).containsExactly("a");
  }

  /**
   * Threads extending one list at once: one extends it in place, the others copy it, and every
   * list holds the base's items and its own, whatever the others wrote.
   */
  @Test
  void listsExtendedAtOnceEachHoldTheirOwnItems() throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(8);
    try {
      for (int round = 0; round < 200; round++) {
        GrowingList<Integer> base = GrowingList.of(range(10));
        List<Future<GrowingList<Integer>>> grown = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
          int from = 100 * (t + 1);
          grown.add(pool.submit(() -> {
            GrowingList<Integer> list = base;
            for (int i = 0; i < 20; i++) {
              list = list.plus(List.of(from + i));
            }
            return list;
          }));
        }
        int inPlace = 0;
        for (int t = 0; t < 8; t++) {
          GrowingList<Integer> list = grown.get(t).get();
          assertThat(list).hasSize(30);
          assertThat(list.subList(0, 10)).containsExactlyElementsOf(range(10));
          int from = 100 * (t + 1);
          assertThat(list.subList(10, 30))
              .containsExactlyElementsOf(IntStream.range(0, 20).map(i -> from + i).boxed().toList());
          inPlace += GrowingList.continues(list, base) ? 1 : 0;
        }
        assertThat(inPlace).as("lists that extended the base in place").isEqualTo(1);
        assertThat(base).containsExactlyElementsOf(range(10));
      }
    } finally {
      pool.shutdownNow();
    }
  }

  private static List<Integer> range(int n) {
    return IntStream.range(0, n).boxed().toList();
  }
}
