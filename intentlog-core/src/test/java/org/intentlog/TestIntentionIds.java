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

import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * {@link IntentionIds}: a fold's ids are those of the records it read, placed after its replica's,
 * which it does not keep: a fold costs the ids it adds, and a replica that only ever folds holds
 * one read's ids however long it runs.
 */
class TestIntentionIds {

  private static IntentionIds ids(UUID... ids) {
    IntentionIds.Builder builder = new IntentionIds.Builder();
    for (UUID id : ids) {
      builder.add(id);
    }
    return builder.build();
  }

  private static UUID id(int n) {
    return new UUID(n, -n);
  }

  @Test
  void aFoldsIdsFollowItsReplicasAndHoldOnlyItsOwn() {
    IntentionIds held = ids(id(1), id(2));
    IntentionIds folded = held.plus(ids(id(3)));
    IntentionIds again = folded.plus(ids(id(4), id(5)));

    assertThat(held.size()).isEqualTo(2);
    assertThat(folded.start()).isEqualTo(2);
    assertThat(folded.size()).isEqualTo(3);
    assertThat(again.start()).isEqualTo(3);
    assertThat(again.size()).isEqualTo(5);
    assertThat(again.held()).isEqualTo(2);
    assertThat(again.covers(3)).isTrue();
    assertThat(again.covers(2)).as("an earlier fold's ids are not kept").isFalse();
    assertThat(again.containsFrom(id(4), 3)).isTrue();
    assertThat(again.containsFrom(id(5), 4)).isTrue();
    assertThat(again.containsFrom(id(4), 4)).isFalse();
    assertThat(held.containsFrom(id(3), 0)).as("the ids past a replica's are not its").isFalse();
    assertThat(again.agrees(ids(id(1), id(2), id(3), id(4), id(5)))).isTrue();
    assertThat(again.agrees(ids(id(1), id(2), id(3), id(4), id(6)))).isFalse();
    assertThat(again.agrees(ids(id(1), id(2), id(3), id(4)))).isFalse();
    assertThat(folded.agrees(ids(id(1), id(2), id(3)))).isTrue();
    assertThatThrownBy(() -> again.containsFrom(id(1), 0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void twoFoldsOfOneReplicaAreApart() {
    IntentionIds held = ids(id(1));
    IntentionIds first = held.plus(ids(id(2)));
    IntentionIds second = held.plus(ids(id(3)));

    assertThat(first.agrees(ids(id(1), id(2)))).isTrue();
    assertThat(second.agrees(ids(id(1), id(3)))).isTrue();
    assertThat(first.containsFrom(id(3), 1)).isFalse();
    assertThat(second.containsFrom(id(2), 1)).isFalse();
  }

  @Test
  void aFoldOfNoIntentionRecordsKeepsItsReplicas() {
    IntentionIds held = ids(id(1), id(2));
    assertThat(held.plus(IntentionIds.EMPTY)).isSameAs(held);
    assertThat(IntentionIds.EMPTY.plus(held).agrees(held)).isTrue();
  }

  @Test
  void aBuilderThatAddsAfterBuildingLeavesWhatItBuiltAlone() {
    IntentionIds.Builder builder = new IntentionIds.Builder();
    builder.add(id(1));
    IntentionIds built = builder.build();
    builder.add(id(3));
    assertThat(built.agrees(ids(id(1)))).isTrue();
    assertThat(builder.build().agrees(ids(id(1), id(3)))).isTrue();
  }

  @Test
  void aSearchFromAnIdLooksOnlyAtTheIdsFromIt() {
    IntentionIds whole = ids(id(1), id(2), id(3), id(4), id(5));
    assertThat(whole.containsFrom(id(1), 3)).as("before the first looked at").isFalse();
    assertThat(whole.containsFrom(id(3), 3)).as("before the first looked at").isFalse();
    assertThat(whole.containsFrom(id(4), 3)).isTrue();
    assertThat(whole.containsFrom(id(5), 3)).isTrue();
    assertThat(whole.containsFrom(id(5), 5)).as("from past the last: none").isFalse();
    assertThat(whole.containsFrom(id(1), 0)).isTrue();
    assertThat(whole.containsFrom(id(6), 0)).isFalse();
    assertThat(IntentionIds.EMPTY.containsFrom(id(1), 0)).isFalse();
  }

  @Test
  void manyFoldsHoldTheLastFoldsIdsAlone() {
    IntentionIds ids = IntentionIds.EMPTY;
    for (int i = 0; i < 2_000; i++) {
      ids = ids.plus(ids(id(i)));
    }
    assertThat(ids.size()).isEqualTo(2_000);
    assertThat(ids.held()).isEqualTo(1);
    assertThat(ids.containsFrom(id(1_999), 1_999)).isTrue();
    assertThat(ids.containsFrom(id(2_000), 1_999)).isFalse();
  }
}
