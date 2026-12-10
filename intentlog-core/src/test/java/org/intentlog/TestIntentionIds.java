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

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * {@link IntentionIds}: a fold's ids extend its replica's in place, so a fold costs the ids it
 * adds, not a copy of every id the replica's view holds.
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
  void aFoldsIdsExtendTheReplicasInPlace() {
    IntentionIds held = ids(id(1), id(2));
    IntentionIds folded = held.plus(ids(id(3)));
    IntentionIds again = folded.plus(ids(id(4), id(5)));

    assertThat(folded.sameLineage(held)).isTrue();
    assertThat(again.sameLineage(held)).isTrue();
    assertThat(held.size()).isEqualTo(2);
    assertThat(held.contains(id(3))).as("the ids past a replica's are not its").isFalse();
    assertThat(again.size()).isEqualTo(5);
    assertThat(again).isEqualTo(ids(id(1), id(2), id(3), id(4), id(5)));
    assertThat(folded).isEqualTo(ids(id(1), id(2), id(3)));
  }

  @Test
  void idsAnotherFoldExtendedAreCopied() {
    IntentionIds held = ids(id(1));
    IntentionIds first = held.plus(ids(id(2)));
    IntentionIds second = held.plus(ids(id(3)));

    assertThat(first).isEqualTo(ids(id(1), id(2)));
    assertThat(second).isEqualTo(ids(id(1), id(3)));
    assertThat(second.sameLineage(held)).isFalse();
    assertThat(first.contains(id(3))).isFalse();
    assertThat(second.contains(id(2))).isFalse();
    assertThat(second.plus(ids(id(4))).sameLineage(second)).isTrue();
  }

  @Test
  void aBuilderThatAddsAfterBuildingLeavesWhatItBuiltAlone() {
    IntentionIds.Builder builder = new IntentionIds.Builder();
    builder.add(id(1));
    IntentionIds built = builder.build();
    IntentionIds extended = built.plus(ids(id(2)));
    builder.add(id(3));
    assertThat(extended).isEqualTo(ids(id(1), id(2)));
    assertThat(builder.build()).isEqualTo(ids(id(1), id(3)));
  }

  @Test
  void aSearchFromAnIdLooksOnlyAtTheIdsFromIt() {
    IntentionIds held = ids(id(1), id(2), id(3)).plus(ids(id(4), id(5)));
    assertThat(held.containsFrom(id(1), 3)).as("before the first looked at").isFalse();
    assertThat(held.containsFrom(id(3), 3)).as("before the first looked at").isFalse();
    assertThat(held.containsFrom(id(4), 3)).isTrue();
    assertThat(held.containsFrom(id(5), 3)).isTrue();
    assertThat(held.containsFrom(id(5), 5)).as("from past the last: none").isFalse();
    assertThat(held.containsFrom(id(1), 0)).isTrue();
    assertThat(held.containsFrom(id(6), 0)).isFalse();
    assertThat(IntentionIds.EMPTY.containsFrom(id(1), 0)).isFalse();
  }

  @Test
  void manyFoldsKeepEveryId() {
    IntentionIds ids = IntentionIds.EMPTY;
    List<UUID> all = new ArrayList<>();
    for (int i = 0; i < 2_000; i++) {
      all.add(id(i));
      ids = ids.plus(ids(id(i)));
    }
    assertThat(ids.size()).isEqualTo(all.size());
    assertThat(ids).isEqualTo(ids(all.toArray(UUID[]::new)));
    assertThat(ids.contains(id(1_999))).isTrue();
    assertThat(ids.contains(id(2_000))).isFalse();
  }
}
