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
import java.util.List;
import org.apache.iceberg.io.DecodedResidency.Segment;
import org.junit.jupiter.api.Test;

/** {@link DecodedResidency}: the segmented LRU on its own (docs/CLIENT_MEMORY.md, rule 2). */
class TestDecodedResidency {

  @Test
  void aFirstUseEntersProbationAndASecondPromotes() {
    DecodedResidency held = new DecodedResidency(1000);
    assertThat(held.use(1, 100)).isEmpty();
    assertThat(held.segment(1)).isEqualTo(Segment.PROBATION);
    assertThat(held.touch(1, 100)).isEmpty();
    assertThat(held.segment(1)).as("a touch does not promote").isEqualTo(Segment.PROBATION);
    assertThat(held.use(1, 100)).isEmpty();
    assertThat(held.segment(1)).isEqualTo(Segment.PROTECTED);
    assertThat(held.held()).isEqualTo(100);
  }

  @Test
  void overTheBudgetItGivesUpProbationsLeastRecentFirst() {
    DecodedResidency held = new DecodedResidency(300);
    held.use(1, 100);
    held.use(1, 100); // protected
    held.use(2, 100);
    held.use(3, 100);
    held.touch(2, 100); // 3 is now probation's least recent
    assertThat(held.use(4, 100)).containsExactly(3);
    assertThat(held.tables()).containsExactly(2, 4, 1);
    assertThat(held.held()).isEqualTo(300);
  }

  @Test
  void aPassOverEveryTableLeavesProtectedTablesHeld() {
    DecodedResidency held = new DecodedResidency(1000);
    for (int hot = 1; hot <= 3; hot++) {
      held.use(hot, 100);
      held.use(hot, 100);
    }
    List<Integer> given = new ArrayList<>();
    for (int scanned = 100; scanned < 200; scanned++) {
      given.addAll(held.use(scanned, 100));
      given.addAll(held.touch(scanned, 150)); // its history read
    }
    assertThat(given).doesNotContain(1, 2, 3).hasSize(96);
    for (int hot = 1; hot <= 3; hot++) {
      assertThat(held.segment(hot)).isEqualTo(Segment.PROTECTED);
    }
    assertThat(held.held()).isLessThanOrEqualTo(1000);
  }

  @Test
  void protectedTakesAtMostItsShareAndDemotesItsLeastRecent() {
    DecodedResidency held = new DecodedResidency(1000);
    for (int t = 1; t <= 5; t++) {
      held.use(t, 200);
      held.use(t, 200);
    }
    // 5 x 200 > 800: the least recent went back to probation's most recent end
    assertThat(held.segment(1)).isEqualTo(Segment.PROBATION);
    for (int t = 2; t <= 5; t++) {
      assertThat(held.segment(t)).isEqualTo(Segment.PROTECTED);
    }
    assertThat(held.held()).isEqualTo(1000);
    // probation goes first: the demoted table, not a protected one
    assertThat(held.use(6, 200)).containsExactly(1);
  }

  @Test
  void aTableThatGrowsInPlaceIsWeighedAgain() {
    DecodedResidency held = new DecodedResidency(1000);
    held.use(1, 100);
    held.use(2, 100);
    assertThat(held.touch(2, 950)).containsExactly(1);
    assertThat(held.held()).isEqualTo(950);
    assertThat(held.touch(2, 50)).isEmpty();
    assertThat(held.held()).isEqualTo(50);
  }

  @Test
  void aTableOverTheWholeBudgetIsGivenUpAtOnce() {
    DecodedResidency held = new DecodedResidency(1000);
    held.use(1, 100);
    assertThat(held.use(2, 5000)).containsExactly(1, 2);
    assertThat(held.held()).isZero();
    assertThat(held.segment(2)).isNull();
  }

  @Test
  void aBudgetOfZeroKeepsNothingPastEachUse() {
    DecodedResidency held = new DecodedResidency(0);
    assertThat(held.use(1, 1)).containsExactly(1);
    assertThat(held.touch(1, 1)).containsExactly(1);
    assertThat(held.tables()).isEmpty();
  }

  @Test
  void aNegativeBudgetKeepsEverything() {
    DecodedResidency held = new DecodedResidency(-1);
    for (int t = 0; t < 100; t++) {
      assertThat(held.use(t, Long.MAX_VALUE / 1000)).isEmpty();
    }
    assertThat(held.tables()).hasSize(100);
  }

  @Test
  void aForgottenTableIsNoLongerWeighed() {
    DecodedResidency held = new DecodedResidency(1000);
    held.use(1, 400);
    held.use(1, 400);
    held.use(2, 400);
    held.forget(1);
    assertThat(held.held()).isEqualTo(400);
    assertThat(held.segment(1)).isNull();
    assertThat(held.use(3, 600)).isEmpty();
  }
}
