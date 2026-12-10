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
import java.util.Arrays;
import java.util.List;
import java.util.SortedMap;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/**
 * {@link SnapshotPages.SealedBlockMap}: which sealed block holds a snapshot, by an index of the
 * live ids rather than a scan of every block, and the same answer as the scan however the blocks
 * change (a seal adds a block, an expiry or a snapshot brought back takes live ids out, a block
 * whose last live id goes is dropped).
 */
class TestSealedBlockIndex {

  private static final byte[] DIGEST = new byte[SnapshotPages.DIGEST_BYTES];

  private static SnapshotPages.SealedBlock block(long number, long... liveIds) {
    long[] ids = liveIds.clone();
    Arrays.sort(ids);
    return new SnapshotPages.SealedBlock(
        number, 1, DIGEST, DIGEST, Math.max(ids.length, 1), ids, null);
  }

  private static SortedMap<Long, SnapshotPages.SealedBlock> with(
      SortedMap<Long, SnapshotPages.SealedBlock> blocks, SnapshotPages.SealedBlock block) {
    SortedMap<Long, SnapshotPages.SealedBlock> next =
        SnapshotPages.SealedBlockMap.with(blocks, block);
    return next != null ? next : java.util.Collections.emptySortedMap();
  }

  @Test
  void aSnapshotsBlockIsFoundByItsId() {
    SortedMap<Long, SnapshotPages.SealedBlock> blocks = java.util.Collections.emptySortedMap();
    blocks = with(blocks, block(3, 30, -7, 31));
    blocks = with(blocks, block(1, 10, 11, Long.MIN_VALUE));
    blocks = with(blocks, block(2, 20, Long.MAX_VALUE));
    assertThat(blocks).isInstanceOf(SnapshotPages.SealedBlockMap.class);
    assertThat(blocks.keySet()).containsExactly(1L, 2L, 3L);
    assertThat(CatalogState.blockOf(blocks, 31).block).isEqualTo(3);
    assertThat(CatalogState.blockOf(blocks, -7).block).isEqualTo(3);
    assertThat(CatalogState.blockOf(blocks, Long.MIN_VALUE).block).isEqualTo(1);
    assertThat(CatalogState.blockOf(blocks, Long.MAX_VALUE).block).isEqualTo(2);
    assertThat(CatalogState.blockOf(blocks, 12)).isNull();
  }

  @Test
  void anIdTakenOutOfItsBlockIsNotFoundThroughTheIndexItLeaves() {
    SortedMap<Long, SnapshotPages.SealedBlock> blocks = java.util.Collections.emptySortedMap();
    blocks = with(blocks, block(1, 10, 11));
    blocks = with(blocks, block(2, 20, 21));
    assertThat(CatalogState.blockOf(blocks, 21).block).isEqualTo(2); // the index is made
    SortedMap<Long, SnapshotPages.SealedBlock> expired = with(blocks, blocks.get(2L).without(21));
    SortedMap<Long, SnapshotPages.SealedBlock> dropped =
        with(with(expired, expired.get(1L).without(10)), expired.get(1L).without(10).without(11));
    assertThat(CatalogState.blockOf(expired, 21)).isNull();
    assertThat(CatalogState.blockOf(expired, 20).block).isEqualTo(2);
    assertThat(dropped.keySet()).containsExactly(2L);
    assertThat(CatalogState.blockOf(dropped, 10)).isNull();
    assertThat(CatalogState.blockOf(dropped, 11)).isNull();
    assertThat(CatalogState.blockOf(dropped, 20).block).isEqualTo(2);
    assertThat(CatalogState.blockOf(blocks, 21).block).as("the map before is as it was")
        .isEqualTo(2);
    assertThat(((SnapshotPages.SealedBlockMap) dropped)
        .sharesIndex((SnapshotPages.SealedBlockMap) blocks))
        .as("taking ids out keeps the index").isTrue();
    SortedMap<Long, SnapshotPages.SealedBlock> sealed = with(dropped, block(3, 30));
    assertThat(CatalogState.blockOf(sealed, 30).block).isEqualTo(3);
    assertThat(((SnapshotPages.SealedBlockMap) sealed)
        .sharesIndex((SnapshotPages.SealedBlockMap) blocks))
        .as("a seal makes one of its own").isFalse();
  }

  /** Random seals, expiries and blocks dropped: the index answers as a scan of the blocks does. */
  @Test
  void theIndexAnswersAsAScanOfTheBlocks() {
    SplittableRandom random = new SplittableRandom(42);
    for (int run = 0; run < 50; run++) {
      SortedMap<Long, SnapshotPages.SealedBlock> blocks = java.util.Collections.emptySortedMap();
      List<Long> asked = new ArrayList<>();
      long next = 0;
      for (int step = 0; step < 200; step++) {
        int op = random.nextInt(10);
        if (op < 3 || blocks.isEmpty()) {
          long[] ids = new long[1 + random.nextInt(8)];
          for (int i = 0; i < ids.length; i++) {
            ids[i] = random.nextLong(-1_000, 1_000); // sometimes in two blocks at once
            asked.add(ids[i]);
          }
          blocks = with(blocks, block(next++, ids));
        } else if (op < 8) {
          SnapshotPages.SealedBlock some = pick(blocks, random);
          long id = some.liveIds[random.nextInt(some.liveIds.length)];
          blocks = with(blocks, some.without(id));
        } else {
          SnapshotPages.SealedBlock some = pick(blocks, random);
          blocks = with(blocks, block(some.block));
        }
        for (int q = 0; q < 8; q++) {
          long id = asked.isEmpty() || random.nextBoolean()
              ? random.nextLong(-1_000, 1_000) : asked.get(random.nextInt(asked.size()));
          assertThat(CatalogState.blockOf(blocks, id))
              .as("run %d step %d id %d", run, step, id)
              .isSameAs(SnapshotPages.SealedBlockMap.scan(blocks, id));
        }
      }
    }
  }

  private static SnapshotPages.SealedBlock pick(
      SortedMap<Long, SnapshotPages.SealedBlock> blocks, SplittableRandom random) {
    List<SnapshotPages.SealedBlock> all = new ArrayList<>(blocks.values());
    return all.get(random.nextInt(all.size()));
  }
}
