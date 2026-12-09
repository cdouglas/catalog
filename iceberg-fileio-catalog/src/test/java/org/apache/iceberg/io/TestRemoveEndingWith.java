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
import java.util.stream.IntStream;
import org.apache.iceberg.io.InlineDeltaCodec.AddSnapshotUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.RemoveManifestUpdate;
import org.junit.jupiter.api.Test;

/**
 * A record's manifest removals in one pass remove what a scan per removed manifest removed, and
 * find the same first removal a list lacks; replay applies a merge of a long list in time linear
 * in it (errata D55 (removals scanned per manifest)).
 */
class TestRemoveEndingWith {
  private static final String PREFIX = "s3://bucket/db/tbl/metadata/";

  @Test
  void removesWhatAScanPerSuffixRemoves() {
    Random random = new Random(42);
    for (int run = 0; run < 2_000; run++) {
      List<String> refs = new ArrayList<>();
      int n = random.nextInt(60);
      for (int i = 0; i < n; i++) {
        refs.add(PREFIX + (random.nextBoolean() ? "x/" : "") + "m-" + random.nextInt(40) + ".avro");
      }
      List<String> suffixes = new ArrayList<>();
      int r = random.nextInt(8);
      for (int i = 0; i < r; i++) {
        switch (random.nextInt(4)) {
          case 0:
            suffixes.add(refs.isEmpty() ? "" : refs.get(random.nextInt(refs.size())));
            break;
          case 1:
            suffixes.add("m-" + random.nextInt(40) + ".avro");
            break;
          case 2:
            suffixes.add("x/m-" + random.nextInt(40) + ".avro");
            break;
          default:
            suffixes.add(random.nextInt(10) == 0 ? "" : "nowhere-" + random.nextInt(3));
        }
      }
      List<String> expected = new ArrayList<>(refs);
      for (String suffix : suffixes) {
        expected.removeIf(p -> p.endsWith(suffix));
      }
      List<String> actual = new ArrayList<>(refs);
      ManifestSuffixes.removeEndingWith(actual, suffixes);
      assertThat(actual).as("refs %s less %s", refs, suffixes).isEqualTo(expected);
      String unmatched = null;
      for (String suffix : suffixes) {
        if (refs.stream().noneMatch(p -> p.endsWith(suffix))) {
          unmatched = suffix;
          break;
        }
      }
      assertThat(ManifestSuffixes.firstEndingNone(suffixes, refs))
          .as("the first of %s ending none of %s", suffixes, refs)
          .isEqualTo(unmatched);
    }
  }

  /**
   * A snapshot dropping all 30,000 manifests of its parent's list, as a merge of a long list does,
   * replays in well under the bound: a copy and a scan of the list per removed manifest, in the
   * apply and again in {@code finish}, took 11.7 s here (O(L x R)); one pass takes about 0.1 s.
   */
  @Test
  void aMergeOfALongListReplaysInTimeLinearInIt() {
    int length = 30_000;
    long parent = 11L;
    long child = 22L;
    List<String> parentList = new ArrayList<>(length);
    for (int i = 0; i < length; i++) {
      parentList.add(PREFIX + "m-" + i + ".avro");
    }
    CatalogState.Builder builder = CatalogState.builder();
    builder.setSnapshotManifests(1, parent, parentList);
    Map<String, String> summary = new HashMap<>();
    summary.put("operation", "replace");
    AddSnapshotUpdate add = new AddSnapshotUpdate(
        child, "", summary, false, List.of(), 0L, null, null, parent, null, null, null);
    RemoveManifestUpdate remove =
        new RemoveManifestUpdate(child, IntStream.range(0, length).toArray());
    InlineDeltaCodec.DecodedDelta delta = new InlineDeltaCodec.DecodedDelta(
        List.of(add, remove), TestInlineDelta.TEST_TS, null, null);

    long start = System.nanoTime();
    InlineDeltaCodec.NewSnapshotManifests lists =
        new InlineDeltaCodec.NewSnapshotManifests(builder, 1, delta);
    lists.add(child, parent);
    lists.removeManifest(null, remove);
    lists.finish();
    long millis = (System.nanoTime() - start) / 1_000_000;

    assertThat(builder.snapshotManifestPaths(1, child)).isEmpty();
    assertThat(builder.snapshotManifestPaths(1, parent)).hasSize(length);
    assertThat(millis).as("ms to replay the removal of %d manifests", length).isLessThan(2_000);
  }
}
