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

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import net.jqwik.api.statistics.Statistics;

/**
 * The paths a fuzz run's catalogs took with manifests' content (docs/INLINE_MANIFESTS.md), as
 * jqwik statistics: one label per path, whether the run reached it. Collected for runs in which
 * some writer inlines manifests, so each label's share is of those runs.
 */
final class InlineManifestReach {
  private InlineManifestReach() {}

  /** Every path, in the order a manifest meets them. */
  static final List<String> PATHS = List.of(
      InlineManifests.Counts.INLINED,
      InlineManifests.Counts.WRITTEN_THROUGH,
      InlineManifests.Counts.SHED,
      InlineManifests.Counts.SHED_RECORD,
      InlineManifests.Counts.EXPORTED_POINTER,
      InlineManifests.Counts.EXPORTED_LIST_FILE,
      InlineManifests.Counts.EXPORTED_SCHEMA,
      InlineManifests.Counts.EXPORTED_BUDGET,
      InlineManifests.Counts.SERVED_BUFFER,
      InlineManifests.Counts.SERVED_ENTRY,
      InlineManifests.Counts.SERVED_POOL,
      InlineManifests.Counts.SERVED_PAGE,
      InlineManifests.Counts.SERVED_DROPPED);

  /** The label of {@code path}'s statistic. */
  static String label(String path) {
    return "manifests " + path;
  }

  /**
   * The fewest runs a floor is judged from: a smoke run's few tries (or a shard of few) may all
   * miss a path. A floor of f percent waits for 300 / f runs, where it asks for 3 of them: set at a
   * third of a path's rate, its chance of failing a run that reaches the path as often as it did
   * is under 1%.
   */
  static final int FLOOR_RUNS = 100;

  /** Collects, for each path, whether any of {@code catalogs} took it. */
  static Map<String, Long> collect(List<LogCatalog> catalogs) {
    return collect(catalogs, Map.of());
  }

  /**
   * Collects, for each path, whether any of {@code catalogs} took it; and fails the property if,
   * from {@link #FLOOR_RUNS} runs on (more for a low floor), fewer than {@code floors} percent of
   * them took a path the floors name: a fuzzer that stops reaching a path tests none of it,
   * whatever it finds.
   */
  static Map<String, Long> collect(List<LogCatalog> catalogs, Map<String, Double> floors) {
    Map<String, Long> counts = new TreeMap<>();
    for (LogCatalog catalog : catalogs) {
      catalog.inlineManifestCounts().all().forEach((what, n) -> counts.merge(what, n, Long::sum));
    }
    for (String path : PATHS) {
      Statistics.label(label(path)).collect(counts.getOrDefault(path, 0L) > 0);
      Double floor = floors.get(path);
      if (floor != null) {
        int judged = (int) Math.max(FLOOR_RUNS, Math.ceil(300 / floor));
        Statistics.label(label(path)).coverage(c -> c.check(true)
            .count((reached, all) -> all < judged || 100.0 * reached / all >= floor));
      }
    }
    return counts;
  }
}
