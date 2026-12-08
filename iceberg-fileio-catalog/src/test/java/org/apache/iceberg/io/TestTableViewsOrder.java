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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.junit.jupiter.api.Test;

/**
 * {@link TableViews#order}, the logical view's item on whether a table's times run forward, which
 * the rebase oracle compares between a run and its reference. It must say the same of two tables
 * whose stamps were taken in the same order, however many milliseconds apart: Iceberg stamps them
 * with the wall clock, so two runs of one schedule stamp them apart by different amounts, two
 * stamps in one millisecond in one run and not in the other (round p60-s-1's rebase.1: a catalog
 * transaction that changed main's retention and appended, whose snapshot log went back in the
 * reference and not in the paged twin).
 */
class TestTableViewsOrder {

  /**
   * A commit that moves main onto a snapshot it does not add (a retention change, a rollback) and
   * then adds one: Iceberg stamps the first log entry with the commit's last-updated time, at its
   * build, and the second with the new snapshot's own time, taken before, so the log goes back by
   * the time between them, 0 ms or more.
   */
  @Test
  void aCommitsRefChangeBeforeTheSnapshotItAddsRunsForwardAtAnyGap() {
    for (long gap : List.of(0L, 1L, 14L, 300L)) {
      TableMetadata metadata = metadata(200 + gap,
          List.of(snapshot(1, null, 1, 100), snapshot(2, 1L, 2, 200)),
          List.of(entry(1, 100), entry(1, 200 + gap), entry(2, 200)));
      assertThat(order(metadata)).as("gap %s", gap).isEqualTo("forward");
    }
  }

  /**
   * A merged snapshot stamped with its writer's time, older than the window's commits (the
   * calibration mutant writertime): its log entry is before the window's snapshot, and the snapshot
   * before its parent.
   */
  @Test
  void aSnapshotStampedBeforeAnEarlierCommitsSnapshotGoesBack() {
    TableMetadata metadata = metadata(250,
        List.of(snapshot(1, null, 1, 100), snapshot(3, 1L, 2, 300), snapshot(2, 3L, 3, 250)),
        List.of(entry(1, 100), entry(3, 300), entry(2, 250)));
    assertThat(order(metadata))
        .isEqualTo("back: [log at #2, #2 before its parent, last update before the log's end]");
  }

  /**
   * A merged snapshot stamped with its writer's time after a window that rolled main back: its own
   * entry follows the snapshots added before it, and the table's last update, its time, precedes
   * the rollback's entry.
   */
  @Test
  void aLastUpdateStampedBeforeAnEarlierCommitsRefChangeGoesBack() {
    TableMetadata metadata = metadata(250,
        List.of(snapshot(1, null, 1, 100), snapshot(2, 1L, 2, 200), snapshot(3, 1L, 3, 250)),
        List.of(entry(1, 100), entry(2, 200), entry(1, 300), entry(3, 250)));
    assertThat(order(metadata)).isEqualTo("back: [last update before the log's end]");
  }

  /** A ref change stamped before an earlier commit's snapshot goes back. */
  @Test
  void aRefChangeStampedBeforeAnEarlierEntryGoesBack() {
    TableMetadata metadata = metadata(300,
        List.of(snapshot(1, null, 1, 100), snapshot(2, 1L, 2, 200)),
        List.of(entry(1, 100), entry(2, 200), entry(1, 150)));
    assertThat(order(metadata)).isEqualTo("back: [log at #0]");
  }

  private static String order(TableMetadata metadata) {
    Map<Long, Integer> position = new HashMap<>();
    metadata.snapshots().forEach(s -> position.put(s.snapshotId(), position.size()));
    return TableViews.order(metadata, position);
  }

  private static String snapshot(long id, Long parent, long sequenceNumber, long timestamp) {
    return String.format("{\"snapshot-id\":%d,%s\"sequence-number\":%d,\"timestamp-ms\":%d,"
            + "\"manifest-list\":\"mem:///t/metadata/snap-%d.avro\","
            + "\"summary\":{\"operation\":\"append\"},\"schema-id\":0}",
        id, parent == null ? "" : "\"parent-snapshot-id\":" + parent + ",", sequenceNumber,
        timestamp, id);
  }

  private static String entry(long id, long timestamp) {
    return String.format("{\"timestamp-ms\":%d,\"snapshot-id\":%d}", timestamp, id);
  }

  /** A v2 table with {@code snapshots}, main at the last log entry's, and {@code log}. */
  private static TableMetadata metadata(long lastUpdated, List<String> snapshots,
      List<String> log) {
    String main = log.get(log.size() - 1).replaceAll(".*\"snapshot-id\":(\\d+).*", "$1");
    return TableMetadataParser.fromJson("{\"format-version\":2,"
        + "\"table-uuid\":\"4b1b2f1e-2c1d-4a8e-9f00-000000000001\",\"location\":\"mem:///t\","
        + "\"last-sequence-number\":" + snapshots.size() + ","
        + "\"last-updated-ms\":" + lastUpdated + ",\"last-column-id\":1,\"current-schema-id\":0,"
        + "\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":"
        + "[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"int\"}]}],"
        + "\"default-spec-id\":0,\"partition-specs\":[{\"spec-id\":0,\"fields\":[]}],"
        + "\"last-partition-id\":999,\"default-sort-order-id\":0,"
        + "\"sort-orders\":[{\"order-id\":0,\"fields\":[]}],\"properties\":{},"
        + "\"current-snapshot-id\":" + main + ","
        + "\"refs\":{\"main\":{\"snapshot-id\":" + main + ",\"type\":\"branch\"}},"
        + "\"snapshots\":[" + String.join(",", snapshots) + "],"
        + "\"snapshot-log\":[" + log.stream().collect(Collectors.joining(",")) + "],"
        + "\"metadata-log\":[]}");
  }
}
