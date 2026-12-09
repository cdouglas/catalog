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
package org.apache.iceberg.io.contention;

import java.util.HashSet;
import java.util.Set;
import java.util.function.LongUnaryOperator;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.TableMetadata;

/**
 * The snapshots Iceberg's {@code ExpireSnapshots} removes with {@code expireOlderThan(cutoffMs)}
 * and {@code retainLast(retain)}, were each snapshot's time {@code time} of its id rather than its
 * own timestamp: RemoveSnapshots' rules (core, {@code internalApply}) on another clock. The log
 * generator's single writer runs on a simulated clock that Iceberg's snapshots, stamped from the
 * system clock, cannot carry; it chooses here, on the simulated times, and has Iceberg expire
 * exactly the ids chosen ({@code expireSnapshotId}).
 *
 * <p>As Iceberg's: each branch keeps its ancestors back to the first one past its minimum count
 * (the ref's own, else {@code retain}) that is older than its cutoff (the ref's own maximum
 * snapshot age before {@code nowMs}, else {@code cutoffMs}); a snapshot no branch reaches and no
 * tag names is kept only if no older than {@code cutoffMs}; every ref's snapshot is kept. Unlike
 * Iceberg's, no ref expires (a ref's maximum age is not read): the generator's refs are main and
 * branches it never ages out. {@code TestSimulatedExpiry} holds it to Iceberg's on the snapshots'
 * own timestamps.
 */
final class SimulatedExpiry {

  private SimulatedExpiry() {}

  static Set<Long> expired(
      TableMetadata base, LongUnaryOperator time, long nowMs, long cutoffMs, int retain) {
    Set<Long> retained = new HashSet<>();
    Set<Long> reached = new HashSet<>();
    for (SnapshotRef ref : base.refs().values()) {
      retained.add(ref.snapshotId());
      if (!ref.isBranch()) {
        reached.add(ref.snapshotId());
        continue;
      }
      long cutoff = ref.maxSnapshotAgeMs() != null ? nowMs - ref.maxSnapshotAgeMs() : cutoffMs;
      int keep = ref.minSnapshotsToKeep() != null ? ref.minSnapshotsToKeep() : retain;
      int kept = 0;
      boolean keeping = true;
      for (Snapshot ancestor = base.snapshot(ref.snapshotId()); ancestor != null;
          ancestor = ancestor.parentId() != null ? base.snapshot(ancestor.parentId()) : null) {
        reached.add(ancestor.snapshotId());
        if (keeping && (kept < keep || time.applyAsLong(ancestor.snapshotId()) >= cutoff)) {
          retained.add(ancestor.snapshotId());
          kept++;
        } else {
          keeping = false;
        }
      }
    }
    Set<Long> expired = new HashSet<>();
    for (Snapshot snapshot : base.snapshots()) {
      long id = snapshot.snapshotId();
      if (retained.contains(id)) {
        continue;
      }
      if (!reached.contains(id) && time.applyAsLong(id) >= cutoffMs) {
        continue;
      }
      expired.add(id);
    }
    return expired;
  }
}
