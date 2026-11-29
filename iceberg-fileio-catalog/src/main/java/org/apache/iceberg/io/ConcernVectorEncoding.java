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

import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import org.apache.iceberg.SnapshotRef;

/**
 * A table versioned by a vector clock over its concerns: properties, schema, partition specs, sort
 * orders, the table itself (location, format, uuid), snapshot removal, and its refs, whose stamps
 * are hashed into buckets, each with an advance stamp, a reset stamp and a stamp of dropped
 * manifests. A statistics change has the Lamport witness, and no witness reads one, so its state
 * keeps no statistics stamp.
 *
 * <p>A record applies on a table that changed since its writer read it if none of what it reads
 * changed:
 *
 * <ul>
 *   <li>a data commit (one that adds snapshots) reads the table, the schema, the specs and snapshot
 *       removal, and each branch it advances, which must not have moved (or, for a snapshot it
 *       stages, main); it does not read properties, statistics or sort orders, nor other refs;
 *   <li>a property change reads properties, a location change the table, a sort-order change the
 *       sort orders and the schema.
 * </ul>
 *
 * So it admits a commit racing property, statistics and sort-order changes and commits and tags on
 * other refs (WAP). A serializable catalog transaction's read witness reads the refs it read and
 * the schema ({@link #readWitness}). An expiry (snapshots removed, and nothing else) reads every
 * ref's resets, the table, the schemas, the specs and snapshot removal: it lands after commits that
 * only add snapshots and move branches to them, and removes the snapshots it chose on the table it
 * read, none of which a ref has come to name, where Iceberg's retry would choose again (errata D17
 * until 2026-11-17; LogCatalogProperties.EXPIRY_MERGE); not after another removal, whose snapshots
 * its writer's cleanup, from the table it read, would take for its own (Bug 117). What Iceberg
 * commits once (a schema or spec update, a ref reset or retention change) and other removals (of
 * schemas or specs, or with other changes) have the Lamport witness.
 */
class ConcernVectorEncoding extends ConcernEncoding {

  static final String NAME = "concern-vector";

  /**
   * The concerns its witnesses read, in the order its state keeps them: all but statistics, which
   * no witness reads (a record that changes them has the Lamport witness).
   */
  private static final int[] CONCERNS = {
    TableChange.Concern.PROPERTIES.ordinal(),
    TableChange.Concern.SCHEMA.ordinal(),
    TableChange.Concern.SPECS.ordinal(),
    TableChange.Concern.SORT.ordinal(),
    TableChange.Concern.TABLE.ordinal(),
    TableChange.Concern.REMOVAL.ordinal()
  };

  static final ConcernVectorEncoding INSTANCE = new ConcernVectorEncoding();

  /** The ref buckets: a ref's stamps are its bucket's. */
  static final int BUCKETS = 16;

  private ConcernVectorEncoding() {
    this(EnumSet.noneOf(ConcernStamps.Partition.class), 0);
  }

  /**
   * An encoding that keeps its concerns, every kind of change to each of {@link #BUCKETS} ref
   * buckets, and {@code partitions} for each of {@code partitionBuckets} partition buckets.
   */
  ConcernVectorEncoding(Set<ConcernStamps.Partition> partitions, int partitionBuckets) {
    super(new ConcernStamps.Layout(CONCERNS, EnumSet.allOf(ConcernStamps.Ref.class), BUCKETS,
        partitions, partitionBuckets));
  }

  @Override
  public String name() {
    return NAME;
  }

  @Override
  Witness reads(int base, TableChange change, ReplayView landing) {
    if (change.expiry()) {
      // A ref reset since (a tag or branch created on a snapshot the table had, a rollback, a
      // fast-forward, a ref's removal) may have come to name a snapshot it removes; another
      // removal of snapshots since chose on a base of its own, and this one's writer would clean
      // up from the table it read, taking the other's snapshots for its own and deleting the
      // files it kept (Bug 117); commits that only add snapshots, on any branch, leave what it
      // chose unreferenced
      return Witness.of(base)
          .concern(TableChange.Concern.TABLE)
          .concern(TableChange.Concern.SCHEMA)
          .concern(TableChange.Concern.SPECS)
          .concern(TableChange.Concern.REMOVAL)
          .anyRef(ConcernStamps.Ref.RESET);
    }
    if (change.concerns.contains(TableChange.Concern.REMOVAL)
        || change.concerns.contains(TableChange.Concern.SCHEMA)
        || change.concerns.contains(TableChange.Concern.SPECS)
        || change.concerns.contains(TableChange.Concern.STATISTICS)
        || !change.reset.isEmpty() || !change.retained.isEmpty()) {
      return null;
    }
    Witness witness = Witness.of(base);
    for (String ref : change.advanced) {
      witness.ref(ref, ConcernStamps.Ref.ADVANCE, ConcernStamps.Ref.RESET, ConcernStamps.Ref.DROP);
    }
    if (change.addsSnapshots) {
      witness
          .concern(TableChange.Concern.TABLE)
          .concern(TableChange.Concern.SCHEMA)
          .concern(TableChange.Concern.SPECS)
          .concern(TableChange.Concern.REMOVAL);
    }
    if (change.stages) {
      witness.ref(SnapshotRef.MAIN_BRANCH, ConcernStamps.Ref.ADVANCE, ConcernStamps.Ref.RESET,
          ConcernStamps.Ref.DROP);
    }
    if (change.concerns.contains(TableChange.Concern.PROPERTIES)) {
      witness.concern(TableChange.Concern.PROPERTIES);
    }
    if (change.concerns.contains(TableChange.Concern.TABLE)) {
      witness.concern(TableChange.Concern.TABLE);
    }
    if (change.concerns.contains(TableChange.Concern.SORT)) {
      witness.concern(TableChange.Concern.SORT).concern(TableChange.Concern.SCHEMA);
    }
    return witness;
  }

  /**
   * A read witness reads every change to the snapshot of each ref it read: a commit to it, and any
   * other move (a rollback, a fast-forward, its removal); a dropped manifest comes with a commit.
   * It reads the schema too: a branch's scan reads with the table's current schema, which a
   * rename, a drop and re-add or a type promotion changes without moving the ref (Bug 120). A
   * tag's scan reads with its snapshot's schema, and a removal of old schemas changes neither, but
   * the stamp does not tell them apart: those fail a read whose rows are as it read them. What it
   * does not read (properties, an expiry that leaves the ref alone, another ref, retention) leaves
   * what the transaction read as it was.
   */
  @Override
  Witness readWitness(int base, List<String> refs) {
    Witness witness = Witness.of(base).concern(TableChange.Concern.SCHEMA);
    for (String ref : refs) {
      witness.ref(ref, ConcernStamps.Ref.ADVANCE, ConcernStamps.Ref.RESET);
    }
    return witness;
  }

  @Override
  String unseparated(TableChange change) {
    if (change.concerns.contains(TableChange.Concern.REMOVAL) && !change.reset.isEmpty()) {
      return "removes a snapshot a ref names";
    } else if (change.concerns.contains(TableChange.Concern.REMOVAL)) {
      return "removes snapshots";
    } else if (change.concerns.contains(TableChange.Concern.SCHEMA)) {
      return "removes schemas";
    } else if (change.concerns.contains(TableChange.Concern.SPECS)) {
      return "removes partition specs";
    } else if (change.concerns.contains(TableChange.Concern.STATISTICS)) {
      return "statistics";
    }
    return "changes a ref";
  }

  @Override
  void stamp(TableChange change, int version, ConcernStamps stamps) {
    for (TableChange.Concern concern : change.concerns) {
      stamps.stampConcern(concern.ordinal(), version);
    }
    for (String ref : change.advanced) {
      stamps.stampRef(ConcernStamps.Ref.ADVANCE, ref, version);
    }
    for (String ref : change.drops) {
      stamps.stampRef(ConcernStamps.Ref.DROP, ref, version);
    }
    for (String ref : change.reset) {
      stamps.stampRef(ConcernStamps.Ref.RESET, ref, version);
    }
    // A ref given new retention on its snapshot stamps nothing: no witness depends on a ref's
    // retention (a data commit keeps the retention its branch has where it lands, and an expiry
    // that merges is serialized before the changes since, so a retention change after it cannot
    // keep what it removed); its record is commit-once, judged by the version.
  }
}
