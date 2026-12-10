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
 *   <li>a data commit (one that adds snapshots) reads the table, the schema, the specs, and each
 *       branch it advances, which must not have moved (or, for a snapshot it stages, main); and
 *       of snapshot removal, if its producers' retries validate nothing (blind), only that its
 *       parents and the snapshots added since its base are still in the table ({@link
 *       ConcernEncoding.Kept}), else any removal since ({@link #keeps}); it does not read
 *       properties, statistics or sort orders, nor other refs;
 *   <li>a change of properties alone by key reads the table itself, and the schema if it sets a
 *       column's metrics mode ({@link #propertiesAlone}): its keys apply where it lands, last
 *       writer winning; a versioned one, and a property change with other changes, reads
 *       properties (and the schema, for a column's metrics mode), a location change the table, a
 *       sort-order change the sort orders and the schema.
 * </ul>
 *
 * So it admits a commit racing property, statistics and sort-order changes and commits and tags on
 * other refs (WAP), a change of properties alone by key racing anything but a change of the table
 * itself, and a blind one racing an expiry that keeps its parent and the snapshots added since its
 * base. A serializable catalog transaction's read witness reads the refs it read and the
 * schema ({@link #readWitness}). An expiry (snapshots removed, and nothing else) reads every ref's
 * resets, the table, the schemas, the specs and snapshot removal: it lands after commits that only
 * add snapshots and move branches to them, and removes the snapshots it chose on the table it read,
 * none of which a ref has come to name, where Iceberg's retry would choose again (errata D17 until
 * 2026-11-17; LogCatalogProperties.EXPIRY_MERGE); not after another removal, whose snapshots its
 * writer's cleanup, from the table it read, would take for its own (Bug 117). What Iceberg commits
 * once (a schema or spec update, a ref reset or retention change) and other removals (of schemas or
 * specs, or with other changes) have the Lamport witness.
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

  /** The encoding of {@code config}: a ref's stamps are its bucket's, of its ref buckets. */
  ConcernVectorEncoding(ConflictEncodings.Config config) {
    this(config, EnumSet.noneOf(ConcernStamps.Partition.class));
  }

  /**
   * An encoding of {@code config} that keeps its concerns, every kind of change to each of its ref
   * buckets, and {@code partitions} for each of its partition buckets.
   */
  ConcernVectorEncoding(ConflictEncodings.Config config, Set<ConcernStamps.Partition> partitions) {
    super(new ConcernStamps.Layout(CONCERNS, EnumSet.allOf(ConcernStamps.Ref.class),
        config.refBuckets(), partitions, config.partitionBuckets(), config.hash()));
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
    if (change.byKey()) {
      return propertiesAlone(base, change);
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
      mainResets(witness, change, ref, landing);
    }
    if (change.addsSnapshots) {
      witness
          .concern(TableChange.Concern.TABLE)
          .concern(TableChange.Concern.SCHEMA)
          .concern(TableChange.Concern.SPECS);
      keeps(witness, change, landing);
    }
    if (change.stages) {
      witness.ref(SnapshotRef.MAIN_BRANCH, ConcernStamps.Ref.ADVANCE, ConcernStamps.Ref.RESET,
          ConcernStamps.Ref.DROP);
    }
    if (change.concerns.contains(TableChange.Concern.PROPERTIES)) {
      // a versioned change of properties, alone or with more (a transaction's append and
      // property set); and the schema, which a column's metrics mode is checked against, as a
      // change by key reads it (propertiesAlone)
      witness.concern(TableChange.Concern.PROPERTIES);
      if (change.setsMetricsModes()) {
        witness.concern(TableChange.Concern.SCHEMA);
      }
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
   * What a change of properties alone by key reads (docs/SPEC.md "Property Changes"): not
   * properties, since its keys apply where it lands, after any change of them since, in log order
   * (last writer wins), as Iceberg's retry of the update and a REST server apply them. It reads the
   * table itself, which a rename stamps (Iceberg's retry looks the table up by its old name), as do
   * a move between pointer and inline storage, a location or format change and anything an
   * encoding cannot see into; and, if it sets a column's metrics mode, the schema ({@link
   * TableChange#setsMetricsModes}).
   */
  static Witness propertiesAlone(int base, TableChange change) {
    Witness witness = Witness.of(base).concern(TableChange.Concern.TABLE);
    if (change.setsMetricsModes()) {
      witness.concern(TableChange.Concern.SCHEMA);
    }
    return witness;
  }

  /**
   * Reads, for a record that advances {@code ref}, a branch other than main, main's resets too
   * where its chain lands off the snapshot its writer built it on ({@link
   * TableChange#landsOffItsParent}): the branch absent where it lands, or its head there not the
   * chain's parent.
   *
   * <p>Where the branch is absent, the chain lands on main's head, as Iceberg's retry starts a
   * branch the table lacks, and what the merge reads of that head (its inline list and its history
   * since the record's base, Landing; manifest-window's window back to the record's parent) holds
   * on a later version only while main's history since the base only grows: a reset of main puts
   * another head there, from which a copy of a record refused on the first may pass (Bug 188
   * (absent branch read main's head): main rolled back onto a list-file snapshot, a copy applied
   * once main was set back). And a record does not say whether its branch was there at its base:
   * a branch present where it lands, on a head that is not the chain's parent, either advanced
   * since the base or was created since on main's head, maybe after such a reset, so the record
   * reads main's resets there too. A branch whose head is the chain's parent is as the record's
   * writer read it, unless reset onto it since (its own reset, which every merging encoding
   * reads), and its record reads nothing of main. The condition only grows over later versions
   * but by the branch's own reset: a branch the table lacks comes to be by an advance, onto a new
   * snapshot, or by a reset, and a head leaves the chain's parent only to return by a reset; so a
   * record refused for main's reset stays refused (S2).
   */
  static Witness mainResets(Witness witness, TableChange change, String ref, ReplayView landing) {
    if (!SnapshotRef.MAIN_BRANCH.equals(ref) && change.landsOffItsParent(ref, landing.table())) {
      witness.ref(SnapshotRef.MAIN_BRANCH, ConcernStamps.Ref.RESET);
    }
    return witness;
  }

  /**
   * What a data commit reads of snapshot removal. A blind one (its producers' retries validate
   * nothing) reads that its parents and every snapshot added since its base are still in the
   * table ({@link ConcernEncoding.Kept}), not that no snapshot was removed. Any other reads any
   * removal since its base: a validated producer's retry validates the history from the snapshot
   * its caller named, which may be older than its parent (or, none named, from the table's first
   * snapshot), and fails where an expiry since removed one there, which the record does not say;
   * an opaque one's may read any snapshot (a cherry-pick's source). So does a blind one on a table
   * without sequence numbers (v1), or whose delta does not say its base's last one: it has no
   * snapshots since its base to look up.
   */
  static Witness keeps(Witness witness, TableChange change, ReplayView landing) {
    if (!change.blind
        || change.baseLastSequenceNumber == null
        || landing.table().formatVersion() < 2) {
      return witness.concern(TableChange.Concern.REMOVAL);
    }
    return witness.kept(change.parents(), change.baseLastSequenceNumber);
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
