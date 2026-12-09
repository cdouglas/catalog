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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.iceberg.io.InlineDeltaCodec.AddManifestUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.AddSnapshotUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.DecodedDelta;
import org.apache.iceberg.io.InlineDeltaCodec.DeltaUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.RemoveManifestUpdate;

/**
 * One table action of an intention record, as a conflict encoding sees it: the table, the version
 * its writer built on (its base), and its payload, decoded once for every encoding that asks.
 *
 * <ul>
 *   <li>{@link Kind#DELTA}: the table metadata updates of an inline table's delta, with the
 *       manifest updates of its new snapshots' lists (the snapshots it adds, the manifests each
 *       adds with their partition summaries and counts, the manifests it removes);
 *   <li>{@link Kind#FULL}: full inline metadata;
 *   <li>{@link Kind#LOCATION}: a metadata file's location (a pointer table's update, or an
 *       eviction);
 *   <li>{@link Kind#READ}: a serializable catalog transaction's read of the table: a read pin,
 *       or with refs, a read witness, which the encoding judges by what changed of them;
 *   <li>{@link Kind#RENAME}: a rename, which moves the table's version; observed only.
 * </ul>
 *
 * Only a delta can be finalized on a table that changed since its base, and only a delta and a
 * read witness can apply there; every other kind, and a {@linkplain #pinned pinned} delta, has
 * the Lamport witness.
 */
final class TableAction {

  enum Kind {
    DELTA,
    FULL,
    LOCATION,
    READ,
    RENAME
  }

  private final Kind kind;
  private final int tableId;
  private final int baseVersion;
  private final boolean pinned;
  private final byte[] deltaBytes;
  private final List<String> readRefs;
  private DecodedDelta delta;
  // The sealed snapshots the update brings back with their proofs (SnapshotPages.BroughtBack),
  // inline where its delta applies
  private List<SnapshotPages.BroughtBack> broughtBack = List.of();
  // Where verify found the delta lands past its base, with the state it was found on
  private Kept kept;

  /** A landing verify built, with what of the replaying state it was built on. */
  private record Kept(
      CatalogState.Builder builder, int version, InlineTable table, Object lists,
      Landing landing) {}

  private TableAction(Kind kind, int tableId, int baseVersion, boolean pinned, byte[] deltaBytes,
      List<String> readRefs) {
    this.kind = kind;
    this.tableId = tableId;
    this.baseVersion = baseVersion;
    this.pinned = pinned;
    this.deltaBytes = deltaBytes;
    this.readRefs = readRefs;
  }

  static TableAction delta(int tableId, int baseVersion, byte[] deltaBytes, boolean pinned) {
    return new TableAction(Kind.DELTA, tableId, baseVersion, pinned, deltaBytes, List.of());
  }

  static TableAction of(Kind kind, int tableId, int baseVersion) {
    return new TableAction(kind, tableId, baseVersion, true, null, List.of());
  }

  /**
   * A serializable catalog transaction's read of the table at {@code baseVersion}: with {@code
   * refs}, the branches and tags it read there, a read witness (errata D12), which the encoding
   * judges by whether they changed since; without, a read pin, which applies only there.
   */
  static TableAction read(int tableId, int baseVersion, List<String> refs) {
    return new TableAction(Kind.READ, tableId, baseVersion, refs.isEmpty(), null, refs);
  }

  Kind kind() {
    return kind;
  }

  int tableId() {
    return tableId;
  }

  /** The version of the table the writer built the action on. */
  int baseVersion() {
    return baseVersion;
  }

  /**
   * Whether the action applies only on its base version, whatever the encoding: an action other
   * than a delta, or a delta its writer pinned (one Iceberg commits once, or a catalog
   * transaction's that is not an inline delta: errata D12).
   */
  boolean pinned() {
    return pinned;
  }

  /** Whether an encoding can see no more of the action than its table and base version. */
  boolean coarse() {
    return kind != Kind.DELTA && !readWitness();
  }

  /** Whether the action is a read witness: a read that names the refs it read. */
  boolean readWitness() {
    return kind == Kind.READ && !readRefs.isEmpty();
  }

  /** This action, bringing {@code back} back inline before its delta applies. */
  TableAction bringingBack(List<SnapshotPages.BroughtBack> back) {
    this.broughtBack = List.copyOf(back);
    return this;
  }

  /** The sealed snapshots the update brings back inline; none for most. */
  List<SnapshotPages.BroughtBack> broughtBack() {
    return broughtBack;
  }

  /**
   * Keeps {@code landing}, where verify found on {@code builder}'s state that the delta lands past
   * its base, for the apply that follows on that state ({@link #takeLanding}).
   */
  void keepLanding(CatalogState.Builder builder, Landing landing) {
    kept = new Kept(builder, builder.tableVersion(tableId), builder.inlineTable(tableId),
        builder.listsKey(tableId), landing);
  }

  /**
   * The landing {@link #keepLanding} kept, if {@code builder} holds the table as it did then (its
   * version, metadata and manifest lists, which are all a landing reads of the state); else null.
   * Either way it is kept no longer.
   */
  Landing takeLanding(CatalogState.Builder builder) {
    Kept held = kept;
    kept = null;
    return held != null && held.builder == builder
        && held.version == builder.tableVersion(tableId)
        && held.table == builder.inlineTable(tableId)
        && held.lists == builder.listsKey(tableId)
        ? held.landing : null;
  }

  /** The refs a read witness read, as its record names them; none for any other action. */
  List<String> readRefs() {
    return readRefs;
  }

  /** The delta, decoded once; null unless {@link Kind#DELTA}. */
  DecodedDelta delta() {
    if (delta == null && deltaBytes != null) {
      delta = InlineDeltaCodec.decodeDelta(deltaBytes);
    }
    return delta;
  }

  /** The delta's updates of {@code type}, in its order; none unless {@link Kind#DELTA}. */
  <T extends DeltaUpdate> List<T> updates(Class<T> type) {
    DecodedDelta decoded = delta();
    if (decoded == null) {
      return List.of();
    }
    List<T> updates = new ArrayList<>();
    for (DeltaUpdate update : decoded.updates) {
      if (type.isInstance(update)) {
        updates.add(type.cast(update));
      }
    }
    return Collections.unmodifiableList(updates);
  }

  /** The snapshots the delta adds. */
  List<AddSnapshotUpdate> addedSnapshots() {
    return updates(AddSnapshotUpdate.class);
  }

  /** The manifests the delta adds to its new snapshots' lists. */
  List<AddManifestUpdate> addedManifests() {
    return updates(AddManifestUpdate.class);
  }

  /** The manifests the delta's new snapshots remove from their parents' lists. */
  List<RemoveManifestUpdate> removedManifests() {
    return updates(RemoveManifestUpdate.class);
  }

  @Override
  public String toString() {
    return kind + "(" + tableId + "@" + baseVersion + (pinned && kind == Kind.DELTA ? ", pinned" : "")
        + ")";
  }
}
