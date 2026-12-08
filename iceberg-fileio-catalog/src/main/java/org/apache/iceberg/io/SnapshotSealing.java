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
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.io.InlineDeltaCodec.AddSnapshotUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.SetSnapshotRefUpdate;

/**
 * Replay's sealing of a table's old snapshot blocks, and what it rejects for them
 * (docs/SNAPSHOT_PAGING.md, "Blocks", "Bringing a sealed snapshot back", "Expiry"). A function of
 * the state: every replica seals the same blocks at the same records, with the same pages, and
 * reads no clock and no page.
 */
final class SnapshotSealing {
  private SnapshotSealing() {}

  /**
   * Seals the blocks of inline table {@code tblId}, at the record that makes it version {@code
   * version}, that its last sequence number passed since it was {@code beforeLast}: its snapshots {@code fields} holds with sequence numbers in such a
   * block, but those a ref targets, which stay inline, go to the block's page, and their lists out
   * of the table's inline lists (with the pool entries no inline list names). Returns the fields
   * without them, or {@code fields} if nothing sealed.
   */
  static TableFields seal(
      CatalogState.Builder builder, int tblId, int version, TableFields fields, long beforeLast) {
    int block = builder.snapshotBlock();
    if (block == 0 || fields.formatVersion < 2) {
      return fields;
    }
    int window = builder.snapshotWindow();
    long from = SnapshotPages.sealedThrough(beforeLast, block, window);
    long through = SnapshotPages.sealedThrough(fields.lastSequenceNumber, block, window);
    if (through <= from) {
      return fields;
    }
    Set<Long> targets = new HashSet<>();
    if (fields.currentSnapshotId >= 0) {
      targets.add(fields.currentSnapshotId);
    }
    for (SnapshotRef ref : fields.refs.values()) {
      targets.add(ref.snapshotId());
    }
    Map<Long, List<Snapshot>> byBlock = new TreeMap<>();
    List<Snapshot> kept = new ArrayList<>(fields.snapshots.size());
    // A block that has an entry already (a re-inlined table's import) is sealed: what of it is
    // inline stays
    java.util.Set<Long> entered = builder.sealedBlocks(tblId).keySet();
    for (Snapshot snapshot : fields.snapshots) {
      long k = SnapshotPages.blockOf(snapshot.sequenceNumber(), block);
      if (k > from && k <= through && !targets.contains(snapshot.snapshotId())
          && !entered.contains(k)) {
        byBlock.computeIfAbsent(k, b -> new ArrayList<>()).add(snapshot);
      } else {
        kept.add(snapshot);
      }
    }
    if (byBlock.isEmpty()) {
      return fields;
    }
    Map<Long, List<String>> lists = builder.snapshotManifests(tblId);
    Map<String, org.apache.iceberg.ManifestFile> pool = builder.manifestPool(tblId);
    String prefix = builder.manifestListPrefix(tblId);
    List<Long> sealedIds = new ArrayList<>();
    for (Map.Entry<Long, List<Snapshot>> entry : byBlock.entrySet()) {
      builder.setSealedBlock(tblId, SnapshotPages.seal(
          fields.uuid, tblId, version, entry.getKey(), entry.getValue(), lists, pool,
          prefix != null ? prefix : ""));
      for (Snapshot snapshot : entry.getValue()) {
        if (lists.containsKey(snapshot.snapshotId())) {
          sealedIds.add(snapshot.snapshotId());
        }
      }
    }
    if (!sealedIds.isEmpty()) {
      builder.removeSnapshotManifests(tblId, sealedIds);
    }
    return fields.withSnapshots(kept);
  }

  /** Takes {@code removed}, ids an expiry removed, out of the table's sealed blocks' live ids. */
  static void expire(CatalogState.Builder builder, int tblId, Collection<Long> removed) {
    if (builder.sealedBlocks(tblId).isEmpty()) {
      return;
    }
    for (long id : removed) {
      SnapshotPages.SealedBlock block = builder.sealedBlockOf(tblId, id);
      if (block != null) {
        builder.setSealedBlock(tblId, block.without(id));
      }
    }
  }

  /**
   * Why a delta on table {@code tblId}, landing on {@code table}, needs a sealed snapshot's
   * content without carrying it, or null: a new snapshot whose parent is sealed (a stale writer,
   * a stale branch); a ref moved onto a sealed snapshot; or, landing on a later version than the
   * one it read ({@code later}), a branch's history back to the parent it built on that reaches a
   * sealed snapshot (the window a merging encoding reads), or a block that holds what it built on
   * that the sealing line crossed since it read ({@link #crossedSinceBase}). On the version it
   * read nothing landed after it: there is no window, and a branch the delta moves onto a
   * snapshot built on another's head (a fast-forward) has none to walk (Bug 139 (ref move read as
   * sealed window)).
   *
   * <p>A rejection here stays one wherever the record lands later (S2), though a block's snapshots
   * come back inline when a record brings them back (a ref moved onto one, the parent of a
   * snapshot a record adds), so the checks of what is sealed where it lands do not hold it alone.
   * A record rejected for a sealed parent, inline where its writer read it, or for a window
   * reaching a sealed snapshot, numbered after its base (a branch's history back to the parent,
   * absent a reset, which its witness reads), built on what the sealing line crossed since its
   * base, which {@link #crossedSinceBase} refuses on any later version: the line only advances, and
   * a crossed block never seals again. A ref moved onto a sealed snapshot the record does not add
   * is a reset, which past the version it read every encoding judges by the version alone.
   */
  static String reason(
      InlineDeltaCodec.DecodedDelta delta, MetadataView table, CatalogState.Builder builder,
      int tblId, Set<Long> broughtBack, boolean later) {
    if (delta == null) {
      return null;
    }
    if (builder.sealedBlocks(tblId).isEmpty()) {
      // every sealed snapshot may have come back or expired since a block sealed
      return later ? crossedSinceBase(delta, table, builder, broughtBack) : null;
    }
    // What the record brings back with its proof is inline where the delta applies
    Set<Long> added = new HashSet<>(broughtBack);
    for (InlineDeltaCodec.DeltaUpdate update : delta.updates) {
      if (update instanceof AddSnapshotUpdate) {
        added.add(((AddSnapshotUpdate) update).snapshotId);
      }
    }
    for (InlineDeltaCodec.DeltaUpdate update : delta.updates) {
      if (update instanceof AddSnapshotUpdate) {
        Long parent = ((AddSnapshotUpdate) update).parentSnapshotId;
        if (parent != null && !added.contains(parent) && sealedLive(builder, tblId, table, parent)) {
          return "sealed: parent " + parent;
        }
      } else if (update instanceof SetSnapshotRefUpdate) {
        SetSnapshotRefUpdate set = (SetSnapshotRefUpdate) update;
        if (!added.contains(set.snapshotId)
            && sealedLive(builder, tblId, table, set.snapshotId)) {
          return "sealed: ref " + set.refName + " to " + set.snapshotId;
        }
        // Landing on a later version: the branch's history there back to what the delta built on
        String window = later ? window(delta, set, table, builder, tblId, added) : null;
        if (window != null) {
          return window;
        }
      }
    }
    return later ? crossedSinceBase(delta, table, builder, broughtBack) : null;
  }

  /**
   * Why a delta that adds snapshots, landing past the version it read, built on what the sealing
   * line crossed since then, or null: the block of the snapshots numbered after its base's last
   * sequence number (its branch's history back to its parent, absent a reset, which its witness
   * reads), or the block of a parent it does not add or bring back. Such a record needed what the
   * line sealed, though a ref or a bring-back since may have put it inline again (a tag on it), and
   * the checks above, which read what is sealed where it lands, would no longer see it (Bug 179
   * (sealed rejection not stable): a copy of a record rejected for its sealed parent, whose writer
   * gave up and deleted its manifests, applied once a tag brought the parent back). The line is a
   * function of the table's last sequence number and the catalog's block and window, all of which
   * only grow or never change, and a parent's block, once crossed, never seals again: a rejection
   * so is one on any later version (S2). A record whose parent the line passed while a ref held
   * it inline is refused too, though nothing of it sealed, as the state keeps no record of which
   * snapshots were targets then: it is refused only if that block is crossed while it is in flight,
   * or if W snapshots or more landed since its base, where the checks above refuse nearly every
   * record; its writer's retry, read past the crossing, lands.
   */
  static String crossedSinceBase(
      InlineDeltaCodec.DecodedDelta delta, MetadataView table, CatalogState.Builder builder,
      Set<Long> broughtBack) {
    int block = builder.snapshotBlock();
    if (block == 0 || table == null || table.formatVersion() < 2) {
      return null; // nothing seals
    }
    Set<Long> added = new HashSet<>(broughtBack);
    boolean adds = false;
    for (InlineDeltaCodec.DeltaUpdate update : delta.updates) {
      if (update instanceof AddSnapshotUpdate) {
        added.add(((AddSnapshotUpdate) update).snapshotId);
        adds = true;
      }
    }
    if (!adds) {
      return null;
    }
    int window = builder.snapshotWindow();
    long line = SnapshotPages.sealedThrough(table.lastSequenceNumber(), block, window);
    Long baseLast = delta.baseLastSequenceNumber;
    if (baseLast == null) {
      // no writer sends a table delta without its base's: what it read cannot be placed
      return line >= 0 ? "sealed: a base it does not number" : null;
    }
    long atBase = SnapshotPages.sealedThrough(baseLast, block, window);
    if (line <= atBase) {
      return null;
    }
    if (line >= SnapshotPages.blockOf(baseLast + 1, block)) {
      return "sealed: a snapshot added since its base";
    }
    for (InlineDeltaCodec.DeltaUpdate update : delta.updates) {
      if (update instanceof AddSnapshotUpdate) {
        Long parent = ((AddSnapshotUpdate) update).parentSnapshotId;
        // a parent that is sealed is refused above, and one removed by its witness
        Snapshot snapshot =
            parent != null && !added.contains(parent) ? table.snapshot(parent) : null;
        if (snapshot != null) {
          long k = SnapshotPages.blockOf(snapshot.sequenceNumber(), block);
          if (k > atBase && k <= line) {
            return "sealed: parent " + parent + ", its block sealed since its base";
          }
        }
      }
    }
    return null;
  }

  /**
   * Brings {@code back} inline, as a record carrying them applies (each proven against its block's
   * Merkle root by verify): each snapshot joins the inline snapshots in sequence order, with its
   * list and the pool entries it names (a pooled path's entry never changes, so verify admits only
   * leaves whose entries agree with the pool's and with each other's: {@link
   * SnapshotPages#restatedByLeaf}), and leaves its block's live ids.
   */
  static void bringBack(
      CatalogState.Builder builder, int tblId, List<SnapshotPages.BroughtBack> back) {
    String prefix = builder.manifestListPrefix(tblId);
    InlineTable table = builder.inlineTable(tblId);
    TableFields fields = table.fields();
    List<Snapshot> snapshots = new ArrayList<>(fields.snapshots);
    for (SnapshotPages.BroughtBack brought : back) {
      SnapshotPages.SealedBlock block = builder.sealedBlockOf(tblId, brought.snapshotId);
      SnapshotPages.Leaf leaf = SnapshotPages.decodeLeaf(brought.leaf, prefix != null ? prefix : "");
      snapshots.add(leaf.snapshot);
      if (leaf.manifests != null) {
        List<String> paths = new ArrayList<>(leaf.manifests.size());
        for (org.apache.iceberg.ManifestFile manifest : leaf.manifests) {
          builder.addManifestToPool(tblId, manifest);
          paths.add(manifest.path());
        }
        builder.setSnapshotManifests(tblId, brought.snapshotId, paths);
      }
      builder.setSealedBlock(tblId, block.without(brought.snapshotId));
    }
    snapshots.sort(java.util.Comparator.comparingLong(Snapshot::sequenceNumber));
    builder.updateInlineTable(tblId, builder.tableVersion(tblId),
        InlineTable.ofFields(fields.withSnapshots(snapshots), table.codec()));
  }

  /** Whether {@code id} is a sealed snapshot of the table, live, and not inline. */
  private static boolean sealedLive(
      CatalogState.Builder builder, int tblId, MetadataView table, long id) {
    return table.snapshot(id) == null && builder.sealedBlockOf(tblId, id) != null;
  }

  /**
   * For a delta that adds the snapshot {@code set} moves its ref to: the ref's history on the
   * landing table, from its head back to the new snapshot's parent; "sealed" if it reaches a
   * sealed snapshot first.
   */
  private static String window(
      InlineDeltaCodec.DecodedDelta delta, SetSnapshotRefUpdate set, MetadataView table,
      CatalogState.Builder builder, int tblId, Set<Long> added) {
    if (!added.contains(set.snapshotId)) {
      return null;
    }
    Long parent = null;
    for (InlineDeltaCodec.DeltaUpdate update : delta.updates) {
      if (update instanceof AddSnapshotUpdate
          && ((AddSnapshotUpdate) update).snapshotId == set.snapshotId) {
        parent = ((AddSnapshotUpdate) update).parentSnapshotId;
      }
    }
    if (parent == null || added.contains(parent)) {
      return null;
    }
    Set<Long> seen = new HashSet<>();
    for (Long at = headOf(table, set.refName); at != null && !at.equals(parent); ) {
      if (!seen.add(at)) {
        return null;
      }
      Snapshot snapshot = table.snapshot(at);
      if (snapshot == null) {
        return builder.sealedBlockOf(tblId, at) != null ? "sealed: window reaches " + at : null;
      }
      at = snapshot.parentId();
    }
    return null;
  }

  private static Long headOf(MetadataView table, String refName) {
    SnapshotRef ref = table.ref(refName);
    return ref != null ? ref.snapshotId() : null;
  }
}
