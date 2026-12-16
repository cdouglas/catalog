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
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.io.InlineDeltaCodec.AddManifestUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.AddSnapshotUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.DecodedDelta;
import org.apache.iceberg.io.InlineDeltaCodec.DeltaUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.RemoveManifestUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.SetSnapshotRefUpdate;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;

/**
 * Where a table update's delta lands: its late-bound fields, finalized on the table its record
 * lands on.
 *
 * <p>A writer computes a delta on the table as it read it, its base, and its record names the
 * base's version. Replay applies the delta to the table where the record lands: on its base when
 * the version still holds, and, when a conflict encoding admits it there, on a table that has
 * changed since (a stale record). Wherever it lands, a new snapshot's summary takes the counts
 * replay derives there (its totals and an inline list's manifest counts, {@link
 * InlineDeltaCodec#DERIVED_COUNTS}) where its record leaves them out: its writer stated only those
 * that differ from what replay derives on the base ({@link #elide}), so on its base every field is
 * the writer's. On a changed table the fields that depend on the base are finalized as Iceberg's
 * retry of the operation computes them there ({@code SnapshotProducer.apply} and {@code summary}):
 *
 * <ul>
 *   <li>the delta's new snapshots are numbered after the table's last sequence number, as on the
 *       base, and the manifests they wrote take their numbers: a sequence number above the base's
 *       last one moves with them;
 *   <li>their first row ids start at the table's next row id, and the data manifests they wrote,
 *       or gave row ids to (ones written before the table's upgrade to v3), move with them;
 *   <li>the first new snapshot of a branch takes the branch's head as its parent (main's, for a
 *       branch the table lacks), and its summary's totals start from the branch's head's (from 0
 *       if it has none), whatever its record states;
 *   <li>the manifest counts of an inline-list snapshot's summary, {@code manifests-created} and
 *       {@code manifests-kept}, where its summary has them, count the list it has there, its
 *       parent's less the manifests the delta removes, with those it adds; {@code
 *       manifests-replaced} counts the manifests the delta itself rewrote or folded, the same on
 *       any version;
 *   <li>their timestamps and the table's last-updated-ms are no earlier than the table's
 *       last-updated-ms;
 *   <li>a branch they advance keeps its retention.
 * </ul>
 *
 * The table's version becomes the landing version + 1 ({@link ProtoCodec}). {@link #unmergeable}
 * says when a delta cannot be finalized on a changed table: among others, where the retry would
 * change its snapshot's manifest list beyond what the delta says, by dropping delete files (a
 * merging producer drops those older than every data file it keeps) or by giving row ids to
 * manifests that have none. A conflict encoding admits a stale record only where it can be
 * finalized.
 */
final class Landing {

  /**
   * The total-* properties of a snapshot summary in CompactSummary's field order ({@link
   * InlineDeltaCodec#DERIVED_TOTALS}), each with the properties that move it: what it adds and
   * what it removes.
   */
  private static final Map<String, List<String>> TOTALS =
      ImmutableMap.<String, List<String>>builder()
          .put(
              SnapshotSummary.TOTAL_DATA_FILES_PROP,
              List.of(SnapshotSummary.ADDED_FILES_PROP, SnapshotSummary.DELETED_FILES_PROP))
          .put(
              SnapshotSummary.TOTAL_RECORDS_PROP,
              List.of(SnapshotSummary.ADDED_RECORDS_PROP, SnapshotSummary.DELETED_RECORDS_PROP))
          .put(
              SnapshotSummary.TOTAL_FILE_SIZE_PROP,
              List.of(SnapshotSummary.ADDED_FILE_SIZE_PROP, SnapshotSummary.REMOVED_FILE_SIZE_PROP))
          .put(
              SnapshotSummary.TOTAL_DELETE_FILES_PROP,
              List.of(
                  SnapshotSummary.ADDED_DELETE_FILES_PROP,
                  SnapshotSummary.REMOVED_DELETE_FILES_PROP))
          .put(
              SnapshotSummary.TOTAL_EQ_DELETES_PROP,
              List.of(
                  SnapshotSummary.ADDED_EQ_DELETES_PROP, SnapshotSummary.REMOVED_EQ_DELETES_PROP))
          .put(
              SnapshotSummary.TOTAL_POS_DELETES_PROP,
              List.of(
                  SnapshotSummary.ADDED_POS_DELETES_PROP,
                  SnapshotSummary.REMOVED_POS_DELETES_PROP))
          .build();

  private final MetadataView table;
  private final boolean stale;
  private final Set<Long> added;
  private final Long baseLastSequenceNumber;
  private final long sequenceShift;
  private final Long baseNextRowId;
  private final long rowShift;
  // The first new snapshot of each branch whose head moved, by id: its parent there (null: none).
  private final Map<Long, Long> parents;
  // Each new snapshot's summary where it lands: its stated entries, its derived counts counted
  // there (on its base, those its record leaves out; on a changed table, every one its retry
  // counts), and its parent's extra entries, if it takes them.
  private final Map<Long, Map<String, String>> summaries;

  private Landing(
      MetadataView table,
      boolean stale,
      Set<Long> added,
      Long baseLastSequenceNumber,
      long sequenceShift,
      Long baseNextRowId,
      long rowShift,
      Map<Long, Long> parents,
      Map<Long, Map<String, String>> summaries) {
    this.table = table;
    this.stale = stale;
    this.added = added;
    this.baseLastSequenceNumber = baseLastSequenceNumber;
    this.sequenceShift = sequenceShift;
    this.baseNextRowId = baseNextRowId;
    this.rowShift = rowShift;
    this.parents = parents;
    this.summaries = summaries;
  }

  /**
   * Where {@code delta} lands on {@code table}: its base if not {@code stale}, else a table that
   * changed since, where it must be mergeable ({@link #unmergeable} is null). {@code builder}
   * holds the table's manifest lists ({@code tableId}) as they are before the delta applies.
   */
  static Landing of(
      DecodedDelta delta, MetadataView table, boolean stale, CatalogState.Builder builder,
      int tableId) {
    Map<Long, AddSnapshotUpdate> adds = adds(delta);
    Long baseLastSequenceNumber = delta.baseLastSequenceNumber;
    long sequenceShift =
        table.formatVersion() >= 2 && baseLastSequenceNumber != null
            ? table.lastSequenceNumber() - baseLastSequenceNumber
            : 0L;
    Long baseNextRowId = delta.baseNextRowId;
    long rowShift =
        table.formatVersion() >= 3 && baseNextRowId != null
            ? table.nextRowId() - baseNextRowId
            : 0L;
    Map<Long, Long> parents = new HashMap<>();
    Map<Long, Map<String, String>> summaries = new HashMap<>();
    // Where the table moved, the branch each chain lands on, by its first new snapshot
    Map<Long, String> branches = stale ? branches(delta, adds, table) : null;
    Map<Long, String> chainBranches = chainBranches(delta.updates, adds);
    // The size of each new inline list where it lands, for its children's
    Map<Long, Integer> listSizes = new HashMap<>();
    for (AddSnapshotUpdate add : adds.values()) {
      Long parent = add.parentSnapshotId;
      boolean inDelta = parent != null && adds.containsKey(parent);
      long first = first(add.snapshotId, adds);
      if (branches != null && !inDelta) {
        // SnapshotProducer: the parent is the branch's latest snapshot (main's for a branch the
        // table lacks)
        Long head = latest(table, branches.getOrDefault(first, SnapshotRef.MAIN_BRANCH));
        if (!Objects.equals(head, parent)) {
          parents.put(add.snapshotId, head);
        }
        parent = head;
      }
      Map<String, String> previous =
          inDelta
              ? summaries.get(parent)
              : previous(chainBranches.get(first), parent, table);
      // The summary with its parent's extra entries, whose counts the totals move by
      Map<String, String> own =
          add.inheritsParentExtra ? add.summary(table, Map.of()) : add.summary;
      if (previous == null || own == null) {
        continue; // its parent's summary is gone, so it cannot land here (unresolved)
      }
      Map<String, String> counts = new HashMap<>();
      for (Map.Entry<String, List<String>> total : TOTALS.entrySet()) {
        String key = total.getKey();
        String value = total(
            previous.get(key), own.get(total.getValue().get(0)), own.get(total.getValue().get(1)));
        if (stale) {
          counts.put(key, value); // as Iceberg's retry counts it there, null for none
        } else if (add.stated) {
          derive(add, key, value, counts);
        }
      }
      if (add.manifestListSuffix.isEmpty()) {
        int parentSize;
        if (parent == null) {
          parentSize = 0;
        } else if (adds.containsKey(parent)) {
          parentSize = listSizes.getOrDefault(parent, 0);
        } else {
          parentSize = builder != null ? builder.snapshotManifestPaths(tableId, parent).size() : 0;
        }
        int[] manifests = manifestCounts(parentSize, add.snapshotId, delta.updates);
        listSizes.put(add.snapshotId, manifests[2]);
        for (int i = 0; i < 2; i++) {
          String key = InlineDeltaCodec.DERIVED_MANIFEST_COUNTS.get(i);
          String value = String.valueOf(manifests[i]);
          if (stale) {
            if (has(add, key)) {
              counts.put(key, value); // where the writer's summary has it
            }
          } else if (add.stated) {
            derive(add, key, value, counts);
          }
        }
      }
      Map<String, String> landed = add.summary(table, counts);
      if (landed != null) {
        summaries.put(add.snapshotId, landed);
      }
    }
    return new Landing(
        table,
        stale,
        adds.keySet(),
        baseLastSequenceNumber,
        sequenceShift,
        baseNextRowId,
        rowShift,
        parents,
        summaries);
  }

  /**
   * Why {@code delta} cannot replay on {@code table}, any version of the table, its base included,
   * or null if it can: what it names by reference is not there. Its manifests' names are under
   * the manifest prefix of the table its writer read (DecodedDelta#unresolvedNames). A
   * new snapshot may take its parent's extra summary entries, and name the manifests it removes by
   * their indices in its parent's list ({@code builder}'s lists of {@code tableId}): the parent its
   * writer read, which a delta on its base finds there, while a later version may have expired it.
   * A sealed snapshot the update brings back ({@code back}) is inline where the delta applies, as
   * {@link SnapshotSealing#reason} counts it (Bug 133 (bring-back parent read as gone)).
   */
  static String unresolved(
      DecodedDelta delta, MetadataView table, CatalogState.Builder builder, int tableId,
      List<SnapshotPages.BroughtBack> back) {
    String names = delta.unresolvedNames(builder.manifestListPrefix(tableId));
    if (names != null) {
      return names;
    }
    Map<Long, AddSnapshotUpdate> adds = adds(delta);
    Set<Long> broughtBack = new HashSet<>();
    for (SnapshotPages.BroughtBack brought : back) {
      broughtBack.add(brought.snapshotId);
    }
    for (AddSnapshotUpdate add : adds.values()) {
      if (add.inheritsParentExtra
          && (add.parentSnapshotId == null || adds.containsKey(add.parentSnapshotId)
              || (table.snapshot(add.parentSnapshotId) == null
                  && !broughtBack.contains(add.parentSnapshotId)))) {
        return "the parent whose summary entries its snapshot takes is gone";
      }
    }
    for (DeltaUpdate update : delta.updates) {
      if (update instanceof RemoveManifestUpdate
          && ((RemoveManifestUpdate) update).parentIndices != null
          && removed((RemoveManifestUpdate) update, adds, builder, tableId, back) == null) {
        // a parent the table keeps without its inline list: a move of the table to a metadata
        // file since its writer's read wrote the list to a file, which a return to inline storage
        // does not bring back (Bug 79's path), as the finalization's check says it
        AddSnapshotUpdate add = adds.get(((RemoveManifestUpdate) update).snapshotId);
        Long parent = add != null ? add.parentSnapshotId : null;
        if (parent != null && !adds.containsKey(parent) && table.snapshot(parent) != null
            && !builder.hasSnapshotManifests(tableId, parent) && !broughtBack.contains(parent)) {
          return "its parent has no inline manifest list where it lands";
        }
        return "the parent's list whose manifests it removes by index is gone";
      }
    }
    return null;
  }

  /**
   * What {@code remove} removes, matched as path ends ({@link RemoveManifestUpdate#removed}): its
   * indices name manifests of the list of its snapshot's parent as {@code adds} names it, which
   * must be one the table holds, or one the update brings back ({@code back}), not one the delta
   * adds. Null if they name what is not there.
   */
  private static List<String> removed(
      RemoveManifestUpdate remove, Map<Long, AddSnapshotUpdate> adds,
      CatalogState.Builder builder, int tableId, List<SnapshotPages.BroughtBack> back) {
    AddSnapshotUpdate add = adds.get(remove.snapshotId);
    Long parent = add != null ? add.parentSnapshotId : null;
    List<String> parentList = null;
    if (parent != null && !adds.containsKey(parent)) {
      if (builder.hasSnapshotManifests(tableId, parent)) {
        parentList = builder.snapshotManifestPaths(tableId, parent);
      } else {
        parentList = broughtBackList(parent, back, builder.manifestListPrefix(tableId));
      }
    }
    return remove.removed(parentList);
  }

  /** The manifest paths of {@code snapshotId}'s list if the update brings it back, else null. */
  private static List<String> broughtBackList(
      long snapshotId, List<SnapshotPages.BroughtBack> back, String prefix) {
    for (SnapshotPages.BroughtBack brought : back) {
      if (brought.snapshotId == snapshotId) {
        SnapshotPages.Leaf leaf =
            SnapshotPages.decodeLeaf(brought.leaf, prefix != null ? prefix : "");
        if (leaf.manifests == null) {
          return null;
        }
        List<String> paths = new ArrayList<>(leaf.manifests.size());
        for (ManifestFile manifest : leaf.manifests) {
          paths.add(manifest.path());
        }
        return paths;
      }
    }
    return null;
  }

  /**
   * Why {@code delta} cannot be finalized on {@code table}, a version of the table other than its
   * base, or null if it can. {@code builder} holds the table's manifest lists ({@code tableId}).
   * These are what the finalization needs, not what makes the merge correct: a conflict encoding
   * judges that, and must make each of them stable where it admits.
   *
   * <p>Two keep stable (S2) the verify of a record that names manifests other snapshots' lists
   * hold: one that brings sealed snapshots back ({@code back}), or whose list adds a manifest
   * another snapshot wrote that its parent's inline list does not name, applies only on its base.
   * Verify judges such an entry against the table's pool, whose entry for a path is every inline
   * list's (SnapshotPages.restatedByLeaf; ProtoCodec's restatesPooledManifest), and the pool holds
   * a path only while an inline list names it: the snapshots whose lists named it expire, or seal,
   * and a later version holds it no more, or holds another entry, which came back with another
   * list. A record rejected for restating the pool's entry would pass where a copy of it lands then
   * (Bug 185 (late copy passed pool check)). On its base the table is as its writer read it, and a
   * table's state at a version never changes. A manifest its parent's inline list names (one it
   * keeps, in another place in its list) has that list's entry in the pool wherever that list is
   * inline, and the delta does not resolve elsewhere ({@link #unresolved}, or "its parent has no
   * inline manifest list"; a parent inline at the record's base whose list leaves inline storage
   * comes back inline only with its block, which the sealing line crossed since that base and
   * {@link SnapshotSealing#crossedSinceBase} refuses). No writer's merged record is refused: a
   * writer brings back a sealed snapshot only for a ref it resets onto one, which Iceberg commits
   * once, for a staged snapshot's parent, or for the parent of a snapshot it adds to a branch,
   * which a merge replaces with the branch's head ("its parent has no inline manifest list"); and
   * of the manifests other snapshots wrote, its lists add those its parent's list keeps, and a list
   * whose parent's is not inline, sent whole, which no merge builds on.
   *
   * <p>A chain re-parented onto its branch's head builds on the head's inline list, and needs one
   * of each snapshot its branch added since the record's base back to its parent too ({@link
   * #inlineSinceBase}): the head moves, and the history since the base holds every head an earlier
   * copy of the record met.
   */
  static String unmergeable(
      DecodedDelta delta, MetadataView table, CatalogState.Builder builder, int tableId,
      List<SnapshotPages.BroughtBack> back) {
    return unmergeable(delta, table, builder, tableId, back, null);
  }

  /**
   * {@link #unmergeable(DecodedDelta, MetadataView, CatalogState.Builder, int, List)}, setting
   * {@code admitted[0]}, if {@code admitted} is not null, to the delta's landing on {@code table}
   * where it can be finalized there: the {@link #of} its apply would build again.
   */
  static String unmergeable(
      DecodedDelta delta, MetadataView table, CatalogState.Builder builder, int tableId,
      List<SnapshotPages.BroughtBack> back, Landing[] admitted) {
    String unresolved = unresolved(delta, table, builder, tableId, back);
    if (unresolved != null) {
      return unresolved;
    }
    Map<Long, AddSnapshotUpdate> adds = adds(delta);
    Map<Long, String> branches = branches(delta, adds, table);
    if (branches == null) {
      return "a ref it moves to a new snapshot is a tag, or two branches it moves share a chain";
    }
    Landing landing = of(delta, table, true, builder, tableId);
    String why = unmergeable(delta, table, builder, tableId, back, adds, landing);
    if (why == null && admitted != null) {
      admitted[0] = landing;
    }
    return why;
  }

  /** Why {@code delta} cannot be finalized where it lands, as {@code landing}; null if it can. */
  private static String unmergeable(
      DecodedDelta delta, MetadataView table, CatalogState.Builder builder, int tableId,
      List<SnapshotPages.BroughtBack> back, Map<Long, AddSnapshotUpdate> adds, Landing landing) {
    boolean moved = landing.sequenceShift != 0 || landing.rowShift != 0;
    if (adds.size() > 1 && (moved || !landing.parents.isEmpty())) {
      // A later snapshot's manifests may hold the earlier ones' entries, with their sequence
      // numbers and row ids written in the manifest files.
      return "it adds more than one snapshot to a table that has moved";
    }
    if (!adds.isEmpty() && table.formatVersion() >= 3 && delta.baseNextRowId == null) {
      return "its base had no row lineage";
    }
    if (!back.isEmpty()) {
      // whose lists verify judged against the pool where it lands, which may have lost a path
      // its base held
      return "it brings back sealed snapshots";
    }
    Map<String, ManifestFile> pool = builder.manifestPool(tableId);
    String prefix = Objects.requireNonNullElse(builder.manifestListPrefix(tableId), "");
    ParentLists parentLists = new ParentLists(adds, builder, tableId);
    for (DeltaUpdate update : delta.updates) {
      if (update instanceof InlineDeltaCodec.AddSchemaUpdate
          || update instanceof InlineDeltaCodec.AddPartitionSpecUpdate
          || update instanceof InlineDeltaCodec.AddSortOrderUpdate) {
        return "it numbers a new schema, spec or sort order on its base";
      } else if (update instanceof InlineDeltaCodec.RemoveSchemasUpdate
          || update instanceof InlineDeltaCodec.RemovePartitionSpecsUpdate) {
        // a commit since may use them (an expiry's snapshots are its witness's to judge)
        return "it removes what it found unused on its base";
      } else if (update instanceof InlineDeltaCodec.SetCurrentSchemaUpdate) {
        if (table.schema(((InlineDeltaCodec.SetCurrentSchemaUpdate) update).schemaId)
            == null) {
          return "its schema is gone";
        }
      } else if (update instanceof InlineDeltaCodec.SetDefaultSpecUpdate) {
        if (table.spec(((InlineDeltaCodec.SetDefaultSpecUpdate) update).specId) == null) {
          return "its partition spec is gone";
        }
      } else if (update instanceof InlineDeltaCodec.SetDefaultSortOrderUpdate) {
        if (table.sortOrder(((InlineDeltaCodec.SetDefaultSortOrderUpdate) update).orderId)
            == null) {
          return "its sort order is gone";
        }
      } else if (update instanceof SetSnapshotRefUpdate) {
        long target = ((SetSnapshotRefUpdate) update).snapshotId;
        if (!adds.containsKey(target) && table.snapshot(target) == null) {
          return "it sets a ref to a snapshot the table no longer has";
        }
      } else if (update instanceof AddManifestUpdate) {
        ManifestFile manifest =
            landing.manifest(InlineDeltaCodec.resolve(((AddManifestUpdate) update).manifest, prefix));
        if (table.spec(manifest.partitionSpecId()) == null) {
          return "a manifest's partition spec is gone";
        }
        // content regenerates only with the schema it was written with, which a schema change and
        // an expiry since may have removed (its writer's retry writes the manifest to its file)
        InlineManifests.Content content = InlineManifests.contentOf(manifest);
        if (content != null && table.schema(content.schemaId()) == null) {
          return "a manifest's schema is gone";
        }
        ManifestFile held = pool.get(manifest.path());
        if (adds.containsKey(manifest.snapshotId())) {
          if (held != null) {
            return "a manifest it wrote is in the table already";
          }
        } else if (!parentLists.keeps((AddManifestUpdate) update, manifest.path())) {
          // verify judges its entry against the pool where it lands, which may have lost the path
          // its base held, or hold another entry for it since
          return "it adds another snapshot's manifest its parent's list does not name";
        } else if (held != null && !Objects.equals(held.firstRowId(), manifest.firstRowId())) {
          // its snapshot gave row ids to a manifest it kept, which the table's lists hold with
          // others: they share one entry per path (design.md I3a)
          return "it gives row ids to a manifest the table's lists hold with others";
        }
      }
    }
    Set<Long> chained = chained(delta, adds);
    for (AddSnapshotUpdate add : adds.values()) {
      if (table.snapshot(add.snapshotId) != null) {
        return "its snapshot id is in the table already";
      }
      if (add.schemaId != null && table.schema(add.schemaId) == null) {
        return "its snapshot's schema is gone";
      }
      if (!add.manifestListSuffix.isEmpty()
          && (moved || landing.parents.containsKey(add.snapshotId))) {
        return "its manifest list is a file, written for its base";
      }
      if (!chained.contains(add.snapshotId)) {
        // A staged snapshot: its record names no branch, and Iceberg stages it on its producer's
        // (its parent that branch's head, main's if the table lacks it; its totals counted from
        // that head, from 0 if it has none), which a table changed since may have moved, or main
        // alone (Bug 132 (staged snapshot merged as main's)). One whose parent is another new
        // snapshot of the record, a transaction's append main moves to, is on no chain either:
        // its parent says nothing of the branch it was staged on (Bug 134 (staged snapshot on new
        // parent merged))
        return "it stages a snapshot, whose branch it does not name";
      }
    }
    for (Map.Entry<Long, Long> head : landing.parents.entrySet()) {
      long first = head.getKey();
      // A snapshot with no parent moved onto a ref the table has here starts a fresh history (a
      // replace's does), a reset that TableChange makes commit once (Bug 73 (replace merged as
      // append)); one that gets here is a table's first commit to a branch the table lacks, which
      // Iceberg's retry starts from main's head, as this finalizes it.
      Long parent = adds.get(first).parentSnapshotId;
      if (head.getValue() != null && !builder.hasSnapshotManifests(tableId, head.getValue())) {
        return "the head of its branch has no inline manifest list";
      }
      if (!inlineSinceBase(head.getValue(), parent, delta.baseLastSequenceNumber, table, builder,
          tableId)) {
        // the head a copy of it landing earlier met may be among them (Bug 187 (late copy
        // passed head check))
        return "its branch's history back to its parent has a snapshot without an inline"
            + " manifest list";
      }
      if (parent != null && !builder.hasSnapshotManifests(tableId, parent)) {
        // its delta's manifests are relative to the parent's inline list; without one it sent
        // its whole list
        return "its parent has no inline manifest list";
      }
      List<String> headList = landing.parentList(adds.get(first), builder, tableId);
      for (DeltaUpdate update : delta.updates) {
        if (update instanceof RemoveManifestUpdate
            && ((RemoveManifestUpdate) update).snapshotId == first) {
          // one pass over the head's list, not one per removed manifest (ManifestSuffixes)
          List<String> removed =
              removed((RemoveManifestUpdate) update, adds, builder, tableId, back);
          if (ManifestSuffixes.firstEndingNone(removed, headList) != null) {
            return "a manifest it removes is not in its branch's head";
          }
        }
      }
    }
    for (AddSnapshotUpdate add : adds.values()) {
      Long parent = landing.parent(add);
      if (add.manifestListSuffix.isEmpty() && parent != null && !adds.containsKey(parent)
          && !builder.hasSnapshotManifests(tableId, parent)) {
        // replay builds its list on its parent's inline list where it lands, and its delta's
        // manifests are relative to the one its writer read: an eviction since wrote that list to
        // a file and dropped it, which a return to inline storage does not bring back (Bug 79)
        return "its parent has no inline manifest list where it lands";
      }
    }
    if (adds.size() == 1 && (moved || !landing.parents.isEmpty())) {
      // its snapshot's list is not the one its writer committed: another parent's, or the same
      // on a table whose sequence numbers and row ids moved
      AddSnapshotUpdate add = adds.values().iterator().next();
      if (table.formatVersion() < 3
          && add.footprint != null && add.footprint.kind == Footprint.Kind.BLIND) {
        return null; // retryChanges reads nothing of a blind producer's list on v2
      }
      if (blindOnNumberedLists(add, delta, builder, tableId)) {
        String verdict = landing.addedWithoutRowIds(add, delta, prefix);
        if (NativeDelta.CHECK) {
          List<ManifestFile> list = landing.list(add, delta, builder, tableId, prefix);
          String whole = list == null
              ? "its snapshot's list names a manifest the table lacks"
              : retryChanges(list, add, table);
          if (!Objects.equals(verdict, whole)) {
            throw new org.intentlog.ReplayCheckError("A blind append's merge judged from what it"
                + " adds says " + verdict + ", from its whole list " + whole);
          }
        }
        return verdict;
      }
      List<ManifestFile> list = landing.list(add, delta, builder, tableId, prefix);
      if (list == null) {
        return "its snapshot's list names a manifest the table lacks";
      }
      return retryChanges(list, add, table);
    }
    return null;
  }

  /** {@link #retryChanges}' reason for a list that keeps data manifests without row ids. */
  private static final String UNNUMBERED =
      "its list keeps data manifests without row ids, which its retry would give ids";

  /**
   * Whether the merge of {@code add}, a blind producer's snapshot that removes nothing from its
   * parent's list, on a v3 table whose pool holds no data manifest without a row id, is judged
   * by what the delta adds alone ({@link #addedWithoutRowIds}): the list it lands with is its
   * parent's inline list there, whose every path the pool holds (CheckpointRoundTrip's
   * malformedLists), each with a row id, and the manifests it adds; and {@link #retryChanges}
   * reads of a blind producer's list only the data manifests without row ids. So the verdict is
   * {@link #list}'s and retryChanges' without building the list, a lookup in the pool for each of
   * its parent's manifests (which, with the replay check, is built and judged too, and must agree).
   */
  private static boolean blindOnNumberedLists(
      AddSnapshotUpdate add, DecodedDelta delta, CatalogState.Builder builder, int tableId) {
    if (add.footprint == null || add.footprint.kind != Footprint.Kind.BLIND) {
      return false;
    }
    for (DeltaUpdate update : delta.updates) {
      if (update instanceof RemoveManifestUpdate
          && ((RemoveManifestUpdate) update).snapshotId == add.snapshotId) {
        return false;
      }
    }
    return builder.poolUnnumbered(tableId) == 0;
  }

  /**
   * {@link #UNNUMBERED} if a data manifest {@code add}'s snapshot adds has no row id where it
   * lands, else null.
   */
  private String addedWithoutRowIds(AddSnapshotUpdate add, DecodedDelta delta, String prefix) {
    for (DeltaUpdate update : delta.updates) {
      if (update instanceof AddManifestUpdate
          && ((AddManifestUpdate) update).snapshotId == add.snapshotId) {
        ManifestFile manifest =
            manifest(InlineDeltaCodec.resolve(((AddManifestUpdate) update).manifest, prefix));
        if (manifest.content() == ManifestContent.DATA && manifest.firstRowId() == null) {
          return UNNUMBERED;
        }
      }
    }
    return null;
  }

  /**
   * The inline lists the delta's new snapshots build on, as the table holds them before the delta:
   * which of the manifests other snapshots wrote a new snapshot's list keeps from there ({@link
   * #unmergeable}).
   */
  private static final class ParentLists {
    private final Map<Long, AddSnapshotUpdate> adds;
    private final CatalogState.Builder builder;
    private final int tableId;
    // each parent's paths, made as first asked
    private final Map<Long, Set<String>> paths = new HashMap<>();

    ParentLists(Map<Long, AddSnapshotUpdate> adds, CatalogState.Builder builder, int tableId) {
      this.adds = adds;
      this.builder = builder;
      this.tableId = tableId;
    }

    /**
     * Whether the inline list of the first ancestor the delta does not add of the snapshot {@code
     * update} adds a manifest to (its parent, or its chain of new snapshots' first one's) names
     * {@code path}: a manifest the snapshot keeps from there, in another place in its list (its
     * writer sends a list whose kept manifests moved whole). The table's pool holds such a path
     * with that list's entry on every version where the list is inline, so verify's check of the
     * entry the delta gives it (restatesPooledManifest) says the same on each. False where that
     * ancestor has no inline list, or there is none.
     */
    boolean keeps(AddManifestUpdate update, String path) {
      AddSnapshotUpdate add = adds.get(update.snapshotId);
      Long parent = add != null ? add.parentSnapshotId : null;
      Set<Long> seen = new HashSet<>();
      while (parent != null && adds.containsKey(parent) && seen.add(parent)) {
        parent = adds.get(parent).parentSnapshotId;
      }
      if (parent == null || adds.containsKey(parent)
          || !builder.hasSnapshotManifests(tableId, parent)) {
        return false;
      }
      return paths
          .computeIfAbsent(parent, p -> new HashSet<>(builder.snapshotManifestPaths(tableId, p)))
          .contains(path);
    }
  }

  /**
   * Whether each snapshot of a branch's history from its head {@code head} back to the record's
   * parent {@code parent} that the table numbered after the record's base's last sequence number
   * has an inline manifest list where the record lands: those its branch's advances since its base
   * added ({@link #unmergeable}, which checks the head too). The walk ends at the parent, at a
   * snapshot numbered at or below {@code baseLastSequenceNumber} (one the table held at the base,
   * which only a reset puts on the branch's history), or at one the table does not hold inline; on
   * a table without sequence numbers (v1), or for a delta that does not say its base's, only at the
   * parent or such a snapshot.
   *
   * <p>A merge builds its snapshot's list on the head's inline list (replay never reads a list
   * file), and the head moves: a record refused because its branch's head had a list file (one a
   * writer that does not inline lists committed) would pass once a writer that does appended on
   * that head, sending its whole list, and a copy of it landing then would apply (Bug 187 (late
   * copy passed head check)). Its branch's history since its base only grows while the record's
   * witness holds: an advance adds a snapshot on the head (a writer's builds on it, as Landing
   * re-parents a merged one), and a reset of the branch every merging encoding reads, so the head
   * an earlier copy met stays on it. Its snapshots stay in the table: a removal of one numbered
   * after the base, which may be the record's own retry's, its witness reads (ConcernEncoding.Kept,
   * or any removal), and the sealing line passing one {@link SnapshotSealing#crossedSinceBase}
   * refuses. And a list file never becomes inline: a full update alone could make one so, which
   * changes every stamp. So a record refused here stays refused on any later version (S2). For a
   * branch the table lacks the head is main's, whose resets the record's witness reads ({@link
   * ConcernVectorEncoding#mainResets}).
   */
  private static boolean inlineSinceBase(
      Long head, Long parent, Long baseLastSequenceNumber, MetadataView table,
      CatalogState.Builder builder, int tableId) {
    boolean numbered = table.formatVersion() >= 2 && baseLastSequenceNumber != null;
    Set<Long> seen = new HashSet<>();
    for (Long at = head; at != null && !at.equals(parent) && seen.add(at); ) {
      Snapshot snapshot = table.snapshot(at);
      if (snapshot == null || (numbered && snapshot.sequenceNumber() <= baseLastSequenceNumber)) {
        return true; // sealed or removed: the sealing line's and the witness's; or before its base
      }
      if (!builder.hasSnapshotManifests(tableId, at)) {
        return false;
      }
      at = snapshot.parentId();
    }
    return true;
  }

  /**
   * Why Iceberg's retry would change {@code list}, the manifest list of {@code add}'s snapshot
   * where it lands on {@code table}, beyond what its delta says; null if it would not.
   *
   * <ul>
   *   <li>In v3, a commit gives row ids to the data manifests of its list that have none (written
   *       before the table's upgrade), which only a head the delta did not see can hold.
   *   <li>A merging producer (MergingSnapshotProducer) drops the delete files whose data sequence
   *       numbers are older than every data file its list keeps, and than the table's last
   *       sequence number: they can apply to no row. A manifest without live files holds no data
   *       file, whatever its sequence numbers (the commit's that wrote it; Iceberg issue C41): a
   *       merge keeps those of the list it lands on, which the retry drops. It reads the delete
   *       manifests that may hold files it removes, which, as it removes any data file, is every
   *       one (a deletion vector of the file may be in any). So where the oldest data, or the
   *       table's last sequence number, moved past a delete manifest's oldest file, its retry may
   *       drop files the delta does not. A blind producer (a fast or merge append) removes
   *       nothing, so drops nothing.
   * </ul>
   */
  private static String retryChanges(
      List<ManifestFile> list, AddSnapshotUpdate add, MetadataView table) {
    if (table.formatVersion() >= 3) {
      for (ManifestFile manifest : list) {
        if (manifest.content() == ManifestContent.DATA && manifest.firstRowId() == null) {
          return UNNUMBERED;
        }
      }
    }
    if (add.footprint != null && add.footprint.kind == Footprint.Kind.BLIND) {
      return null;
    }
    // MergingSnapshotProducer.apply: the oldest data sequence number, of the data manifests it
    // keeps with live files (a new data file's is the commit's, or one it keeps from an older
    // snapshot)
    long oldestData = table.lastSequenceNumber();
    for (ManifestFile manifest : list) {
      if (manifest.content() == ManifestContent.DATA
          && (manifest.hasAddedFiles() || manifest.hasExistingFiles())
          && manifest.minSequenceNumber() >= 0) {
        oldestData = Math.min(oldestData, manifest.minSequenceNumber());
      }
    }
    for (ManifestFile manifest : list) {
      if (manifest.content() == ManifestContent.DELETES
          && (manifest.hasAddedFiles() || manifest.hasExistingFiles())
          && manifest.minSequenceNumber() > 0
          && manifest.minSequenceNumber() < oldestData) {
        return "its retry would drop delete files older than every data file it keeps";
      }
    }
    return null;
  }

  /**
   * The paths of the list that {@code add}'s snapshot starts from: its parent's inline list where
   * it lands (empty if it has none).
   */
  private List<String> parentList(
      AddSnapshotUpdate add, CatalogState.Builder builder, int tableId) {
    Long parent = parent(add);
    return parent != null ? builder.snapshotManifestPaths(tableId, parent) : List.of();
  }

  /**
   * {@code add}'s snapshot's manifest list where it lands, as replay builds it ({@code
   * InlineDeltaCodec.NewSnapshotManifests}): its parent's inline list there, less the manifests
   * the delta removes from it, with those it adds, finalized; in no order. Null if the parent's
   * list names a manifest the table's pool lacks.
   */
  private List<ManifestFile> list(
      AddSnapshotUpdate add,
      DecodedDelta delta,
      CatalogState.Builder builder,
      int tableId,
      String prefix) {
    Map<String, ManifestFile> pool = builder.manifestPool(tableId);
    List<String> paths = new ArrayList<>(parentList(add, builder, tableId));
    List<ManifestFile> list = new ArrayList<>();
    Map<Long, AddSnapshotUpdate> adds = adds(delta);
    for (DeltaUpdate update : delta.updates) {
      if (update instanceof RemoveManifestUpdate
          && ((RemoveManifestUpdate) update).snapshotId == add.snapshotId) {
        // applied: what the update brings back is in the builder's lists by now
        ManifestSuffixes.removeEndingWith(
            paths, removed((RemoveManifestUpdate) update, adds, builder, tableId, List.of()));
      } else if (update instanceof AddManifestUpdate
          && ((AddManifestUpdate) update).snapshotId == add.snapshotId) {
        list.add(manifest(InlineDeltaCodec.resolve(((AddManifestUpdate) update).manifest, prefix)));
      }
    }
    for (String path : paths) {
      ManifestFile manifest = pool.get(path);
      if (manifest == null) {
        return null;
      }
      list.add(manifest);
    }
    return list;
  }

  /**
   * Whether {@code other}, built from the same delta, lands it as this does: the same shifts,
   * parents and summaries, on a table at the same last-updated-ms (the replay check of a landing
   * verify kept for its apply).
   */
  boolean sameAs(Landing other) {
    return stale == other.stale
        && added.equals(other.added)
        && Objects.equals(baseLastSequenceNumber, other.baseLastSequenceNumber)
        && sequenceShift == other.sequenceShift
        && Objects.equals(baseNextRowId, other.baseNextRowId)
        && rowShift == other.rowShift
        && parents.equals(other.parents)
        && summaries.equals(other.summaries)
        && table.lastUpdatedMillis() == other.table.lastUpdatedMillis()
        && table.lastSequenceNumber() == other.table.lastSequenceNumber();
  }

  /** Whether the table's version moved since the delta's base. */
  boolean stale() {
    return stale;
  }

  /** The table's last-updated-ms after the delta: the writer's, no earlier than the table's. */
  long lastUpdatedMillis(long writer) {
    return stale ? Math.max(writer, table.lastUpdatedMillis()) : writer;
  }

  /** The timestamp of a snapshot the delta adds, at {@code writer} on its base. */
  long timestamp(long writer) {
    return stale ? Math.max(writer, table.lastUpdatedMillis()) : writer;
  }

  /** The parent of {@code add}'s snapshot. */
  Long parent(AddSnapshotUpdate add) {
    return parents.containsKey(add.snapshotId) ? parents.get(add.snapshotId) : add.parentSnapshotId;
  }

  /** The first row id of {@code add}'s snapshot. */
  Long firstRowId(AddSnapshotUpdate add) {
    return add.firstRowId != null ? add.firstRowId + rowShift : null;
  }

  /**
   * The summary of {@code add}'s snapshot where it lands: its stated entries, its parent's extra
   * entries if it takes them, and its derived counts: on its base each one its record leaves out,
   * as its writer had it; on a changed table its totals counted from its branch's head there, as
   * {@code SnapshotProducer.summary} counts them, and its manifest counts counted on its list
   * there.
   */
  Map<String, String> summary(AddSnapshotUpdate add) {
    Map<String, String> summary = summaries.get(add.snapshotId);
    if (summary == null && (add.inheritsParentExtra || add.stated)) {
      // an admitted delta resolves where it lands (unresolved)
      throw new IllegalStateException(
          "Snapshot " + add.snapshotId + " takes the summary of a parent the table lacks");
    }
    return summary != null ? summary : add.summary;
  }

  /**
   * The summary the totals of a new snapshot whose parent is not one its delta adds count from
   * ({@code SnapshotProducer.summary}): none (every total from 0) for a snapshot with no parent or
   * one that starts its chain's branch, {@code branch}, which {@code table} lacks; else its
   * parent's summary there, {@code parent} ({@link #parent}), empty if it has none.
   */
  private static Map<String, String> previous(String branch, Long parent, MetadataView table) {
    if (parent == null || (branch != null && table.ref(branch) == null)) {
      return zeros();
    }
    Snapshot snapshot = table.snapshot(parent);
    Map<String, String> summary = snapshot != null ? snapshot.summary() : null;
    return summary != null ? summary : ImmutableMap.of();
  }

  /**
   * Puts in {@code counts} the derived count {@code key} of {@code add}'s snapshot on its base,
   * {@code value} (null: replay derives none), unless the record states it or names it absent.
   *
   * @throws ProtoCodec.UndefinedValueException for a count no writer sends: one stated as replay
   *     derives it, or named absent where replay derives none
   */
  private static void derive(
      AddSnapshotUpdate add, String key, String value, Map<String, String> counts) {
    String stated = add.summary.get(key);
    if (stated != null) {
      if (stated.equals(value)) {
        throw new ProtoCodec.UndefinedValueException(
            "delta: snapshot " + add.snapshotId + " states " + key + " " + stated
                + ", which replay derives on its base");
      }
    } else if (add.absentCounts.contains(key)) {
      if (value == null) {
        throw new ProtoCodec.UndefinedValueException(
            "delta: snapshot " + add.snapshotId + " names " + key
                + " absent, which replay derives none of on its base");
      }
    } else if (value != null) {
      counts.put(key, value);
    }
  }

  /** Whether {@code add}'s summary has derived count {@code key}: stated, or left to replay. */
  private static boolean has(AddSnapshotUpdate add, String key) {
    return add.stated ? !add.absentCounts.contains(key) : add.summary.containsKey(key);
  }

  /**
   * The manifests of the inline list of new snapshot {@code snapshotId} where it lands ({@code
   * SnapshotProducer.buildManifestCountSummary}): those carrying its id, created; those carrying
   * another, kept; and the list's size, for a child of the delta to count from. The list is its
   * parent's inline list there, of {@code parentSize} (0 for none), less the manifests the delta
   * removes from it, with those it adds ({@code NewSnapshotManifests}). Counted from the parent
   * list's size and the delta's manifest updates, not from the list: the parent's may be a change
   * of its own parent's that no read has made yet ({@link ManifestLists#changed}), and each
   * manifest it holds carries an earlier snapshot's id. What the delta removed, rewrote or folded
   * is its own, and so is {@code manifests-replaced}.
   */
  static int[] manifestCounts(int parentSize, long snapshotId, List<DeltaUpdate> updates) {
    int size = parentSize;
    int created = 0;
    int kept = parentSize;
    for (DeltaUpdate update : updates) {
      if (update instanceof RemoveManifestUpdate
          && ((RemoveManifestUpdate) update).snapshotId == snapshotId) {
        RemoveManifestUpdate remove = (RemoveManifestUpdate) update;
        int removed = (remove.manifestPathSuffix != null ? 1 : 0)
            + (remove.parentIndices != null ? remove.parentIndices.length : 0);
        size -= removed;
        kept -= removed;
      } else if (update instanceof AddManifestUpdate
          && ((AddManifestUpdate) update).snapshotId == snapshotId) {
        Long writtenBy = ((AddManifestUpdate) update).manifest.snapshotId();
        size += 1;
        if (writtenBy != null && writtenBy == snapshotId) {
          created += 1;
        } else if (writtenBy != null) {
          kept += 1;
        }
      }
    }
    return new int[] {created, kept, size};
  }

  /** A writer's summary of a new snapshot as its record states it ({@link #elide}). */
  static final class Elided {
    /** The summary less the derived counts replay derives on the base as it has them. */
    final Map<String, String> summary;
    /** The derived counts it lacks where replay derives one on the base, in field order. */
    final List<String> absent;

    private Elided(Map<String, String> summary, List<String> absent) {
      this.summary = summary;
      this.absent = absent;
    }
  }

  /**
   * Each new snapshot's summary in {@code updates}, a delta its writer computed on {@code base}, as
   * its record states it: each derived count ({@link InlineDeltaCodec#DERIVED_COUNTS}) that replay
   * derives on the base as the summary has it is left out, and each one the summary lacks where
   * replay derives one is named absent. Replay's derivation on the base ({@link #of}), from the
   * same inputs: the summaries the totals count from (a parent the delta adds has its writer's
   * whole summary), and the inline lists of the base's snapshots, of {@code listSizes} each (0 for
   * a snapshot with a list file). A snapshot whose update is already stated is not among them.
   *
   * @throws IllegalArgumentException for a snapshot whose parent is the base's, encoded without
   *     the base or its lists' sizes
   */
  static Map<Long, Elided> elide(
      List<DeltaUpdate> updates, MetadataView base,
      java.util.function.LongToIntFunction listSizes) {
    Map<Long, AddSnapshotUpdate> adds = adds(updates);
    Map<Long, String> chainBranches = chainBranches(updates, adds);
    Map<Long, Map<String, String>> whole = new HashMap<>();
    Map<Long, Integer> sizes = new HashMap<>();
    Map<Long, Elided> elided = new HashMap<>();
    for (AddSnapshotUpdate add : adds.values()) {
      if (add.stated) {
        continue;
      }
      Map<String, String> summary = add.summary;
      Long parent = add.parentSnapshotId;
      boolean inDelta = parent != null && adds.containsKey(parent);
      Map<String, String> previous;
      if (inDelta) {
        previous = whole.get(parent);
        Preconditions.checkArgument(previous != null,
            "Snapshot %s has a parent whose update is stated: %s", add.snapshotId, parent);
      } else {
        Preconditions.checkArgument(parent == null || base != null,
            "Snapshot %s is encoded without the base that holds its parent %s",
            add.snapshotId, parent);
        previous = previous(chainBranches.get(first(add.snapshotId, adds)), parent, base);
      }
      Map<String, String> derived = new HashMap<>();
      for (Map.Entry<String, List<String>> total : TOTALS.entrySet()) {
        derived.put(total.getKey(), total(previous.get(total.getKey()),
            summary.get(total.getValue().get(0)), summary.get(total.getValue().get(1))));
      }
      if (add.manifestListSuffix.isEmpty()) {
        int parentSize;
        if (parent == null) {
          parentSize = 0;
        } else if (inDelta) {
          parentSize = sizes.getOrDefault(parent, 0);
        } else {
          Preconditions.checkArgument(listSizes != null,
              "Snapshot %s is encoded without the size of its parent's list", add.snapshotId);
          parentSize = listSizes.applyAsInt(parent);
        }
        int[] manifests = manifestCounts(parentSize, add.snapshotId, updates);
        sizes.put(add.snapshotId, manifests[2]);
        for (int i = 0; i < 2; i++) {
          derived.put(
              InlineDeltaCodec.DERIVED_MANIFEST_COUNTS.get(i), String.valueOf(manifests[i]));
        }
      }
      Map<String, String> stated = new LinkedHashMap<>(summary);
      List<String> absent = new ArrayList<>();
      for (String key : InlineDeltaCodec.DERIVED_ORDER) {
        if (!derived.containsKey(key)) {
          continue; // a list file's manifest counts: stated, as any count
        }
        String value = summary.get(key);
        String count = derived.get(key);
        if (value == null) {
          if (count != null) {
            absent.add(key);
          }
        } else if (value.equals(count)) {
          stated.remove(key);
        }
      }
      whole.put(add.snapshotId, summary);
      elided.put(add.snapshotId, new Elided(stated, List.copyOf(absent)));
    }
    return elided;
  }

  /** The totals a branch with no head starts from. */
  private static Map<String, String> zeros() {
    Map<String, String> zeros = new HashMap<>();
    for (String total : TOTALS.keySet()) {
      zeros.put(total, "0");
    }
    return zeros;
  }

  /** {@code SnapshotProducer.updateTotal}: a total moved by what a snapshot added and removed. */
  private static String total(String previous, String added, String removed) {
    if (previous == null) {
      return null;
    }
    try {
      long total = Long.parseLong(previous);
      if (total >= 0 && added != null) {
        total += Long.parseLong(added);
      }
      if (total >= 0 && removed != null) {
        total -= Long.parseLong(removed);
      }
      return total >= 0 ? String.valueOf(total) : null;
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /**
   * {@code manifest}, as the delta lists it, with the sequence numbers and first row id the delta
   * assigned moved to where it lands: a manifest one of its snapshots wrote numbers its entries
   * after the base's last sequence number, and one it wrote, or kept without row ids, has ids from
   * the base's next row id.
   */
  ManifestFile manifest(ManifestFile manifest) {
    if (sequenceShift == 0 && rowShift == 0) {
      return manifest;
    }
    long sequenceNumber = manifest.sequenceNumber();
    long minSequenceNumber = manifest.minSequenceNumber();
    if (baseLastSequenceNumber != null && added.contains(manifest.snapshotId())) {
      if (sequenceNumber > baseLastSequenceNumber) {
        sequenceNumber += sequenceShift;
      }
      if (minSequenceNumber > baseLastSequenceNumber) {
        minSequenceNumber += sequenceShift;
      }
    }
    // ids from the base's next row id on are ones the delta gave: to a manifest it wrote, or to one
    // it kept that had none
    Long firstRowId = manifest.firstRowId();
    if (firstRowId != null && baseNextRowId != null && firstRowId >= baseNextRowId) {
      firstRowId += rowShift;
    }
    if (sequenceNumber == manifest.sequenceNumber()
        && minSequenceNumber == manifest.minSequenceNumber()
        && Objects.equals(firstRowId, manifest.firstRowId())) {
      return manifest;
    }
    return InlineDeltaCodec.manifestFile(
        manifest, manifest.path(), sequenceNumber, minSequenceNumber, firstRowId);
  }

  /**
   * {@code update}, where the table moved: a branch it advances keeps its retention there, and one
   * the table lacks there is created with none, as a producer's commit creates a branch (only
   * {@code manageSnapshots}, which no encoding admits on a changed table, sets retention).
   */
  SetSnapshotRefUpdate ref(SetSnapshotRefUpdate update) {
    if (!stale || !added.contains(update.snapshotId)) {
      return update;
    }
    SnapshotRef current = table.ref(update.refName);
    return new SetSnapshotRefUpdate(
        update.refName,
        update.snapshotId,
        update.refType,
        current != null && current.minSnapshotsToKeep() != null ? current.minSnapshotsToKeep() : 0,
        current != null && current.maxSnapshotAgeMs() != null ? current.maxSnapshotAgeMs() : 0L,
        current != null && current.maxRefAgeMs() != null ? current.maxRefAgeMs() : 0L);
  }

  /** The delta's new snapshots by id, in its order. */
  private static Map<Long, AddSnapshotUpdate> adds(DecodedDelta delta) {
    return adds(delta.updates);
  }

  /** The new snapshots of {@code updates} by id, in their order. */
  private static Map<Long, AddSnapshotUpdate> adds(List<DeltaUpdate> updates) {
    Map<Long, AddSnapshotUpdate> adds = new LinkedHashMap<>();
    for (DeltaUpdate update : updates) {
      if (update instanceof AddSnapshotUpdate) {
        adds.put(((AddSnapshotUpdate) update).snapshotId, (AddSnapshotUpdate) update);
      }
    }
    return adds;
  }

  /**
   * The branch each chain the delta moves a ref to belongs to, by the chain's first new snapshot;
   * null if a ref it moves to a new snapshot is a tag, here or in the delta, or two branches share
   * a chain. A chain is a ref's new snapshot and its new ancestors.
   */
  private static Map<Long, String> branches(
      DecodedDelta delta, Map<Long, AddSnapshotUpdate> adds, MetadataView table) {
    Map<Long, String> branches = new HashMap<>();
    for (DeltaUpdate update : delta.updates) {
      if (!(update instanceof SetSnapshotRefUpdate)
          || !adds.containsKey(((SetSnapshotRefUpdate) update).snapshotId)) {
        continue;
      }
      SetSnapshotRefUpdate ref = (SetSnapshotRefUpdate) update;
      SnapshotRef current = table.ref(ref.refName);
      if (!"branch".equals(ref.refType) || (current != null && !current.isBranch())) {
        return null;
      }
      long first = first(ref.snapshotId, adds);
      String other = branches.put(first, ref.refName);
      if (other != null && !other.equals(ref.refName)) {
        return null;
      }
    }
    return branches;
  }

  /**
   * The branch each chain of new snapshots the delta moves a branch to is on, by the chain's first
   * new snapshot: the one branch the delta moves to the chain's snapshots; none for a chain it
   * moves no branch to (a staged snapshot's) or several. Tags do not count: a chain a tag names is
   * a branch's or staged, and on a changed table refused ({@link #unmergeable}).
   */
  private static Map<Long, String> chainBranches(
      List<DeltaUpdate> updates, Map<Long, AddSnapshotUpdate> adds) {
    Map<Long, String> branches = new HashMap<>();
    Set<Long> several = new HashSet<>();
    for (DeltaUpdate update : updates) {
      if (!(update instanceof SetSnapshotRefUpdate)) {
        continue;
      }
      SetSnapshotRefUpdate ref = (SetSnapshotRefUpdate) update;
      if (!"branch".equals(ref.refType) || !adds.containsKey(ref.snapshotId)) {
        continue;
      }
      long first = first(ref.snapshotId, adds);
      if (several.contains(first)) {
        continue;
      }
      String other = branches.putIfAbsent(first, ref.refName);
      if (other != null && !other.equals(ref.refName)) {
        branches.remove(first);
        several.add(first);
      }
    }
    return branches;
  }

  /**
   * {@code SnapshotUtil.latestSnapshot}: the head of {@code branch}, or main's for a branch the
   * table lacks; null if it has none.
   */
  private static Long latest(MetadataView table, String branch) {
    SnapshotRef ref = table.ref(branch);
    return ref != null ? Long.valueOf(ref.snapshotId()) : currentSnapshotId(table);
  }

  /**
   * The new snapshots on the chains the delta moves refs to: each ref's new snapshot and its new
   * ancestors. A new snapshot on none is staged.
   */
  private static Set<Long> chained(DecodedDelta delta, Map<Long, AddSnapshotUpdate> adds) {
    Set<Long> chained = new HashSet<>();
    for (DeltaUpdate update : delta.updates) {
      if (!(update instanceof SetSnapshotRefUpdate)) {
        continue;
      }
      Long id = ((SetSnapshotRefUpdate) update).snapshotId;
      while (id != null && adds.containsKey(id) && chained.add(id)) {
        id = adds.get(id).parentSnapshotId;
      }
    }
    return chained;
  }

  /** The first new snapshot of the chain that ends at {@code snapshotId}. */
  private static long first(long snapshotId, Map<Long, AddSnapshotUpdate> adds) {
    long first = snapshotId;
    Set<Long> seen = new HashSet<>();
    while (seen.add(first)) {
      Long parent = adds.get(first).parentSnapshotId;
      if (parent == null || !adds.containsKey(parent)) {
        break;
      }
      first = parent;
    }
    return first;
  }

  private static Long currentSnapshotId(MetadataView table) {
    return table.currentSnapshotId();
  }
}
