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
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.io.InlineDeltaCodec.AddSnapshotUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.DeltaUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.SetSnapshotRefUpdate;

/**
 * What a table action changes, by concern: what conflict encodings that separate a table's
 * concerns judge a record by (its witness) and stamp when one applies (observe).
 *
 * <p>A delta's changes come from its updates. A ref it moves to a snapshot it adds is an advance;
 * any other ref change is a reset: a ref moved to an existing snapshot (a rollback, a fast-forward,
 * a cherry-pick that fast-forwards), a ref created at one, removed, or given new retention. Full
 * metadata's changes come from comparing the table before and after, where both are inline; every
 * ref it changes is a reset.
 */
final class TableChange {

  /** A table's concerns, apart from its refs. */
  enum Concern {
    PROPERTIES("properties"),
    SCHEMA("schema"),
    SPECS("partition specs"),
    SORT("sort orders"),
    /** The table itself: location, format version, uuid, encryption keys. */
    TABLE("the table"),
    STATISTICS("statistics"),
    /** Snapshots removed: an expiry, or a removed ref's. */
    REMOVAL("snapshot removal");

    /** Its name in a conflict's reason. */
    final String label;

    Concern(String label) {
      this.label = label;
    }
  }

  final EnumSet<Concern> concerns;
  /** The property keys it sets (not those it removes). */
  final Set<String> propertiesSet;
  /**
   * Whether its property changes were sent by key ({@code merged_properties}), which only a delta
   * of properties alone carries ({@link #byKey}; docs/SPEC.md "Property Changes").
   */
  final boolean mergedProperties;
  final Set<String> advanced;
  final Set<String> reset;
  /** The refs it gives new retention, on the snapshot each had. */
  final Set<String> retained;
  /** Whether it adds snapshots: a data commit. */
  final boolean addsSnapshots;
  /** Whether it adds a snapshot no ref moves to (staged), whose branch is not in the record. */
  final boolean stages;
  /**
   * Whether Iceberg commits it once, failing on any table that changed since it read it: a
   * schema or partition-spec update, or a ref change through {@code manageSnapshots} (a reset, or
   * an advance that also changes the branch's retention).
   */
  final boolean commitOnce;
  /** The branches it advances to a snapshot that drops manifests from its parent's list. */
  final Set<String> drops;
  /** The manifests its new snapshots wrote. */
  final List<ManifestFile> written;
  /**
   * Whether it is blind: snapshots whose producers say they validate nothing ({@link
   * Footprint#BLIND}), and their refs and manifest lists, and nothing else.
   */
  final boolean blind;
  /**
   * Whether it is validated: snapshots whose producers say what their retries check ({@link
   * Footprint.Kind#VALIDATED}, or blind), and their refs and manifest lists, and nothing else.
   */
  final boolean validated;
  /** What its validated snapshots' retries check, in their order. */
  final List<Footprint.Check> checks;
  /** The snapshots it adds, in its order. */
  final List<AddSnapshotUpdate> snapshots;
  /** The last sequence number of the table its writer read; null where the delta does not say. */
  final Long baseLastSequenceNumber;
  /**
   * The snapshot each branch it advances was at as its writer built on it: the parent of the
   * first new snapshot of the chain the branch moves to (none for a chain built on none).
   */
  final Map<String, Long> chainParents;

  private TableChange(
      EnumSet<Concern> concerns,
      Set<String> propertiesSet,
      boolean mergedProperties,
      Set<String> advanced,
      Set<String> reset,
      Set<String> retained,
      boolean addsSnapshots,
      boolean stages,
      boolean commitOnce,
      Set<String> drops,
      List<ManifestFile> written,
      boolean blind,
      boolean validated,
      List<Footprint.Check> checks,
      List<AddSnapshotUpdate> snapshots,
      Long baseLastSequenceNumber,
      Map<String, Long> chainParents) {
    this.concerns = concerns;
    this.propertiesSet = propertiesSet;
    this.mergedProperties = mergedProperties;
    this.advanced = advanced;
    this.reset = reset;
    this.retained = retained;
    this.addsSnapshots = addsSnapshots;
    this.stages = stages;
    this.commitOnce = commitOnce;
    this.drops = drops;
    this.written = written;
    this.blind = blind;
    this.validated = validated;
    this.checks = checks;
    this.snapshots = snapshots;
    this.baseLastSequenceNumber = baseLastSequenceNumber;
    this.chainParents = chainParents;
  }

  /**
   * What the delta of {@code action} changes on {@code table}: the table it lands on, for a
   * record's witness, or the table before it, when it applies. {@code table} is decoded only for
   * the refs a delta sets or the snapshots it removes.
   */
  static TableChange of(TableAction action, java.util.function.Supplier<MetadataView> metadata) {
    MetadataView table = null;
    boolean needsTable = false;
    for (DeltaUpdate update : action.delta().updates) {
      needsTable |= update instanceof SetSnapshotRefUpdate
          || update instanceof InlineDeltaCodec.RemoveSnapshotsUpdate;
    }
    if (needsTable) {
      table = metadata.get();
    }
    EnumSet<Concern> concerns = EnumSet.noneOf(Concern.class);
    Set<String> propertiesSet = new HashSet<>();
    boolean mergedProperties = false;
    Set<String> advanced = new HashSet<>();
    Set<String> reset = new HashSet<>();
    Set<String> retained = new HashSet<>();
    Set<Long> added = new HashSet<>();
    for (AddSnapshotUpdate add : action.addedSnapshots()) {
      added.add(add.snapshotId);
    }
    Set<Long> onRefs = new HashSet<>();
    Map<String, Long> heads = new java.util.HashMap<>();
    boolean commitOnce = false;
    boolean blind = !added.isEmpty();
    boolean validated = !added.isEmpty();
    List<Footprint.Check> checks = new ArrayList<>();
    for (AddSnapshotUpdate add : action.addedSnapshots()) {
      Footprint.Kind kind = add.footprint != null ? add.footprint.kind : Footprint.Kind.OPAQUE;
      blind &= kind == Footprint.Kind.BLIND;
      validated &= kind != Footprint.Kind.OPAQUE;
      if (kind == Footprint.Kind.VALIDATED) {
        checks.addAll(add.footprint.checks);
      }
    }
    Set<Long> dropping = new HashSet<>();
    List<ManifestFile> written = new ArrayList<>();
    Map<Long, Long> parents = new java.util.HashMap<>();
    for (AddSnapshotUpdate add : action.addedSnapshots()) {
      parents.put(add.snapshotId, add.parentSnapshotId);
    }
    for (DeltaUpdate update : action.delta().updates) {
      // an export changes only where a manifest's content is, which no read sees (MD4)
      boolean snapshotsOnly = update instanceof AddSnapshotUpdate
          || update instanceof SetSnapshotRefUpdate
          || InlineDeltaCodec.isManifestUpdate(update);
      blind &= snapshotsOnly;
      validated &= snapshotsOnly;
      if (update instanceof InlineDeltaCodec.RemoveManifestUpdate) {
        dropping.add(((InlineDeltaCodec.RemoveManifestUpdate) update).snapshotId);
      } else if (update instanceof InlineDeltaCodec.AddManifestUpdate) {
        ManifestFile manifest = ((InlineDeltaCodec.AddManifestUpdate) update).manifest;
        if (added.contains(manifest.snapshotId())) {
          written.add(manifest);
        }
      }
      if (update instanceof InlineDeltaCodec.SetPropertiesUpdate) {
        concerns.add(Concern.PROPERTIES);
        propertiesSet.addAll(((InlineDeltaCodec.SetPropertiesUpdate) update).updated.keySet());
        mergedProperties |= ((InlineDeltaCodec.SetPropertiesUpdate) update).merge;
      } else if (update instanceof InlineDeltaCodec.SetStatisticsUpdate
          || update instanceof InlineDeltaCodec.RemoveStatisticsUpdate
          || update instanceof InlineDeltaCodec.SetPartitionStatisticsUpdate
          || update instanceof InlineDeltaCodec.RemovePartitionStatisticsUpdate) {
        concerns.add(Concern.STATISTICS);
      } else if (update instanceof InlineDeltaCodec.SetLocationUpdate) {
        concerns.add(Concern.TABLE);
      } else if (update instanceof InlineDeltaCodec.AddSchemaUpdate
          || update instanceof InlineDeltaCodec.SetCurrentSchemaUpdate
          || update instanceof InlineDeltaCodec.RemoveSchemasUpdate) {
        concerns.add(Concern.SCHEMA);
        commitOnce |= !(update instanceof InlineDeltaCodec.RemoveSchemasUpdate);
      } else if (update instanceof InlineDeltaCodec.AddPartitionSpecUpdate
          || update instanceof InlineDeltaCodec.SetDefaultSpecUpdate
          || update instanceof InlineDeltaCodec.RemovePartitionSpecsUpdate) {
        concerns.add(Concern.SPECS);
        commitOnce |= !(update instanceof InlineDeltaCodec.RemovePartitionSpecsUpdate);
      } else if (update instanceof InlineDeltaCodec.AddSortOrderUpdate
          || update instanceof InlineDeltaCodec.SetDefaultSortOrderUpdate) {
        concerns.add(Concern.SORT);
      } else if (update instanceof InlineDeltaCodec.RemoveSnapshotsUpdate) {
        concerns.add(Concern.REMOVAL);
        Set<Long> removed = new HashSet<>(((InlineDeltaCodec.RemoveSnapshotsUpdate) update).snapshotIds);
        if (table != null) {
          for (Map.Entry<String, SnapshotRef> ref : table.refs().entrySet()) {
            if (removed.contains(ref.getValue().snapshotId())) {
              reset.add(ref.getKey());
            }
          }
        }
      } else if (update instanceof SetSnapshotRefUpdate) {
        SetSnapshotRefUpdate ref = (SetSnapshotRefUpdate) update;
        SnapshotRef current = table != null ? table.ref(ref.refName) : null;
        // a ref the table has, moved to a new snapshot that starts a fresh history (a replace
        // transaction's main), is reset: the delta carries no ref removal (Bug 73)
        boolean fresh = current != null && startsAfresh(ref.snapshotId, added, parents);
        if (added.contains(ref.snapshotId)
            && "branch".equals(ref.refType)
            && !fresh
            && (current == null || (current.isBranch() && sameRetention(current, ref)))) {
          advanced.add(ref.refName);
          onRefs.add(ref.snapshotId);
          heads.put(ref.refName, ref.snapshotId);
        } else if (!fresh && current != null && current.snapshotId() == ref.snapshotId
            && current.isBranch() == "branch".equals(ref.refType)) {
          retained.add(ref.refName);
          commitOnce = true;
        } else {
          reset.add(ref.refName);
          commitOnce = true;
        }
      }
    }
    // A snapshot on a chain to an advanced ref is not staged.
    boolean stages = false;
    Set<Long> chained = new HashSet<>();
    for (Long head : onRefs) {
      for (Long s = head; s != null && added.contains(s) && chained.add(s); s = parents.get(s)) {
        // walks the chain back to its first new snapshot
      }
    }
    for (Long id : added) {
      stages |= !chained.contains(id);
    }
    Set<String> drops = new HashSet<>();
    Map<String, Long> chainParents = new java.util.HashMap<>();
    heads.forEach(
        (ref, head) -> {
          Set<Long> seen = new HashSet<>();
          Long s = head;
          for (; s != null && added.contains(s) && seen.add(s); s = parents.get(s)) {
            if (dropping.contains(s)) {
              drops.add(ref);
            }
          }
          if (s != null && !added.contains(s)) {
            chainParents.put(ref, s);
          }
        });
    return new TableChange(concerns, propertiesSet, mergedProperties, advanced, reset, retained,
        !added.isEmpty(),
        stages,
        commitOnce, drops, written, blind, validated, checks, action.addedSnapshots(),
        action.delta().baseLastSequenceNumber, chainParents);
  }

  /**
   * What changed from {@code before} to {@code after}, two versions of a table, if it is only
   * their properties or statistics (a full update of a pointer table, or one a delta cannot
   * express); null for any other change, which an encoding cannot see into.
   */
  static TableChange diff(TableMetadata before, TableMetadata after) {
    com.fasterxml.jackson.databind.node.ObjectNode was = json(before);
    com.fasterxml.jackson.databind.node.ObjectNode is = json(after);
    EnumSet<Concern> concerns = EnumSet.noneOf(Concern.class);
    if (!Objects.equals(was.remove("properties"), is.remove("properties"))) {
      concerns.add(Concern.PROPERTIES);
    }
    boolean statistics = !Objects.equals(was.remove("statistics"), is.remove("statistics"));
    statistics |= !Objects.equals(was.remove("partition-statistics"), is.remove("partition-statistics"));
    if (statistics) {
      concerns.add(Concern.STATISTICS);
    }
    for (String field : new String[] {"last-updated-ms", "metadata-log"}) {
      was.remove(field);
      is.remove(field);
    }
    if (!was.equals(is)) {
      return null;
    }
    return new TableChange(
        concerns, Set.of(), false, Set.of(), Set.of(), Set.of(), false, false, false, Set.of(),
        List.of(), false, false, List.of(), List.of(), null, Map.of());
  }

  private static com.fasterxml.jackson.databind.node.ObjectNode json(TableMetadata metadata) {
    try {
      return (com.fasterxml.jackson.databind.node.ObjectNode)
          org.apache.iceberg.util.JsonUtil.mapper()
              .readTree(org.apache.iceberg.TableMetadataParser.toJson(metadata));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  /** Whether {@code snapshotId} is a new snapshot whose chain of new parents ends in none. */
  private static boolean startsAfresh(long snapshotId, Set<Long> added, Map<Long, Long> parents) {
    Set<Long> seen = new HashSet<>();
    Long at = snapshotId;
    while (at != null && added.contains(at) && seen.add(at)) {
      at = parents.get(at);
    }
    return at == null;
  }

  private static boolean sameRetention(SnapshotRef current, SetSnapshotRefUpdate update) {
    return update.minSnapshotsToKeep == orZero(current.minSnapshotsToKeep())
        && update.maxSnapshotAgeMs == orZero(current.maxSnapshotAgeMs())
        && update.maxRefAgeMs == orZero(current.maxRefAgeMs());
  }

  private static long orZero(Number value) {
    return value != null ? value.longValue() : 0L;
  }

  /**
   * Whether it is an expiry: snapshots removed, none a ref names on the table it is judged on, and
   * nothing else (no snapshots added, no ref moved, no schema or spec removed).
   */
  boolean expiry() {
    return concerns.equals(EnumSet.of(Concern.REMOVAL))
        && advanced.isEmpty()
        && reset.isEmpty()
        && retained.isEmpty()
        && !addsSnapshots;
  }

  /**
   * The snapshots its new snapshots were built on: the parent of each that it does not add itself
   * (none for one with no parent).
   */
  Set<Long> parents() {
    Set<Long> added = new HashSet<>();
    for (AddSnapshotUpdate add : snapshots) {
      added.add(add.snapshotId);
    }
    Set<Long> parents = new HashSet<>();
    for (AddSnapshotUpdate add : snapshots) {
      if (add.parentSnapshotId != null && !added.contains(add.parentSnapshotId)) {
        parents.add(add.parentSnapshotId);
      }
    }
    return parents;
  }

  /**
   * Whether the chain of new snapshots it advances {@code ref} to lands, on {@code table}, off the
   * snapshot its writer built it on: the branch absent there, so the chain lands on main's head
   * (Landing re-parents it, as Iceberg's retry starts a branch the table lacks), or its head there
   * not the chain's parent (Landing re-parents it onto that head).
   */
  boolean landsOffItsParent(String ref, MetadataView table) {
    SnapshotRef current = table.ref(ref);
    return current == null || !Objects.equals(current.snapshotId(), chainParents.get(ref));
  }

  /**
   * Whether it sets a column's metrics mode ({@code write.metadata.metrics.column.<name>}), a key
   * Iceberg's property update checks against the schema it applies to ({@code
   * MetricsConfig.validate}): a schema change since may have dropped or renamed the column.
   */
  boolean setsMetricsModes() {
    for (String key : propertiesSet) {
      if (key.startsWith(org.apache.iceberg.TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX)) {
        return true;
      }
    }
    return false;
  }

  /** Whether it changes nothing but properties. */
  boolean onlyProperties() {
    return concerns.equals(EnumSet.of(Concern.PROPERTIES))
        && advanced.isEmpty()
        && reset.isEmpty()
        && retained.isEmpty()
        && !addsSnapshots;
  }

  /**
   * Whether it changes nothing but properties, by key ({@code merged_properties}): its keys apply
   * where it lands, after any change of them since (docs/SPEC.md "Property Changes"). A change of
   * properties alone sent versioned ({@code set_properties}) reads the properties.
   */
  boolean byKey() {
    return mergedProperties && onlyProperties();
  }

  /**
   * Whether {@code updates}, a delta's, change nothing but the table's properties ({@link
   * #onlyProperties}, read from the updates alone): a property change, and manifest updates of no
   * new snapshot (an export of pooled content), nothing else.
   */
  static boolean propertiesAlone(List<DeltaUpdate> updates) {
    boolean properties = false;
    for (DeltaUpdate update : updates) {
      if (update instanceof InlineDeltaCodec.SetPropertiesUpdate) {
        properties = true;
      } else if (!InlineDeltaCodec.isManifestUpdate(update)) {
        return false;
      }
    }
    return properties;
  }

  /**
   * {@code updates}, a delta of properties alone ({@link #propertiesAlone}), with its property
   * changes by key ({@code merged_properties}): a writer that merges sends them so.
   */
  static List<DeltaUpdate> byKey(List<DeltaUpdate> updates) {
    List<DeltaUpdate> merged = new ArrayList<>(updates.size());
    for (DeltaUpdate update : updates) {
      if (update instanceof InlineDeltaCodec.SetPropertiesUpdate) {
        InlineDeltaCodec.SetPropertiesUpdate set = (InlineDeltaCodec.SetPropertiesUpdate) update;
        merged.add(new InlineDeltaCodec.SetPropertiesUpdate(set.updated, set.removed, true));
      } else {
        merged.add(update);
      }
    }
    return merged;
  }

  /**
   * Why {@code updates}, a delta's, carry a property change by key that no writer sends, or null:
   * one in a delta that changes more than properties ({@link #propertiesAlone}), or beside a
   * versioned one. A writer sends its property changes by key only in a delta of properties alone,
   * all of them so.
   */
  static String mergedPropertiesProblem(List<DeltaUpdate> updates) {
    boolean merged = false;
    boolean versioned = false;
    for (DeltaUpdate update : updates) {
      if (update instanceof InlineDeltaCodec.SetPropertiesUpdate) {
        if (((InlineDeltaCodec.SetPropertiesUpdate) update).merge) {
          merged = true;
        } else {
          versioned = true;
        }
      }
    }
    if (!merged) {
      return null;
    } else if (versioned) {
      return "a property change by key beside a versioned one";
    } else if (!propertiesAlone(updates)) {
      return "a property change by key in a delta that changes more than properties";
    }
    return null;
  }

  @Override
  public String toString() {
    return concerns + (advanced.isEmpty() ? "" : " advances " + advanced)
        + (reset.isEmpty() ? "" : " resets " + reset)
        + (retained.isEmpty() ? "" : " retains " + retained)
        + (addsSnapshots ? " adds snapshots" : "")
        + (stages ? " stages" : "") + (commitOnce ? " commit-once" : "");
  }
}
