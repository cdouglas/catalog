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

import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewMetadataParser;
import org.apache.iceberg.view.ViewProperties;
import org.intentlog.ReplayCheckError;

/**
 * A change of a view's properties alone, as an {@code UpdateView} record carries it ({@code
 * SetViewProperties}; docs/SPEC.md "Property Changes"): the keys it sets, with their values, and
 * the keys it removes. Replay applies it to the view as it is where the record lands, through
 * Iceberg's builder, as Iceberg's own retry of the update does ({@code
 * ViewMetadata.buildFrom(...).setProperties(...).removeProperties(...).build()}).
 */
public final class ViewPropertyChange {
  /**
   * The changes an inline view's entry gathers before replay makes its metadata, which a read
   * (a load, a checkpoint, a drop that keeps the view) makes otherwise.
   */
  static final int DEFERRED = 64;

  /** Under the replay check, each making is checked against a step-by-step apply. */
  static final boolean CHECK = Boolean.getBoolean("fileio.catalog.replay.check");

  /** The keys it sets, in the record's order. */
  final Map<String, String> updated;
  /** The keys it removes, in the record's order. */
  final List<String> removed;

  public ViewPropertyChange(Map<String, String> updated, List<String> removed) {
    this.updated = updated;
    this.removed = removed;
  }

  /**
   * Checks that a writer sends this change: it names a key, sets no key it removes, and leaves
   * {@code version.history.num-entries}, if it sets it, a positive integer, which the builder
   * requires (Iceberg's update refuses any other).
   *
   * @throws ProtoCodec.UndefinedValueException otherwise, which fails the read
   */
  void checkWellFormed() {
    if (updated.isEmpty() && removed.isEmpty()) {
      throw new ProtoCodec.UndefinedValueException("view: a property change of no key");
    }
    for (String key : removed) {
      if (updated.containsKey(key)) {
        throw new ProtoCodec.UndefinedValueException(
            "view: a property change that sets and removes " + key);
      }
    }
    String entries = updated.get(ViewProperties.VERSION_HISTORY_SIZE);
    if (entries != null) {
      boolean positive;
      try {
        positive = Integer.parseInt(entries) > 0;
      } catch (NumberFormatException e) {
        positive = false;
      }
      if (!positive) {
        throw new ProtoCodec.UndefinedValueException("view: " + ViewProperties.VERSION_HISTORY_SIZE
            + " set to " + entries + ", which no writer sends");
      }
    }
  }

  /** {@code metadata} with this change applied, as Iceberg's update builds it. */
  ViewMetadata applyTo(ViewMetadata metadata) {
    return ViewMetadata.buildFrom(metadata)
        .setProperties(updated)
        .removeProperties(new LinkedHashSet<>(removed))
        .build();
  }

  /**
   * The inline metadata {@code base} (by {@code codec}) makes with {@code changes} applied in
   * order: decoded once, each change built on what the one before built, encoded once. A JSON
   * round trip changes nothing the builder reads, so this is the bytes a decode, apply and encode
   * of each change in turn makes, which the replay check compares.
   */
  static byte[] make(byte[] base, byte codec, List<ViewPropertyChange> changes) {
    if (changes.isEmpty()) {
      return base;
    }
    ViewMetadata metadata = InlineViewMetadata.decode(base, codec, null);
    for (ViewPropertyChange change : changes) {
      metadata = change.applyTo(metadata);
    }
    byte[] made = InlineViewMetadata.encode(metadata).inline();
    if (CHECK) {
      byte[] stepped = base;
      for (ViewPropertyChange change : changes) {
        stepped = InlineViewMetadata.encode(
            change.applyTo(InlineViewMetadata.decode(stepped, codec, null))).inline();
      }
      if (!Arrays.equals(made, stepped)) {
        throw new ReplayCheckError("A view's " + changes.size() + " deferred property changes"
            + " made other bytes than applying them one at a time");
      }
    }
    return made;
  }

  /**
   * The change of properties alone that makes {@code next} of {@code read}, or null if {@code
   * next} changes more than properties, or nothing. It is the update's own (Iceberg's {@code
   * ViewMetadata.changes()}, as a REST client sends it: a key set to the value it had is set
   * again) where those are property changes alone; else the keys whose values differ. Either way
   * only if {@code read} with it applied is {@code next}, but for the order of its properties.
   */
  static ViewPropertyChange between(ViewMetadata read, ViewMetadata next) {
    ViewPropertyChange change = ofChanges(next.changes());
    if (change == null || !makes(read, change, next)) {
      change = diff(read.properties(), next.properties());
      if (change == null || !makes(read, change, next)) {
        return null;
      }
    }
    return change;
  }

  // The update's own changes, collapsed by key (sorted), or null if any is not of properties
  private static ViewPropertyChange ofChanges(List<MetadataUpdate> changes) {
    if (changes.isEmpty()) {
      return null;
    }
    Map<String, String> keys = new TreeMap<>(); // a removed key maps to null
    for (MetadataUpdate update : changes) {
      if (update instanceof MetadataUpdate.SetProperties) {
        keys.putAll(((MetadataUpdate.SetProperties) update).updated());
      } else if (update instanceof MetadataUpdate.RemoveProperties) {
        ((MetadataUpdate.RemoveProperties) update).removed().forEach(key -> keys.put(key, null));
      } else {
        return null;
      }
    }
    return of(keys);
  }

  // The keys whose values differ (sorted), or null if none
  private static ViewPropertyChange diff(Map<String, String> read, Map<String, String> next) {
    Map<String, String> keys = new TreeMap<>();
    next.forEach((key, value) -> {
      if (!value.equals(read.get(key))) {
        keys.put(key, value);
      }
    });
    read.keySet().forEach(key -> {
      if (!next.containsKey(key)) {
        keys.put(key, null);
      }
    });
    return of(keys);
  }

  private static ViewPropertyChange of(Map<String, String> keys) {
    if (keys.isEmpty()) {
      return null;
    }
    Map<String, String> updated = new LinkedHashMap<>();
    Set<String> removed = new TreeSet<>();
    keys.forEach((key, value) -> {
      if (value != null) {
        updated.put(key, value);
      } else {
        removed.add(key);
      }
    });
    return new ViewPropertyChange(updated, new ArrayList<>(removed));
  }

  // Whether read with change applied is next, but for the order of its properties (JSON trees
  // compare objects' fields as maps)
  private static boolean makes(ViewMetadata read, ViewPropertyChange change, ViewMetadata next) {
    try {
      change.checkWellFormed();
      return JsonUtil.mapper().readTree(ViewMetadataParser.toJson(change.applyTo(read)))
          .equals(JsonUtil.mapper().readTree(ViewMetadataParser.toJson(next)));
    } catch (JsonProcessingException | RuntimeException e) {
      return false;
    }
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof ViewPropertyChange
        && updated.equals(((ViewPropertyChange) o).updated)
        && removed.equals(((ViewPropertyChange) o).removed);
  }

  @Override
  public int hashCode() {
    return Objects.hash(updated, removed);
  }

  @Override
  public String toString() {
    return "set " + updated + ", remove " + removed;
  }
}
