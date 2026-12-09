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

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * The conflict encodings this build knows, by name, each made for a catalog's configuration of it
 * ({@link Config}), and the framework's hooks into replay: the verify of a table action asks its
 * catalog's encoding whether it admits the action where its record lands ({@link #admits}), and
 * its apply lets the encoding observe the change ({@link #observe}).
 */
final class ConflictEncodings {

  /**
   * A catalog's conflict encoding as its first record names it and its checkpoints keep it
   * (catalog.proto {@code ConflictEncoding}): its name, and how it buckets refs and partitions,
   * {@code refBuckets} and {@code partitionBuckets} by {@code hash}; 0 and {@link BucketHash#NONE}
   * for what it does not bucket.
   */
  record Config(String name, BucketHash hash, int refBuckets, int partitionBuckets) {
    @Override
    public String toString() {
      return name + (hash == BucketHash.NONE ? ""
          : " (" + hash + ": " + refBuckets + " ref and " + partitionBuckets
              + " partition buckets)");
    }
  }

  /** The most buckets of a kind a configuration may have. */
  static final int MAX_BUCKETS = 4096;

  /** The Lamport clock's configuration: the encoding of a catalog no record has set one for. */
  static final Config LAMPORT = new Config(LamportEncoding.NAME, BucketHash.NONE, 0, 0);

  /** An encoding this build knows: whether it buckets refs and partitions, and its maker. */
  private record Known(
      boolean refs, boolean partitions, Function<Config, ConflictEncoding<?>> make) {}

  private static final Map<String, Known> KNOWN = new ConcurrentHashMap<>();

  /** The encodings made, by configuration. */
  private static final Map<Config, ConflictEncoding<?>> MADE = new ConcurrentHashMap<>();

  static {
    register(LamportEncoding.INSTANCE);
    register(LamportMinusPropertiesEncoding.INSTANCE);
    register(ConcernVectorEncoding.NAME, true, false, ConcernVectorEncoding::new);
    register(BlindAppendEncoding.NAME, true, true, BlindAppendEncoding::new);
    register(PartitionVectorEncoding.NAME, true, true, PartitionVectorEncoding::new);
    register(ManifestWindowEncoding.NAME, true, false, ManifestWindowEncoding::new);
  }

  private ConflictEncodings() {}

  /** Makes {@code encoding}, which buckets nothing, known by its name. */
  static void register(ConflictEncoding<?> encoding) {
    register(encoding.name(), false, false, config -> encoding);
  }

  /**
   * Makes the encoding {@code name} known: one that buckets refs if {@code refs} and partitions if
   * {@code partitions}, made for a configuration by {@code make}.
   */
  static void register(String name, boolean refs, boolean partitions,
      Function<Config, ConflictEncoding<?>> make) {
    KNOWN.put(name, new Known(refs, partitions, make));
  }

  /** The names of the encodings this build knows. */
  static Set<String> names() {
    return Set.copyOf(KNOWN.keySet());
  }

  static boolean known(String name) {
    return KNOWN.containsKey(name);
  }

  /**
   * The configuration of the encoding {@code name} that buckets its refs into {@code refBuckets}
   * and its partitions into {@code partitionBuckets} by {@code hash}: 0 and {@link
   * BucketHash#NONE} for what it does not bucket.
   *
   * @throws IllegalStateException if this build does not know it
   */
  static Config config(String name, BucketHash hash, int refBuckets, int partitionBuckets) {
    Known known = require(name);
    boolean any = known.refs || known.partitions;
    return new Config(name, any ? hash : BucketHash.NONE, known.refs ? refBuckets : 0,
        known.partitions ? partitionBuckets : 0);
  }

  /** The configuration of the encoding {@code name} by the catalog properties' defaults. */
  static Config defaults(String name) {
    return config(name, BucketHash.MURMUR3_X86_32,
        LogCatalogProperties.DEFAULT_CONFLICT_REF_BUCKETS,
        LogCatalogProperties.DEFAULT_CONFLICT_PARTITION_BUCKETS);
  }

  /**
   * Why {@code config} is not a configuration of its encoding: a kind it buckets with no buckets,
   * more than {@link #MAX_BUCKETS} or no hash, buckets of a kind it does not bucket, or a hash for
   * an encoding that buckets nothing; null if it is one, or if this build does not know the
   * encoding.
   */
  static String malformed(Config config) {
    Known known = KNOWN.get(config.name());
    if (known == null) {
      return null;
    }
    boolean any = known.refs || known.partitions;
    if (any == (config.hash() == BucketHash.NONE)) {
      return any ? "no bucket hash" : "a bucket hash for an encoding that buckets nothing";
    }
    String refs = buckets("ref", known.refs, config.refBuckets());
    return refs != null ? refs : buckets("partition", known.partitions, config.partitionBuckets());
  }

  private static String buckets(String kind, boolean bucketed, int buckets) {
    if (!bucketed) {
      return buckets != 0 ? kind + " buckets for an encoding that buckets no " + kind : null;
    }
    return buckets <= 0 || buckets > MAX_BUCKETS
        ? buckets + " " + kind + " buckets, not 1 to " + MAX_BUCKETS : null;
  }

  /**
   * Checks that this build knows the encoding {@code name}.
   *
   * @throws IllegalStateException if it does not: a catalog created under it cannot be replayed
   *     here
   */
  static void checkKnown(String name) {
    require(name);
  }

  private static Known require(String name) {
    Known known = KNOWN.get(name);
    if (known == null) {
      throw new IllegalStateException(
          "Unknown conflict encoding: " + name + " (this build knows " + names() + ")");
    }
    return known;
  }

  /**
   * The encoding {@code config} names, made for it.
   *
   * @throws IllegalStateException if this build does not know it: a catalog created under it
   *     cannot be replayed here
   * @throws IllegalArgumentException if {@code config} is {@link #malformed}
   */
  @SuppressWarnings("unchecked")
  static ConflictEncoding<Object> of(Config config) {
    ConflictEncoding<?> made = MADE.get(config);
    if (made == null) {
      Known known = require(config.name());
      String malformed = malformed(config);
      if (malformed != null) {
        throw new IllegalArgumentException(
            "Malformed conflict encoding " + config + ": " + malformed);
      }
      made = MADE.computeIfAbsent(config, known.make::apply);
    }
    return (ConflictEncoding<Object>) made;
  }

  /**
   * The encoding named {@code name}, by the catalog properties' defaults ({@link #defaults}).
   *
   * @throws IllegalStateException if this build does not know it
   */
  static ConflictEncoding<Object> byName(String name) {
    return of(defaults(name));
  }

  /**
   * Whether {@code action} applies where its record lands, on {@code builder}'s state: the
   * verify of a table action. The table must exist; the catalog's encoding must admit the action;
   * an action on a version of the table other than its base must be an unpinned delta whose
   * late-bound fields can be finalized there ({@link Landing#unmergeable}), so that apply, which
   * must never throw, can merge it. A delta on its base that names what the table lacks there
   * fails the read instead (ProtoCodec.UpdateTableInlineAction's checkResolved).
   */
  static boolean admits(TableAction action, CatalogState.Builder builder) {
    return rejection(action, builder) == null;
  }

  /**
   * Why {@code action} does not apply where its record lands, on {@code builder}'s state; null if
   * it applies ({@link #admits}). A reason is a constant, or one built only where the action is
   * rejected, so admitting costs no more than it would without one. A base version below 0, or
   * past the table's, fails the read instead ({@link ProtoCodec#checkRead}, {@link
   * ProtoCodec#checkNotAhead}).
   */
  static String rejection(TableAction action, CatalogState.Builder builder) {
    ProtoCodec.checkRead("table", action.baseVersion()); // a negative one fails the read
    ReplayView landing = ReplayView.of(builder, action.tableId());
    if (!landing.exists()) {
      return "table: gone";
    }
    // a version past the table's fails the read: no writer reads one (Bug 155 (version ahead
    // rejected))
    ProtoCodec.checkNotAhead("table", "version", landing.version(), action.baseVersion());
    ConflictEncoding<Object> encoding = builder.conflictEncoding();
    Object witness = encoding.witness(action, landing);
    EncodingState state = builder.conflictStateOrEmpty(action.tableId());
    if (!encoding.admits(witness, landing, state)) {
      String why = encoding.explain(witness, landing, state);
      return why != null ? why : "whole: " + encoding.name();
    }
    // A read witness the encoding admits changes nothing, so nothing of it merges
    if (landing.version() != action.baseVersion() && !action.readWitness()) {
      if (action.pinned()) {
        return "merge: pinned";
      }
      if (!landing.inline()) {
        return "merge: a pointer table";
      }
      Landing[] merged = new Landing[1];
      String unmergeable =
          Landing.unmergeable(
              action.delta(), landing.table(), builder, action.tableId(), action.broughtBack(),
              merged);
      if (unmergeable != null) {
        return "merge: " + unmergeable;
      }
      // for its apply, which finalizes the delta where it lands as this did, on the same state
      action.keepLanding(builder, merged[0]);
    }
    return null;
  }

  /**
   * Lets the catalog's encoding observe {@code action}, which changed its table from {@code
   * before} to what {@code builder} holds now.
   */
  static void observe(TableAction action, ReplayView before, CatalogState.Builder builder) {
    builder
        .conflictEncoding()
        .observe(
            action,
            before,
            ReplayView.of(builder, action.tableId()),
            builder.conflictState(action.tableId()));
  }
}
