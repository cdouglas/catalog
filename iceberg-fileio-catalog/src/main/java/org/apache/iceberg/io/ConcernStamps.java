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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.Set;
import org.intentlog.wire.ProtoWire;

/**
 * An encoding's state of a table as stamps, each the version of the table at which something last
 * changed: each of the table's concerns the encoding keeps; each kind of change ({@link Ref}) it
 * keeps to the refs of each of a fixed number of ref buckets (a ref's name hashed); and each kind
 * of change ({@link Partition}) it keeps to the files of each of a fixed number of partition
 * buckets. Which it keeps is its {@link Layout}: only what its witnesses read. Stamps only grow, so
 * a witness that a stamp is at or below the version its writer read, once false, stays false (S2).
 * 0 is never changed since the table was created, before any version a writer can read.
 */
final class ConcernStamps implements EncodingState {

  /** Changes to a ref. */
  enum Ref {
    /** A commit to the branch: a new snapshot on its head. */
    ADVANCE("advanced"),
    /** Any other change of its snapshot: a rollback, a fast-forward, a ref created or removed. */
    RESET("reset"),
    /** An advance whose snapshot drops manifests from its parent's list (a delete, a rewrite). */
    DROP("dropped manifests");

    /** Its name in a conflict's reason. */
    final String label;

    Ref(String label) {
      this.label = label;
    }
  }

  /** Changes to the files of a partition. */
  enum Partition {
    /** Delete files added. */
    DELETES_ADDED("delete files added"),
    /** Data files added. */
    DATA_ADDED("data files added"),
    /** Data files removed. */
    DATA_REMOVED("data files removed");

    /** Its name in a conflict's reason. */
    final String label;

    Partition(String label) {
      this.label = label;
    }
  }

  /**
   * The stamps an encoding keeps, each a slot, in the order its codec writes them: the concerns it
   * keeps, in the order given; then, for each kind of change to a ref it keeps, in {@link Ref}'s
   * order, its ref buckets' stamps; then, for each kind of change to a partition it keeps, in
   * {@link Partition}'s order, its partition buckets'. Stamping a slot the layout does not keep
   * changes nothing (an encoding's changes stamp what any of its kind's witnesses read); reading
   * one throws, since a witness that read it would be judged by a stamp no change moves.
   */
  static final class Layout {
    /** The concerns kept, by index, in slot order. */
    private final int[] concerns;
    /** By concern index: its slot, or -1. */
    private final int[] concernSlots;
    /** By ref kind: the slot of its first bucket, or -1. */
    private final int[] refSlots = new int[Ref.values().length];
    /** By partition kind: the slot of its first bucket, or -1. */
    private final int[] partitionSlots = new int[Partition.values().length];
    private final int refBuckets;
    private final int partitionBuckets;
    private final BucketHash hash;
    private final int size;

    /**
     * A layout of {@code concerns} (indices, in slot order), {@code refs} for each of {@code
     * refBuckets} ref buckets, and {@code partitions} for each of {@code partitionBuckets}
     * partition buckets, a ref's name and a partition hashed into them by {@code hash}; a count is
     * 0 where the layout keeps no kind of it, and the hash {@link BucketHash#NONE} where it keeps
     * neither.
     */
    Layout(int[] concerns, Set<Ref> refs, int refBuckets, Set<Partition> partitions,
        int partitionBuckets, BucketHash hash) {
      if (refs.isEmpty() != (refBuckets == 0) || partitions.isEmpty() != (partitionBuckets == 0)
          || refBuckets < 0 || partitionBuckets < 0
          || (refBuckets == 0 && partitionBuckets == 0) != (hash == BucketHash.NONE)) {
        throw new IllegalArgumentException(String.format(
            "A layout of %s in %d ref buckets and %s in %d partition buckets by %s", refs,
            refBuckets, partitions, partitionBuckets, hash));
      }
      this.concerns = concerns.clone();
      this.concernSlots = new int[Arrays.stream(concerns).max().orElse(-1) + 1];
      Arrays.fill(concernSlots, -1);
      int slot = 0;
      for (int concern : concerns) {
        if (concernSlots[concern] >= 0) {
          throw new IllegalArgumentException("Concern " + concern + " kept twice");
        }
        concernSlots[concern] = slot++;
      }
      Arrays.fill(refSlots, -1);
      for (Ref kind : Ref.values()) {
        if (refs.contains(kind)) {
          refSlots[kind.ordinal()] = slot;
          slot += refBuckets;
        }
      }
      Arrays.fill(partitionSlots, -1);
      for (Partition kind : Partition.values()) {
        if (partitions.contains(kind)) {
          partitionSlots[kind.ordinal()] = slot;
          slot += partitionBuckets;
        }
      }
      this.refBuckets = refBuckets;
      this.partitionBuckets = partitionBuckets;
      this.hash = hash;
      this.size = slot;
    }

    /** The stamps it keeps. */
    int size() {
      return size;
    }

    boolean keepsConcern(int concern) {
      return concern >= 0 && concern < concernSlots.length && concernSlots[concern] >= 0;
    }

    boolean keepsRef(Ref kind) {
      return refSlots[kind.ordinal()] >= 0;
    }

    boolean keepsPartition(Partition kind) {
      return partitionSlots[kind.ordinal()] >= 0;
    }

    /** The ref buckets; 0 if it keeps no ref stamps. */
    int refBuckets() {
      return refBuckets;
    }

    /** The partition buckets; 0 if it keeps no partition stamps. */
    int partitionBuckets() {
      return partitionBuckets;
    }

    /** The hash of its buckets; {@link BucketHash#NONE} if it keeps none. */
    BucketHash hash() {
      return hash;
    }

    /** The bucket of the ref named {@code ref}. */
    int bucket(String ref) {
      if (refBuckets == 0) {
        throw new IllegalStateException("The layout keeps no ref stamps: " + this);
      }
      return hash.bucket(ref, refBuckets);
    }

    private int concernSlot(int concern) {
      if (!keepsConcern(concern)) {
        throw new IllegalStateException(
            "The layout does not keep concern " + concern + ": " + this);
      }
      return concernSlots[concern];
    }

    private int refSlot(Ref kind, int bucket) {
      if (!keepsRef(kind) || bucket < 0 || bucket >= refBuckets) {
        throw new IllegalStateException(
            "The layout does not keep ref stamp " + kind + " " + bucket + ": " + this);
      }
      return refSlots[kind.ordinal()] + bucket;
    }

    private int partitionSlot(Partition kind, int bucket) {
      if (!keepsPartition(kind) || bucket < 0 || bucket >= partitionBuckets) {
        throw new IllegalStateException(
            "The layout does not keep partition stamp " + kind + " " + bucket + ": " + this);
      }
      return partitionSlots[kind.ordinal()] + bucket;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof Layout)) {
        return false;
      }
      Layout that = (Layout) other;
      return Arrays.equals(concerns, that.concerns) && Arrays.equals(refSlots, that.refSlots)
          && Arrays.equals(partitionSlots, that.partitionSlots) && refBuckets == that.refBuckets
          && partitionBuckets == that.partitionBuckets && hash == that.hash;
    }

    @Override
    public int hashCode() {
      return Arrays.hashCode(concerns) * 31 + Arrays.hashCode(refSlots) * 7
          + Arrays.hashCode(partitionSlots) + refBuckets * 3 + partitionBuckets
          + hash.hashCode();
    }

    @Override
    public String toString() {
      EnumSet<Ref> refs = EnumSet.noneOf(Ref.class);
      for (Ref kind : Ref.values()) {
        if (keepsRef(kind)) {
          refs.add(kind);
        }
      }
      EnumSet<Partition> partitions = EnumSet.noneOf(Partition.class);
      for (Partition kind : Partition.values()) {
        if (keepsPartition(kind)) {
          partitions.add(kind);
        }
      }
      return "concerns " + Arrays.toString(concerns) + ", refs " + refs + " x " + refBuckets
          + ", partitions " + partitions + " x " + partitionBuckets + ", by " + hash;
    }
  }

  private final Layout layout;
  private final int[] stamps;

  ConcernStamps(Layout layout) {
    this(layout, new int[layout.size()]);
  }

  private ConcernStamps(Layout layout, int[] stamps) {
    this.layout = layout;
    this.stamps = stamps;
  }

  /** What it keeps. */
  Layout layout() {
    return layout;
  }

  /** The version at which concern {@code concern} last changed. */
  int concern(int concern) {
    return stamps[layout.concernSlot(concern)];
  }

  /** The version at which a ref in {@code bucket} last changed by {@code kind}. */
  int ref(Ref kind, int bucket) {
    return stamps[layout.refSlot(kind, bucket)];
  }

  /** The version at which a partition in {@code bucket} last changed by {@code kind}. */
  int partition(Partition kind, int bucket) {
    return stamps[layout.partitionSlot(kind, bucket)];
  }

  /** The bucket of the ref named {@code ref}; only for a layout that keeps ref stamps. */
  int bucket(String ref) {
    return layout.bucket(ref);
  }

  /** The ref buckets. */
  int refBuckets() {
    return layout.refBuckets();
  }

  int partitionBuckets() {
    return layout.partitionBuckets();
  }

  private void stamp(int slot, int version) {
    stamps[slot] = Math.max(stamps[slot], version);
  }

  void stampConcern(int concern, int version) {
    if (layout.keepsConcern(concern)) {
      stamp(layout.concernSlot(concern), version);
    }
  }

  void stampRef(Ref kind, String ref, int version) {
    if (layout.keepsRef(kind)) {
      stamp(layout.refSlot(kind, layout.bucket(ref)), version);
    }
  }

  /** Stamps partition bucket {@code bucket}, or every one if it is {@link PartitionKey#ALL}. */
  void stampPartition(Partition kind, int bucket, int version) {
    if (!layout.keepsPartition(kind)) {
      return;
    }
    if (bucket == PartitionKey.ALL) {
      for (int b = 0; b < layout.partitionBuckets(); b++) {
        stamp(layout.partitionSlot(kind, b), version);
      }
    } else {
      stamp(layout.partitionSlot(kind, bucket), version);
    }
  }

  /** Stamps everything: a change the encoding cannot see into. */
  void stampAll(int version) {
    for (int slot = 0; slot < stamps.length; slot++) {
      stamp(slot, version);
    }
  }

  private boolean isEmpty() {
    for (int stamp : stamps) {
      if (stamp != 0) {
        return false;
      }
    }
    return true;
  }

  @Override
  public EncodingState copy() {
    return new ConcernStamps(layout, stamps.clone());
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof ConcernStamps)) {
      return false;
    }
    ConcernStamps that = (ConcernStamps) other;
    return layout.equals(that.layout) && Arrays.equals(stamps, that.stamps);
  }

  @Override
  public int hashCode() {
    return layout.hashCode() * 31 + Arrays.hashCode(stamps);
  }

  @Override
  public String toString() {
    int concerns = layout.concerns.length;
    StringBuilder out = new StringBuilder("concerns ")
        .append(Arrays.toString(Arrays.copyOfRange(stamps, 0, concerns)));
    int slot = concerns;
    for (Ref kind : Ref.values()) {
      if (layout.keepsRef(kind)) {
        out.append(", ").append(kind).append(' ').append(
            Arrays.toString(Arrays.copyOfRange(stamps, slot, slot + layout.refBuckets())));
        slot += layout.refBuckets();
      }
    }
    for (Partition kind : Partition.values()) {
      if (layout.keepsPartition(kind)) {
        out.append(", ").append(kind).append(' ').append(Arrays.toString(
            Arrays.copyOfRange(stamps, slot, slot + layout.partitionBuckets())));
        slot += layout.partitionBuckets();
      }
    }
    return out.toString();
  }

  /**
   * The stamps' codec: every stamp of the layout, in its order, as varints of one packed field 1
   * (a tag, a length, the varints); nothing while every stamp is 0 (a table never observed, or
   * observed by no change it keeps). A decode reads a field 1 packed or not, and fails unless it
   * holds as many stamps as the layout keeps.
   */
  static final class Codec implements EncodingState.Codec {
    private static final int STAMPS = 1;
    private static final int VARINT = 0;
    private static final int LENGTH_DELIMITED = 2;
    private final Layout layout;

    Codec(Layout layout) {
      this.layout = layout;
    }

    /** The stamps it reads and writes. */
    Layout layout() {
      return layout;
    }

    @Override
    public EncodingState empty() {
      return new ConcernStamps(layout);
    }

    @Override
    public byte[] encode(EncodingState state) {
      ConcernStamps stamps = (ConcernStamps) state;
      if (stamps.isEmpty()) {
        return new byte[0];
      }
      try {
        ByteArrayOutputStream packed = new ByteArrayOutputStream();
        for (int stamp : stamps.stamps) {
          ProtoWire.writeRawVarint(packed, stamp);
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ProtoWire.writeLengthDelimited(out, STAMPS, packed.toByteArray());
        return out.toByteArray();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    @Override
    public EncodingState decode(byte[] bytes) {
      int[] values = new int[layout.size()];
      if (bytes.length == 0) {
        return new ConcernStamps(layout, values);
      }
      int n = 0;
      try {
        ByteArrayInputStream in = new ByteArrayInputStream(bytes);
        while (in.available() > 0) {
          int tag = ProtoWire.readVarint(in);
          if (tag >>> 3 == STAMPS && (tag & 0x7) == LENGTH_DELIMITED) {
            ByteArrayInputStream packed =
                new ByteArrayInputStream(ProtoWire.readLengthDelimitedBytes(in));
            while (packed.available() > 0) {
              n = put(values, n, ProtoWire.readVarint(packed));
            }
          } else if (tag >>> 3 == STAMPS && (tag & 0x7) == VARINT) {
            n = put(values, n, ProtoWire.readVarint(in));
          } else {
            ProtoWire.skipField(in, tag & 0x7);
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      if (n != values.length) {
        throw new IllegalStateException(String.format(
            "A conflict state of %d stamps, where its layout keeps %d (%s)", n, values.length,
            layout));
      }
      return new ConcernStamps(layout, values);
    }

    private int put(int[] values, int n, int stamp) {
      if (n >= values.length) {
        throw new IllegalStateException(String.format(
            "A conflict state of more stamps than its layout keeps, %d (%s)", values.length,
            layout));
      }
      values[n] = stamp;
      return n + 1;
    }
  }
}
