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

import java.util.Objects;
import org.apache.iceberg.TableMetadata;
import org.intentlog.ReplayCheckError;

/**
 * One version of an inline table's metadata as the catalog's state holds it: encoded (as a
 * checkpoint or a full update carries it), as {@link TableFields} (as replay keeps it), or both,
 * each made from the other only when asked for and kept until dropped. A checkpoint decodes to
 * bytes, and a table no record touches stays bytes; a record that touches one decodes it once, and
 * the versions after are fields until a checkpoint encodes them, leaving them bytes again. A
 * client's load makes the {@link TableMetadata}, kept for the location it was made at. The catalog
 * drops the forms it can make again of the tables it used least recently ({@link #dropDerived},
 * docs/CLIENT_MEMORY.md). Immutable as a value: each version is a new instance.
 */
final class InlineTable {
  private final byte codec;
  private volatile byte[] bytes;
  private volatile TableFields fields;
  // A head-only full update not yet merged onto the version before it ({@link #ofHeadOnly})
  private volatile HeadOnly pending;
  private volatile TableMetadata metadata;
  private volatile TableMetadata loaded;

  private InlineTable(byte codec, byte[] bytes, TableFields fields, TableMetadata metadata) {
    this.codec = codec;
    this.bytes = bytes;
    this.fields = fields;
    this.metadata = metadata;
  }

  /** The table encoded as {@code bytes} by codec {@code codec}. */
  static InlineTable ofBytes(byte[] bytes, byte codec) {
    return new InlineTable(codec, Objects.requireNonNull(bytes, "bytes"), null, null);
  }

  /** The table encoded as {@code bytes} by codec {@code codec}, already decoded as {@code fields}. */
  static InlineTable ofDecoded(byte[] bytes, byte codec, TableFields fields) {
    return new InlineTable(
        codec, Objects.requireNonNull(bytes, "bytes"), Objects.requireNonNull(fields, "fields"),
        null);
  }

  /**
   * The table after a head-only full update on {@code base}: {@code head} (encoded by codec {@code
   * codec}) holds the table's head with only the snapshots {@code base} lacks and its refs' targets,
   * dropping {@code removed} of {@code base}'s ({@link NativeDelta#full}). Merged when first asked
   * for, so replay decodes it only if a record or a load needs the table.
   */
  static InlineTable ofHeadOnly(InlineTable base, byte[] head, byte codec, long[] removed) {
    return ofHeadOnly(base, head, codec, removed, null);
  }

  /**
   * As {@link #ofHeadOnly(InlineTable, byte[], byte, long[])}, with {@code head}'s id counters if
   * known ({@link #idCounters}).
   */
  static InlineTable ofHeadOnly(
      InlineTable base, byte[] head, byte codec, long[] removed, IdCounters counters) {
    InlineTable table = new InlineTable(codec, null, null, null);
    table.pending = new HeadOnly(Objects.requireNonNull(base, "base"), head, removed, counters);
    return table;
  }

  private static final class HeadOnly {
    private final InlineTable base;
    private final byte[] head;
    private final long[] removed;
    // The head's id counters, the table's: read when first asked for
    private volatile IdCounters counters;

    private HeadOnly(InlineTable base, byte[] head, long[] removed, IdCounters counters) {
      this.base = base;
      this.head = head;
      this.removed = removed;
      this.counters = counters;
    }
  }

  /**
   * The table's last assigned schema and spec ids and the ids it has ({@link IdCounters}), read
   * without merging a head-only update it has not merged (its head holds every schema and spec of
   * the table, and its counters) and without keeping a decode it makes: replay decodes a table a
   * head-only update leaves pending only once a record or a load needs it whole
   * (docs/CLIENT_MEMORY.md).
   */
  IdCounters idCounters() {
    TableFields decoded = fields;
    if (decoded != null) {
      return IdCounters.of(decoded);
    }
    HeadOnly merge = pending;
    if (merge != null) {
      IdCounters counters = merge.counters;
      if (counters == null) {
        counters = IdCounters.of(InlineMetadataCodecs.byTag(codec).decodeFields(merge.head));
        merge.counters = counters;
      }
      return counters;
    }
    decoded = fields; // a merge that cleared pending set it first
    if (decoded != null) {
      return IdCounters.of(decoded);
    }
    TableMetadata made = metadata;
    if (made != null) {
      return IdCounters.of(made);
    }
    return IdCounters.of(InlineMetadataCodecs.byTag(codec).decodeFields(bytes));
  }

  /** The table as {@code fields}, to encode with codec {@code codec}. */
  static InlineTable ofFields(TableFields fields, byte codec) {
    return new InlineTable(codec, null, Objects.requireNonNull(fields, "fields"), null);
  }

  /** The table as {@code metadata} (its location ignored), to encode with codec {@code codec}. */
  static InlineTable ofMetadata(TableMetadata metadata, byte codec) {
    return new InlineTable(codec, null, null, Objects.requireNonNull(metadata, "metadata"));
  }

  /** The codec of the table's encoding. */
  byte codec() {
    return codec;
  }

  /**
   * The table encoded, by its codec; encoded once, when first asked for. The metadata it encodes
   * is made for the encode alone, not kept: a load makes its own, at its location
   * (docs/CLIENT_MEMORY.md, rule 1).
   */
  byte[] bytes() {
    byte[] encoded = bytes;
    if (encoded == null) {
      TableMetadata made = metadata;
      if (made == null) {
        made = fields().toMetadata(null);
      }
      encoded = InlineMetadataCodecs.byTag(codec).encode(made);
      if (NativeDelta.CHECK) {
        // The encoding must hold the fields: a replica that decodes it must replay on to what one
        // that kept them does, and encode to the same bytes
        TableMetadata decoded = InlineMetadataCodecs.byTag(codec).decodeFull(encoded, null);
        byte[] again = InlineMetadataCodecs.byTag(codec).encode(decoded);
        String kept = org.apache.iceberg.TableMetadataParser.toJson(made);
        String back = org.apache.iceberg.TableMetadataParser.toJson(decoded);
        if (!java.util.Arrays.equals(encoded, again) || !kept.equals(back)) {
          throw new ReplayCheckError(
              "Inline metadata does not round-trip (" + encoded.length + " -> " + again.length
                  + " bytes):\n  kept:    " + kept + "\n  decoded: " + back);
        }
      }
      bytes = encoded;
    }
    return encoded;
  }

  /**
   * The length of the table's encoding, made when first asked for: this version's bytes while
   * anything else holds the version (its state), which a checkpoint then encodes no more; after,
   * an encoding of the forms it is made of (its bytes, fields or a head-only update to merge, or
   * its metadata where it has none of those), which the supplier holds in place of the version.
   * Not the metadata a client's load made of it ({@link #loadedAs}): what a table's FileIO keeps
   * of the versions before its current one, to read them as files of their own lengths, keeps no
   * load of them (each holds its own copy of the snapshot log, and through its supplier of every
   * snapshot the lists and pool of its own state).
   */
  java.util.function.LongSupplier encodedLength() {
    byte[] encoded = bytes;
    if (encoded != null) {
      long length = encoded.length;
      return () -> length;
    }
    java.lang.ref.WeakReference<InlineTable> version = new java.lang.ref.WeakReference<>(this);
    TableFields made = fields;
    HeadOnly merge = made == null ? pending : null;
    InlineTable source = new InlineTable(
        codec, null, made, made == null && merge == null ? metadata : null);
    source.pending = merge;
    return () -> {
      InlineTable held = version.get();
      return (held != null ? held : source).bytes().length;
    };
  }

  /**
   * Leaves the table as its bytes alone, if it has them: its fields and the metadata replay made
   * go. The catalog does this to every table once it encoded a checkpoint to store, which gave each
   * its bytes, so that a catalog that compacts holds after it what a reader of the checkpoint holds
   * (docs/CLIENT_MEMORY.md, rule 1). The next record or load that touches the table decodes it
   * again. The metadata a load made is the catalog's to drop ({@link #dropDerived}).
   */
  void leaveEncoded() {
    if (bytes != null) {
      fields = null;
      metadata = null;
    }
  }

  /**
   * Drops the forms it can make again from one it keeps (docs/CLIENT_MEMORY.md, rule 2): the
   * metadata a load made, always; its fields where it has its bytes; its metadata where it has its
   * bytes, its fields or a head-only update to merge. A table changed since the catalog's last
   * checkpoint is its fields alone, and one made of metadata alone ({@link #ofMetadata}) its
   * metadata: those it keeps.
   */
  void dropDerived() {
    loaded = null;
    if (bytes != null) {
      fields = null;
      metadata = null;
    } else if (fields != null || pending != null) {
      metadata = null;
    }
  }

  /** Whether it holds a form it could make again from another (tests). */
  boolean holdsDerived() {
    return loaded != null
        || (bytes != null && (fields != null || metadata != null))
        || (bytes == null && metadata != null && (fields != null || pending != null));
  }

  /** The forms it holds, of bytes, pending, fields, metadata and loaded, in that order (tests). */
  java.util.List<String> forms() {
    java.util.List<String> forms = new java.util.ArrayList<>();
    if (bytes != null) {
      forms.add("bytes");
    }
    if (pending != null) {
      forms.add("pending");
    }
    if (fields != null) {
      forms.add("fields");
    }
    if (metadata != null) {
      forms.add("metadata");
    }
    if (loaded != null) {
      forms.add("loaded");
    }
    return forms;
  }

  /** The table's fields; decoded (or merged, {@link #ofHeadOnly}) once, when first asked for. */
  TableFields fields() {
    TableFields decoded = fields;
    if (decoded != null) {
      return decoded;
    }
    HeadOnly merge = pending;
    if (merge != null) {
      decoded = NativeDelta.full(
          merge.base.fields(), InlineMetadataCodecs.byTag(codec).decodeFull(merge.head, null),
          merge.removed);
      fields = decoded;
      pending = null; // so a version does not hold every version before it
      return decoded;
    }
    decoded = fields; // a merge that cleared pending set it first
    if (decoded == null) {
      TableMetadata made = metadata;
      decoded = made != null ? TableFields.of(made) : decodeFields();
      fields = decoded;
    }
    return decoded;
  }

  /** The fields of the bytes, as the codec makes them (lazily, in the structural codec). */
  private TableFields decodeFields() {
    InlineMetadataCodec decoder = InlineMetadataCodecs.byTag(codec);
    TableFields decoded = decoder.decodeFields(bytes);
    if (NativeDelta.CHECK) {
      // Another decode, made whole, against the whole decode: the fields returned stay lazy
      String lazy =
          org.apache.iceberg.TableMetadataParser.toJson(decoder.decodeFields(bytes).toMetadata(null));
      String whole = org.apache.iceberg.TableMetadataParser.toJson(
          TableFields.of(decoder.decodeFull(bytes, null)).toMetadata(null));
      if (!lazy.equals(whole)) {
        throw new ReplayCheckError(String.format(
            "The table's fields decode otherwise than its metadata:%n  fields:   %s%n  metadata: %s",
            lazy, whole));
      }
    }
    return decoded;
  }

  /**
   * The table's metadata at {@code location} (null: any). Kept for the location it was last made
   * at; made from the fields, or decoded, otherwise.
   */
  TableMetadata metadata(String location) {
    TableMetadata made = metadata;
    if (made != null && (location == null || location.equals(made.metadataFileLocation()))) {
      return made;
    }
    if (made != null) {
      made = TableFields.of(made).toMetadata(location);
    } else if (fields != null || bytes == null) {
      made = fields().toMetadata(location);
    } else {
      made = decode(location != null ? location : "inline://decode");
    }
    metadata = made;
    return made;
  }

  /**
   * The metadata a client's load makes of this version at {@code location}: {@code load} applied
   * to its {@link #metadata}, once per location.
   */
  /**
   * The metadata a load of the table at {@code location} made, kept for that location: made by
   * {@code make} from the location otherwise (a lazy load, which makes it from the fields).
   */
  TableMetadata loadedAs(String location, java.util.function.Function<String, TableMetadata> make) {
    TableMetadata made = loaded;
    if (made == null || !java.util.Objects.equals(location, made.metadataFileLocation())) {
      made = make.apply(location);
      loaded = made;
    }
    return made;
  }

  TableMetadata loaded(String location, java.util.function.UnaryOperator<TableMetadata> load) {
    TableMetadata made = loaded;
    if (made == null || !java.util.Objects.equals(location, made.metadataFileLocation())) {
      made = load.apply(metadata(location));
      loaded = made;
    }
    return made;
  }

  private TableMetadata decode(String location) {
    return InlineMetadataCodecs.byTag(codec).decodeFull(bytes, location);
  }
}
