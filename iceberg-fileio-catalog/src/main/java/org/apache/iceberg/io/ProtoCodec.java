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

import static org.intentlog.wire.ProtoWire.readFixed64;
import static org.intentlog.wire.ProtoWire.readLengthDelimitedBytes;
import static org.intentlog.wire.ProtoWire.readString;
import static org.intentlog.wire.ProtoWire.readVarint;
import static org.intentlog.wire.ProtoWire.readVarint64;
import static org.intentlog.wire.ProtoWire.skipField;
import static org.intentlog.wire.ProtoWire.writeBytes;
import static org.intentlog.wire.ProtoWire.writeFixed64;
import static org.intentlog.wire.ProtoWire.writeLengthDelimited;
import static org.intentlog.wire.ProtoWire.writeString;
import static org.intentlog.wire.ProtoWire.writeVarint;
import static org.intentlog.wire.ProtoWire.writeVarint64;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.ManifestFile.PartitionFieldSummary;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.intentlog.Intention;
import org.intentlog.ReplayCheckError;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.UuidV7;

/**
 * Protobuf encoding/decoding for catalog state.
 *
 * <p>This codec implements protobuf-compatible wire format manually, allowing the format
 * to be validated before integrating generated protobuf classes. The encoding follows
 * protobuf conventions (varints, length-delimited fields, field tags) for compatibility.
 *
 * <p>Wire format reference:
 * <ul>
 *   <li>Field tag = (field_number << 3) | wire_type</li>
 *   <li>Wire type 0: Varint (int32, int64, bool)</li>
 *   <li>Wire type 2: Length-delimited (string, bytes, nested message)</li>
 * </ul>
 */
public class ProtoCodec {

  /**
   * The reader-format version this build supports. The encoder stamps this
   * value on every checkpoint via {@code CHECKPOINT_MIN_READER_VERSION}; the
   * decoder refuses to load a checkpoint whose stamp exceeds this value. Bump
   * only when introducing a wire-format change a prior reader cannot skip
   * safely (new action types it must interpret, repurposed field numbers,
   * altered semantics on an existing field). New tags an old reader can
   * skip via {@code default → skipField} do not require a bump.
   */
  public static final int SUPPORTED_READER_VERSION = 2;

  /**
   * The reader version a checkpoint that holds a view needs: a reader before views would drop
   * them. A checkpoint without one says 1, the version before views, so its bytes are as they were.
   */
  static final int VIEWS_READER_VERSION = 2;

  // Wire types

  // Checkpoint field numbers (from catalog.proto)
  private static final int CHECKPOINT_NEXT_NAMESPACE_ID = 2;
  private static final int CHECKPOINT_NEXT_TABLE_ID = 3;
  /**
   * Minimum reader version required to interpret this checkpoint. The writer
   * stamps {@link #SUPPORTED_READER_VERSION} on every encode; the reader
   * refuses to load a checkpoint whose value exceeds its own
   * {@link #SUPPORTED_READER_VERSION}. Bumped only on wire-format changes a
   * v1 reader cannot interpret correctly (new actions, repurposed field
   * numbers). Forward-compatible additions (new tag the decoder can skip
   * safely) do not bump the version.
   */
  private static final int CHECKPOINT_MIN_READER_VERSION = 4;
  /** The catalog's conflict encoding; absent until a record sets one. */
  private static final int CHECKPOINT_CONFLICT_ENCODING = 5;
  private static final int CHECKPOINT_SNAPSHOT_PAGING = 6;
  /** The id replay binds the next view to; absent until the catalog's first view (then past 1). */
  private static final int CHECKPOINT_NEXT_VIEW_ID = 7;
  static final int CHECKPOINT_NAMESPACES = 10;
  static final int CHECKPOINT_TABLES = 11;
  static final int CHECKPOINT_NAMESPACE_PROPERTIES = 12;
  static final int CHECKPOINT_INLINE_TABLES = 13;
  static final int CHECKPOINT_VIEWS = 14;

  // CommittedTransactions field numbers (compressed UUIDv7 set).
  // Entries are interleaved (varint delta + 10 random bytes per entry,
  // back-to-back) into a single packed_entries blob so the scanner can walk
  // the wire bytes in one linear pass without allocating intermediates.

  // Namespace field numbers
  private static final int NS_ID = 1;
  private static final int NS_VERSION = 2;
  private static final int NS_PARENT_ID = 3;
  private static final int NS_NAME = 4;
  private static final int NS_REMOVALS = 5;
  private static final int NS_PROPERTIES_VERSION = 6;

  // Table field numbers
  private static final int TBL_ID = 1;
  private static final int TBL_VERSION = 2;
  private static final int TBL_NAMESPACE_ID = 3;
  private static final int TBL_NAME = 4;
  private static final int TBL_METADATA_LOCATION = 5;
  private static final int TBL_CONFLICT_STATE = 6;

  // View field numbers
  private static final int VIEW_ID = 1;
  private static final int VIEW_VERSION = 2;
  private static final int VIEW_NAMESPACE_ID = 3;
  private static final int VIEW_NAME = 4;
  private static final int VIEW_INLINE_METADATA = 5;
  private static final int VIEW_METADATA_LOCATION = 6;
  private static final int VIEW_CODEC = 7;
  private static final int VIEW_IDENTITY_VERSION = 8;

  // NamespaceProperty field numbers
  private static final int NSPROP_NAMESPACE_ID = 1;
  private static final int NSPROP_KEY = 2;
  private static final int NSPROP_VALUE = 3;

  // InlineTable field numbers
  private static final int INLINE_TBL_ID = 1;
  private static final int INLINE_TBL_VERSION = 2;
  private static final int INLINE_TBL_NAMESPACE_ID = 3;
  private static final int INLINE_TBL_NAME = 4;
  static final int INLINE_TBL_METADATA = 5;
  private static final int INLINE_TBL_MANIFEST_PREFIX = 6;
  static final int INLINE_TBL_MANIFEST_POOL = 7;
  static final int INLINE_TBL_SNAPSHOT_REFS = 8;
  private static final int INLINE_TBL_METADATA_CODEC = 9;
  static final int INLINE_TBL_CONFLICT_STATE = 10;
  private static final int INLINE_TBL_NEXT_ORDINAL = 11;
  private static final int INLINE_TBL_POOL_ORDINALS = 12;
  private static final int INLINE_TBL_SEALED_BLOCKS = 13;

  // SealedBlock field numbers
  private static final int SEALED_BLOCK_BLOCK = 1;
  private static final int SEALED_BLOCK_DIGEST = 2;
  private static final int SEALED_BLOCK_MERKLE_ROOT = 3;
  private static final int SEALED_BLOCK_LIVE_IDS = 4;
  private static final int SEALED_BLOCK_LEAVES = 5;
  private static final int SEALED_BLOCK_TABLE_VERSION = 6;

  // ManifestFileEntry field numbers
  private static final int MF_PATH = 1;
  private static final int MF_LENGTH = 2;
  private static final int MF_SPEC_ID = 3;
  private static final int MF_CONTENT = 4;
  private static final int MF_SEQ_NUM = 5;
  private static final int MF_MIN_SEQ_NUM = 6;
  private static final int MF_SNAPSHOT_ID = 7;
  private static final int MF_ADDED_FILES = 8;
  private static final int MF_EXISTING_FILES = 9;
  private static final int MF_DELETED_FILES = 10;
  private static final int MF_ADDED_ROWS = 11;
  private static final int MF_EXISTING_ROWS = 12;
  private static final int MF_DELETED_ROWS = 13;
  private static final int MF_PARTITIONS = 14;
  private static final int MF_KEY_METADATA = 15;
  private static final int MF_FIRST_ROW_ID = 16;
  private static final int MF_NO_PARTITIONS = 17; // present (true) when partitions is null
  private static final int MF_NO_ADDED_SNAPSHOT_ID = 18; // where an absent id is implied
  private static final int MF_MANIFEST_UUID = 19; // with the number: the name, under the prefix
  private static final int MF_MANIFEST_NUMBER = 20;
  private static final int MF_INLINE_MANIFEST = 21; // its content, where the catalog holds it

  // InlineManifest field numbers
  private static final int IM_FORMAT_VERSION = 1;
  private static final int IM_SCHEMA_ID = 2;
  private static final int IM_AVRO_CODEC = 3;
  private static final int IM_BODY = 4;

  // PartitionFieldSummaryEntry field numbers
  private static final int PFS_CONTAINS_NULL = 1;
  private static final int PFS_CONTAINS_NAN = 2;
  private static final int PFS_LOWER_BOUND = 3;
  private static final int PFS_UPPER_BOUND = 4;

  // SnapshotManifestRefs field numbers
  private static final int SMR_SNAPSHOT_ID = 1;
  private static final int SMR_ORDINALS = 2;
  private static final int SMR_BASE = 3;
  private static final int SMR_REMOVED = 4;
  private static final int SMR_ADDED = 5;

  // Transaction field numbers
  private static final int INTENTION_ACTIONS = 3;

  // Action type field numbers (oneof)
  private static final int ACTION_CREATE_NAMESPACE = 1;
  private static final int ACTION_DROP_NAMESPACE = 2;
  private static final int ACTION_SET_NS_PROPERTY = 3;
  private static final int ACTION_REMOVE_NS_PROPERTY = 4;
  private static final int ACTION_CREATE_TABLE = 5;
  private static final int ACTION_DROP_TABLE = 6;
  private static final int ACTION_UPDATE_TABLE_LOCATION = 7;
  private static final int ACTION_READ_TABLE = 8;
  private static final int ACTION_UPDATE_TABLE_INLINE = 9;
  private static final int ACTION_CREATE_TABLE_INLINE = 10;
  private static final int ACTION_RENAME_TABLE = 11;
  private static final int ACTION_SET_CONFLICT_ENCODING = 12;
  private static final int ACTION_SET_SNAPSHOT_PAGING = 13;
  private static final int ACTION_CREATE_VIEW = 14;
  private static final int ACTION_UPDATE_VIEW = 15;
  private static final int ACTION_DROP_VIEW = 16;
  private static final int ACTION_RENAME_VIEW = 17;

  // CreateNamespace field numbers
  private static final int CREATE_NS_ID = 1;
  private static final int CREATE_NS_PARENT_ID = 3;
  private static final int CREATE_NS_PARENT_VERSION = 4;
  private static final int CREATE_NS_NAME = 5;
  private static final int CREATE_NS_PARENT_REMOVALS = 6;

  // DropNamespace field numbers
  private static final int DROP_NS_ID = 1;
  private static final int DROP_NS_VERSION = 2;

  // SetNamespaceProperty field numbers
  private static final int SET_NSPROP_NS_ID = 1;
  private static final int SET_NSPROP_PROPERTIES_VERSION = 2;
  private static final int SET_NSPROP_KEY = 3;
  private static final int SET_NSPROP_VALUE = 4;
  private static final int SET_NSPROP_MERGE = 5;

  // RemoveNamespaceProperty field numbers
  private static final int REMOVE_NSPROP_NS_ID = 1;
  private static final int REMOVE_NSPROP_PROPERTIES_VERSION = 2;
  private static final int REMOVE_NSPROP_KEY = 3;
  private static final int REMOVE_NSPROP_MERGE = 5;

  // CreateTable field numbers
  private static final int CREATE_TBL_ID = 1;
  private static final int CREATE_TBL_NS_ID = 3;
  private static final int CREATE_TBL_NS_VERSION = 4;
  private static final int CREATE_TBL_NAME = 5;
  private static final int CREATE_TBL_METADATA_LOCATION = 6;
  private static final int CREATE_TBL_NS_REMOVALS = 7;

  // DropTable field numbers
  private static final int DROP_TBL_ID = 1;
  private static final int DROP_TBL_VERSION = 2;

  // UpdateTableLocation field numbers
  private static final int UPDATE_TBL_ID = 1;
  private static final int UPDATE_TBL_VERSION = 2;
  private static final int UPDATE_TBL_METADATA_LOCATION = 3;

  // ReadTable field numbers
  private static final int READ_TBL_ID = 1;
  private static final int READ_TBL_VERSION = 2;
  private static final int READ_TBL_REFS = 3;

  // UpdateTableInline field numbers
  private static final int UPDATE_INLINE_TBL_ID = 1;
  private static final int UPDATE_INLINE_TBL_VERSION = 2;
  // oneof payload field numbers:
  private static final int UPDATE_INLINE_DELTA = 3;
  private static final int UPDATE_INLINE_FULL_METADATA = 4;
  // Codec for full_metadata bytes; ignored in delta / pointer modes.
  private static final int UPDATE_INLINE_FULL_METADATA_CODEC = 6;
  // Optional ML pool delta bytes carried alongside FULL mode: the commit's
  // manifest-list updates, which must land in the pool atomically with the
  // TM replacement. Same wire shape as
  // {@link #CREATE_INLINE_TBL_DELTA}.
  private static final int UPDATE_INLINE_ML_DELTA = 7;
  // The update applies only on the version it names, whatever the catalog's conflict encoding: a
  // table a catalog transaction writes.
  private static final int UPDATE_INLINE_PINNED = 8;
  // With HEAD_ONLY: the snapshots of its base the update drops (packed)
  private static final int UPDATE_INLINE_REMOVED_SNAPSHOT_IDS = 9;
  // FULL on an inline table: full_metadata holds the head and only the snapshots its base lacks
  private static final int UPDATE_INLINE_HEAD_ONLY = 10;
  // The sealed snapshots the update brings back inline, each with its proof (BroughtBack)
  private static final int UPDATE_INLINE_BROUGHT_BACK = 11;
  // A re-inlined pointer table's imported blocks (SealedBlock), whose pages its writer put
  private static final int UPDATE_INLINE_IMPORTED_BLOCKS = 12;

  // BroughtBack field numbers
  private static final int BROUGHT_BACK_SNAPSHOT_ID = 1;
  private static final int BROUGHT_BACK_BLOCK = 2;
  private static final int BROUGHT_BACK_INDEX = 3;
  private static final int BROUGHT_BACK_LEAF = 4;
  private static final int BROUGHT_BACK_PROOF = 5;

  // CreateTableInline field numbers
  private static final int CREATE_INLINE_TBL_ID = 1;
  private static final int CREATE_INLINE_TBL_NS_ID = 3;
  private static final int CREATE_INLINE_TBL_NS_VERSION = 4;
  private static final int CREATE_INLINE_TBL_NAME = 5;
  private static final int CREATE_INLINE_TBL_METADATA = 6;
  private static final int CREATE_INLINE_TBL_METADATA_CODEC = 7;
  // Optional delta bytes carrying initial manifest-pool entries for an
  // inline-ML create-with-snapshots commit.
  private static final int CREATE_INLINE_TBL_DELTA = 8;
  private static final int CREATE_INLINE_TBL_NS_REMOVALS = 9;

  // RenameTable field numbers
  private static final int RENAME_TBL_ID = 1;
  private static final int RENAME_TBL_VERSION = 2;
  private static final int RENAME_TBL_NEW_NS_ID = 3;
  private static final int RENAME_TBL_NEW_NS_VERSION = 4;
  private static final int RENAME_TBL_NEW_NAME = 5;
  private static final int RENAME_TBL_NEW_NS_REMOVALS = 6;

  // CreateView field numbers
  private static final int CREATE_VIEW_ID = 1;
  private static final int CREATE_VIEW_NS_ID = 3;
  private static final int CREATE_VIEW_NS_VERSION = 4;
  private static final int CREATE_VIEW_NS_REMOVALS = 5;
  private static final int CREATE_VIEW_NAME = 6;
  private static final int CREATE_VIEW_INLINE_METADATA = 7;
  private static final int CREATE_VIEW_METADATA_LOCATION = 8;
  private static final int CREATE_VIEW_CODEC = 9;

  // UpdateView field numbers
  private static final int UPDATE_VIEW_ID = 1;
  private static final int UPDATE_VIEW_VERSION = 2;
  private static final int UPDATE_VIEW_INLINE_METADATA = 3;
  private static final int UPDATE_VIEW_METADATA_LOCATION = 4;
  private static final int UPDATE_VIEW_CODEC = 5;
  private static final int UPDATE_VIEW_MERGED_PROPERTIES = 6;
  private static final int UPDATE_VIEW_VERSIONED_PROPERTIES = 7;

  // SetViewProperties: an UpdateView's change of the view's properties alone
  private static final int SET_VIEW_PROPERTIES_UPDATED = 1;
  private static final int SET_VIEW_PROPERTIES_REMOVED = 2;
  // A map field's entry (SetViewProperties.updated)
  private static final int VIEW_PROPERTY_ENTRY_KEY = 1;
  private static final int VIEW_PROPERTY_ENTRY_VALUE = 2;

  // DropView field numbers
  private static final int DROP_VIEW_ID = 1;
  private static final int DROP_VIEW_VERSION = 2;

  // RenameView field numbers
  private static final int RENAME_VIEW_ID = 1;
  private static final int RENAME_VIEW_VERSION = 2;
  private static final int RENAME_VIEW_NEW_NS_ID = 3;
  private static final int RENAME_VIEW_NEW_NS_VERSION = 4;
  private static final int RENAME_VIEW_NEW_NAME = 5;
  private static final int RENAME_VIEW_NEW_NS_REMOVALS = 6;

  // SetConflictEncoding and ConflictEncoding (Checkpoint.conflict_encoding) field numbers
  private static final int SET_CONFLICT_ENCODING_ENCODING = 1;
  private static final int CONFLICT_ENCODING_NAME = 1;
  private static final int CONFLICT_ENCODING_BUCKET_HASH = 2;
  private static final int CONFLICT_ENCODING_REF_BUCKETS = 3;
  private static final int CONFLICT_ENCODING_PARTITION_BUCKETS = 4;

  // SnapshotPaging and SetSnapshotPaging field numbers
  private static final int SNAPSHOT_PAGING_BLOCK = 1;
  private static final int SNAPSHOT_PAGING_WINDOW = 2;
  private static final int SET_SNAPSHOT_PAGING_PAGING = 1;

  // ============================================================
  // Checkpoint encoding/decoding
  // ============================================================

  /**
   * Encodes the catalog's state, the payload of a checkpoint (catalog.proto Checkpoint). The
   * catalog's id and committed transactions are the log's: the envelope (log.proto LogCheckpoint)
   * carries them, with this as its state.
   *
   * <p>The encoding is a function of the state alone (I11): what it holds in maps it writes in
   * the order of their keys, never in a map's iteration order, which depends on how the map was
   * built (decoded from a checkpoint, or copied from a state and changed).
   */
  public static byte[] encodeCheckpointState(CatalogState original) {
    return encodeCheckpointState(original, null);
  }

  /**
   * Encodes the catalog's state as {@link #encodeCheckpointState(CatalogState)} does, writing
   * each inline table that {@code memo} holds as it is as the bytes it holds, and recording the
   * others' (none: a null memo).
   */
  static byte[] encodeCheckpointState(CatalogState original, CheckpointMemo memo) {
    try {
      ByteArrayOutputStream out = new BytesOut();

      // Stamp first so the reader fails fast on a version mismatch before
      // chewing through the rest of the payload.
      writeVarint(out, CHECKPOINT_MIN_READER_VERSION,
          original.viewById().isEmpty() ? 1 : VIEWS_READER_VERSION);

      // Next IDs: the state's. Replay allocates the ids of the records that follow this
      // checkpoint.
      writeVarint(out, CHECKPOINT_NEXT_NAMESPACE_ID, original.nextNamespaceId());
      writeVarint(out, CHECKPOINT_NEXT_TABLE_ID, original.nextTableId());
      if (original.nextViewId() > 1) {
        writeVarint(out, CHECKPOINT_NEXT_VIEW_ID, original.nextViewId());
      }
      if (original.conflictEncodingConfig() != null) {
        writeLengthDelimited(out, CHECKPOINT_CONFLICT_ENCODING,
            encodeConflictEncoding(original.conflictEncodingConfig()));
      }
      if (original.snapshotBlock() > 0) {
        writeLengthDelimited(out, CHECKPOINT_SNAPSHOT_PAGING,
            encodeSnapshotPaging(original.snapshotBlock(), original.snapshotWindow()));
      }
      EncodingState.Codec stateCodec = original.conflictEncoding().stateCodec();

      // Namespaces - write from original state (mutations will be applied via transaction)
      for (Map.Entry<Integer, CatalogState.NsEntry> entry :
          sorted(original.namespaceById()).entrySet()) {
        byte[] nsBytes = encodeNamespace(entry.getKey(), entry.getValue());
        writeLengthDelimited(out, CHECKPOINT_NAMESPACES, nsBytes);
      }

      // Tables (pointer-mode only; inline tables encoded separately)
      for (Map.Entry<Integer, CatalogState.TblEntry> entry :
          sorted(original.tableById()).entrySet()) {
        if (!original.isInlineTable(entry.getKey())) {
          byte[] tblBytes = encodeTable(entry.getKey(), entry.getValue(),
              conflictState(original, stateCodec, entry.getKey()));
          writeLengthDelimited(out, CHECKPOINT_TABLES, tblBytes);
        }
      }

      // Namespace properties
      for (Map.Entry<Integer, Map<String, String>> nsProps :
          sorted(original.allNamespaceProperties()).entrySet()) {
        int nsId = nsProps.getKey();
        for (Map.Entry<String, String> prop : sorted(nsProps.getValue()).entrySet()) {
          byte[] propBytes = encodeNamespaceProperty(nsId, prop.getKey(), prop.getValue());
          writeLengthDelimited(out, CHECKPOINT_NAMESPACE_PROPERTIES, propBytes);
        }
      }

      // Inline tables (with optional manifest pool + snapshot refs)
      for (Map.Entry<Integer, InlineTable> inlineEntry :
          sorted(original.allInlineTables()).entrySet()) {
        int tblId = inlineEntry.getKey();
        CatalogState.TblEntry tblEntry = original.tableById().get(tblId);
        if (tblEntry != null) {
          String prefix = original.allManifestPrefixes().getOrDefault(tblId, "");
          Map<String, ManifestFile> pool = original.manifestPool(tblId);
          Map<Long, List<String>> snapRefs = original.snapshotManifests(tblId);
          InlineTable table = inlineEntry.getValue();
          CheckpointMemo.Inputs inputs = memo != null ? original.inlineInputs(tblId) : null;
          byte[] inlineBytes = memo != null ? memo.get(tblId, inputs) : null;
          if (inlineBytes == null || CheckpointMemo.CHECK) {
            byte[] encoded = encodeInlineTable(
                tblId, tblEntry, table, prefix, pool, snapRefs, original.poolOrdinals(tblId),
                original.nextOrdinal(tblId), conflictState(original, stateCodec, tblId),
                original.sealedBlocks(tblId));
            if (inlineBytes != null && !java.util.Arrays.equals(inlineBytes, encoded)) {
              throw new ReplayCheckError(
                  "The memoized encoding of inline table " + tblId + " differs from its encoding");
            }
            if (inlineBytes == null && memo != null) {
              memo.put(tblId, inputs, encoded);
            }
            inlineBytes = encoded;
          }
          writeLengthDelimited(out, CHECKPOINT_INLINE_TABLES, inlineBytes);
        }
      }

      // Views, pointer and inline alike, each whole
      for (Map.Entry<Integer, CatalogState.ViewEntry> entry :
          sorted(original.viewById()).entrySet()) {
        writeLengthDelimited(out, CHECKPOINT_VIEWS, encodeView(entry.getKey(), entry.getValue()));
      }

      return out.toByteArray();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** {@code map} in the order of its keys. */
  private static <K extends Comparable<K>, V> java.util.SortedMap<K, V> sorted(Map<K, V> map) {
    return new java.util.TreeMap<>(map);
  }

  /** The bytes of the conflict encoding's state of table {@code tblId}; empty if it has none. */
  private static byte[] conflictState(CatalogState state, EncodingState.Codec codec, int tblId) {
    EncodingState tableState = state.conflictStates().get(tblId);
    return tableState != null ? codec.encode(tableState) : new byte[0];
  }

  /** Decodes the catalog's state, the payload of a checkpoint (catalog.proto Checkpoint). */
  public static void decodeCheckpointState(byte[] state, CatalogState.Builder builder) {
    decodeCheckpointState(state, builder, null);
  }

  /**
   * Decodes the catalog's state as {@link #decodeCheckpointState(byte[], CatalogState.Builder)}
   * does, recording in {@code memo} (unless null) each inline table's bytes beside the objects
   * decoded from them.
   */
  static void decodeCheckpointState(
      byte[] state, CatalogState.Builder builder, CheckpointMemo memo) {
    try {
      ByteArrayInputStream in = new ByteArrayInputStream(state);
      boolean sawMinReaderVersion = false;
      // A table's conflict state decodes with the encoding's codec, which may come after it.
      Map<Integer, byte[]> conflictStates = new HashMap<>();
      // Each inline table's bytes, for the memo
      Map<Integer, byte[]> inlineTables = memo != null ? new HashMap<>() : null;
      // A view names its namespace, whose row may come after it: added once all are read
      List<byte[]> views = new ArrayList<>();
      // The rows as they come, checked against those before them; discarded once read
      CheckpointRows rows = new CheckpointRows();
      // The builder's maps sized for the table rows, counted before any is read
      int[] tableRows = tableRows(state);
      builder.expectTables(tableRows[0] + tableRows[1]).expectInlineTables(tableRows[1]);
      while (in.available() > 0) {
        int tag = readVarint(in);
        int fieldNumber = tag >>> 3;
        int wireType = tag & 0x7;

        switch (fieldNumber) {
          case CHECKPOINT_MIN_READER_VERSION:
            int minReaderVersion = readVarint(in);
            if (minReaderVersion > SUPPORTED_READER_VERSION) {
              throw new IllegalStateException(
                  "Checkpoint requires reader version "
                      + minReaderVersion
                      + " but this build supports up to "
                      + SUPPORTED_READER_VERSION
                      + "; the file was written by a newer build");
            }
            sawMinReaderVersion = true;
            break;
          case CHECKPOINT_NEXT_NAMESPACE_ID:
            rows.nextNamespaceId = readVarint(in);
            builder.setNextNamespaceId(rows.nextNamespaceId);
            break;
          case CHECKPOINT_NEXT_TABLE_ID:
            rows.nextTableId = readVarint(in);
            builder.setNextTableId(rows.nextTableId);
            break;
          case CHECKPOINT_NEXT_VIEW_ID:
            rows.nextViewId = readVarint(in);
            builder.setNextViewId(rows.nextViewId);
            break;
          case CHECKPOINT_CONFLICT_ENCODING: {
            ConflictEncodings.Config config = decodeConflictEncoding(readLengthDelimitedBytes(in));
            checkEncoding("checkpoint encoding", config);
            builder.setConflictEncoding(config);
            break;
          }
          case CHECKPOINT_SNAPSHOT_PAGING: {
            int[] paging = decodeSnapshotPaging(readLengthDelimitedBytes(in));
            checkPaging("checkpoint paging", paging[0], paging[1]);
            builder.setSnapshotPaging(paging[0], paging[1]);
            break;
          }
          case CHECKPOINT_NAMESPACES:
            decodeNamespace(readLengthDelimitedBytes(in), builder, rows);
            break;
          case CHECKPOINT_TABLES:
            decodeTable(readLengthDelimitedBytes(in), builder, conflictStates, rows);
            break;
          case CHECKPOINT_NAMESPACE_PROPERTIES:
            decodeNamespaceProperty(readLengthDelimitedBytes(in), builder, rows);
            break;
          case CHECKPOINT_INLINE_TABLES:
            byte[] inlineTable = readLengthDelimitedBytes(in);
            int inlineId = decodeInlineTable(inlineTable, builder, conflictStates, rows);
            if (inlineTables != null) {
              inlineTables.put(inlineId, inlineTable);
            }
            break;
          case CHECKPOINT_VIEWS:
            views.add(readLengthDelimitedBytes(in));
            break;
          default:
            skipField(in, wireType);
        }
      }
      Preconditions.checkState(
          sawMinReaderVersion,
          "Checkpoint missing required min_reader_version field");
      // Fails for an encoding this build does not know: its replay would differ.
      EncodingState.Codec stateCodec = builder.conflictEncoding().stateCodec();
      conflictStates.forEach((id, bytes) -> builder.setConflictState(id, stateCodec.decode(bytes)));
      for (byte[] view : views) {
        decodeView(view, builder, rows);
      }
      rows.checkCounters();
      // The namespace lookup, once every namespace is added; the rows kept the other lookups
      builder.rebuildNamespaceLookup();
      if (inlineTables != null) {
        inlineTables.forEach((id, bytes) -> memo.put(id, builder.inlineInputs(id), bytes));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * How many pointer and inline table rows a checkpoint holds, counted from its top-level fields'
   * tags and lengths before any row is read, to size the builder's maps by: neither the ids given
   * out nor the bytes say, as most of a catalog's tables may have been dropped and an inline row
   * may be large. A field the count cannot read ends it, with what it counted: the decode that
   * follows fails on that field.
   */
  static int[] tableRows(byte[] state) {
    int[] rows = new int[2];
    int at = 0;
    try {
      while (at < state.length) {
        long tag = 0;
        for (int shift = 0; ; shift += 7) {
          byte b = state[at++];
          tag |= (long) (b & 0x7F) << shift;
          if (b >= 0) {
            break;
          }
        }
        int field = (int) (tag >>> 3);
        switch ((int) (tag & 0x7)) {
          case 0:
            while (state[at++] < 0) {
              // the varint's bytes
            }
            break;
          case 1:
            at += 8;
            break;
          case 2:
            long length = 0;
            for (int shift = 0; ; shift += 7) {
              byte b = state[at++];
              length |= (long) (b & 0x7F) << shift;
              if (b >= 0) {
                break;
              }
            }
            if (length < 0 || length > state.length - at) {
              return rows;
            }
            at += (int) length;
            rows[0] += field == CHECKPOINT_TABLES ? 1 : 0;
            rows[1] += field == CHECKPOINT_INLINE_TABLES ? 1 : 0;
            break;
          case 5:
            at += 4;
            break;
          default:
            return rows;
        }
      }
    } catch (ArrayIndexOutOfBoundsException e) {
      // a field cut short: the decode fails on it
    }
    return rows;
  }

  /**
   * What a checkpoint's read keeps of its rows to check each, as it comes, against those before it:
   * that they are what a compactor writes ({@link #encodeCheckpointState}). Each kind's rows come
   * by ascending id, the root's namespace row first, so no id comes twice; a namespace comes after
   * its parent, whose id is lower, so no parent chain is a cycle; a table's, a view's and a
   * property's namespace comes before it; a namespace's name is its parent's once, a table's or a
   * view's its namespace's once, of either kind; properties come by namespace, then key; and each
   * id counter is past every id of its kind. No writer writes another checkpoint, and a reader
   * that made something of one (a name finding one of two tables, a row overwriting another of
   * its id) could part from one that made another (Bug 156 (malformed checkpoint accepted)). The
   * checks read only these few fields and the builder's maps as rows are added: no second walk.
   */
  private static final class CheckpointRows {
    private int lastNamespace = -1;
    private int lastTable = 0;
    private int lastInlineTable = 0;
    private int lastView = 0;
    private int lastPropertyNamespace = -1;
    private String lastPropertyKey = null;
    // Each namespace's children's names, as "<parent id>/<name>"
    private final Set<String> namespaceNames = new HashSet<>();
    // The counters as read; absent, the builder's start
    int nextNamespaceId = 1;
    int nextTableId = 1;
    int nextViewId = 1;

    void namespace(
        CatalogState.Builder builder, int id, int parentId, String name, int version,
        int removals, int propertiesVersion) {
      if (lastNamespace < 0) {
        check(id == CatalogState.ROOT_ID && parentId == CatalogState.ROOT_ID && name.isEmpty(),
            "its first namespace row is " + id + " under " + parentId + ", not the root's");
      } else {
        check(id > lastNamespace, "namespace " + id + " after " + lastNamespace);
        check(parentId < id && builder.namespaceEntry(parentId) != null,
            "namespace " + id + " under " + parentId + ", which does not come before it");
        check(namespaceNames.add(parentId + "/" + name),
            "two namespaces named " + name + " under " + parentId);
      }
      check(version >= 0 && removals >= 0 && propertiesVersion >= 0,
          "namespace " + id + " at version " + version + " with removals " + removals
              + " and properties at version " + propertiesVersion);
      lastNamespace = id;
    }

    void table(
        CatalogState.Builder builder, boolean inline, int id, int nsId, String name, int version) {
      int last = inline ? lastInlineTable : lastTable;
      check(id > last, (inline ? "inline table " : "table ") + id + " after " + last);
      check(builder.tableEntry(id) == null, "table " + id + " both pointer and inline");
      check(builder.namespaceEntry(nsId) != null,
          "table " + id + " in namespace " + nsId + ", which does not come before it");
      check(!builder.tableNameTaken(nsId, name),
          "two tables named " + name + " in namespace " + nsId);
      check(version >= 0, "table " + id + " at version " + version);
      if (inline) {
        lastInlineTable = id;
      } else {
        lastTable = id;
      }
    }

    void view(CatalogState.Builder builder, int id, int nsId, String name, int version) {
      check(id > lastView, "view " + id + " after " + lastView);
      check(builder.namespaceEntry(nsId) != null,
          "view " + id + " in namespace " + nsId + ", which the checkpoint lacks");
      check(!builder.viewNameTaken(nsId, name) && !builder.tableNameTaken(nsId, name),
          "view " + id + " named " + name + ", which namespace " + nsId + " holds already");
      check(version >= 0, "view " + id + " at version " + version);
      lastView = id;
    }

    void property(CatalogState.Builder builder, int nsId, String key) {
      check(nsId > lastPropertyNamespace
              || lastPropertyKey != null && nsId == lastPropertyNamespace
                  && key.compareTo(lastPropertyKey) > 0,
          "property " + key + " of namespace " + nsId + " after " + lastPropertyKey + " of "
              + lastPropertyNamespace);
      check(builder.namespaceEntry(nsId) != null,
          "property " + key + " of namespace " + nsId + ", which does not come before it");
      lastPropertyNamespace = nsId;
      lastPropertyKey = key;
    }

    void checkCounters() {
      check(lastNamespace >= 0, "no root namespace row");
      check(nextNamespaceId > lastNamespace && nextTableId > Math.max(lastTable, lastInlineTable)
              && nextViewId > lastView,
          "next ids " + nextNamespaceId + ", " + nextTableId + ", " + nextViewId
              + " not past namespace " + lastNamespace + ", table "
              + Math.max(lastTable, lastInlineTable) + ", view " + lastView);
    }

    private static void check(boolean wellFormed, String problem) {
      if (!wellFormed) {
        throw new UndefinedValueException("checkpoint: " + problem + ", which no writer writes");
      }
    }
  }

  private static byte[] encodeNamespace(int id, CatalogState.NsEntry entry) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeVarint(out, NS_ID, id);
    writeVarint(out, NS_VERSION, entry.version);
    writeVarint(out, NS_PARENT_ID, entry.parentId);
    writeString(out, NS_NAME, entry.name);
    if (entry.removals != 0) {
      // absent while the namespace has freed no name, as in every catalog without a drop
      writeVarint(out, NS_REMOVALS, entry.removals);
    }
    if (entry.propertiesVersion != 0) {
      // absent while no property of the namespace was set or removed
      writeVarint(out, NS_PROPERTIES_VERSION, entry.propertiesVersion);
    }
    return out.toByteArray();
  }

  private static void decodeNamespace(
      byte[] bytes, CatalogState.Builder builder, CheckpointRows rows) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0, parentId = 0, removals = 0, propertiesVersion = 0;
    String name = "";

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case NS_ID:
          id = readVarint(in);
          break;
        case NS_VERSION:
          version = readVarint(in);
          break;
        case NS_PARENT_ID:
          parentId = readVarint(in);
          break;
        case NS_NAME:
          name = readString(in);
          break;
        case NS_REMOVALS:
          removals = readVarint(in);
          break;
        case NS_PROPERTIES_VERSION:
          propertiesVersion = readVarint(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    rows.namespace(builder, id, parentId, name, version, removals, propertiesVersion);
    builder.addNamespace(id, parentId, name, version, removals, propertiesVersion);
  }

  private static byte[] encodeTable(int id, CatalogState.TblEntry entry, byte[] conflictState)
      throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeVarint(out, TBL_ID, id);
    writeVarint(out, TBL_VERSION, entry.version);
    writeVarint(out, TBL_NAMESPACE_ID, entry.namespaceId);
    writeString(out, TBL_NAME, entry.name);
    writeString(out, TBL_METADATA_LOCATION, entry.metadataLocation);
    if (conflictState.length > 0) {
      writeBytes(out, TBL_CONFLICT_STATE, conflictState);
    }
    return out.toByteArray();
  }

  private static void decodeTable(
      byte[] bytes, CatalogState.Builder builder, Map<Integer, byte[]> conflictStates,
      CheckpointRows rows) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0, nsId = 0;
    String name = "", metadataLocation = "";
    byte[] conflictState = null;

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case TBL_ID:
          id = readVarint(in);
          break;
        case TBL_VERSION:
          version = readVarint(in);
          break;
        case TBL_NAMESPACE_ID:
          nsId = readVarint(in);
          break;
        case TBL_NAME:
          name = readString(in);
          break;
        case TBL_METADATA_LOCATION:
          metadataLocation = readString(in);
          break;
        case TBL_CONFLICT_STATE:
          conflictState = readLengthDelimitedBytes(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    rows.table(builder, false, id, nsId, name, version);
    builder.addTable(id, nsId, name, version, metadataLocation);
    if (conflictState != null) {
      conflictStates.put(id, conflictState);
    }
  }

  private static byte[] encodeView(int id, CatalogState.ViewEntry entry) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeVarint(out, VIEW_ID, id);
    writeVarint(out, VIEW_VERSION, entry.version);
    writeVarint(out, VIEW_NAMESPACE_ID, entry.namespaceId);
    writeString(out, VIEW_NAME, entry.name);
    writeViewMetadata(
        out, entry.metadata(), VIEW_INLINE_METADATA, VIEW_METADATA_LOCATION, VIEW_CODEC);
    if (entry.identityVersion > 0) {
      writeVarint(out, VIEW_IDENTITY_VERSION, entry.identityVersion);
    }
    return out.toByteArray();
  }

  /**
   * Writes a view's metadata, the oneof of its inline bytes and its file's location, and with
   * inline bytes their codec, written even when 0 (as an inline table's).
   */
  private static void writeViewMetadata(
      ByteArrayOutputStream out, CatalogState.ViewMetadataRef metadata, int inlineField,
      int locationField, int codecField) throws IOException {
    if (metadata.inline() != null) {
      writeBytes(out, inlineField, metadata.inline());
      writeVarint(out, codecField, metadata.codec() & 0xFF);
    } else if (metadata.location() != null) {
      writeString(out, locationField, metadata.location());
    }
  }

  /**
   * A view's metadata as decoded: inline bytes require their codec, as an inline table's do. With
   * both cases of the oneof present, the last one read is the field's (protobuf's rule).
   *
   * @throws UndefinedValueException for metadata a view cannot hold ({@link #checkViewMetadata})
   */
  private static CatalogState.ViewMetadataRef viewMetadata(
      byte[] inline, String location, Integer codec, String what) {
    if (inline != null) {
      Preconditions.checkState(codec != null, "%s missing required codec tag", what);
      if (codec != InlineMetadataCodecs.TAG_JSON_GZIP) {
        throw new UndefinedValueException(
            what + ": view metadata in codec " + codec + ", which a view does not take");
      }
      return CatalogState.ViewMetadataRef.inline(inline, InlineMetadataCodecs.TAG_JSON_GZIP);
    }
    if (location == null) {
      throw new UndefinedValueException(what + ": no metadata");
    }
    return new CatalogState.ViewMetadataRef(location, null, InlineMetadataCodecs.TAG_JSON_GZIP);
  }

  /**
   * Checks that a view can hold {@code metadata} ({@link CatalogState.ViewMetadataRef#wellFormed}):
   * a location, or inline metadata in the JSON codec. No writer sends other metadata, and a
   * reader that rejected it would part from one that took it, a newer one knowing another codec,
   * say, whose state would hold the view's name and versions (Bug 146 (malformed view metadata
   * rejected)).
   *
   * @throws UndefinedValueException for metadata a view cannot hold
   */
  static void checkViewMetadata(CatalogState.ViewMetadataRef metadata) {
    if (!metadata.wellFormed()) {
      throw new UndefinedValueException("view: no metadata, or inline metadata in codec "
          + metadata.codec() + ", which a view does not take");
    }
  }

  private static void decodeView(
      byte[] bytes, CatalogState.Builder builder, CheckpointRows rows) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0, nsId = 0, identity = 0;
    String name = "";
    byte[] inline = null;
    String location = null;
    Integer codec = null;
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case VIEW_IDENTITY_VERSION:
          identity = readVarint(in);
          break;
        case VIEW_ID:
          id = readVarint(in);
          break;
        case VIEW_VERSION:
          version = readVarint(in);
          break;
        case VIEW_NAMESPACE_ID:
          nsId = readVarint(in);
          break;
        case VIEW_NAME:
          name = readString(in);
          break;
        case VIEW_INLINE_METADATA:
          inline = readLengthDelimitedBytes(in);
          location = null;
          break;
        case VIEW_METADATA_LOCATION:
          location = readString(in);
          inline = null;
          break;
        case VIEW_CODEC:
          codec = readVarint(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    CatalogState.ViewMetadataRef metadata = viewMetadata(inline, location, codec, "View " + id);
    rows.view(builder, id, nsId, name, version);
    if (identity < 0 || identity > version) {
      throw new UndefinedValueException("View " + id + ": identity version " + identity
          + " outside its versions (0 to " + version + ")");
    }
    builder.addView(id, nsId, name, version, metadata, identity);
  }

  private static byte[] encodeNamespaceProperty(int nsId, String key, String value) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeVarint(out, NSPROP_NAMESPACE_ID, nsId);
    writeString(out, NSPROP_KEY, key);
    writeString(out, NSPROP_VALUE, value);
    return out.toByteArray();
  }

  private static void decodeNamespaceProperty(
      byte[] bytes, CatalogState.Builder builder, CheckpointRows rows) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int nsId = 0;
    String key = "", value = "";

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case NSPROP_NAMESPACE_ID:
          nsId = readVarint(in);
          break;
        case NSPROP_KEY:
          key = readString(in);
          break;
        case NSPROP_VALUE:
          value = readString(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    rows.property(builder, nsId, key);
    builder.setNamespaceProperty(nsId, key, value);
  }

  private static byte[] encodeInlineTable(
      int id, CatalogState.TblEntry entry, InlineTable table, String manifestPrefix,
      Map<String, ManifestFile> pool, Map<Long, List<String>> snapRefs,
      Map<String, Integer> ordinals, int nextOrdinal, byte[] conflictState,
      Map<Long, SnapshotPages.SealedBlock> sealed)
      throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeVarint(out, INLINE_TBL_ID, id);
    writeVarint(out, INLINE_TBL_VERSION, entry.version);
    writeVarint(out, INLINE_TBL_NAMESPACE_ID, entry.namespaceId);
    writeString(out, INLINE_TBL_NAME, entry.name);
    writeBytes(out, INLINE_TBL_METADATA, table.bytes());
    writeString(out, INLINE_TBL_MANIFEST_PREFIX, manifestPrefix);
    writeVarint(out, INLINE_TBL_METADATA_CODEC, table.codec() & 0xFF);
    if (conflictState.length > 0) {
      writeBytes(out, INLINE_TBL_CONFLICT_STATE, conflictState);
    }

    // Manifest pool (field 7): each pooled manifest, in the order of their ordinals (field 12)
    if (pool != null && !pool.isEmpty()) {
      String[] byOrdinal = pool.keySet().toArray(new String[0]);
      java.util.Arrays.sort(byOrdinal, java.util.Comparator.comparingInt(path -> ordinal(
          ordinals, path, id)));
      ByteArrayOutputStream packed = new BytesOut();
      for (String path : byOrdinal) {
        writeLengthDelimited(
            out, INLINE_TBL_MANIFEST_POOL, encodeManifestFileEntry(pool.get(path), manifestPrefix));
        org.intentlog.wire.ProtoWire.writeRawVarint(packed, ordinal(ordinals, path, id));
      }
      writeLengthDelimited(out, INLINE_TBL_POOL_ORDINALS, packed.toByteArray());
    }
    if (nextOrdinal > 0) {
      writeVarint(out, INLINE_TBL_NEXT_ORDINAL, nextOrdinal);
    }

    // Snapshot refs (field 8): each snapshot's list, whole or as a change of its parent's list,
    // in the table's snapshot order, a parent's before its children's. A snapshot without
    // manifests (a delete that matched nothing) has an empty list but still needs its entry, even
    // when the pool is empty: its inline:// manifest-list location resolves through it.
    if (snapRefs != null && !snapRefs.isEmpty()) {
      Map<Long, Long> parents = new java.util.HashMap<>(2 * snapRefs.size());
      List<Long> order = new ArrayList<>(snapRefs.size());
      TableFields fields;
      try {
        fields = table.fields();
      } catch (RuntimeException e) {
        // A checkpoint never fails on a table's metadata, which only a load reads: lists of a
        // table whose metadata does not decode go whole, by snapshot id, as on every replica
        fields = null;
      }
      for (Snapshot snapshot : fields != null ? fields.snapshots : List.<Snapshot>of()) {
        if (snapRefs.containsKey(snapshot.snapshotId())) {
          order.add(snapshot.snapshotId());
          if (snapshot.parentId() != null) {
            parents.put(snapshot.snapshotId(), snapshot.parentId());
          }
        }
      }
      if (order.size() < snapRefs.size()) {
        // lists of snapshots the table no longer has, which a full update's reconcile drops: by id
        Set<Long> inOrder = new HashSet<>(order);
        long[] rest = snapRefs.keySet().stream()
            .filter(snapshotId -> !inOrder.contains(snapshotId))
            .mapToLong(Long::longValue).sorted().toArray();
        for (long snapshotId : rest) {
          order.add(snapshotId);
        }
      }
      Map<Long, Integer> encodedAt = new java.util.HashMap<>(2 * order.size());
      int[] depth = new int[order.size()];
      // Each list as its manifests' ordinals, made once: a list is its children's base. The
      // lists name the pool's manifests over and over, so look them up in a hash map
      Map<String, Integer> index = new java.util.HashMap<>(ordinals);
      int[][] listOrdinals = new int[order.size()][];
      int[] at = new int[ordinalBound(ordinals, nextOrdinal)];
      for (int i = 0; i < order.size(); i++) {
        long snapshotId = order.get(i);
        List<String> list = snapRefs.get(snapshotId);
        int[] listed = new int[list.size()];
        for (int k = 0; k < listed.length; k++) {
          listed[k] = ordinal(index, list.get(k), id);
        }
        listOrdinals[i] = listed;
        Long parent = parents.get(snapshotId);
        Integer base = parent != null ? encodedAt.get(parent) : null;
        ManifestLists.Change change = null;
        if (base != null && depth[base] + 1 < ManifestLists.CHAIN) {
          change = ManifestLists.diff(listOrdinals[base], listed, at);
          if (change.cost() >= listed.length) {
            change = null;
          }
        }
        byte[] refBytes;
        if (change != null) {
          refBytes = encodeListChange(snapshotId, i - base, change, listed);
          depth[i] = depth[base] + 1;
        } else {
          refBytes = encodeWholeList(snapshotId, listed);
        }
        encodedAt.put(snapshotId, i);
        writeLengthDelimited(out, INLINE_TBL_SNAPSHOT_REFS, refBytes);
      }
    }

    // Sealed blocks (field 13), by block
    for (SnapshotPages.SealedBlock block : sealed.values()) {
      writeLengthDelimited(out, INLINE_TBL_SEALED_BLOCKS, encodeSealedBlock(block));
    }

    return out.toByteArray();
  }

  /** The ordinal of {@code path}, which every manifest a list names has (it is pooled). */
  private static int ordinal(Map<String, Integer> ordinals, String path, int tableId) {
    Integer ordinal = ordinals.get(path);
    Preconditions.checkState(
        ordinal != null, "Table %s lists a manifest it has not pooled: %s", tableId, path);
    return ordinal;
  }

  /** More than any ordinal the table has given: the counter, or past the largest pooled. */
  private static int ordinalBound(Map<String, Integer> ordinals, int nextOrdinal) {
    int bound = nextOrdinal;
    for (int ordinal : ordinals.values()) {
      bound = Math.max(bound, ordinal + 1);
    }
    return bound;
  }

  private static byte[] encodeWholeList(long snapshotId, int[] ordinals) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeFixed64(out, SMR_SNAPSHOT_ID, snapshotId);
    if (ordinals.length > 0) {
      ByteArrayOutputStream packed = new BytesOut();
      for (int ordinal : ordinals) {
        org.intentlog.wire.ProtoWire.writeRawVarint(packed, ordinal);
      }
      writeLengthDelimited(out, SMR_ORDINALS, packed.toByteArray());
    }
    return out.toByteArray();
  }

  private static byte[] encodeListChange(
      long snapshotId, int base, ManifestLists.Change change, int[] ordinals) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeFixed64(out, SMR_SNAPSHOT_ID, snapshotId);
    writeVarint(out, SMR_BASE, base);
    if (change.removed.length > 0) {
      ByteArrayOutputStream packed = new BytesOut();
      for (int position : change.removed) {
        org.intentlog.wire.ProtoWire.writeRawVarint(packed, position);
      }
      writeLengthDelimited(out, SMR_REMOVED, packed.toByteArray());
    }
    if (change.added.length > 0) {
      ByteArrayOutputStream packed = new BytesOut();
      for (int position : change.added) {
        org.intentlog.wire.ProtoWire.writeRawVarint(packed, position);
        org.intentlog.wire.ProtoWire.writeRawVarint(packed, ordinals[position]);
      }
      writeLengthDelimited(out, SMR_ADDED, packed.toByteArray());
    }
    return out.toByteArray();
  }

  /** Decodes an inline table into {@code builder}, and returns its id. */
  private static int decodeInlineTable(
      byte[] bytes, CatalogState.Builder builder, Map<Integer, byte[]> conflictStates,
      CheckpointRows rows) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0, nsId = 0, nextOrdinal = 0;
    String name = "", manifestPrefix = "";
    byte[] metadata = new byte[0];
    Byte metadataCodec = null;
    List<byte[]> poolEntryBytes = new ArrayList<>();
    List<Integer> poolOrdinals = new ArrayList<>();
    List<byte[]> snapRefBytes = new ArrayList<>();
    List<SnapshotPages.SealedBlock> sealedBlocks = new ArrayList<>();
    byte[] conflictState = null;

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case INLINE_TBL_ID:
          id = readVarint(in);
          break;
        case INLINE_TBL_VERSION:
          version = readVarint(in);
          break;
        case INLINE_TBL_NAMESPACE_ID:
          nsId = readVarint(in);
          break;
        case INLINE_TBL_NAME:
          name = readString(in);
          break;
        case INLINE_TBL_METADATA:
          metadata = readLengthDelimitedBytes(in);
          break;
        case INLINE_TBL_MANIFEST_PREFIX:
          manifestPrefix = readString(in);
          break;
        case INLINE_TBL_MANIFEST_POOL:
          poolEntryBytes.add(readLengthDelimitedBytes(in));
          break;
        case INLINE_TBL_SNAPSHOT_REFS:
          snapRefBytes.add(readLengthDelimitedBytes(in));
          break;
        case INLINE_TBL_METADATA_CODEC:
          metadataCodec = tableCodec("inline table", readVarint(in));
          break;
        case INLINE_TBL_CONFLICT_STATE:
          conflictState = readLengthDelimitedBytes(in);
          break;
        case INLINE_TBL_NEXT_ORDINAL:
          nextOrdinal = readVarint(in);
          break;
        case INLINE_TBL_POOL_ORDINALS:
          readPacked(in, tag, poolOrdinals);
          break;
        case INLINE_TBL_SEALED_BLOCKS:
          sealedBlocks.add(decodeSealedBlock(readLengthDelimitedBytes(in)));
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    Preconditions.checkState(
        metadataCodec != null,
        "Inline table %s record missing required codec tag", id);
    Preconditions.checkState(
        poolOrdinals.size() == poolEntryBytes.size(),
        "Inline table %s has %s pooled manifests and %s ordinals", id, poolEntryBytes.size(),
        poolOrdinals.size());
    rows.table(builder, true, id, nsId, name, version);
    builder.addInlineTable(id, nsId, name, version, metadata, metadataCodec, manifestPrefix);
    if (conflictState != null) {
      conflictStates.put(id, conflictState);
    }

    // The pool, by ordinal
    Map<Integer, String> byOrdinal = new java.util.HashMap<>(2 * poolEntryBytes.size());
    for (int i = 0; i < poolEntryBytes.size(); i++) {
      ManifestFile manifest = decodeManifestFileEntry(poolEntryBytes.get(i), manifestPrefix);
      builder.addManifestToPool(id, manifest, poolOrdinals.get(i));
      byOrdinal.put(poolOrdinals.get(i), manifest.path());
    }
    if (nextOrdinal > 0) {
      builder.setNextOrdinal(id, nextOrdinal);
    }

    // The lists, each whole or a change of one before it; a list may be empty (see encode)
    List<List<String>> lists = new ArrayList<>(snapRefBytes.size());
    for (byte[] refBytes : snapRefBytes) {
      lists.add(decodeSnapshotManifestRefs(refBytes, id, byOrdinal, lists, builder));
    }
    long lastBlock = -1;
    for (SnapshotPages.SealedBlock block : sealedBlocks) {
      Preconditions.checkState(block.block > lastBlock && block.liveIds.length > 0,
          "Inline table %s has sealed blocks out of order or without live snapshots", id);
      lastBlock = block.block;
      builder.setSealedBlock(id, block);
    }
    return id;
  }

  private static byte[] encodeSealedBlock(SnapshotPages.SealedBlock block) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeVarint64(out, SEALED_BLOCK_BLOCK, block.block);
    writeBytes(out, SEALED_BLOCK_DIGEST, block.digest);
    writeBytes(out, SEALED_BLOCK_MERKLE_ROOT, block.merkleRoot);
    ByteArrayOutputStream ids = new BytesOut();
    for (long liveId : block.liveIds) {
      for (int i = 0; i < 8; i++) {
        ids.write((int) (liveId >>> (8 * i)) & 0xFF);
      }
    }
    writeLengthDelimited(out, SEALED_BLOCK_LIVE_IDS, ids.toByteArray());
    writeVarint(out, SEALED_BLOCK_LEAVES, block.leaves);
    writeVarint(out, SEALED_BLOCK_TABLE_VERSION, block.version);
    return out.toByteArray();
  }

  private static SnapshotPages.SealedBlock decodeSealedBlock(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    long block = 0;
    int version = 0;
    int leaves = 0;
    byte[] digest = new byte[0];
    byte[] merkleRoot = new byte[0];
    long[] liveIds = new long[0];
    int live = 0;
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case SEALED_BLOCK_BLOCK:
          block = readVarint64(in);
          break;
        case SEALED_BLOCK_DIGEST:
          digest = readLengthDelimitedBytes(in);
          break;
        case SEALED_BLOCK_MERKLE_ROOT:
          merkleRoot = readLengthDelimitedBytes(in);
          break;
        case SEALED_BLOCK_LEAVES:
          leaves = readVarint(in);
          break;
        case SEALED_BLOCK_TABLE_VERSION:
          version = readVarint(in);
          break;
        case SEALED_BLOCK_LIVE_IDS:
          if ((tag & 0x7) == 2) {
            // Packed fixed64, little-endian: straight into the array
            java.nio.ByteBuffer packed =
                java.nio.ByteBuffer.wrap(readLengthDelimitedBytes(in))
                    .order(java.nio.ByteOrder.LITTLE_ENDIAN);
            Preconditions.checkState(packed.remaining() % 8 == 0,
                "Malformed sealed block live ids");
            int count = packed.remaining() / 8;
            if (live + count > liveIds.length) {
              liveIds = java.util.Arrays.copyOf(liveIds, live + count);
            }
            for (int i = 0; i < count; i++) {
              liveIds[live++] = packed.getLong();
            }
          } else {
            if (live == liveIds.length) {
              liveIds = java.util.Arrays.copyOf(liveIds, Math.max(8, 2 * live));
            }
            liveIds[live++] = readFixed64(in);
          }
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    if (live != liveIds.length) {
      liveIds = java.util.Arrays.copyOf(liveIds, live);
    }
    for (int i = 1; i < liveIds.length; i++) {
      Preconditions.checkState(liveIds[i - 1] < liveIds[i], "Sealed block %s live ids unsorted",
          block);
    }
    return new SnapshotPages.SealedBlock(
        block, version, digest, merkleRoot, leaves, liveIds, null);
  }

  /** Reads a packed repeated uint32 field (or one unpacked value) into {@code values}. */
  private static void readPacked(InputStream in, int tag, List<Integer> values)
      throws IOException {
    if ((tag & 0x7) == org.intentlog.wire.ProtoWire.WIRE_LENGTH_DELIMITED) {
      ByteArrayInputStream packed = new ByteArrayInputStream(readLengthDelimitedBytes(in));
      while (packed.available() > 0) {
        values.add(readVarint(packed));
      }
    } else {
      values.add(readVarint(in));
    }
  }

  private static List<String> decodeSnapshotManifestRefs(
      byte[] bytes, int tblId, Map<Integer, String> byOrdinal, List<List<String>> before,
      CatalogState.Builder builder) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    long snapshotId = 0;
    int base = 0;
    List<Integer> ordinals = new ArrayList<>();
    List<Integer> removed = new ArrayList<>();
    List<Integer> added = new ArrayList<>();

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case SMR_SNAPSHOT_ID:
          snapshotId = readFixed64(in);
          break;
        case SMR_ORDINALS:
          readPacked(in, tag, ordinals);
          break;
        case SMR_BASE:
          base = readVarint(in);
          break;
        case SMR_REMOVED:
          readPacked(in, tag, removed);
          break;
        case SMR_ADDED:
          readPacked(in, tag, added);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }

    List<String> paths;
    if (base == 0) {
      String[] whole = new String[ordinals.size()];
      for (int i = 0; i < whole.length; i++) {
        whole[i] = pooled(byOrdinal, ordinals.get(i), tblId);
      }
      paths = ManifestLists.whole(whole);
    } else {
      Preconditions.checkState(
          base <= before.size() && added.size() % 2 == 0,
          "Table %s: a malformed manifest list change for snapshot %s", tblId, snapshotId);
      int[] positions = new int[added.size() / 2];
      List<String> addedPaths = new ArrayList<>(positions.length);
      for (int i = 0; i < positions.length; i++) {
        positions[i] = added.get(2 * i);
        addedPaths.add(pooled(byOrdinal, added.get(2 * i + 1), tblId));
      }
      List<String> baseList = before.get(before.size() - base);
      int[] removedPositions = removed.stream().mapToInt(Integer::intValue).toArray();
      // The list is made on first use: whether the change makes one is checked now
      Preconditions.checkState(
          ManifestLists.isChange(baseList.size(), removedPositions, positions),
          "Table %s: a malformed manifest list change for snapshot %s", tblId, snapshotId);
      paths = ManifestLists.changed(baseList, removedPositions, positions, addedPaths);
    }
    builder.setSnapshotManifests(tblId, snapshotId, paths);
    return paths;
  }

  /** The pooled manifest with {@code ordinal}. */
  private static String pooled(Map<Integer, String> byOrdinal, int ordinal, int tableId) {
    String path = byOrdinal.get(ordinal);
    Preconditions.checkState(
        path != null, "Table %s lists ordinal %s, which it has not pooled", tableId, ordinal);
    return path;
  }

  // ============================================================
  // Transaction encoding/decoding
  // ============================================================

  /**
   * Encodes a transaction as a log record (log.proto LogRecord): its id, and its actions as the
   * record's intention (the catalog's Intention).
   */
  public static byte[] encodeTransaction(Transaction txn) {
    return LogEnvelope.encodeRecord(txn.id(), encodeIntention(txn.intention()));
  }

  /** Encodes an intention, the payload of a log record (catalog.proto Intention). */
  public static byte[] encodeIntention(CatalogIntention intention) {
    try {
      ByteArrayOutputStream out = new BytesOut();
      for (Action action : intention.actions()) {
        writeLengthDelimited(out, INTENTION_ACTIONS, encodeAction(action));
      }
      return out.toByteArray();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Decodes a transaction from a log record, which must carry an intention. */
  public static Transaction decodeTransaction(byte[] bytes) {
    LogEnvelope.Record record = LogEnvelope.decodeRecord(bytes);
    Preconditions.checkArgument(
        record.isIntention(), "The record is a GC or PageOut record, not a transaction");
    return decodeTransaction(record.id(), record.intention());
  }

  /** Decodes the transaction of id {@code id} from its intention (catalog.proto Intention). */
  public static Transaction decodeTransaction(UUID id, byte[] intention) {
    return new Transaction(id, decodeIntention(intention));
  }

  /**
   * Decodes an intention, the payload of a log record (catalog.proto Intention). Bytes that do not
   * decode throw, and replay fails the read, naming the record ({@code UnreadableRecordException}):
   * it never guesses what another engine makes of them (Bug 142 (undecodable record failed
   * replay)).
   */
  public static CatalogIntention decodeIntention(byte[] intention) {
    try {
      ByteArrayInputStream in = new ByteArrayInputStream(intention);
      List<Action> actions = new ArrayList<>();

      while (in.available() > 0) {
        int tag = readVarint(in);
        int fieldNumber = tag >>> 3;
        switch (fieldNumber) {
          case INTENTION_ACTIONS:
            actions.add(decodeAction(readLengthDelimitedBytes(in)));
            break;
          default:
            skipField(in, tag & 0x7);
        }
      }

      return new CatalogIntention(actions);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // ============================================================
  // Action encoding/decoding
  // ============================================================

  private static byte[] encodeAction(Action action) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    if (action instanceof CreateNamespaceAction) {
      CreateNamespaceAction a = (CreateNamespaceAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, CREATE_NS_ID, a.id);
      writeVarint(inner, CREATE_NS_PARENT_ID, a.parentId);
      // the oneof's member, written even when 0
      if (a.byName) {
        writeVarint(inner, CREATE_NS_PARENT_REMOVALS, a.parentRemovals);
      } else {
        writeVarint(inner, CREATE_NS_PARENT_VERSION, a.parentVersion);
      }
      writeString(inner, CREATE_NS_NAME, a.name);
      writeLengthDelimited(out, ACTION_CREATE_NAMESPACE, inner.toByteArray());
    } else if (action instanceof DropNamespaceAction) {
      DropNamespaceAction a = (DropNamespaceAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, DROP_NS_ID, a.id);
      writeVarint(inner, DROP_NS_VERSION, a.version);
      writeLengthDelimited(out, ACTION_DROP_NAMESPACE, inner.toByteArray());
    } else if (action instanceof SetNamespacePropertyAction) {
      SetNamespacePropertyAction a = (SetNamespacePropertyAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, SET_NSPROP_NS_ID, a.namespaceId);
      if (a.merge) {
        writeBytes(inner, SET_NSPROP_MERGE, new byte[0]);
      } else {
        writeVarint(inner, SET_NSPROP_PROPERTIES_VERSION, a.propertiesVersion);
      }
      writeString(inner, SET_NSPROP_KEY, a.key);
      writeString(inner, SET_NSPROP_VALUE, a.value);
      writeLengthDelimited(out, ACTION_SET_NS_PROPERTY, inner.toByteArray());
    } else if (action instanceof RemoveNamespacePropertyAction) {
      RemoveNamespacePropertyAction a = (RemoveNamespacePropertyAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, REMOVE_NSPROP_NS_ID, a.namespaceId);
      if (a.merge) {
        writeBytes(inner, REMOVE_NSPROP_MERGE, new byte[0]);
      } else {
        writeVarint(inner, REMOVE_NSPROP_PROPERTIES_VERSION, a.propertiesVersion);
      }
      writeString(inner, REMOVE_NSPROP_KEY, a.key);
      writeLengthDelimited(out, ACTION_REMOVE_NS_PROPERTY, inner.toByteArray());
    } else if (action instanceof CreateTableAction) {
      CreateTableAction a = (CreateTableAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, CREATE_TBL_ID, a.id);
      writeVarint(inner, CREATE_TBL_NS_ID, a.namespaceId);
      if (a.byName) {
        writeVarint(inner, CREATE_TBL_NS_REMOVALS, a.namespaceRemovals);
      } else {
        writeVarint(inner, CREATE_TBL_NS_VERSION, a.namespaceVersion);
      }
      writeString(inner, CREATE_TBL_NAME, a.name);
      writeString(inner, CREATE_TBL_METADATA_LOCATION, a.metadataLocation);
      writeLengthDelimited(out, ACTION_CREATE_TABLE, inner.toByteArray());
    } else if (action instanceof DropTableAction) {
      DropTableAction a = (DropTableAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, DROP_TBL_ID, a.id);
      writeVarint(inner, DROP_TBL_VERSION, a.version);
      writeLengthDelimited(out, ACTION_DROP_TABLE, inner.toByteArray());
    } else if (action instanceof UpdateTableLocationAction) {
      UpdateTableLocationAction a = (UpdateTableLocationAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, UPDATE_TBL_ID, a.id);
      writeVarint(inner, UPDATE_TBL_VERSION, a.version);
      writeString(inner, UPDATE_TBL_METADATA_LOCATION, a.metadataLocation);
      writeLengthDelimited(out, ACTION_UPDATE_TABLE_LOCATION, inner.toByteArray());
    } else if (action instanceof ReadTableAction) {
      ReadTableAction a = (ReadTableAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, READ_TBL_ID, a.id);
      writeVarint(inner, READ_TBL_VERSION, a.version);
      for (String ref : a.refs) {
        writeString(inner, READ_TBL_REFS, ref);
      }
      writeLengthDelimited(out, ACTION_READ_TABLE, inner.toByteArray());
    } else if (action instanceof UpdateTableInlineAction) {
      UpdateTableInlineAction a = (UpdateTableInlineAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, UPDATE_INLINE_TBL_ID, a.id);
      writeVarint(inner, UPDATE_INLINE_TBL_VERSION, a.version);
      if (a.deltaBytes != null) {
        writeBytes(inner, UPDATE_INLINE_DELTA, a.deltaBytes);
      } else if (a.fullMetadata != null) {
        writeBytes(inner, UPDATE_INLINE_FULL_METADATA, a.fullMetadata);
        writeVarint(inner, UPDATE_INLINE_FULL_METADATA_CODEC, a.fullMetadataCodec & 0xFF);
        if (a.mlDeltaBytes != null) {
          writeBytes(inner, UPDATE_INLINE_ML_DELTA, a.mlDeltaBytes);
        }
        if (a.headOnly) {
          writeVarint(inner, UPDATE_INLINE_HEAD_ONLY, 1);
        }
        if (a.removedSnapshotIds.length > 0) {
          ByteArrayOutputStream packed = new BytesOut();
          for (long removed : a.removedSnapshotIds) {
            org.intentlog.wire.ProtoWire.writeRawVarint64(packed, removed);
          }
          writeLengthDelimited(inner, UPDATE_INLINE_REMOVED_SNAPSHOT_IDS, packed.toByteArray());
        }
      }
      if (a.pinned) {
        writeVarint(inner, UPDATE_INLINE_PINNED, 1);
      }
      for (SnapshotPages.BroughtBack back : a.broughtBack) {
        ByteArrayOutputStream brought = new BytesOut();
        writeFixed64(brought, BROUGHT_BACK_SNAPSHOT_ID, back.snapshotId);
        writeVarint64(brought, BROUGHT_BACK_BLOCK, back.block);
        writeVarint(brought, BROUGHT_BACK_INDEX, back.index);
        writeBytes(brought, BROUGHT_BACK_LEAF, back.leaf);
        for (byte[] sibling : back.proof) {
          writeBytes(brought, BROUGHT_BACK_PROOF, sibling);
        }
        writeLengthDelimited(inner, UPDATE_INLINE_BROUGHT_BACK, brought.toByteArray());
      }
      for (SnapshotPages.SealedBlock block : a.imported) {
        writeLengthDelimited(inner, UPDATE_INLINE_IMPORTED_BLOCKS, encodeSealedBlock(block));
      }
      writeLengthDelimited(out, ACTION_UPDATE_TABLE_INLINE, inner.toByteArray());
    } else if (action instanceof CreateTableInlineAction) {
      CreateTableInlineAction a = (CreateTableInlineAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, CREATE_INLINE_TBL_ID, a.id);
      writeVarint(inner, CREATE_INLINE_TBL_NS_ID, a.namespaceId);
      if (a.byName) {
        writeVarint(inner, CREATE_INLINE_TBL_NS_REMOVALS, a.namespaceRemovals);
      } else {
        writeVarint(inner, CREATE_INLINE_TBL_NS_VERSION, a.namespaceVersion);
      }
      writeString(inner, CREATE_INLINE_TBL_NAME, a.name);
      writeBytes(inner, CREATE_INLINE_TBL_METADATA, a.metadata);
      writeVarint(inner, CREATE_INLINE_TBL_METADATA_CODEC, a.metadataCodec & 0xFF);
      if (a.deltaBytes != null) {
        writeBytes(inner, CREATE_INLINE_TBL_DELTA, a.deltaBytes);
      }
      writeLengthDelimited(out, ACTION_CREATE_TABLE_INLINE, inner.toByteArray());
    } else if (action instanceof RenameTableAction) {
      RenameTableAction a = (RenameTableAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, RENAME_TBL_ID, a.id);
      writeVarint(inner, RENAME_TBL_VERSION, a.version);
      writeVarint(inner, RENAME_TBL_NEW_NS_ID, a.newNamespaceId);
      if (a.byName) {
        writeVarint(inner, RENAME_TBL_NEW_NS_REMOVALS, a.newNamespaceRemovals);
      } else {
        writeVarint(inner, RENAME_TBL_NEW_NS_VERSION, a.newNamespaceVersion);
      }
      writeString(inner, RENAME_TBL_NEW_NAME, a.newName);
      writeLengthDelimited(out, ACTION_RENAME_TABLE, inner.toByteArray());
    } else if (action instanceof SetConflictEncodingAction) {
      ByteArrayOutputStream inner = new BytesOut();
      writeLengthDelimited(inner, SET_CONFLICT_ENCODING_ENCODING,
          encodeConflictEncoding(((SetConflictEncodingAction) action).config));
      writeLengthDelimited(out, ACTION_SET_CONFLICT_ENCODING, inner.toByteArray());
    } else if (action instanceof SetSnapshotPagingAction) {
      SetSnapshotPagingAction a = (SetSnapshotPagingAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeLengthDelimited(inner, SET_SNAPSHOT_PAGING_PAGING, encodeSnapshotPaging(a.block, a.window));
      writeLengthDelimited(out, ACTION_SET_SNAPSHOT_PAGING, inner.toByteArray());
    } else if (action instanceof CreateViewAction) {
      CreateViewAction a = (CreateViewAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, CREATE_VIEW_ID, a.id);
      writeVarint(inner, CREATE_VIEW_NS_ID, a.namespaceId);
      if (a.byName) {
        writeVarint(inner, CREATE_VIEW_NS_REMOVALS, a.namespaceRead);
      } else {
        writeVarint(inner, CREATE_VIEW_NS_VERSION, a.namespaceRead);
      }
      writeString(inner, CREATE_VIEW_NAME, a.name);
      writeViewMetadata(inner, a.metadata, CREATE_VIEW_INLINE_METADATA,
          CREATE_VIEW_METADATA_LOCATION, CREATE_VIEW_CODEC);
      writeLengthDelimited(out, ACTION_CREATE_VIEW, inner.toByteArray());
    } else if (action instanceof UpdateViewAction) {
      UpdateViewAction a = (UpdateViewAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, UPDATE_VIEW_ID, a.id);
      writeVarint(inner, UPDATE_VIEW_VERSION, a.version);
      if (a.properties != null) {
        writeBytes(inner,
            a.mergeProperties ? UPDATE_VIEW_MERGED_PROPERTIES : UPDATE_VIEW_VERSIONED_PROPERTIES,
            encodeViewProperties(a.properties));
      } else {
        writeViewMetadata(inner, a.metadata, UPDATE_VIEW_INLINE_METADATA,
            UPDATE_VIEW_METADATA_LOCATION, UPDATE_VIEW_CODEC);
      }
      writeLengthDelimited(out, ACTION_UPDATE_VIEW, inner.toByteArray());
    } else if (action instanceof DropViewAction) {
      DropViewAction a = (DropViewAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, DROP_VIEW_ID, a.id);
      writeVarint(inner, DROP_VIEW_VERSION, a.version);
      writeLengthDelimited(out, ACTION_DROP_VIEW, inner.toByteArray());
    } else if (action instanceof RenameViewAction) {
      RenameViewAction a = (RenameViewAction) action;
      ByteArrayOutputStream inner = new BytesOut();
      writeVarint(inner, RENAME_VIEW_ID, a.id);
      writeVarint(inner, RENAME_VIEW_VERSION, a.version);
      writeVarint(inner, RENAME_VIEW_NEW_NS_ID, a.newNamespaceId);
      if (a.byName) {
        writeVarint(inner, RENAME_VIEW_NEW_NS_REMOVALS, a.newNamespaceRead);
      } else {
        writeVarint(inner, RENAME_VIEW_NEW_NS_VERSION, a.newNamespaceRead);
      }
      writeString(inner, RENAME_VIEW_NEW_NAME, a.newName);
      writeLengthDelimited(out, ACTION_RENAME_VIEW, inner.toByteArray());
    }
    return out.toByteArray();
  }

  /** A ConflictEncoding message: every field, zeros included. */
  private static byte[] encodeConflictEncoding(ConflictEncodings.Config config)
      throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeString(out, CONFLICT_ENCODING_NAME, config.name());
    writeVarint(out, CONFLICT_ENCODING_BUCKET_HASH, config.hash().number());
    writeVarint(out, CONFLICT_ENCODING_REF_BUCKETS, config.refBuckets());
    writeVarint(out, CONFLICT_ENCODING_PARTITION_BUCKETS, config.partitionBuckets());
    return out.toByteArray();
  }

  /**
   * A ConflictEncoding message's configuration.
   *
   * @throws IllegalStateException for a hash this build does not know: its buckets would differ
   */
  private static ConflictEncodings.Config decodeConflictEncoding(byte[] bytes)
      throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    String name = "";
    BucketHash hash = BucketHash.NONE;
    int refBuckets = 0;
    int partitionBuckets = 0;
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case CONFLICT_ENCODING_NAME:
          name = readString(in);
          break;
        case CONFLICT_ENCODING_BUCKET_HASH:
          hash = BucketHash.of(readVarint(in));
          break;
        case CONFLICT_ENCODING_REF_BUCKETS:
          refBuckets = readVarint(in);
          break;
        case CONFLICT_ENCODING_PARTITION_BUCKETS:
          partitionBuckets = readVarint(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new ConflictEncodings.Config(name, hash, refBuckets, partitionBuckets);
  }

  private static byte[] encodeSnapshotPaging(int block, int window) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeVarint(out, SNAPSHOT_PAGING_BLOCK, block);
    writeVarint(out, SNAPSHOT_PAGING_WINDOW, window);
    return out.toByteArray();
  }

  /** A SnapshotPaging message's block and window. */
  /**
   * Checks snapshot paging as a record or checkpoint sends it: a block above 0 (paging is off
   * where there is none) and a window of 0 or more. No writer sends another, and a value of 2^31
   * or more reads here as negative where a reader of wider ints would page by it (Bug 149
   * (malformed catalog settings rejected)).
   *
   * @throws UndefinedValueException for other paging
   */
  static void checkPaging(String kind, int block, int window) {
    if (block <= 0 || window < 0) {
      throw new UndefinedValueException(
          kind + ": block " + block + ", window " + window + ", which no writer sends");
    }
  }

  /**
   * Checks a conflict encoding's configuration as a record or checkpoint sends it: an encoding and
   * a hash this build knows (another would judge every table update otherwise), and a
   * configuration of its encoding ({@link ConflictEncodings#malformed}). No writer sends another,
   * and a later build could take one (more than 4,096 buckets, say), so a reader that rejected it
   * would judge the catalog's table updates otherwise than that build (Bug 149 (malformed catalog
   * settings rejected)).
   *
   * @throws IllegalStateException for an encoding this build does not know
   * @throws UndefinedValueException for a configuration that is not one of its encoding's
   */
  static void checkEncoding(String kind, ConflictEncodings.Config config) {
    ConflictEncodings.checkKnown(config.name());
    String malformed = ConflictEncodings.malformed(config);
    if (malformed != null) {
      throw new UndefinedValueException(kind + ": " + config + ": " + malformed);
    }
  }

  private static int[] decodeSnapshotPaging(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int block = 0;
    int window = 0;
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case SNAPSHOT_PAGING_BLOCK:
          block = readVarint(in);
          break;
        case SNAPSHOT_PAGING_WINDOW:
          window = readVarint(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new int[] {block, window};
  }

  private static SetSnapshotPagingAction decodeSetSnapshotPaging(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int[] paging = {0, 0};
    while (in.available() > 0) {
      int tag = readVarint(in);
      if (tag >>> 3 == SET_SNAPSHOT_PAGING_PAGING) {
        paging = decodeSnapshotPaging(readLengthDelimitedBytes(in));
      } else {
        skipField(in, tag & 0x7);
      }
    }
    return new SetSnapshotPagingAction(paging[0], paging[1]);
  }

  private static Action decodeAction(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int tag = readVarint(in);
    int actionType = tag >>> 3;
    byte[] actionBytes = readLengthDelimitedBytes(in);

    switch (actionType) {
      case ACTION_CREATE_NAMESPACE:
        return decodeCreateNamespace(actionBytes);
      case ACTION_DROP_NAMESPACE:
        return decodeDropNamespace(actionBytes);
      case ACTION_SET_NS_PROPERTY:
        return decodeSetNamespaceProperty(actionBytes);
      case ACTION_REMOVE_NS_PROPERTY:
        return decodeRemoveNamespaceProperty(actionBytes);
      case ACTION_CREATE_TABLE:
        return decodeCreateTable(actionBytes);
      case ACTION_DROP_TABLE:
        return decodeDropTable(actionBytes);
      case ACTION_UPDATE_TABLE_LOCATION:
        return decodeUpdateTableLocation(actionBytes);
      case ACTION_READ_TABLE:
        return decodeReadTable(actionBytes);
      case ACTION_UPDATE_TABLE_INLINE:
        return decodeUpdateTableInline(actionBytes);
      case ACTION_CREATE_TABLE_INLINE:
        return decodeCreateTableInline(actionBytes);
      case ACTION_RENAME_TABLE:
        return decodeRenameTable(actionBytes);
      case ACTION_SET_CONFLICT_ENCODING:
        return decodeSetConflictEncoding(actionBytes);
      case ACTION_SET_SNAPSHOT_PAGING:
        return decodeSetSnapshotPaging(actionBytes);
      case ACTION_CREATE_VIEW:
        return decodeCreateView(actionBytes);
      case ACTION_UPDATE_VIEW:
        return decodeUpdateView(actionBytes);
      case ACTION_DROP_VIEW:
        return decodeDropView(actionBytes);
      case ACTION_RENAME_VIEW:
        return decodeRenameView(actionBytes);
      default:
        // A newer writer's action: applying the rest of its record without it, or rejecting the
        // record, would part from an engine that knows it (Bug 145 (unknown action passed))
        throw new UndefinedValueException(
            "action: type " + actionType + ", which this reader does not know");
    }
  }

  private static CreateViewAction decodeCreateView(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, nsId = 0, nsRead = 0;
    boolean byName = false; // the oneof's last member read; neither: a version of 0
    String name = "";
    byte[] inline = null;
    String location = null;
    Integer codec = null;
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case CREATE_VIEW_ID:
          id = readVarint(in);
          break;
        case CREATE_VIEW_NS_ID:
          nsId = readVarint(in);
          break;
        case CREATE_VIEW_NS_VERSION:
          nsRead = readVarint(in);
          byName = false;
          break;
        case CREATE_VIEW_NS_REMOVALS:
          nsRead = readVarint(in);
          byName = true;
          break;
        case CREATE_VIEW_NAME:
          name = readString(in);
          break;
        case CREATE_VIEW_INLINE_METADATA:
          inline = readLengthDelimitedBytes(in);
          location = null;
          break;
        case CREATE_VIEW_METADATA_LOCATION:
          location = readString(in);
          inline = null;
          break;
        case CREATE_VIEW_CODEC:
          codec = readVarint(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new CreateViewAction(id, nsId, byName, nsRead, name,
        viewMetadata(inline, location, codec, "CreateView action (view " + id + ")"));
  }

  private static UpdateViewAction decodeUpdateView(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0;
    byte[] inline = null;
    String location = null;
    ViewPropertyChange properties = null;
    boolean mergeProperties = false;
    Integer codec = null;
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case UPDATE_VIEW_ID:
          id = readVarint(in);
          break;
        case UPDATE_VIEW_VERSION:
          version = readVarint(in);
          break;
        case UPDATE_VIEW_INLINE_METADATA:
          inline = readLengthDelimitedBytes(in);
          location = null;
          properties = null;
          break;
        case UPDATE_VIEW_METADATA_LOCATION:
          location = readString(in);
          inline = null;
          properties = null;
          break;
        case UPDATE_VIEW_MERGED_PROPERTIES:
        case UPDATE_VIEW_VERSIONED_PROPERTIES:
          properties = decodeViewProperties(readLengthDelimitedBytes(in));
          mergeProperties = (tag >>> 3) == UPDATE_VIEW_MERGED_PROPERTIES;
          inline = null;
          location = null;
          break;
        case UPDATE_VIEW_CODEC:
          codec = readVarint(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    if (properties != null) {
      return UpdateViewAction.ofProperties(id, version, properties, mergeProperties);
    }
    return new UpdateViewAction(
        id, version, viewMetadata(inline, location, codec, "UpdateView action (view " + id + ")"));
  }

  /** A SetViewProperties message: the keys set, in order, then the keys removed. */
  private static byte[] encodeViewProperties(ViewPropertyChange change) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    for (Map.Entry<String, String> entry : change.updated.entrySet()) {
      ByteArrayOutputStream pair = new BytesOut();
      writeString(pair, VIEW_PROPERTY_ENTRY_KEY, entry.getKey());
      writeString(pair, VIEW_PROPERTY_ENTRY_VALUE, entry.getValue());
      writeBytes(out, SET_VIEW_PROPERTIES_UPDATED, pair.toByteArray());
    }
    for (String key : change.removed) {
      writeString(out, SET_VIEW_PROPERTIES_REMOVED, key);
    }
    return out.toByteArray();
  }

  /**
   * A SetViewProperties message, as protobuf reads one: a key set twice takes its last value, and
   * a key removed twice is removed once.
   */
  private static ViewPropertyChange decodeViewProperties(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    Map<String, String> updated = new LinkedHashMap<>();
    Set<String> removed = new LinkedHashSet<>();
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case SET_VIEW_PROPERTIES_UPDATED: {
          ByteArrayInputStream pair = new ByteArrayInputStream(readLengthDelimitedBytes(in));
          String key = "", value = "";
          while (pair.available() > 0) {
            int pairTag = readVarint(pair);
            switch (pairTag >>> 3) {
              case VIEW_PROPERTY_ENTRY_KEY:
                key = readString(pair);
                break;
              case VIEW_PROPERTY_ENTRY_VALUE:
                value = readString(pair);
                break;
              default:
                skipField(pair, pairTag & 0x7);
            }
          }
          updated.put(key, value);
          break;
        }
        case SET_VIEW_PROPERTIES_REMOVED:
          removed.add(readString(in));
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new ViewPropertyChange(updated, new ArrayList<>(removed));
  }

  private static DropViewAction decodeDropView(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0;
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case DROP_VIEW_ID:
          id = readVarint(in);
          break;
        case DROP_VIEW_VERSION:
          version = readVarint(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new DropViewAction(id, version);
  }

  private static RenameViewAction decodeRenameView(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0, newNsId = 0, newNsRead = 0;
    boolean byName = false;
    String newName = "";
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case RENAME_VIEW_ID:
          id = readVarint(in);
          break;
        case RENAME_VIEW_VERSION:
          version = readVarint(in);
          break;
        case RENAME_VIEW_NEW_NS_ID:
          newNsId = readVarint(in);
          break;
        case RENAME_VIEW_NEW_NS_VERSION:
          newNsRead = readVarint(in);
          byName = false;
          break;
        case RENAME_VIEW_NEW_NS_REMOVALS:
          newNsRead = readVarint(in);
          byName = true;
          break;
        case RENAME_VIEW_NEW_NAME:
          newName = readString(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new RenameViewAction(id, version, newNsId, byName, newNsRead, newName);
  }

  private static CreateNamespaceAction decodeCreateNamespace(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, parentId = 0, parentRead = 0;
    boolean byName = false; // the oneof's last member read; neither: a version of 0
    String name = "";

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case CREATE_NS_ID:
          id = readVarint(in);
          break;
        case CREATE_NS_PARENT_ID:
          parentId = readVarint(in);
          break;
        case CREATE_NS_PARENT_VERSION:
          parentRead = readVarint(in);
          byName = false;
          break;
        case CREATE_NS_PARENT_REMOVALS:
          parentRead = readVarint(in);
          byName = true;
          break;
        case CREATE_NS_NAME:
          name = readString(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new CreateNamespaceAction(id, parentId, byName, parentRead, name);
  }

  private static DropNamespaceAction decodeDropNamespace(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0;

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case DROP_NS_ID:
          id = readVarint(in);
          break;
        case DROP_NS_VERSION:
          version = readVarint(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new DropNamespaceAction(id, version);
  }

  private static SetNamespacePropertyAction decodeSetNamespaceProperty(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int nsId = 0, propertiesVersion = 0;
    boolean merge = false; // neither member of the oneof: properties version 0
    String key = "", value = "";

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case SET_NSPROP_NS_ID:
          nsId = readVarint(in);
          break;
        case SET_NSPROP_PROPERTIES_VERSION:
          propertiesVersion = readVarint(in);
          merge = false;
          break;
        case SET_NSPROP_MERGE:
          readLengthDelimitedBytes(in); // an empty message
          merge = true;
          break;
        case SET_NSPROP_KEY:
          key = readString(in);
          break;
        case SET_NSPROP_VALUE:
          value = readString(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return merge
        ? new SetNamespacePropertyAction(nsId, key, value)
        : new SetNamespacePropertyAction(nsId, propertiesVersion, key, value);
  }

  private static RemoveNamespacePropertyAction decodeRemoveNamespaceProperty(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int nsId = 0, propertiesVersion = 0;
    boolean merge = false; // neither member of the oneof: properties version 0
    String key = "";

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case REMOVE_NSPROP_NS_ID:
          nsId = readVarint(in);
          break;
        case REMOVE_NSPROP_PROPERTIES_VERSION:
          propertiesVersion = readVarint(in);
          merge = false;
          break;
        case REMOVE_NSPROP_MERGE:
          readLengthDelimitedBytes(in); // an empty message
          merge = true;
          break;
        case REMOVE_NSPROP_KEY:
          key = readString(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return merge
        ? new RemoveNamespacePropertyAction(nsId, key)
        : new RemoveNamespacePropertyAction(nsId, propertiesVersion, key);
  }

  private static CreateTableAction decodeCreateTable(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, nsId = 0, nsVersion = 0;
    boolean byName = false; // nsVersion is the namespace's removals; neither member: version 0
    String name = "", metadataLocation = "";

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case CREATE_TBL_ID:
          id = readVarint(in);
          break;
        case CREATE_TBL_NS_ID:
          nsId = readVarint(in);
          break;
        case CREATE_TBL_NS_VERSION:
          nsVersion = readVarint(in);
          byName = false;
          break;
        case CREATE_TBL_NS_REMOVALS:
          nsVersion = readVarint(in);
          byName = true;
          break;
        case CREATE_TBL_NAME:
          name = readString(in);
          break;
        case CREATE_TBL_METADATA_LOCATION:
          metadataLocation = readString(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new CreateTableAction(id, nsId, byName, nsVersion, name, metadataLocation);
  }

  private static DropTableAction decodeDropTable(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0;

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case DROP_TBL_ID:
          id = readVarint(in);
          break;
        case DROP_TBL_VERSION:
          version = readVarint(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new DropTableAction(id, version);
  }

  private static UpdateTableLocationAction decodeUpdateTableLocation(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0;
    String metadataLocation = "";

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case UPDATE_TBL_ID:
          id = readVarint(in);
          break;
        case UPDATE_TBL_VERSION:
          version = readVarint(in);
          break;
        case UPDATE_TBL_METADATA_LOCATION:
          metadataLocation = readString(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new UpdateTableLocationAction(id, version, metadataLocation);
  }

  private static ReadTableAction decodeReadTable(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0;
    List<String> refs = new ArrayList<>();

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case READ_TBL_ID:
          id = readVarint(in);
          break;
        case READ_TBL_VERSION:
          version = readVarint(in);
          break;
        case READ_TBL_REFS:
          refs.add(readString(in));
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new ReadTableAction(id, version, refs);
  }

  private static CreateTableInlineAction decodeCreateTableInline(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, nsId = 0, nsVersion = 0;
    boolean byName = false; // nsVersion is the namespace's removals; neither member: version 0
    String name = "";
    byte[] metadata = new byte[0];
    Byte metadataCodec = null;
    byte[] deltaBytes = null;

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case CREATE_INLINE_TBL_ID:
          id = readVarint(in);
          break;
        case CREATE_INLINE_TBL_NS_ID:
          nsId = readVarint(in);
          break;
        case CREATE_INLINE_TBL_NS_VERSION:
          nsVersion = readVarint(in);
          byName = false;
          break;
        case CREATE_INLINE_TBL_NS_REMOVALS:
          nsVersion = readVarint(in);
          byName = true;
          break;
        case CREATE_INLINE_TBL_NAME:
          name = readString(in);
          break;
        case CREATE_INLINE_TBL_METADATA:
          metadata = readLengthDelimitedBytes(in);
          break;
        case CREATE_INLINE_TBL_METADATA_CODEC:
          metadataCodec = tableCodec("CreateTableInline", readVarint(in));
          break;
        case CREATE_INLINE_TBL_DELTA:
          deltaBytes = readLengthDelimitedBytes(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    Preconditions.checkState(
        metadataCodec != null,
        "CreateTableInline action missing required codec tag (table %s)", id);
    return new CreateTableInlineAction(
        id, nsId, byName, nsVersion, name, metadata, metadataCodec, deltaBytes);
  }

  private static UpdateTableInlineAction decodeUpdateTableInline(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0;
    byte[] deltaBytes = null;
    byte[] fullMetadata = null;
    Byte fullMetadataCodec = null;
    byte[] mlDeltaBytes = null;
    boolean pinned = false;
    List<Long> removed = new ArrayList<>();
    List<SnapshotPages.BroughtBack> broughtBack = new ArrayList<>();
    List<SnapshotPages.SealedBlock> imported = new ArrayList<>();
    boolean headOnly = false;

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case UPDATE_INLINE_TBL_ID:
          id = readVarint(in);
          break;
        case UPDATE_INLINE_TBL_VERSION:
          version = readVarint(in);
          break;
        case UPDATE_INLINE_DELTA:
          deltaBytes = readLengthDelimitedBytes(in);
          break;
        case UPDATE_INLINE_FULL_METADATA:
          fullMetadata = readLengthDelimitedBytes(in);
          break;
        case UPDATE_INLINE_FULL_METADATA_CODEC:
          fullMetadataCodec = tableCodec("UpdateTableInline", readVarint(in));
          break;
        case UPDATE_INLINE_ML_DELTA:
          mlDeltaBytes = readLengthDelimitedBytes(in);
          break;
        case UPDATE_INLINE_PINNED:
          pinned = readVarint(in) != 0;
          break;
        case UPDATE_INLINE_HEAD_ONLY:
          headOnly = readVarint(in) != 0;
          break;
        case UPDATE_INLINE_BROUGHT_BACK:
          broughtBack.add(decodeBroughtBack(readLengthDelimitedBytes(in)));
          break;
        case UPDATE_INLINE_IMPORTED_BLOCKS:
          imported.add(decodeSealedBlock(readLengthDelimitedBytes(in)));
          break;
        case UPDATE_INLINE_REMOVED_SNAPSHOT_IDS:
          if ((tag & 0x7) == org.intentlog.wire.ProtoWire.WIRE_LENGTH_DELIMITED) {
            ByteArrayInputStream packed = new ByteArrayInputStream(readLengthDelimitedBytes(in));
            while (packed.available() > 0) {
              removed.add(readVarint64(packed));
            }
          } else {
            removed.add(readVarint64(in));
          }
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    Preconditions.checkState(
        fullMetadata == null || fullMetadataCodec != null,
        "UpdateTableInline action with full_metadata missing required codec tag "
            + "(table %s)", id);
    return new UpdateTableInlineAction(
        id, version, deltaBytes, fullMetadata,
        fullMetadataCodec != null ? fullMetadataCodec : InlineMetadataCodecs.TAG_JSON_GZIP,
        mlDeltaBytes, pinned, headOnly,
        removed.stream().mapToLong(Long::longValue).toArray())
        .bringingBack(broughtBack)
        .importing(imported);
  }

  private static SnapshotPages.BroughtBack decodeBroughtBack(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    long snapshotId = 0;
    long block = 0;
    int index = 0;
    byte[] leaf = new byte[0];
    List<byte[]> proof = new ArrayList<>();
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case BROUGHT_BACK_SNAPSHOT_ID:
          snapshotId = readFixed64(in);
          break;
        case BROUGHT_BACK_BLOCK:
          block = readVarint64(in);
          break;
        case BROUGHT_BACK_INDEX:
          index = readVarint(in);
          break;
        case BROUGHT_BACK_LEAF:
          leaf = readLengthDelimitedBytes(in);
          break;
        case BROUGHT_BACK_PROOF:
          proof.add(readLengthDelimitedBytes(in));
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new SnapshotPages.BroughtBack(snapshotId, block, index, leaf, proof);
  }

  private static SetConflictEncodingAction decodeSetConflictEncoding(byte[] bytes)
      throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    // none: an encoding of no name, which no build knows
    ConflictEncodings.Config config = new ConflictEncodings.Config("", BucketHash.NONE, 0, 0);
    while (in.available() > 0) {
      int tag = readVarint(in);
      if (tag >>> 3 == SET_CONFLICT_ENCODING_ENCODING) {
        config = decodeConflictEncoding(readLengthDelimitedBytes(in));
      } else {
        skipField(in, tag & 0x7);
      }
    }
    return new SetConflictEncodingAction(config);
  }

  private static RenameTableAction decodeRenameTable(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    int id = 0, version = 0, newNsId = 0, newNsVersion = 0;
    boolean byName = false; // newNsVersion is the namespace's removals; neither member: version 0
    String newName = "";

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      switch (fieldNumber) {
        case RENAME_TBL_ID:
          id = readVarint(in);
          break;
        case RENAME_TBL_VERSION:
          version = readVarint(in);
          break;
        case RENAME_TBL_NEW_NS_ID:
          newNsId = readVarint(in);
          break;
        case RENAME_TBL_NEW_NS_VERSION:
          newNsVersion = readVarint(in);
          byName = false;
          break;
        case RENAME_TBL_NEW_NS_REMOVALS:
          newNsVersion = readVarint(in);
          byName = true;
          break;
        case RENAME_TBL_NEW_NAME:
          newName = readString(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    return new RenameTableAction(id, version, newNsId, byName, newNsVersion, newName);
  }

  // ============================================================
  // Wire format utilities
  // ============================================================

  // ============================================================
  // ManifestFile encode/decode
  // ============================================================

  /**
   * Encodes a ManifestFile into protobuf-compatible bytes matching ManifestFileEntry.
   * The manifest path is stored as a suffix by stripping the given prefix.
   */
  public static byte[] encodeManifestFileEntry(ManifestFile manifest, String pathPrefix)
      throws IOException {
    return encodeManifestFileEntry(manifest, pathPrefix, null);
  }

  /**
   * Encodes a ManifestFileEntry where an absent added snapshot id means {@code impliedSnapshotId}
   * (an AddManifestDelta's snapshot; null where none is implied, as in the pool): the manifest's
   * id is left out when it is that one, and a manifest with none says so (no_added_snapshot_id).
   */
  static byte[] encodeManifestFileEntry(
      ManifestFile manifest, String pathPrefix, Long impliedSnapshotId) throws IOException {
    ByteArrayOutputStream out = new BytesOut();

    // A name SnapshotProducer made under the table's prefix as its UUID and number; else the path
    IcebergPaths.ManifestName name = IcebergPaths.manifestName(pathPrefix, manifest.path());
    if (name != null) {
      writeBytes(out, MF_MANIFEST_UUID, name.uuid);
      writeVarint64(out, MF_MANIFEST_NUMBER, name.number);
    } else {
      writeString(out, MF_PATH, manifest.path());
    }
    writeVarint64(out, MF_LENGTH, manifest.length());
    if (manifest.partitionSpecId() != 0) {
      writeVarint(out, MF_SPEC_ID, manifest.partitionSpecId());
    }
    if (manifest.content() != ManifestContent.DATA) {
      writeVarint(out, MF_CONTENT, manifest.content().id());
    }
    if (manifest.sequenceNumber() != 0) {
      writeVarint64(out, MF_SEQ_NUM, manifest.sequenceNumber());
    }
    if (manifest.minSequenceNumber() != 0) {
      writeVarint64(out, MF_MIN_SEQ_NUM, manifest.minSequenceNumber());
    }
    if (manifest.snapshotId() == null) {
      if (impliedSnapshotId != null) {
        writeVarint(out, MF_NO_ADDED_SNAPSHOT_ID, 1);
      }
    } else if (!manifest.snapshotId().equals(impliedSnapshotId)) {
      writeFixed64(out, MF_SNAPSHOT_ID, manifest.snapshotId());
    }
    if (manifest.addedFilesCount() != null && manifest.addedFilesCount() != 0) {
      writeVarint(out, MF_ADDED_FILES, manifest.addedFilesCount());
    }
    if (manifest.existingFilesCount() != null && manifest.existingFilesCount() != 0) {
      writeVarint(out, MF_EXISTING_FILES, manifest.existingFilesCount());
    }
    if (manifest.deletedFilesCount() != null && manifest.deletedFilesCount() != 0) {
      writeVarint(out, MF_DELETED_FILES, manifest.deletedFilesCount());
    }
    if (manifest.addedRowsCount() != null && manifest.addedRowsCount() != 0) {
      writeVarint64(out, MF_ADDED_ROWS, manifest.addedRowsCount());
    }
    if (manifest.existingRowsCount() != null && manifest.existingRowsCount() != 0) {
      writeVarint64(out, MF_EXISTING_ROWS, manifest.existingRowsCount());
    }
    if (manifest.deletedRowsCount() != null && manifest.deletedRowsCount() != 0) {
      writeVarint64(out, MF_DELETED_ROWS, manifest.deletedRowsCount());
    }
    if (manifest.partitions() != null) {
      for (PartitionFieldSummary pfs : manifest.partitions()) {
        byte[] pfsBytes = encodePartitionFieldSummary(pfs);
        writeLengthDelimited(out, MF_PARTITIONS, pfsBytes);
      }
    } else {
      // Unlike an empty list (an unpartitioned spec), null means no summaries (a v1 manifest).
      writeVarint(out, MF_NO_PARTITIONS, 1);
    }
    if (manifest.keyMetadata() != null) {
      byte[] km = new byte[manifest.keyMetadata().remaining()];
      manifest.keyMetadata().duplicate().get(km);
      writeBytes(out, MF_KEY_METADATA, km);
    }
    // Present whenever the manifest has one: a v3 table's first data manifest starts at row 0,
    // and an absent first_row_id means its rows have no ids yet.
    if (manifest.firstRowId() != null) {
      writeVarint64(out, MF_FIRST_ROW_ID, manifest.firstRowId());
    }
    InlineManifests.Content content = InlineManifests.contentOf(manifest);
    if (content != null) {
      writeLengthDelimited(out, MF_INLINE_MANIFEST, encodeInlineManifest(content));
    }

    return out.toByteArray();
  }

  private static byte[] encodeInlineManifest(InlineManifests.Content content) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    writeVarint(out, IM_FORMAT_VERSION, content.formatVersion());
    writeVarint(out, IM_SCHEMA_ID, content.schemaId());
    if (!InlineManifests.DEFLATE.equals(content.codec())) {
      writeString(out, IM_AVRO_CODEC, content.codec());
    }
    writeBytes(out, IM_BODY, content.body());
    return out.toByteArray();
  }

  /**
   * Decodes an InlineManifest: the content a writer sends is that of a manifest Iceberg's writer
   * wrote, which regenerates byte for byte (a writer checks it does before it inlines one:
   * {@link InlineManifests#inlinable}), so its format version, codec and body are such a file's.
   *
   * @throws UndefinedValueException for any other: no writer sends one
   */
  private static InlineManifests.Content decodeInlineManifest(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    Integer formatVersion = null;
    Integer schemaId = null;
    String codec = null;
    byte[] body = null;
    while (in.available() > 0) {
      int tag = readVarint(in);
      switch (tag >>> 3) {
        case IM_FORMAT_VERSION:
          formatVersion = readVarint(in);
          break;
        case IM_SCHEMA_ID:
          schemaId = readVarint(in);
          break;
        case IM_AVRO_CODEC:
          codec = readString(in);
          break;
        case IM_BODY:
          body = readLengthDelimitedBytes(in);
          break;
        default:
          skipField(in, tag & 0x7);
      }
    }
    String undefined = null;
    if (formatVersion == null || formatVersion < InlineManifests.MIN_FORMAT_VERSION
        || formatVersion > InlineManifests.MAX_FORMAT_VERSION) {
      undefined = "format version " + formatVersion;
    } else if (schemaId == null || schemaId < 0) {
      undefined = "schema id " + schemaId;
    } else if (codec != null && !InlineManifests.NAMED_CODECS.contains(codec)) {
      // deflate, the default, is the one a writer leaves unnamed
      undefined = "codec '" + codec + "'";
    } else if (body == null) {
      undefined = "no body";
    } else {
      undefined = InlineManifests.malformedBody(body);
    }
    if (undefined != null) {
      throw new UndefinedValueException("inline manifest: " + undefined + ", which no writer sends");
    }
    return new InlineManifests.Content(
        formatVersion, schemaId, codec != null ? codec : InlineManifests.DEFLATE, body);
  }

  /**
   * Decodes a ManifestFileEntry from protobuf bytes, a manifest named by its UUID and number
   * under {@code pathPrefix}, the table's manifest prefix.
   */
  public static ManifestFile decodeManifestFileEntry(byte[] bytes, String pathPrefix)
      throws IOException {
    return decodeManifestFileEntry(bytes, pathPrefix, null);
  }

  /**
   * Decodes a ManifestFileEntry whose absent added snapshot id means {@code impliedSnapshotId}
   * (see {@link #encodeManifestFileEntry(ManifestFile, String, Long)}). With a null {@code
   * pathPrefix}, a manifest named by its UUID and number keeps the bare name, which {@link
   * DecodedManifestFile#relative} marks, for its reader to resolve under the prefix it knows.
   */
  static ManifestFile decodeManifestFileEntry(
      byte[] bytes, String pathPrefix, Long impliedSnapshotId) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    String path = "";
    byte[] uuid = null;
    long number = 0;
    long length = 0;
    int specId = 0;
    int content = 0;
    long seqNum = 0;
    long minSeqNum = 0;
    Long snapshotId = impliedSnapshotId;
    int addedFiles = 0;
    int existingFiles = 0;
    int deletedFiles = 0;
    long addedRows = 0;
    long existingRows = 0;
    long deletedRows = 0;
    List<PartitionFieldSummary> partitions = new ArrayList<>();
    byte[] keyMetadata = null;
    Long firstRowId = null;
    boolean noPartitions = false;
    InlineManifests.Content inlineContent = null;

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      int wireType = tag & 0x7;
      switch (fieldNumber) {
        case MF_PATH:
          path = readString(in);
          break;
        case MF_MANIFEST_UUID:
          uuid = readLengthDelimitedBytes(in);
          break;
        case MF_MANIFEST_NUMBER:
          number = readVarint64(in);
          break;
        case MF_LENGTH:
          length = readVarint64(in);
          break;
        case MF_SPEC_ID:
          specId = readVarint(in);
          break;
        case MF_CONTENT:
          content = readVarint(in);
          break;
        case MF_SEQ_NUM:
          seqNum = readVarint64(in);
          break;
        case MF_MIN_SEQ_NUM:
          minSeqNum = readVarint64(in);
          break;
        case MF_SNAPSHOT_ID:
          snapshotId = readFixed64(in);
          break;
        case MF_ADDED_FILES:
          addedFiles = readVarint(in);
          break;
        case MF_EXISTING_FILES:
          existingFiles = readVarint(in);
          break;
        case MF_DELETED_FILES:
          deletedFiles = readVarint(in);
          break;
        case MF_ADDED_ROWS:
          addedRows = readVarint64(in);
          break;
        case MF_EXISTING_ROWS:
          existingRows = readVarint64(in);
          break;
        case MF_DELETED_ROWS:
          deletedRows = readVarint64(in);
          break;
        case MF_PARTITIONS:
          partitions.add(decodePartitionFieldSummary(readLengthDelimitedBytes(in)));
          break;
        case MF_KEY_METADATA:
          keyMetadata = readLengthDelimitedBytes(in);
          break;
        case MF_FIRST_ROW_ID:
          firstRowId = readVarint64(in);
          break;
        case MF_NO_PARTITIONS:
          noPartitions = readVarint(in) != 0;
          break;
        case MF_NO_ADDED_SNAPSHOT_ID:
          if (readVarint(in) != 0) {
            snapshotId = null;
          }
          break;
        case MF_INLINE_MANIFEST:
          inlineContent = decodeInlineManifest(readLengthDelimitedBytes(in));
          break;
        default:
          skipField(in, wireType);
      }
    }

    if (inlineContent != null) {
      // A writer inlines only what Iceberg's writer wrote as a plain Avro file (InlineManifests)
      if (keyMetadata != null) {
        throw new UndefinedValueException(
            "inline manifest: the content of an encrypted manifest, which no writer sends");
      }
      if (content == ManifestContent.DELETES.id() && inlineContent.formatVersion() < 2) {
        throw new UndefinedValueException("inline manifest: a delete manifest at format version "
            + inlineContent.formatVersion() + ", which no writer sends");
      }
    }
    boolean relative = false;
    if (uuid != null) {
      Preconditions.checkState(
          uuid.length == IcebergPaths.UUID_BYTES, "Malformed ManifestFileEntry: a %s-byte UUID",
          uuid.length);
      path = new IcebergPaths.ManifestName(uuid, number).toString();
      relative = pathPrefix == null;
      if (!relative) {
        path = pathPrefix + path;
      }
    }
    return new DecodedManifestFile(
        path, length, specId, content, seqNum, minSeqNum, snapshotId,
        addedFiles, existingFiles, deletedFiles, addedRows, existingRows, deletedRows,
        noPartitions ? null : ImmutableList.copyOf(partitions),
        keyMetadata, firstRowId, relative, inlineContent);
  }

  private static byte[] encodePartitionFieldSummary(PartitionFieldSummary pfs) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    if (pfs.containsNull()) {
      writeVarint(out, PFS_CONTAINS_NULL, 1);
    }
    if (pfs.containsNaN() != null && pfs.containsNaN()) {
      writeVarint(out, PFS_CONTAINS_NAN, 1);
    }
    if (pfs.lowerBound() != null) {
      byte[] lb = new byte[pfs.lowerBound().remaining()];
      pfs.lowerBound().duplicate().get(lb);
      writeBytes(out, PFS_LOWER_BOUND, lb);
    }
    if (pfs.upperBound() != null) {
      byte[] ub = new byte[pfs.upperBound().remaining()];
      pfs.upperBound().duplicate().get(ub);
      writeBytes(out, PFS_UPPER_BOUND, ub);
    }
    return out.toByteArray();
  }

  private static PartitionFieldSummary decodePartitionFieldSummary(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    boolean containsNull = false;
    boolean containsNaN = false;
    byte[] lowerBound = null;
    byte[] upperBound = null;

    while (in.available() > 0) {
      int tag = readVarint(in);
      int fieldNumber = tag >>> 3;
      int wireType = tag & 0x7;
      switch (fieldNumber) {
        case PFS_CONTAINS_NULL:
          containsNull = readVarint(in) != 0;
          break;
        case PFS_CONTAINS_NAN:
          containsNaN = readVarint(in) != 0;
          break;
        case PFS_LOWER_BOUND:
          lowerBound = readLengthDelimitedBytes(in);
          break;
        case PFS_UPPER_BOUND:
          upperBound = readLengthDelimitedBytes(in);
          break;
        default:
          skipField(in, wireType);
      }
    }
    // Iceberg's own class: its Avro manifest list writer takes no other.
    return new org.apache.iceberg.GenericPartitionFieldSummary(
        containsNull, containsNaN,
        lowerBound != null ? ByteBuffer.wrap(lowerBound) : null,
        upperBound != null ? ByteBuffer.wrap(upperBound) : null);
  }

  // ============================================================
  // Decoded ManifestFile / PartitionFieldSummary implementations
  // ============================================================

  /**
   * Lightweight ManifestFile for data decoded from protobuf. Holds all fields
   * in memory; no Avro dependency.
   */
  public static class DecodedManifestFile implements ManifestFile {
    // Whether path is a name under a table's manifest prefix, not yet resolved (decoded with none)
    private final boolean relative;
    private final String path;
    private final long length;
    private final int specId;
    private final ManifestContent content;
    private final long sequenceNumber;
    private final long minSequenceNumber;
    private final Long snapshotId;
    private final Integer addedFilesCount;
    private final Integer existingFilesCount;
    private final Integer deletedFilesCount;
    private final Long addedRowsCount;
    private final Long existingRowsCount;
    private final Long deletedRowsCount;
    private final List<PartitionFieldSummary> partitions;
    private final ByteBuffer keyMetadata;
    private final Long firstRowId;
    // The manifest's content, where the catalog holds it (InlineManifests); null for a file
    private final InlineManifests.Content inlineContent;

    DecodedManifestFile(
        String path, long length, int specId, int content,
        long sequenceNumber, long minSequenceNumber, Long snapshotId,
        int addedFilesCount, int existingFilesCount, int deletedFilesCount,
        long addedRowsCount, long existingRowsCount, long deletedRowsCount,
        List<PartitionFieldSummary> partitions, byte[] keyMetadata, Long firstRowId) {
      this(path, length, specId, content, sequenceNumber, minSequenceNumber, snapshotId,
          addedFilesCount, existingFilesCount, deletedFilesCount, addedRowsCount,
          existingRowsCount, deletedRowsCount, partitions, keyMetadata, firstRowId, false, null);
    }

    DecodedManifestFile(
        String path, long length, int specId, int content,
        long sequenceNumber, long minSequenceNumber, Long snapshotId,
        int addedFilesCount, int existingFilesCount, int deletedFilesCount,
        long addedRowsCount, long existingRowsCount, long deletedRowsCount,
        List<PartitionFieldSummary> partitions, byte[] keyMetadata, Long firstRowId,
        InlineManifests.Content inlineContent) {
      this(path, length, specId, content, sequenceNumber, minSequenceNumber, snapshotId,
          addedFilesCount, existingFilesCount, deletedFilesCount, addedRowsCount,
          existingRowsCount, deletedRowsCount, partitions, keyMetadata, firstRowId, false,
          inlineContent);
    }

    private DecodedManifestFile(
        String path, long length, int specId, int content,
        long sequenceNumber, long minSequenceNumber, Long snapshotId,
        int addedFilesCount, int existingFilesCount, int deletedFilesCount,
        long addedRowsCount, long existingRowsCount, long deletedRowsCount,
        List<PartitionFieldSummary> partitions, byte[] keyMetadata, Long firstRowId,
        boolean relative, InlineManifests.Content inlineContent) {
      this.relative = relative;
      this.inlineContent = inlineContent;
      this.path = path;
      this.length = length;
      this.specId = specId;
      this.content = ManifestContent.values()[content];
      this.sequenceNumber = sequenceNumber;
      this.minSequenceNumber = minSequenceNumber;
      this.snapshotId = snapshotId;
      this.addedFilesCount = addedFilesCount;
      this.existingFilesCount = existingFilesCount;
      this.deletedFilesCount = deletedFilesCount;
      this.addedRowsCount = addedRowsCount;
      this.existingRowsCount = existingRowsCount;
      this.deletedRowsCount = deletedRowsCount;
      this.partitions = partitions;
      this.keyMetadata = keyMetadata != null ? ByteBuffer.wrap(keyMetadata) : null;
      this.firstRowId = firstRowId;
    }

    /** Whether {@link #path} is a name under its table's manifest prefix, still to resolve. */
    boolean relative() { return relative; }

    /** The manifest's content, where the catalog holds it; null if it is a file. */
    InlineManifests.Content inlineContent() { return inlineContent; }

    @Override public String path() { return path; }
    @Override public long length() { return length; }
    @Override public int partitionSpecId() { return specId; }
    @Override public ManifestContent content() { return content; }
    @Override public long sequenceNumber() { return sequenceNumber; }
    @Override public long minSequenceNumber() { return minSequenceNumber; }
    @Override public Long snapshotId() { return snapshotId; }
    @Override public Integer addedFilesCount() { return addedFilesCount; }
    @Override public Integer existingFilesCount() { return existingFilesCount; }
    @Override public Integer deletedFilesCount() { return deletedFilesCount; }
    @Override public Long addedRowsCount() { return addedRowsCount; }
    @Override public Long existingRowsCount() { return existingRowsCount; }
    @Override public Long deletedRowsCount() { return deletedRowsCount; }
    @Override public List<PartitionFieldSummary> partitions() { return partitions; }
    @Override public ByteBuffer keyMetadata() { return keyMetadata; }
    @Override public Long firstRowId() { return firstRowId; }
    @Override public ManifestFile copy() { return this; }

    /** This entry without its content: the manifest as a file (INLINE_MANIFESTS.md MD4). */
    DecodedManifestFile withoutContent() {
      if (inlineContent == null) {
        return this;
      }
      return new DecodedManifestFile(path, length, specId, content.id(), sequenceNumber,
          minSequenceNumber, snapshotId, addedFilesCount, existingFilesCount, deletedFilesCount,
          addedRowsCount, existingRowsCount, deletedRowsCount, partitions,
          keyMetadata != null ? org.apache.iceberg.util.ByteBuffers.toByteArray(keyMetadata)
              : null,
          firstRowId, relative, null);
    }
  }

  // ============================================================
  // Transaction class
  // ============================================================

  /**
   * A transaction: its id, which the log's committed set dedups, and its intention, the actions
   * replay verifies and applies.
   */
  public static class Transaction {
    private final UUID id;
    private final CatalogIntention intention;

    public Transaction(UUID id, List<Action> actions) {
      this(id, new CatalogIntention(actions));
    }

    public Transaction(UUID id, CatalogIntention intention) {
      this.id = id;
      this.intention = intention;
    }

    /**
     * The transaction of {@code mutation}'s intention, with an id after the floor of the log its
     * writer read, at or below which replay rejects a record (Bug 64): the record a commit of it
     * appends.
     */
    public static Transaction from(CatalogMutation mutation) {
      return new Transaction(
          UuidV7.newUuidV7After(mutation.base().committed().floor()), mutation.intention());
    }

    public UUID id() {
      return id;
    }

    public CatalogIntention intention() {
      return intention;
    }

    public List<Action> actions() {
      return intention.actions();
    }

    /**
     * Verifies that all actions in this transaction can be applied. A
     * non-UUIDv7 transaction id fails verification: the dedup set only
     * tolerates v7 ids (the encoder partitions on this), so accepting a
     * non-v7 record from the log would put a value in the committed-set
     * that the next checkpoint can't represent. Skip silently — same
     * read-time behavior as any other rejected transaction.
     */
    public boolean verify(CatalogState.Builder builder) {
      if (!UuidV7.isV7(id)) {
        throw new UndefinedValueException("record: id " + id + " is not a UUIDv7");
      }
      return intention.verify(builder);
    }

    /** Applies this transaction's intention (see {@link CatalogIntention#apply}). */
    public void apply(CatalogState.Builder builder) {
      intention.apply(builder);
    }
  }

  /**
   * The catalog's intention: a transaction's actions. Each names the versions it depends on; replay
   * applies the whole intention where its record lands if every action's preconditions hold there,
   * binding the transaction's late-bound ids to real ones.
   */
  public static class CatalogIntention implements Intention<CatalogState.Builder> {
    private final List<Action> actions;

    public CatalogIntention(List<Action> actions) {
      this.actions = actions;
    }

    public List<Action> actions() {
      return actions;
    }

    /**
     * Whether every action's preconditions hold on the state before the intention: each late-bound
     * reference follows the create that defines it, no action depends on what another drops, and
     * each action verifies.
     */
    @Override
    public boolean verify(CatalogState.Builder builder) {
      checkWellFormed(builder);
      for (Action action : actions) {
        if (!action.verify(builder)) {
          return false;
        }
      }
      return true;
    }

    /** Why {@link #verify} fails on {@code builder}'s state: the first check that does. */
    @Override
    public String explain(CatalogState.Builder builder) {
      checkWellFormed(builder);
      for (Action action : actions) {
        if (!action.verify(builder)) {
          return action.explain(builder);
        }
      }
      return null;
    }

    /**
     * Whether {@link #verify} fails on {@code builder}'s state, and only on conditions of the
     * intention's writes that read nothing ({@link #blindCondition}): a newer read than its
     * writer's binds those to versions it holds, where its table updates, view changes and reads
     * stay as they were read.
     */
    public boolean failsOnBlindWritesAlone(CatalogState.Builder builder) {
      checkWellFormed(builder);
      boolean fails = false;
      for (Action action : actions) {
        if (!action.verify(builder)) {
          if (!blindCondition(action, builder)) {
            return false;
          }
          fails = true;
        }
      }
      return fails;
    }

    /**
     * Whether {@code action}, which fails on {@code builder}, fails on a condition of a write that
     * reads nothing: a table's drop or rename (the table's version, a rename's new name), a
     * namespace's create, drop or property change, a create's binding of its name, or a view's
     * rename on its new name. Not a table update's, a read's, or a view's version (an update's,
     * a drop's, a rename's): those are what a catalog transaction read, which no newer read
     * changes.
     */
    private static boolean blindCondition(Action action, CatalogState.Builder builder) {
      if (action instanceof CreateTableInlineAction) {
        // its name's binding; lists that restate a manifest fail on every read
        return ((CreateTableInlineAction) action).binding(builder) != null;
      }
      if (action instanceof RenameViewAction) {
        RenameViewAction rename = (RenameViewAction) action;
        return versionProblem("view", builder.viewVersion(rename.id), rename.version) == null;
      }
      return action instanceof DropTableAction
          || action instanceof RenameTableAction
          || action instanceof CreateNamespaceAction
          || action instanceof DropNamespaceAction
          || action instanceof SetNamespacePropertyAction
          || action instanceof RemoveNamespacePropertyAction
          || action instanceof CreateTableAction
          || action instanceof CreateTableInlineAction
          || action instanceof CreateViewAction;
    }

    /**
     * Checks the record against itself, as no state could change: each create names a late-bound
     * id, once, and each late-bound reference follows the create that defines it, so apply can bind
     * it ({@link IdBinding}); no action depends on what another drops ({@link #selfConsistent});
     * and no two bind one name ({@link #nameBoundTwice}). A writer sends no record that fails one
     * (CatalogMutation numbers its creates, refuses an action on what it drops, and binds a name
     * once), and a later writer could give one a meaning
     * (a create that restores an id, say), so a reader that rejected it would part from one that
     * applied it (Bug 148 (malformed intention rejected)).
     *
     * @throws UndefinedValueException for a record that fails a check
     */
    private void checkWellFormed(CatalogState.Builder builder) {
      IdBinding ids = new IdBinding(builder);
      List<Action> bound = new ArrayList<>(actions.size());
      for (Action action : actions) {
        bound.add(action.bind(ids));
      }
      if (!selfConsistent(bound)) {
        throw new UndefinedValueException("intention: an action on what another of its actions drops");
      }
      String twice = nameBoundTwice(bound);
      if (twice != null) {
        throw new UndefinedValueException("intention: two of its actions bind " + twice);
      }
    }

    /** A name an action binds: a namespace's under {@code parent}, or a table's or a view's. */
    private record BoundName(boolean namespace, int parent, String name) {
      /** Whether {@code builder} holds this name: a namespace's, or a table's or a view's. */
      boolean taken(CatalogState.Builder builder) {
        return nameTaken(builder, parent, namespace ? Binds.NAMESPACE : Binds.TABLE, name);
      }

      @Override
      public String toString() {
        return (namespace ? "namespace name " : "table or view name ") + name + " in namespace "
            + parent;
      }
    }

    /** The name {@code action} binds, or null if it binds none. */
    private static BoundName boundName(Action action) {
      if (action instanceof CreateNamespaceAction) {
        CreateNamespaceAction create = (CreateNamespaceAction) action;
        return new BoundName(true, create.parentId, create.name);
      } else if (action instanceof CreateTableAction) {
        CreateTableAction create = (CreateTableAction) action;
        return new BoundName(false, create.namespaceId, create.name);
      } else if (action instanceof CreateTableInlineAction) {
        CreateTableInlineAction create = (CreateTableInlineAction) action;
        return new BoundName(false, create.namespaceId, create.name);
      } else if (action instanceof CreateViewAction) {
        CreateViewAction create = (CreateViewAction) action;
        return new BoundName(false, create.namespaceId, create.name);
      } else if (action instanceof RenameTableAction) {
        RenameTableAction rename = (RenameTableAction) action;
        return new BoundName(false, rename.newNamespaceId, rename.newName);
      } else if (action instanceof RenameViewAction) {
        RenameViewAction rename = (RenameViewAction) action;
        return new BoundName(false, rename.newNamespaceId, rename.newName);
      }
      return null;
    }

    /**
     * The name two of {@code actions} (bound) bind, or null if none does: two creates of one name,
     * or a create and a rename onto it, or two renames onto it, of tables and views in one
     * namespace (which share one set of names, docs/VIEWS.md V7), or of namespaces under one
     * parent. Every action verifies against the state before the record, where the name is as its
     * writer read it, so each found it free there and the record bound it twice: a lookup found
     * one of the two, and the next checkpoint, which refuses two of one name, failed to decode,
     * leaving no record to skip (Bug 198 (name bound twice applied)). A writer binds a name once in
     * a record (CatalogMutation refuses a create or a rename onto a name it creates or renames
     * into), a name it frees too, after the drop or rename out that frees it.
     */
    private static String nameBoundTwice(List<Action> actions) {
      Set<BoundName> bound = new HashSet<>();
      for (Action action : actions) {
        BoundName name = boundName(action);
        if (name == null) {
          continue;
        }
        if (!bound.add(name)) {
          return name.toString();
        }
      }
      return null;
    }

    /**
     * Whether no action references a namespace, table or view that another action of
     * this transaction drops. Every action verifies against the state before
     * the transaction, so such a record would pass verify and then apply to an
     * inconsistent state (a namespace or table whose parent is gone) that no
     * read could build.
     */
    private static boolean selfConsistent(List<Action> actions) {
      Set<Integer> droppedNamespaces = new HashSet<>();
      Set<Integer> droppedTables = new HashSet<>();
      Set<Integer> droppedViews = new HashSet<>();
      for (Action action : actions) {
        if (action instanceof DropNamespaceAction) {
          droppedNamespaces.add(((DropNamespaceAction) action).id);
        } else if (action instanceof DropTableAction) {
          droppedTables.add(((DropTableAction) action).id);
        } else if (action instanceof DropViewAction) {
          droppedViews.add(((DropViewAction) action).id);
        }
      }
      if (droppedNamespaces.isEmpty() && droppedTables.isEmpty() && droppedViews.isEmpty()) {
        return true;
      }
      for (Action action : actions) {
        if (action instanceof UpdateViewAction
            && droppedViews.contains(((UpdateViewAction) action).id)) {
          return false;
        } else if (action instanceof RenameViewAction
            && droppedViews.contains(((RenameViewAction) action).id)) {
          return false;
        }
        final int namespace;
        final int table;
        if (action instanceof CreateViewAction) {
          namespace = ((CreateViewAction) action).namespaceId;
          table = -1;
        } else if (action instanceof RenameViewAction) {
          namespace = ((RenameViewAction) action).newNamespaceId;
          table = -1;
        } else if (action instanceof CreateNamespaceAction) {
          namespace = ((CreateNamespaceAction) action).parentId;
          table = -1;
        } else if (action instanceof SetNamespacePropertyAction) {
          namespace = ((SetNamespacePropertyAction) action).namespaceId;
          table = -1;
        } else if (action instanceof RemoveNamespacePropertyAction) {
          namespace = ((RemoveNamespacePropertyAction) action).namespaceId;
          table = -1;
        } else if (action instanceof CreateTableAction) {
          namespace = ((CreateTableAction) action).namespaceId;
          table = -1;
        } else if (action instanceof CreateTableInlineAction) {
          namespace = ((CreateTableInlineAction) action).namespaceId;
          table = -1;
        } else if (action instanceof RenameTableAction) {
          namespace = ((RenameTableAction) action).newNamespaceId;
          table = ((RenameTableAction) action).id;
        } else if (action instanceof UpdateTableLocationAction) {
          namespace = -1;
          table = ((UpdateTableLocationAction) action).id;
        } else if (action instanceof UpdateTableInlineAction) {
          namespace = -1;
          table = ((UpdateTableInlineAction) action).id;
        } else if (action instanceof ReadTableAction) {
          namespace = -1;
          table = ((ReadTableAction) action).id;
        } else {
          continue;
        }
        if (droppedNamespaces.contains(namespace) || droppedTables.contains(table)) {
          return false;
        }
      }
      return true;
    }

    /**
     * Applies all actions to the builder, binding late-bound ids to real ids as their creates are
     * applied.
     */
    @Override
    public void apply(CatalogState.Builder builder) {
      IdBinding ids = new IdBinding(builder);
      for (Action action : actions) {
        Action bound = action.bind(ids);
        BoundName name = boundName(bound);
        if (name != null && name.taken(builder)) {
          // Verify judged it on the state before the record: by its namespace's version, which
          // holds only where the name is as its writer read it, and a writer that read it taken
          // sends no such action; one that read it freed by the record's own drop or rename out
          // sends that first (Bug 201 (version-bound create onto taken name))
          throw new UndefinedValueException("intention: it binds " + name
              + ", which is taken where it applies");
        }
        bound.apply(builder);
      }
    }
  }

  /**
   * Binds one transaction's late-bound (negative) namespace and table ids to
   * real ids at replay time. A create action defines a late-bound id; later
   * actions in the same transaction reference it.
   *
   * <p>Real ids come from the replaying builder's counters, so every reader of
   * the log assigns the same ids, and two writers that read the same snapshot
   * cannot claim the same id. Writers that bound ids from their own snapshot
   * did exactly that: two unrelated creates carried one id, and replay let the
   * second overwrite the first.
   */
  static final class IdBinding {
    private final CatalogState.Builder builder;
    private final Map<Integer, Integer> namespaces = new HashMap<>();
    private final Map<Integer, Integer> tables = new HashMap<>();
    private final Map<Integer, Integer> views = new HashMap<>();
    private int nextNamespaceId;
    private int nextTableId;
    private int nextViewId;

    IdBinding(CatalogState.Builder builder) {
      this.builder = builder;
      this.nextNamespaceId = builder.nextNamespaceId();
      this.nextTableId = builder.nextTableId();
      this.nextViewId = builder.nextViewId();
    }

    /**
     * Binds a namespace id at its defining create. A create must name its namespace by a
     * late-bound (negative) id: one with a concrete id could bring back an id a drop retired, at
     * version 1, and a stale record whose preconditions failed before the drop would then hold
     * again. No writer sends one: replay fails the read on it.
     */
    int defineNamespace(int id) {
      if (id >= 0) {
        throw new UndefinedValueException("intention: a create names concrete namespace id " + id);
      }
      int real = Math.max(nextNamespaceId, builder.nextNamespaceId());
      nextNamespaceId = real + 1;
      bind(namespaces, id, real);
      return real;
    }

    /** Resolves a namespace reference. Concrete ids (including the root, 0) pass through. */
    int namespace(int id) {
      return id >= 0 ? id : resolve(namespaces, id, "namespace");
    }

    /** Binds a table id at its defining create, which must be late-bound (as a namespace's). */
    int defineTable(int id) {
      if (id >= 0) {
        throw new UndefinedValueException("intention: a create names concrete table id " + id);
      }
      int real = Math.max(nextTableId, builder.nextTableId());
      nextTableId = real + 1;
      bind(tables, id, real);
      return real;
    }

    /** Binds a view id at its defining create, which must be late-bound (as a table's). */
    int defineView(int id) {
      if (id >= 0) {
        throw new UndefinedValueException("intention: a create names concrete view id " + id);
      }
      int real = Math.max(nextViewId, builder.nextViewId());
      nextViewId = real + 1;
      bind(views, id, real);
      return real;
    }

    private static void bind(Map<Integer, Integer> bound, int lateId, int real) {
      if (bound.putIfAbsent(lateId, real) != null) {
        throw new UndefinedValueException("intention: late-bound id " + lateId + " defined twice");
      }
    }

    private static int resolve(Map<Integer, Integer> bound, int lateId, String kind) {
      Integer real = bound.get(lateId);
      if (real == null) {
        throw new UndefinedValueException(
            "intention: late-bound " + kind + " id " + lateId + " before its create");
      }
      return real;
    }
  }

  // ============================================================
  // Action types
  // ============================================================

  public interface Action {
    boolean verify(CatalogState.Builder builder);
    void apply(CatalogState.Builder builder);

    /**
     * Why {@link #verify} fails on {@code builder}'s state, where it does: a short reason, for
     * counting conflicts by their cause (CatalogIntention#explain) and for messages; no code
     * branches on it. Each action says what of its own check failed, in the form {@code
     * <what>: <why>}.
     */
    String explain(CatalogState.Builder builder);

    /**
     * Returns this action with its late-bound ids bound to real ids. Actions
     * that only ever carry concrete ids return themselves.
     */
    default Action bind(IdBinding ids) {
      return this;
    }
  }

  /**
   * Why an action that binds {@code name} in namespace {@code nsId} for {@code kind} (a table's or
   * a view's name, which share one set of names, or a child namespace's) does not hold
   * on {@code builder}, by the condition its writer sent (catalog.proto's oneof of the two, {@code
   * fileio.catalog.create.condition}), or null if it holds:
   *
   * <ul>
   *   <li>by the namespace's version ({@code byName} false): the namespace is at {@code read}, the
   *       version its writer read, which any change there moves;
   *   <li>by name: the namespace exists, its removals are {@code read}, those its writer read, and
   *       the name is free. Stable (S2): namespace ids are never reused, removals only grow, and a
   *       name is freed only by an action that adds to them, so once this fails it fails on every
   *       later state.
   * </ul>
   *
   * <p>A {@code read} of -1 is a namespace this record creates (late-bound, a negative id), which
   * has nothing to check. Any other pairing fails the read ({@link #lateBound}).
   */
  static String bindingProblem(CatalogState.Builder builder, int nsId, boolean byName, int read,
      Binds kind, String name) {
    if (!byName) {
      return namespaceReadProblem(builder, nsId, read);
    }
    if (lateBound("name", nsId, read)) {
      return null;
    }
    if (builder.namespaceEntry(nsId) == null) {
      return "name: namespace gone";
    }
    int removals = builder.namespaceRemovals(nsId);
    if (removals != read) {
      checkNotAhead("name", "removals", removals, read);
      return "name: a name freed since";
    }
    if (nameTaken(builder, nsId, kind, name)) {
      return "name: taken";
    }
    return null;
  }

  /**
   * A value of a record that no writer sends and this format gives no meaning. Replay fails the
   * read on it, naming the record ({@code org.intentlog.UnreadableRecordException}), and never
   * rejects it: a later implementation may give the value a meaning (a "force drop" at version -1,
   * say), and a reader that rejected the record would then part from one that applied it. An
   * operator who knows no engine applies the record may have replay skip it by its id ({@link
   * LogCatalogProperties#REPLAY_SKIP}).
   */
  static final class UndefinedValueException extends IllegalStateException {
    UndefinedValueException(String message) {
      super(message);
    }
  }

  /**
   * Checks {@code read}, the version a writer read of a {@code kind} (namespace, table, view) its
   * action names by id: 0 or more. A negative one is no version a writer reads, and would match an
   * entry that is gone, whose version is -1 (Bug 140 (drop of nothing applied)).
   *
   * @throws UndefinedValueException if {@code read} is negative
   */
  static void checkRead(String kind, int read) {
    if (read < 0) {
      throw new UndefinedValueException(kind + ": version " + read + ", which no writer reads");
    }
  }

  /**
   * The codec {@code tag} that {@code kind} (a record, or a checkpoint's inline table) names for
   * a table's inline metadata: one this reader knows ({@link InlineMetadataCodecs#byTag}). Replay
   * keeps the metadata as the bytes the record sent, which only a load decodes, so a tag it did
   * not know would land a table it could not load and a reader knowing the codec could (Bug 144
   * (unknown inline codec admitted)).
   *
   * @throws UndefinedValueException for a tag no codec here has, one past a byte included
   */
  static byte tableCodec(String kind, int tag) {
    if (tag != InlineMetadataCodecs.TAG_JSON_GZIP && tag != InlineMetadataCodecs.TAG_STRUCTURAL) {
      throw new UndefinedValueException(
          kind + ": inline metadata in codec " + tag + ", which this reader does not know");
    }
    return (byte) tag;
  }

  /**
   * Why an entry at version {@code current} (-1: gone) fails a check that it is at {@code read},
   * the version its writer read: {@code <kind>: gone} or {@code <kind>: version}; null if it is at
   * {@code read}.
   *
   * @throws UndefinedValueException if {@code read} is negative ({@link #checkRead})
   */
  static String versionProblem(String kind, int current, int read) {
    checkRead(kind, read);
    if (current == read) {
      return null;
    }
    if (current < 0) {
      return kind + ": gone";
    }
    checkNotAhead(kind, "version", current, read);
    return kind + ": version";
  }

  /**
   * Checks that {@code read}, what a writer read of an entry its record names (a version, or a
   * namespace's removals), is not past {@code current}, the entry's where the record lands. Both
   * only rise, and a writer reads them from a state the log held before its record, so no writer
   * sends one ahead; a reader that rejected it could part from one that gave it a meaning, and a
   * rejected record is not committed, so a later copy of it could apply once the entry caught up
   * (Bug 155 (version ahead rejected)).
   *
   * @throws UndefinedValueException if {@code read} is past {@code current}
   */
  static void checkNotAhead(String kind, String what, int current, int read) {
    if (read > current) {
      throw new UndefinedValueException(
          kind + ": " + what + " " + read + " read, past the " + current + " it is at");
    }
  }

  /**
   * Whether namespace {@code nsId}, with {@code read}, what its writer read of it (a version or
   * removals), is one the same record creates: a late-bound (negative) id with -1, which has
   * nothing to check. A concrete id goes with 0 or more. Any other pairing is none a writer sends
   * (Bug 141 (namespace at -1 unchecked)): a concrete id with -1 would skip the check on a
   * namespace that exists, and on one that is gone put a table under an id no namespace has; by
   * name, skipping the count would let a name freed later bind again.
   *
   * @throws UndefinedValueException for any other pairing, which fails the read
   */
  static boolean lateBound(String kind, int nsId, int read) {
    if (nsId >= 0 && read >= 0) {
      return false;
    }
    if (nsId < 0 && read == -1) {
      return true;
    }
    throw new UndefinedValueException(kind + ": namespace " + nsId + " read as " + read
        + " (-1 goes with a late-bound id, and only with one)");
  }

  /**
   * Why an action's check that namespace {@code nsId}'s children are at {@code read}, the version
   * its writer read, does not hold on {@code builder}, or null if it holds (a binding by the
   * namespace's version, {@link #bindingProblem}): a namespace the same record creates has no
   * version to check ({@link #lateBound}); any other is at {@code read} ({@link #versionProblem}).
   *
   * @throws UndefinedValueException for a pairing of id and version no writer sends
   */
  static String namespaceReadProblem(CatalogState.Builder builder, int nsId, int read) {
    return lateBound("namespace", nsId, read) ? null
        : versionProblem("namespace", builder.namespaceVersion(nsId), read);
  }

  /**
   * Why a versioned property change's check that namespace {@code nsId}'s properties are at {@code
   * read}, the version of them its writer read, does not hold on {@code builder}, or null if it
   * holds: a namespace the same record creates has none to check ({@link #lateBound}); any other
   * is at {@code read} ({@code namespace: properties}), or gone ({@code namespace: gone}). Its
   * children's version is not read: a create, drop or rename in the namespace leaves a property
   * change alone. Stable (S2): the properties' version only grows, and ids are never reused.
   *
   * @throws UndefinedValueException for a pairing of id and version no writer sends, or a version
   *     past the namespace's properties' where it lands
   */
  static String propertiesReadProblem(CatalogState.Builder builder, int nsId, int read) {
    if (lateBound("namespace", nsId, read)) {
      return null;
    }
    checkRead("namespace properties", read);
    int current = builder.namespacePropertiesVersion(nsId);
    if (current == read) {
      return null;
    }
    if (current < 0) {
      return "namespace: gone";
    }
    checkNotAhead("namespace", "properties version", current, read);
    return "namespace: properties";
  }

  /**
   * Why a property change by key of namespace {@code nsId} does not apply on {@code builder}, or
   * null if it does: one the same record creates (its late-bound, negative id, which the create
   * before it binds) always does; any other only where the namespace exists ({@code namespace:
   * gone}). It reads nothing else of the namespace: not its other properties, not a change of its
   * own key since (it applies after that, in log order, and its value stands), not its children.
   * Stable (S2): a namespace's id is never reused.
   */
  static String propertiesProblem(CatalogState.Builder builder, int nsId) {
    if (nsId < 0) {
      return null;
    }
    return builder.namespaceEntry(nsId) != null ? null : "namespace: gone";
  }

  /** What an action binds a name for, which decides the names it may not take. */
  enum Binds {
    NAMESPACE,
    TABLE,
    VIEW
  }

  /**
   * Whether {@code name} in namespace {@code nsId} is taken for an action that binds it for
   * {@code kind}: a child namespace's by the namespace's children; a table's or a view's by the
   * namespace's tables and views, which share one set of names (docs/VIEWS.md V7).
   */
  private static boolean nameTaken(
      CatalogState.Builder builder, int nsId, Binds kind, String name) {
    switch (kind) {
      case NAMESPACE:
        return builder.namespaceNameTaken(nsId, name);
      case TABLE:
        // a view holds a name a table may not take
        return builder.tableNameTaken(nsId, name) || builder.viewNameTaken(nsId, name);
      default:
        // a table holds a name a view may not take
        return builder.viewNameTaken(nsId, name) || builder.tableNameTaken(nsId, name);
    }
  }

  /**
   * Creates a namespace under {@code parentId}, by the condition its writer sent ({@link
   * #bindingProblem}): the parent's version as read, or its removals as read and the name free.
   */
  public static class CreateNamespaceAction implements Action {
    final int id;
    final int parentId;
    /** By name: the parent's removals as read; else its version. -1: late-bound. */
    final boolean byName;
    final int parentVersion;
    final int parentRemovals;
    final String name;

    /** A create conditioned on its parent's version, {@code parentVersion}. */
    public CreateNamespaceAction(int id, int parentId, int parentVersion, String name) {
      this(id, parentId, false, parentVersion, name);
    }

    /**
     * A create conditioned on {@code parentRead}: the parent's removals as read if {@code
     * byName}, else its version.
     */
    public CreateNamespaceAction(
        int id, int parentId, boolean byName, int parentRead, String name) {
      this.id = id;
      this.parentId = parentId;
      this.byName = byName;
      this.parentVersion = byName ? 0 : parentRead;
      this.parentRemovals = byName ? parentRead : 0;
      this.name = name;
    }

    private int parentRead() {
      return byName ? parentRemovals : parentVersion;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      // The root is a parent like any other
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      if (id == CatalogState.ROOT_ID) {
        // The root row exists in every catalog; a create names a late-bound id, so binding fails
        // first in a record
        throw new UndefinedValueException("namespace: a create of the root");
      }
      return bindingProblem(builder, parentId, byName, parentRead(), Binds.NAMESPACE, name);
    }

    @Override
    public Action bind(IdBinding ids) {
      // Resolve the parent first so a record naming itself as parent is unbound.
      int boundParentId = ids.namespace(parentId);
      return new CreateNamespaceAction(
          ids.defineNamespace(id), boundParentId, byName, parentRead(), name);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      builder.addNamespace(id, parentId, name, CatalogState.FIRST_VERSION);
      // Creating a child namespace mutates the parent's children set; bump so
      // concurrent changes of the parent's children (a sibling's create by its
      // version, the parent's drop) fail verify if they captured the pre-bump
      // version.
      builder.bumpNamespaceVersion(parentId);
    }
  }

  public static class DropNamespaceAction implements Action {
    final int id;
    final int version;

    public DropNamespaceAction(int id, int version) {
      this.id = id;
      this.version = version;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      checkRead("namespace", version);
      if (id == CatalogState.ROOT_ID) {
        // The root is never dropped, and no writer sends its drop (Bug 148 (malformed intention
        // rejected))
        throw new UndefinedValueException("namespace: a drop of the root");
      }
      return versionProblem("namespace", builder.namespaceVersion(id), version);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      // Capture parent before removing so we can bump the parent's version
      // (dropping a child mutates the parent's children set), and count the
      // name it frees there.
      CatalogState.NsEntry entry = builder.namespaceEntry(id);
      int parentId = entry != null ? entry.parentId : 0;
      builder.removeNamespace(id);
      builder.bumpNamespaceVersion(parentId);
      builder.bumpNamespaceRemovals(parentId);
    }
  }

  /**
   * Sets a property of a namespace, in the form its writer sent (catalog.proto's oneof of the two,
   * {@code fileio.catalog.property.merge}; docs/SPEC.md "Property Changes"): versioned, on the
   * version of the namespace's properties its writer read ({@link #propertiesReadProblem}); or by
   * key, wherever the namespace exists ({@link #propertiesProblem}), two sets of one key applying
   * in log order, the later one's value standing. Either moves the namespace's properties version,
   * not its children's.
   */
  public static class SetNamespacePropertyAction implements Action {
    final int namespaceId;
    /** By key; else versioned, on {@link #propertiesVersion}. */
    final boolean merge;
    /** The version of the namespace's properties its writer read; -1: late-bound. */
    final int propertiesVersion;
    final String key;
    final String value;

    /** A set by key of {@code key} on namespace {@code namespaceId}. */
    public SetNamespacePropertyAction(int namespaceId, String key, String value) {
      this(namespaceId, true, -1, key, value);
    }

    /** A versioned set, on the namespace's properties at {@code propertiesVersion}. */
    public SetNamespacePropertyAction(
        int namespaceId, int propertiesVersion, String key, String value) {
      this(namespaceId, false, propertiesVersion, key, value);
    }

    private SetNamespacePropertyAction(
        int namespaceId, boolean merge, int propertiesVersion, String key, String value) {
      this.namespaceId = namespaceId;
      this.merge = merge;
      this.propertiesVersion = propertiesVersion;
      this.key = key;
      this.value = value;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      return merge
          ? propertiesProblem(builder, namespaceId)
          : propertiesReadProblem(builder, namespaceId, propertiesVersion);
    }

    @Override
    public Action bind(IdBinding ids) {
      return new SetNamespacePropertyAction(
          ids.namespace(namespaceId), merge, propertiesVersion, key, value);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      builder.setNamespaceProperty(namespaceId, key, value);
      builder.bumpNamespacePropertiesVersion(namespaceId);
    }
  }

  /** Removes a property of a namespace, as {@link SetNamespacePropertyAction} sets one. */
  public static class RemoveNamespacePropertyAction implements Action {
    final int namespaceId;
    /** By key; else versioned, on {@link #propertiesVersion}. */
    final boolean merge;
    /** The version of the namespace's properties its writer read; -1: late-bound. */
    final int propertiesVersion;
    final String key;

    /** A removal by key of {@code key} from namespace {@code namespaceId}. */
    public RemoveNamespacePropertyAction(int namespaceId, String key) {
      this(namespaceId, true, -1, key);
    }

    /** A versioned removal, on the namespace's properties at {@code propertiesVersion}. */
    public RemoveNamespacePropertyAction(int namespaceId, int propertiesVersion, String key) {
      this(namespaceId, false, propertiesVersion, key);
    }

    private RemoveNamespacePropertyAction(
        int namespaceId, boolean merge, int propertiesVersion, String key) {
      this.namespaceId = namespaceId;
      this.merge = merge;
      this.propertiesVersion = propertiesVersion;
      this.key = key;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      return merge
          ? propertiesProblem(builder, namespaceId)
          : propertiesReadProblem(builder, namespaceId, propertiesVersion);
    }

    @Override
    public Action bind(IdBinding ids) {
      return new RemoveNamespacePropertyAction(
          ids.namespace(namespaceId), merge, propertiesVersion, key);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      builder.removeNamespaceProperty(namespaceId, key);
      builder.bumpNamespacePropertiesVersion(namespaceId);
    }
  }

  /**
   * Creates a table with a metadata file in {@code namespaceId}, by the condition its writer sent
   * ({@link #bindingProblem}): the namespace's version as read, or its removals as read and the
   * name free.
   */
  public static class CreateTableAction implements Action {
    final int id;
    final int namespaceId;
    /** By name: the namespace's removals as read; else its version. -1: late-bound. */
    final boolean byName;
    final int namespaceVersion;
    final int namespaceRemovals;
    final String name;
    final String metadataLocation;

    /** A create conditioned on its namespace's version, {@code namespaceVersion}. */
    public CreateTableAction(int id, int namespaceId, int namespaceVersion,
                             String name, String metadataLocation) {
      this(id, namespaceId, false, namespaceVersion, name, metadataLocation);
    }

    /**
     * A create conditioned on {@code namespaceRead}: the namespace's removals as read if {@code
     * byName}, else its version.
     */
    public CreateTableAction(int id, int namespaceId, boolean byName,
        int namespaceRead, String name, String metadataLocation) {
      this.id = id;
      this.namespaceId = namespaceId;
      this.byName = byName;
      this.namespaceVersion = byName ? 0 : namespaceRead;
      this.namespaceRemovals = byName ? namespaceRead : 0;
      this.name = name;
      this.metadataLocation = metadataLocation;
    }

    private int namespaceRead() {
      return byName ? namespaceRemovals : namespaceVersion;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return bindingProblem(builder, namespaceId, byName, namespaceRead(), Binds.TABLE, name) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      return bindingProblem(builder, namespaceId, byName, namespaceRead(), Binds.TABLE, name);
    }

    @Override
    public Action bind(IdBinding ids) {
      int boundNamespaceId = ids.namespace(namespaceId);
      return new CreateTableAction(ids.defineTable(id), boundNamespaceId, byName,
          namespaceRead(), name, metadataLocation);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      builder.addTable(id, namespaceId, name, CatalogState.FIRST_VERSION, metadataLocation);
      // Adding a table mutates the parent's children set; bump so concurrent
      // changes of the children (the namespace's drop, a sibling's create by its
      // version) fail verify.
      builder.bumpNamespaceVersion(namespaceId);
    }
  }

  public static class DropTableAction implements Action {
    final int id;
    final int version;

    public DropTableAction(int id, int version) {
      this.id = id;
      this.version = version;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      return versionProblem("table", builder.tableVersion(id), version);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      // Capture parent before removing so we can bump the parent's version
      // (dropping a table mutates the parent's children set), and count the
      // name it frees there.
      CatalogState.TblEntry entry = builder.tableEntry(id);
      int parentNsId = entry != null ? entry.namespaceId : 0;
      builder.removeTable(id);
      builder.bumpNamespaceVersion(parentNsId);
      builder.bumpNamespaceRemovals(parentNsId);
    }
  }

  public static class UpdateTableLocationAction implements Action {
    final int id;
    final int version;
    final String metadataLocation;

    public UpdateTableLocationAction(int id, int version, String metadataLocation) {
      this.id = id;
      this.version = version;
      this.metadataLocation = metadataLocation;
    }

    /** The update as the catalog's conflict encoding sees it. */
    TableAction table() {
      return TableAction.of(TableAction.Kind.LOCATION, id, version);
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      // A metadata file replaces the table's whole state: it applies only on the version read.
      return ConflictEncodings.admits(table(), builder);
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      return ConflictEncodings.rejection(table(), builder);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      ReplayView before = ReplayView.of(builder, id);
      // A table is a pointer table or an inline table, never both: the metadata file is now the
      // table's whole state (its writer gave every snapshot a manifest list file). Inline state
      // left behind would be read again, by an inline writer's delta and by the next checkpoint,
      // which encodes an inline table without its location, losing this commit.
      builder.removeInlineMetadata(id);
      builder.updateTableLocation(id, builder.tableVersion(id) + 1, metadataLocation);
      ConflictEncodings.observe(table(), before, builder);
    }
  }

  /**
   * A table a serializable catalog transaction read. Without refs, a read pin: it applies only on
   * the version read, whatever the encoding. With refs, a read witness (errata D12): the branches
   * and tags it read, which named on that version the snapshots its commit checked; the
   * catalog's encoding judges it by what changed since, as a table update's (a stable judgment,
   * S2), so a change that leaves them alone (a property, an expiry, another branch) need not fail
   * it. Under {@code lamport} it is the version alone.
   */
  public static class ReadTableAction implements Action {
    final int id;
    final int version;
    /** The refs a read witness read, in the writer's (name) order; empty for a read pin. */
    final List<String> refs;

    public ReadTableAction(int id, int version) {
      this(id, version, List.of());
    }

    public ReadTableAction(int id, int version, List<String> refs) {
      this.id = id;
      this.version = version;
      this.refs = List.copyOf(refs);
    }

    TableAction table() {
      return TableAction.read(id, version, refs);
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return ConflictEncodings.admits(table(), builder);
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      return ConflictEncodings.rejection(table(), builder);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      // Read actions don't modify state
    }
  }

  /** Why a table update that would change a pooled manifest's entry does not apply. */
  static final String POOL_RESTATED = "pool: restates a pooled manifest";

  /**
   * Whether {@code manifests}, a table's manifest updates as their writer sent them, add a path,
   * resolved under {@code prefix} (the table's manifest prefix where they apply), with an entry
   * that differs from the one {@code pool} (the table's pool, by path) holds for it, from the one
   * {@code back} (the entries of the lists the record brings back, by path) names for it, or from
   * the one an earlier update adds for it (SPEC_ML.md, AddManifestDelta). Every list that names a
   * path shares its entry ({@link CatalogState.Builder#addManifestToPool}), so such updates do not
   * apply ({@link #POOL_RESTATED}). An entry is resolved only if its path comes again.
   */
  static boolean restatesAnEntry(InlineDeltaCodec.DecodedDelta manifests, String prefix,
      Map<String, ManifestFile> pool, Map<String, ManifestFile> back) {
    Map<String, ManifestFile> added = new HashMap<>();
    for (InlineDeltaCodec.DeltaUpdate update : manifests.updates) {
      if (update instanceof InlineDeltaCodec.AddManifestUpdate) {
        ManifestFile manifest = ((InlineDeltaCodec.AddManifestUpdate) update).manifest;
        if (manifest == null) {
          continue;
        }
        String path = InlineDeltaCodec.resolvedPath(manifest, prefix);
        ManifestFile pooled = pool.get(path);
        if (pooled != null && !CatalogState.Builder.samePoolEntry(
            pooled, InlineDeltaCodec.resolve(manifest, prefix))) {
          return true;
        }
        ManifestFile brought = back.get(path);
        if (brought != null && !CatalogState.Builder.samePoolEntry(
            brought, InlineDeltaCodec.resolve(manifest, prefix))) {
          return true;
        }
        ManifestFile earlier = added.putIfAbsent(path, manifest);
        if (earlier != null && earlier != manifest
            && !CatalogState.Builder.samePoolEntry(InlineDeltaCodec.resolve(earlier, prefix),
                InlineDeltaCodec.resolve(manifest, prefix))) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Updates an inline table's metadata, by a delta (structured changes, {@code deltaBytes}) or
   * full metadata ({@code fullMetadata}): exactly one is non-null, and an update with neither fails
   * the read. An update that moves the table to a metadata file (an eviction) is an {@link
   * UpdateTableLocationAction}.
   */
  public static class UpdateTableInlineAction implements Action {
    final int id;
    final int version;
    final byte[] deltaBytes;         // non-null for DELTA mode
    final byte[] fullMetadata;       // non-null for FULL mode
    /** Codec for {@link #fullMetadata}. Ignored for DELTA mode. */
    final byte fullMetadataCodec;
    /**
     * Optional ML pool delta bundled with FULL mode. Non-null only when
     * {@link #fullMetadata} is non-null and the commit had staged manifest-list
     * updates that need to land atomically with the TM replacement. See
     * {@link #full(int, int, byte[], byte, byte[])}.
     */
    final byte[] mlDeltaBytes;
    /**
     * With FULL on an inline table: {@link #fullMetadata} holds the table's head with only the
     * snapshots the version it read lacks and its refs' targets, and replay keeps that version's
     * others, minus {@link #removedSnapshotIds} ({@link NativeDelta#full}). Without it, the full
     * metadata is the whole table.
     */
    final boolean headOnly;
    /** With {@link #headOnly}, the snapshots of the version it read that the update drops. */
    final long[] removedSnapshotIds;
    /**
     * Whether the update applies only on the version it names, whatever the catalog's conflict
     * encoding: an update Iceberg commits once, or a catalog transaction's update that is not an
     * inline delta, which must find the table at the version the transaction first read (errata
     * D12).
     */
    final boolean pinned;
    // The update as the catalog's conflict encoding sees it: decoded once, for verify and apply.
    private TableAction table;
    // The manifest updates a FULL update carries (mlDeltaBytes), decoded once for verify
    private InlineDeltaCodec.DecodedDelta mlDelta;

    public UpdateTableInlineAction(
        int id, int version, byte[] deltaBytes, byte[] fullMetadata, byte fullMetadataCodec) {
      this(id, version, deltaBytes, fullMetadata, fullMetadataCodec, null);
    }

    public UpdateTableInlineAction(
        int id, int version, byte[] deltaBytes, byte[] fullMetadata,
        byte fullMetadataCodec, byte[] mlDeltaBytes) {
      this(id, version, deltaBytes, fullMetadata, fullMetadataCodec, mlDeltaBytes, false);
    }

    public UpdateTableInlineAction(
        int id, int version, byte[] deltaBytes, byte[] fullMetadata,
        byte fullMetadataCodec, byte[] mlDeltaBytes, boolean pinned) {
      this(id, version, deltaBytes, fullMetadata, fullMetadataCodec, mlDeltaBytes, pinned, false,
          new long[0]);
    }

    public UpdateTableInlineAction(
        int id, int version, byte[] deltaBytes, byte[] fullMetadata,
        byte fullMetadataCodec, byte[] mlDeltaBytes, boolean pinned,
        boolean headOnly, long[] removedSnapshotIds) {
      this.headOnly = headOnly;
      this.removedSnapshotIds = removedSnapshotIds != null ? removedSnapshotIds : new long[0];
      this.id = id;
      this.version = version;
      this.deltaBytes = deltaBytes;
      this.fullMetadata = fullMetadata;
      this.fullMetadataCodec = fullMetadataCodec;
      this.mlDeltaBytes = mlDeltaBytes;
      this.pinned = pinned;
    }

    /** This update, applying only on the version it names ({@link #pinned}). */
    public UpdateTableInlineAction pin() {
      return new UpdateTableInlineAction(
          id, version, deltaBytes, fullMetadata, fullMetadataCodec, mlDeltaBytes,
          true, headOnly, removedSnapshotIds).bringingBack(broughtBack).importing(imported);
    }

    // A re-inlined pointer table's blocks whose pages its writer put (SNAPSHOT_PAGING.md,
    // "Re-inlining"), installed as sealed
    List<SnapshotPages.SealedBlock> imported = List.of();
    // The head of a full update with imported blocks, as their check decoded it
    private volatile TableFields importedHead;
    // The id counters of a full update's head, as their check read them
    private volatile IdCounters headCounters;

    /** This full update of a pointer table, installing {@code blocks} as its sealed blocks. */
    public UpdateTableInlineAction importing(List<SnapshotPages.SealedBlock> blocks) {
      this.imported = List.copyOf(blocks);
      return this;
    }

    // The sealed snapshots the update brings back inline before it applies, each with its proof
    // (SNAPSHOT_PAGING.md, "Bringing a sealed snapshot back")
    List<SnapshotPages.BroughtBack> broughtBack = List.of();

    /** This update, bringing {@code back} inline first. */
    public UpdateTableInlineAction bringingBack(List<SnapshotPages.BroughtBack> back) {
      this.broughtBack = List.copyOf(back);
      return this;
    }

    /** The ids it brings back. */
    private Set<Long> broughtBackIds() {
      Set<Long> ids = new HashSet<>();
      for (SnapshotPages.BroughtBack back : broughtBack) {
        ids.add(back.snapshotId);
      }
      return ids;
    }

    /**
     * This FULL update of an inline table as head only ({@link #headOnly}): its metadata holds only
     * the snapshots its base lacks and its refs' targets, and it drops {@code removed} of its
     * base's.
     */
    public UpdateTableInlineAction headOnly(long[] removed) {
      return new UpdateTableInlineAction(
          id, version, deltaBytes, fullMetadata, fullMetadataCodec, mlDeltaBytes,
          pinned, true, removed).bringingBack(broughtBack).importing(imported);
    }

    /** Creates an UpdateTableInlineAction in DELTA mode (codec inherited from base). */
    public static UpdateTableInlineAction delta(int id, int version, byte[] deltaBytes) {
      return new UpdateTableInlineAction(id, version, deltaBytes, null, (byte) 0);
    }

    /** Creates an UpdateTableInlineAction in FULL mode with an explicit codec. */
    public static UpdateTableInlineAction full(
        int id, int version, byte[] fullMetadata, byte fullMetadataCodec) {
      return new UpdateTableInlineAction(id, version, null, fullMetadata, fullMetadataCodec);
    }

    /**
     * Creates an UpdateTableInlineAction in FULL mode that also carries an ML
     * pool delta. Used when the commit goes in full (re-inlining, a delta too large,
     * or one delta encoding cannot express) and has manifest-list updates that must
     * land in the per-table pool atomically with the TM replacement.
     */
    public static UpdateTableInlineAction full(
        int id, int version, byte[] fullMetadata, byte fullMetadataCodec, byte[] mlDeltaBytes) {
      return new UpdateTableInlineAction(
          id, version, null, fullMetadata, fullMetadataCodec, mlDeltaBytes);
    }

    /** The update as the catalog's conflict encoding sees it. */
    TableAction table() {
      if (table == null) {
        table = deltaBytes != null
            ? TableAction.delta(id, version, deltaBytes, pinned).bringingBack(broughtBack)
            : TableAction.of(TableAction.Kind.FULL, id, version);
      }
      return table;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      // The table's version must be the one the update read, unless the catalog's conflict
      // encoding admits a delta on a version that changed since, finalized where it lands; its
      // manifest updates must leave every pooled entry as it is; and snapshot paging must leave
      // it what it needs. Explain's checks, in its order, so a record fails the read in both or
      // in neither.
      return explain(builder) == null;
    }

    /**
     * Why the update needs a sealed snapshot's content without carrying it, or null
     * (SNAPSHOT_PAGING.md, "Bringing a sealed snapshot back"): a delta's parent, ref target or
     * window, or, past the version it read, a block the sealing line crossed since then ({@link
     * SnapshotSealing#reason}, which a table whose sealed snapshots have all come back or expired
     * meets too); a head-only full update that holds a snapshot the table keeps sealed (its writer
     * sends only the snapshots its base lacks, and a sealed one comes back only with its proof).
     */
    private String sealedSnapshotNeeded(CatalogState.Builder builder) {
      boolean sealed = !builder.sealedBlocks(id).isEmpty();
      if (!builder.isInlineTable(id) || !sealed && !broughtBack.isEmpty()) {
        return broughtBack.isEmpty() ? null : "sealed: brings back a snapshot of no sealed block";
      }
      String prefix = builder.manifestListPrefix(id);
      Map<String, Map.Entry<Long, ManifestFile>> earlier = new HashMap<>();
      for (SnapshotPages.BroughtBack back : broughtBack) {
        if (!back.proves(builder.sealedBlockOf(id, back.snapshotId), prefix != null ? prefix : "")) {
          return "sealed: no proof of snapshot " + back.snapshotId;
        }
        // Its list joins the pool, whose entries never change (Bug 130 (bring-back restates
        // pooled manifest)): a list from before a v3 upgrade, whose manifest a later inline list
        // pools with row ids; so do the lists brought back before it, which may name its
        // manifests with other entries, each list sealed in its own page (Bug 184 (replay kept
        // restated brought-back entry)). A later version's pool may have lost a path, so only
        // the record's base admits it (Landing.unmergeable; Bug 185 (late copy passed pool check))
        String restated = SnapshotPages.restatedByLeaf(builder, id, back, prefix, earlier);
        if (restated != null) {
          return "sealed: snapshot " + back.snapshotId + " restates " + restated;
        }
      }
      Set<Long> back = broughtBackIds();
      if (deltaBytes != null) {
        return SnapshotSealing.reason(
            table().delta(), ReplayView.of(builder, id).table(), builder, id, back,
            builder.tableVersion(id) != version);
      }
      if (fullMetadata != null && headOnly && sealed) {
        Chain<Snapshot> sent =
            InlineMetadataCodecs.byTag(fullMetadataCodec).decodeFields(fullMetadata).snapshots;
        for (int i = 0; i < sent.size(); i++) {
          if (!back.contains(sent.keyAt(i)) && builder.sealedBlockOf(id, sent.keyAt(i)) != null) {
            return "sealed: a full update holds sealed snapshot " + sent.keyAt(i);
          }
        }
      }
      return null;
    }

    /**
     * Checks that a delta on the version its writer read names only what the table holds there
     * ({@link Landing#unresolved}): the prefix its manifests' names are under, the parent whose
     * summary entries a snapshot takes, the parent list whose manifests it removes by index.
     * Sealing keeps a table's version, so the table there is as its writer read it (a sealed
     * snapshot the delta needs is {@link #sealedSnapshotNeeded}'s), and a writer names only what
     * it read: no writer sends a delta that names what its base lacks (Bug 154 (unresolved delta
     * on base rejected)). Past its base, the same names are a merge it cannot make ({@link
     * Landing#unmergeable}).
     *
     * @throws UndefinedValueException for a delta on its base that names what the table lacks
     */
    private void checkResolved(CatalogState.Builder builder) {
      if (deltaBytes == null) {
        return;
      }
      ReplayView landing = ReplayView.of(builder, id);
      if (!landing.exists() || !landing.inline() || landing.version() != version) {
        return;
      }
      String unresolved =
          Landing.unresolved(table().delta(), landing.table(), builder, id, broughtBack);
      if (unresolved != null) {
        throw new UndefinedValueException(
            "delta: on version " + version + " of table " + id + ", which it read, " + unresolved);
      }
    }

    /**
     * Checks that a delta's manifest updates name only the inline-ML snapshots it adds, each after
     * its AddSnapshot: a writer sends a delta's lists for those alone (LogCatalog's sendsList,
     * attachManifestDelta). Replay applied one naming a snapshot whose list is a file, one before
     * its snapshot's AddSnapshot, and one naming a snapshot the table held: each gave that snapshot
     * an inline list, its parent's changed, which a snapshot whose list is a file has none of and a
     * snapshot's list never changes (Bug 203 (manifest update off a new inline list)). The record
     * alone decides it, so the read fails on any state.
     *
     * @throws UndefinedValueException for any other
     */
    private void checkManifestUpdates() {
      if (deltaBytes == null) {
        return;
      }
      Set<Long> added = new HashSet<>();
      Set<Long> inline = new HashSet<>();
      for (InlineDeltaCodec.DeltaUpdate update : table().delta().updates) {
        long snapshotId;
        if (update instanceof InlineDeltaCodec.AddSnapshotUpdate) {
          InlineDeltaCodec.AddSnapshotUpdate add = (InlineDeltaCodec.AddSnapshotUpdate) update;
          added.add(add.snapshotId);
          if (add.manifestListSuffix.isEmpty()) {
            inline.add(add.snapshotId);
          }
          continue;
        } else if (update instanceof InlineDeltaCodec.AddManifestUpdate) {
          snapshotId = ((InlineDeltaCodec.AddManifestUpdate) update).snapshotId;
        } else if (update instanceof InlineDeltaCodec.RemoveManifestUpdate) {
          snapshotId = ((InlineDeltaCodec.RemoveManifestUpdate) update).snapshotId;
        } else {
          continue;
        }
        if (!inline.contains(snapshotId)) {
          throw new UndefinedValueException(
              "delta: a manifest update of snapshot " + snapshotId
                  + (added.contains(snapshotId)
                      ? ", whose list is a file"
                      : ", which no AddSnapshot before it adds")
                  + ", which no writer sends");
        }
      }
    }

    /**
     * Checks that a delta's table held inline metadata on the version its writer read. A pointer
     * table holds none for a delta to change, and an eviction moves the table's version, so the
     * table there is as its writer read it: a pointer table, which a writer brings back inline with
     * full metadata (LogCatalog), never a delta. Replay admitted one and applied it as nothing
     * (Bug 204 (delta on pointer table admitted)).
     *
     * @throws UndefinedValueException for a delta on the version it read of a pointer table
     */
    private void checkDeltaOnInline(CatalogState.Builder builder) {
      if (deltaBytes != null && builder.tableEntry(id) != null
          && builder.tableVersion(id) == version && !builder.isInlineTable(id)) {
        throw new UndefinedValueException(
            "delta: on version " + version + " of table " + id + ", which it read, a table whose"
                + " metadata is in a file");
      }
    }

    /**
     * Checks that the update carries a delta or full metadata. No writer sends neither, and a newer
     * writer's payload in a field this reader does not know would decode as neither, where a reader
     * knowing the field would apply it (Bug 147 (empty update rejected)).
     *
     * @throws UndefinedValueException for an update with neither
     */
    private void checkPayload() {
      if (deltaBytes == null && fullMetadata == null) {
        throw new UndefinedValueException(
            "update: table " + id + " with no payload this reader knows");
      }
    }

    /**
     * Checks that a delta's property changes by key ({@code merged_properties}) are ones a writer
     * sends: in a delta of properties alone, none of them versioned, and not pinned ({@link
     * TableChange#mergedPropertiesProblem}). A writer that merges sends its change of properties
     * alone so, and no other change; replay judges the delta by the form, so a value no writer
     * sends would be judged by a meaning a later writer may not give it.
     *
     * @throws UndefinedValueException for a property change by key no writer sends
     */
    private void checkMergedProperties() {
      if (deltaBytes == null) {
        return;
      }
      List<InlineDeltaCodec.DeltaUpdate> updates = table().delta().updates;
      String problem = TableChange.mergedPropertiesProblem(updates);
      if (problem == null && pinned && TableChange.propertiesAlone(updates)) {
        for (InlineDeltaCodec.DeltaUpdate update : updates) {
          if (update instanceof InlineDeltaCodec.SetPropertiesUpdate
              && ((InlineDeltaCodec.SetPropertiesUpdate) update).merge) {
            problem = "a property change by key in a pinned delta";
          }
        }
      }
      if (problem != null) {
        throw new UndefinedValueException("delta: of table " + id + ", " + problem);
      }
    }

    /**
     * Whether this is a head-only full update ({@link #headOnly}) of a table that is not inline,
     * which holds no snapshots to keep: it does not apply. Writers send one only for an inline
     * table, at the version they read, where it lands (a full update is pinned).
     */
    private boolean headOnlyOnAPointerTable(CatalogState.Builder builder) {
      return headOnly && fullMetadata != null && !builder.isInlineTable(id);
    }

    /**
     * Checks, for an update the encoding admitted, that it is no head-only full update of a table
     * that is not inline ({@link #headOnlyOnAPointerTable}). A full update applies only on the
     * version its writer read, where the table is as the writer read it, so such an update is one
     * no writer sends (CatalogMutation refuses it as it stages), which a later writer could give a
     * meaning (Bug 151 (head-only pointer update rejected)).
     *
     * @throws UndefinedValueException for a head-only full update of a table that is not inline
     */
    private void checkHeadOnly(CatalogState.Builder builder) {
      if (headOnlyOnAPointerTable(builder)) {
        throw new UndefinedValueException(
            "full: head only, of table " + id + ", which its writer read as a pointer table");
      }
    }

    /**
     * Checks, for an update the encoding admitted on an inline table, that it numbers each schema
     * and spec it adds past the table's last assigned schema and spec ids and lowers neither
     * ({@link IdCounters}). A delta that adds schemas or specs, and a full update, apply only on
     * the version their writer read (the merge refuses a delta that numbers a new schema, spec or
     * sort order past its base, and a full update is pinned), where the table is as the writer read
     * it, and the writer's builder numbers past its counters and carries them, so such an update is
     * one no writer sends: it fails the read rather than being rejected (Bug 189 (reused schema id
     * regenerates)). A full update's head is decoded for its counters, so a head the parser
     * refuses (a counter below the head's highest id) fails the read here too.
     *
     * @throws UndefinedValueException for an update that renumbers an id or lowers a counter
     */
    private void checkIdCounters(CatalogState.Builder builder) {
      InlineTable current = builder.inlineTable(id);
      if (current == null) {
        return; // a pointer table, whose ids replay does not hold, or one a record re-inlines
      }
      String renumbered;
      if (deltaBytes != null) {
        List<InlineDeltaCodec.DeltaUpdate> updates = table().delta().updates;
        if (!IdCounters.addsAny(updates)) {
          return;
        }
        renumbered = IdCounters.of(current.fields()).renumbered(updates);
      } else if (fullMetadata != null) {
        IdCounters head = headCounters;
        if (head == null) {
          TableFields decoded = importedHead;
          head = IdCounters.of(decoded != null ? decoded
              : InlineMetadataCodecs.byTag(fullMetadataCodec).decodeFields(fullMetadata));
          headCounters = head;
        }
        renumbered = current.idCounters().renumbered(head);
      } else {
        return;
      }
      if (renumbered != null) {
        throw new UndefinedValueException(
            "table: update of table " + id + " " + renumbered + ", which no writer does");
      }
    }

    /**
     * Why the update does not apply. A sealed snapshot it needed comes first (Bug 129 (sealed
     * rejections misattributed)): where one is, what an encoding's judgment or the merge read
     * of the table lacked it, and its reason (a merge's parent "gone", a window's parent "not an
     * ancestor") would count a record paging rejected as a conflict. Then a delta on its base
     * that names what the table lacks fails the read ({@link #checkResolved}). A delta admitted
     * past its base on a parent the sealing line had passed then, which its base may have held
     * sealed ({@link SnapshotSealing#parentBehindTheLine}), comes after the encoding and the
     * merge, which read a table that holds the parent: a record either refuses keeps its
     * reason. Import blocks the table where it lands cannot take ({@link #imports}) come last.
     */
    @Override
    public String explain(CatalogState.Builder builder) {
      checkPayload();
      checkMergedProperties();
      checkManifestUpdates();
      // A version no writer reads fails the read before any check of the state rejects it
      checkRead("table", version);
      int current = builder.tableVersion(id);
      if (current >= 0) {
        checkNotAhead("table", "version", current, version);
      }
      checkDeltaOnInline(builder);
      String needed = sealedSnapshotNeeded(builder);
      if (needed != null) {
        return needed;
      }
      checkResolved(builder);
      String why = ConflictEncodings.rejection(table(), builder);
      if (why != null) {
        return why;
      }
      if (deltaBytes != null && builder.tableVersion(id) != version) {
        // admitted past its base on a parent that its base may have held sealed: after the
        // encoding, which read a table that holds the parent, and the merge
        String behind = SnapshotSealing.parentBehindTheLine(
            table().delta(), ReplayView.of(builder, id).table(), builder, broughtBackIds());
        if (behind != null) {
          return behind;
        }
      }
      checkHeadOnly(builder);
      checkIdCounters(builder);
      if (restatesPooledManifest(builder)) {
        return POOL_RESTATED;
      }
      return imports(builder);
    }

    /**
     * Whether the update's manifest updates (a delta's, or those a FULL update carries) add a path
     * with an entry that differs from the one the table's pool holds for it, from the one a list
     * the record brings back names for it, or from the one an earlier update of the record adds for
     * it (SPEC_ML.md, AddManifestDelta). Every list that names a path shares its entry, and the
     * brought-back lists join the pool first ({@link SnapshotSealing#bringBack}), so such an update
     * would change lists that never change, or pool one of two entries over the other (a retried
     * transaction's two snapshots naming one manifest at different sequence numbers; Bug 184
     * (replay kept restated brought-back entry): a list giving row ids to a manifest a list from
     * before a v3 upgrade names without them, its snapshot sealed and the manifest out of the
     * pool): it does not apply. Writers never send one (an update that would change a pooled entry
     * evicts the table: LogCatalog's restatesAManifest).
     *
     * <p>The pool holds a path only while an inline list names it, so the check reads what a later
     * version may say otherwise of. A delta admitted on a version past its base brings nothing back
     * and adds, of the manifests other snapshots wrote, only those its parent's inline list names,
     * which the pool holds with that list's entry wherever it lands ({@link Landing#unmergeable});
     * so the check says of a record what it said of an earlier copy (S2; Bug 185 (late copy passed
     * pool check)). A manifest the delta's own snapshots wrote is new to the table, on its writer's
     * word (Iceberg names each by a fresh UUID), and Landing refuses one the pool holds. The
     * check compares entries as their writer sent them: finalizing moves only sequence numbers and
     * row ids past its base's, which no pooled entry has.
     *
     * <p>A full update that brings a pointer table back inline is judged alike: the table has no
     * pool there and the update brings nothing back ({@link #sealedSnapshotNeeded}), so its lists
     * must agree among themselves, their names resolved under the prefix the table takes as it
     * comes back. Replay judged none of them, and pooled the later of two entries, where the
     * replay check threw (Bug 197 (pool unchecked on create, re-inline)). A delta's lists apply
     * only where its table is inline.
     */
    private boolean restatesPooledManifest(CatalogState.Builder builder) {
      InlineDeltaCodec.DecodedDelta manifests;
      if (deltaBytes != null) {
        manifests = builder.isInlineTable(id) ? table().delta() : null;
      } else if (mlDeltaBytes != null && fullMetadata != null) {
        if (mlDelta == null) {
          mlDelta = InlineDeltaCodec.decodeDelta(mlDeltaBytes);
        }
        manifests = mlDelta;
      } else {
        return false;
      }
      if (manifests == null) {
        return false;
      }
      // a table coming back inline takes its metadata directory as its prefix, as apply gives it
      String prefix = builder.manifestListPrefix(id);
      if (prefix == null) {
        prefix = manifests.namesUnderPrefix()
            ? CatalogState.manifestPrefix(InlineTable.ofBytes(fullMetadata, fullMetadataCodec))
            : "";
      }
      // the entries of the lists the record brings back, resolved, which join the pool first
      Map<String, ManifestFile> back = broughtBack.isEmpty()
          ? Map.of()
          : SnapshotPages.broughtBackEntries(broughtBack, prefix);
      return restatesAnEntry(manifests, prefix, builder.manifestPool(id), back);
    }

    /**
     * Why its imported blocks do not apply, or null: only a full update of a pointer table (it
     * comes back inline) in a catalog that pages imports blocks, each sealed at the version the
     * update makes (its pages are named for it, so a crashed import's pages are garbage once the
     * table passes it), in ascending order.
     */
    private String imports(CatalogState.Builder builder) {
      if (imported.isEmpty()) {
        return null;
      }
      if (fullMetadata == null || headOnly || builder.isInlineTable(id)
          || builder.snapshotBlock() == 0) {
        return "import: blocks with no pointer table's full update in a paged catalog";
      }
      long last = -1;
      Set<Long> ids = new HashSet<>();
      for (SnapshotPages.SealedBlock block : imported) {
        if (block.version != version + 1) {
          return "import: block " + block.block + " is not of version " + (version + 1);
        }
        if (block.block <= last || block.liveIds.length == 0) {
          return "import: block " + block.block + " out of order or empty";
        }
        last = block.block;
        for (long id : block.liveIds) {
          if (!ids.add(id)) {
            return "import: snapshot " + id + " in two blocks";
          }
        }
      }
      // Replay never reads the pages: it takes their snapshots on the writer's word, but they
      // must be apart from the head's, and no ref may target one (a ref's target is inline).
      // The head decoded here is the one apply installs.
      TableFields head = importedHead;
      if (head == null) {
        head = InlineMetadataCodecs.byTag(fullMetadataCodec).decodeFields(fullMetadata);
        importedHead = head;
      }
      for (int i = 0; i < head.snapshots.size(); i++) {
        if (ids.contains(head.snapshots.keyAt(i))) {
          return "import: snapshot " + head.snapshots.keyAt(i) + " both imported and inline";
        }
      }
      for (Map.Entry<String, org.apache.iceberg.SnapshotRef> ref : head.refs.entrySet()) {
        if (ids.contains(ref.getValue().snapshotId())) {
          return "import: ref " + ref.getKey() + " targets an imported snapshot";
        }
      }
      return null;
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      if (!broughtBack.isEmpty()) {
        SnapshotSealing.bringBack(builder, id, broughtBack);
      }
      ReplayView before = ReplayView.of(builder, id);
      // The table's next version: its version where the record lands, which is the one the update
      // read unless a conflict encoding admitted it on a later one.
      int next = builder.tableVersion(id) + 1;
      if (deltaBytes != null) {
        // DELTA mode: apply structured changes to current inline metadata, which keeps its codec
        // (codec changes only happen via FULL re-inline). The ML updates go to the builder's
        // manifest pool; on a version later than the one the update read, the delta's late-bound
        // fields are finalized there (Landing). Every delta replays on the table's fields
        // (NativeDelta), which build no metadata of the whole table.
        InlineTable current = builder.inlineTable(id);
        if (current != null && builder.tableEntry(id) != null) {
          boolean stale = next - 1 != version;
          String location = builder.inlineLocation(id);
          InlineDeltaCodec.DecodedDelta delta = table().delta();
          // where verify found it lands past its base, as it found it (taken, so not kept on)
          Landing kept = table().takeLanding(builder);
          TableFields applied =
              NativeDelta.apply(current.fields(), delta, builder, id, stale, location,
                  stale ? kept : null);
          applied = SnapshotSealing.seal(
              builder, id, next, applied, current.fields().lastSequenceNumber);
          builder.updateInlineTable(id, next, InlineTable.ofFields(applied, current.codec()));
        }
      } else if (fullMetadata != null) {
        // FULL mode. On an inline table the record holds the table's head with only the snapshots
        // the version it read lacks, and its refs' targets, and names those of that version's it
        // drops: replay keeps the others (NativeDelta.full), never building the whole table from
        // the record. On a pointer table it holds the whole table, which returns to inline storage.
        // Either way the manifest pool is kept (an eviction, UpdateTableLocation, clears it), and
        // the bundled manifest updates (if any) land the new
        // snapshots' lists with the metadata: a full-mode commit carries them whenever it adds an
        // inline-ML snapshot or names one the table has no list for (Bug 62).
        CatalogState.TblEntry old = builder.tableEntry(id);
        if (old != null) {
          InlineTable current = builder.inlineTable(id);
          // A head-only update merges when its table is first read (verify admits one only on an
          // inline table): replay decodes no table's metadata that it does not need
          TableFields head = importedHead;
          InlineTable after = headOnly && current != null
              ? InlineTable.ofHeadOnly(
                  current, fullMetadata, fullMetadataCodec, removedSnapshotIds, headCounters)
              : head != null && !imported.isEmpty()
                  ? InlineTable.ofDecoded(fullMetadata, fullMetadataCodec, head)
                  : InlineTable.ofBytes(fullMetadata, fullMetadataCodec);
          builder.updateInlineTable(id, next, after);
          // A re-inlined table's history, as its writer put it in import pages
          for (SnapshotPages.SealedBlock block : imported) {
            builder.setSealedBlock(id, block);
          }
          if (mlDeltaBytes != null) {
            InlineDeltaCodec.applyManifestsOnly(mlDeltaBytes, builder, id, after.fields());
          }
          // The lists of the snapshots the table no longer has, and the pool entries no list
          // names any more: a delta drops them with its RemoveSnapshotsUpdate (applyDelta); a full
          // update may drop snapshots too (one a delta cannot express), and orphaned lists would
          // name files storage GC may delete. Only
          // a table with inline lists has any, so a table without decodes nothing here.
          Set<Long> existingRefs = builder.snapshotManifestKeys(id);
          if (!existingRefs.isEmpty()) {
            TableFields fields = after.fields();
            for (Long staleId : existingRefs) {
              if (fields.snapshot(staleId) == null) {
                builder.removeSnapshotManifests(id, staleId);
              }
            }
          }
          // The sealed snapshots it drops leave their blocks; then the blocks its last sequence
          // number passed seal (SNAPSHOT_PAGING.md)
          if (headOnly && removedSnapshotIds != null) {
            List<Long> removed = new ArrayList<>(removedSnapshotIds.length);
            for (long removedId : removedSnapshotIds) {
              removed.add(removedId);
            }
            SnapshotSealing.expire(builder, id, removed);
          }
          if (builder.snapshotBlock() > 0) {
            TableFields fields = after.fields();
            long beforeLast = current != null ? current.fields().lastSequenceNumber : -1L;
            TableFields sealedFields =
                SnapshotSealing.seal(builder, id, next, fields, beforeLast);
            if (sealedFields != fields) {
              builder.updateInlineTable(id, next, InlineTable.ofFields(sealedFields, after.codec()));
            }
          }
        }
      }
      ConflictEncodings.observe(table(), before, builder);
    }
  }

  /**
   * Creates an inline table (metadata stored in catalog, not external file), by the condition its
   * writer sent, as {@link CreateTableAction}.
   */
  public static class CreateTableInlineAction implements Action {
    final int id;
    final int namespaceId;
    /** By name: the namespace's removals as read; else its version. -1: late-bound. */
    final boolean byName;
    final int namespaceVersion;
    final int namespaceRemovals;
    final String name;
    final byte[] metadata;
    /** Codec used to encode {@link #metadata}. */
    final byte metadataCodec;
    /**
     * Optional initial manifest-pool delta. Set when an inline-ML
     * create-transaction commits with one or more staged snapshots — apply()
     * routes these entries through {@link InlineDeltaCodec#applyManifestsOnly}
     * so the per-table manifest pool and per-snapshot ref list are populated
     * atomically with the table create. {@code null} for non-inline-ML
     * creates and for inline-ML creates with no snapshots.
     */
    final byte[] deltaBytes;

    public CreateTableInlineAction(
        int id, int namespaceId, int namespaceVersion,
        String name, byte[] metadata, byte metadataCodec) {
      this(id, namespaceId, namespaceVersion, name, metadata,
          metadataCodec, null);
    }

    public CreateTableInlineAction(
        int id, int namespaceId, int namespaceVersion,
        String name, byte[] metadata, byte metadataCodec, byte[] deltaBytes) {
      this(id, namespaceId, false, namespaceVersion, name, metadata, metadataCodec,
          deltaBytes);
    }

    /**
     * A create conditioned on {@code namespaceRead}: the namespace's removals as read if {@code
     * byName}, else its version.
     */
    public CreateTableInlineAction(
        int id, int namespaceId, boolean byName, int namespaceRead,
        String name, byte[] metadata, byte metadataCodec, byte[] deltaBytes) {
      this.id = id;
      this.namespaceId = namespaceId;
      this.byName = byName;
      this.namespaceVersion = byName ? 0 : namespaceRead;
      this.namespaceRemovals = byName ? namespaceRead : 0;
      this.name = name;
      this.metadata = metadata;
      this.metadataCodec = metadataCodec;
      this.deltaBytes = deltaBytes;
    }

    private int namespaceRead() {
      return byName ? namespaceRemovals : namespaceVersion;
    }

    // The manifest updates it carries (deltaBytes), decoded once for verify
    private InlineDeltaCodec.DecodedDelta manifests;

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    /** Why its name does not bind ({@link #binding}), then why its lists do not apply. */
    @Override
    public String explain(CatalogState.Builder builder) {
      String problem = binding(builder);
      if (problem != null) {
        return problem;
      }
      return restatesAManifest() ? POOL_RESTATED : null;
    }

    /** Why its name does not bind on {@code builder} ({@link #bindingProblem}), or null. */
    String binding(CatalogState.Builder builder) {
      return bindingProblem(builder, namespaceId, byName, namespaceRead(), Binds.TABLE, name);
    }

    /**
     * Whether its manifest updates add one path with two entries ({@link #restatesAnEntry}): the
     * table is new, with no pool, and the record brings nothing back, so its lists must agree
     * among themselves, as an update's must where its table is inline; their names resolve under
     * the prefix apply gives the table. Writers send none (a create that would writes a metadata
     * file: LogCatalog's restatesAManifest). Replay judged none, and pooled the later of two
     * entries, where the replay check threw (Bug 197 (pool unchecked on create, re-inline)).
     */
    private boolean restatesAManifest() {
      if (deltaBytes == null) {
        return false;
      }
      if (manifests == null) {
        manifests = InlineDeltaCodec.decodeDelta(deltaBytes);
      }
      String prefix = manifests.namesUnderPrefix()
          ? CatalogState.manifestPrefix(InlineTable.ofBytes(metadata, metadataCodec))
          : "";
      return restatesAnEntry(manifests, prefix, Map.of(), Map.of());
    }

    @Override
    public Action bind(IdBinding ids) {
      int boundNamespaceId = ids.namespace(namespaceId);
      return new CreateTableInlineAction(
          ids.defineTable(id), boundNamespaceId, byName, namespaceRead(), name,
          metadata, metadataCodec, deltaBytes);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      // The table's manifest prefix, its metadata directory, which its manifests' names are
      // relative to while it stays inline; a checkpoint copies it.
      builder.addInlineTable(
          id, namespaceId, name, CatalogState.FIRST_VERSION, metadata, metadataCodec,
          CatalogState.manifestPrefix(InlineTable.ofBytes(metadata, metadataCodec)));
      if (deltaBytes != null) {
        // Inline-ML create: land the manifest lists of the create transaction's snapshots,
        // the way a full-mode update does. Decodes the just-stored metadata so each snapshot's
        // list builds on its parent's, and registers every inline snapshot, including one
        // with no manifest updates of its own.
        InlineDeltaCodec.applyManifestsOnly(
            deltaBytes, builder, id, InlineMetadataCodecs.byTag(metadataCodec), metadata);
      }
      // Adding a table mutates the parent's children set; bump so concurrent
      // ns mutations fail verify. Same rule as CreateTableAction.
      builder.bumpNamespaceVersion(namespaceId);
    }
  }

  /**
   * Renames a table in place: the table id stays put, only the
   * {@code (namespace, name)} pair changes. Inline state (manifest pool, snapshot
   * manifest refs, inline TM bytes) is id-keyed and follows by construction.
   *
   * <p>Verification: source {@code tbl_v} must match (catches concurrent drop /
   * update / rename of the same id), and the new name binds as a create's does
   * ({@link #bindingProblem}), by the condition its writer sent: the destination
   * namespace's version as read, or its removals as read and the name free;
   * {@code -1} when the destination was created in this same transaction
   * (late-bound), mirroring {@link CreateTableAction}.
   *
   * <p>Apply bumps the source and destination namespaces' children-set version,
   * matching the rule for {@link CreateTableAction} / {@link DropTableAction}, and
   * counts the name it frees in the source namespace (its removals), whichever
   * namespace it moves to. See SPEC_TM.md "Rename" and design.md "Operation ×
   * Operation Conflict Matrix".
   */
  public static class RenameTableAction implements Action {
    final int id;
    final int version;
    final int newNamespaceId;
    /** By name: the destination's removals as read; else its version. -1: late-bound. */
    final boolean byName;
    final int newNamespaceVersion;
    final int newNamespaceRemovals;
    final String newName;

    /** A rename conditioned on its destination's version, {@code newNamespaceVersion}. */
    public RenameTableAction(
        int id, int version, int newNamespaceId, int newNamespaceVersion, String newName) {
      this(id, version, newNamespaceId, false, newNamespaceVersion, newName);
    }

    /**
     * A rename conditioned on {@code newNamespaceRead}: the destination's removals as read if
     * {@code byName}, else its version.
     */
    public RenameTableAction(int id, int version, int newNamespaceId, boolean byName,
        int newNamespaceRead, String newName) {
      this.id = id;
      this.version = version;
      this.newNamespaceId = newNamespaceId;
      this.byName = byName;
      this.newNamespaceVersion = byName ? 0 : newNamespaceRead;
      this.newNamespaceRemovals = byName ? newNamespaceRead : 0;
      this.newName = newName;
    }

    private int newNamespaceRead() {
      return byName ? newNamespaceRemovals : newNamespaceVersion;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      // Source tbl_v must match. Catches concurrent drop / update / rename of
      // the same id.
      if (versionProblem("table", builder.tableVersion(id), version) != null) {
        return false;
      }
      // The new name binds as a create's: by the destination's version (any
      // CreateTable / DropTable / RenameTable there bumps it), or by name.
      return bindingProblem(
          builder, newNamespaceId, byName, newNamespaceRead(), Binds.TABLE, newName) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      String problem = versionProblem("table", builder.tableVersion(id), version);
      return problem != null ? problem
          : bindingProblem(builder, newNamespaceId, byName, newNamespaceRead(), Binds.TABLE, newName);
    }

    @Override
    public Action bind(IdBinding ids) {
      return new RenameTableAction(
          id, version, ids.namespace(newNamespaceId), byName, newNamespaceRead(), newName);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      ReplayView before = ReplayView.of(builder, id);
      CatalogState.TblEntry old = builder.tableEntry(id);
      int oldNsId = old != null ? old.namespaceId : 0;
      builder.renameTable(id, newNamespaceId, newName, version + 1);
      // A handle to the old name cannot commit to the renamed table: every encoding sees a change.
      ConflictEncodings.observe(
          TableAction.of(TableAction.Kind.RENAME, id, version), before, builder);
      // Renaming mutates the source ns's children set (table left) and the
      // destination ns's children set (table arrived). Bump both, exactly like
      // DropTable + CreateTable would have, and count the name it frees in the
      // source, even when the destination is the same namespace.
      builder.bumpNamespaceVersion(oldNsId);
      builder.bumpNamespaceRemovals(oldNsId);
      if (newNamespaceId != oldNsId) {
        builder.bumpNamespaceVersion(newNamespaceId);
      }
    }
  }

  /**
   * Creates a view in {@code namespaceId} with its whole metadata (a file's location, or inline),
   * by the condition its writer sent ({@link #bindingProblem}): the namespace's version as read, or
   * its removals as read and the name free of tables and views alike (docs/VIEWS.md V7). Apply
   * bumps the namespace's version, so a drop of it staged on a read without the view fails (V8).
   */
  public static class CreateViewAction implements Action {
    final int id;
    final int namespaceId;
    /** By name: the namespace's removals as read; else its version. -1: late-bound. */
    final boolean byName;
    final int namespaceRead;
    final String name;
    final CatalogState.ViewMetadataRef metadata;

    public CreateViewAction(int id, int namespaceId, boolean byName,
        int namespaceRead, String name, CatalogState.ViewMetadataRef metadata) {
      this.id = id;
      this.namespaceId = namespaceId;
      this.byName = byName;
      this.namespaceRead = namespaceRead;
      this.name = name;
      this.metadata = metadata;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      checkViewMetadata(metadata);
      return bindingProblem(builder, namespaceId, byName, namespaceRead, Binds.VIEW, name) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      checkViewMetadata(metadata);
      return bindingProblem(builder, namespaceId, byName, namespaceRead, Binds.VIEW, name);
    }

    @Override
    public Action bind(IdBinding ids) {
      int boundNamespaceId = ids.namespace(namespaceId);
      return new CreateViewAction(ids.defineView(id), boundNamespaceId, byName,
          namespaceRead, name, metadata);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      builder.addView(id, namespaceId, name, CatalogState.FIRST_VERSION, metadata);
      // As a table create: the namespace's children changed
      builder.bumpNamespaceVersion(namespaceId);
    }
  }

  /**
   * Sets a view's whole next metadata (a replace, a location change), a file's location or
   * inline, so the view may change form on any commit (docs/VIEWS.md V2), which applies only on
   * the version its writer read, under every conflict encoding (V6); or changes an inline view's
   * properties alone ({@link ViewPropertyChange}; docs/SPEC.md "Property Changes"), in its
   * writer's form: versioned, only on the version its writer read, as a whole update; or by key,
   * on that version or a later one, where the view has had its name and its form since that
   * version ({@link CatalogState.ViewEntry#identityVersion}), its keys after any change of them
   * since, in log order.
   */
  public static class UpdateViewAction implements Action {
    final int id;
    final int version;
    /** The whole metadata; null for a change of properties alone. */
    final CatalogState.ViewMetadataRef metadata;
    /** A change of properties alone; null for whole metadata. */
    final ViewPropertyChange properties;
    /** Whether {@link #properties} applies by key; else only at {@link #version}. */
    final boolean mergeProperties;

    public UpdateViewAction(int id, int version, CatalogState.ViewMetadataRef metadata) {
      this(id, version, metadata, null, false);
    }

    private UpdateViewAction(int id, int version, CatalogState.ViewMetadataRef metadata,
        ViewPropertyChange properties, boolean mergeProperties) {
      this.id = id;
      this.version = version;
      this.metadata = metadata;
      this.properties = properties;
      this.mergeProperties = mergeProperties;
    }

    /**
     * A change of view {@code id}'s properties alone, read at {@code version}: by key if {@code
     * merge}, else versioned (docs/SPEC.md "Property Changes").
     */
    static UpdateViewAction ofProperties(
        int id, int version, ViewPropertyChange properties, boolean merge) {
      return new UpdateViewAction(id, version, null, properties, merge);
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      checkRead("view", version);
      if (properties == null) {
        checkViewMetadata(metadata);
        return versionProblem("view", builder.viewVersion(id), version);
      }
      if (version < CatalogState.FIRST_VERSION) {
        throw new UndefinedValueException(
            "view: a property change read at version " + version + ", which no view has");
      }
      properties.checkWellFormed();
      CatalogState.ViewEntry entry = builder.viewEntry(id);
      if (entry == null) {
        return "view: gone";
      }
      checkNotAhead("view", "version", entry.version, version);
      if (!mergeProperties && entry.version != version) {
        // versioned: only at the version read, as a whole update
        return "view: version";
      }
      if (!entry.isInline()) {
        return "view: in a metadata file";
      }
      if (entry.identityVersion > version) {
        return "view: renamed or moved";
      }
      return null;
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      if (properties == null) {
        builder.updateView(id, version + 1, metadata);
      } else {
        builder.changeViewProperties(id, builder.viewVersion(id) + 1, properties);
      }
    }
  }

  /**
   * Drops a view at the version its writer read. Apply bumps its namespace's version and counts
   * the name it frees there (its removals), as a table's drop does, so a create of the name by
   * name that failed while the view held it stays failed (S2).
   */
  public static class DropViewAction implements Action {
    final int id;
    final int version;

    public DropViewAction(int id, int version) {
      this.id = id;
      this.version = version;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      return versionProblem("view", builder.viewVersion(id), version);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      CatalogState.ViewEntry entry = builder.viewEntry(id);
      int nsId = entry != null ? entry.namespaceId : 0;
      builder.removeView(id);
      builder.bumpNamespaceVersion(nsId);
      builder.bumpNamespaceRemovals(nsId);
    }
  }

  /**
   * Moves a view to a new name, in its namespace or another, as {@link RenameTableAction} moves a
   * table: the view at the version read, and its new name bound as a create's ({@link
   * #bindingProblem}), across tables and views. Apply bumps the view's version, both namespaces'
   * versions, and the removals of the namespace it leaves.
   */
  public static class RenameViewAction implements Action {
    final int id;
    final int version;
    final int newNamespaceId;
    /** By name: the destination's removals as read; else its version. -1: late-bound. */
    final boolean byName;
    final int newNamespaceRead;
    final String newName;

    public RenameViewAction(int id, int version, int newNamespaceId, boolean byName,
        int newNamespaceRead, String newName) {
      this.id = id;
      this.version = version;
      this.newNamespaceId = newNamespaceId;
      this.byName = byName;
      this.newNamespaceRead = newNamespaceRead;
      this.newName = newName;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      String problem = versionProblem("view", builder.viewVersion(id), version);
      if (problem != null) {
        return problem;
      }
      return bindingProblem(builder, newNamespaceId, byName, newNamespaceRead, Binds.VIEW, newName);
    }

    @Override
    public Action bind(IdBinding ids) {
      return new RenameViewAction(
          id, version, ids.namespace(newNamespaceId), byName, newNamespaceRead, newName);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      CatalogState.ViewEntry old = builder.viewEntry(id);
      int fromNsId = old != null ? old.namespaceId : 0;
      builder.renameView(id, newNamespaceId, newName, version + 1);
      builder.bumpNamespaceVersion(fromNsId);
      builder.bumpNamespaceRemovals(fromNsId);
      if (newNamespaceId != fromNsId) {
        builder.bumpNamespaceVersion(newNamespaceId);
      }
    }
  }

  /**
   * Sets the catalog's conflict encoding ({@link ConflictEncoding}) and how it buckets refs and
   * partitions ({@link ConflictEncodings.Config}): the first record of a catalog carries it, which
   * replay judges every later table action by. It applies only to a catalog that has no encoding
   * and has never had a table, so a record that lost a race to a table action is never judged
   * under another encoding later (S2), and only to a configuration of its encoding ({@link
   * ConflictEncodings#malformed}).
   */
  public static class SetConflictEncodingAction implements Action {
    final ConflictEncodings.Config config;

    /** Sets the encoding {@code name}, bucketing by the catalog properties' defaults. */
    public SetConflictEncodingAction(String name) {
      this(ConflictEncodings.defaults(name));
    }

    SetConflictEncodingAction(ConflictEncodings.Config config) {
      this.config = config;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      checkConfig();
      return builder.conflictEncodingName() != null ? "encoding: already set"
          : builder.nextTableId() != 1 ? "encoding: the catalog has had tables" : null;
    }

    /** Checks the configuration against the record alone ({@link #checkEncoding}). */
    private void checkConfig() {
      checkEncoding("encoding", config);
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      builder.setConflictEncoding(config);
    }
  }

  /**
   * Sets the catalog's snapshot paging (docs/SNAPSHOT_PAGING.md): its blocks of {@code block}
   * sequence numbers, sealed {@code window} behind a table's last. As {@link
   * SetConflictEncodingAction}, it applies only to a catalog that has no paging and has never had a
   * table, so every replica seals the same blocks at the same records.
   */
  public static class SetSnapshotPagingAction implements Action {
    final int block;
    final int window;

    public SetSnapshotPagingAction(int block, int window) {
      this.block = block;
      this.window = window;
    }

    @Override
    public boolean verify(CatalogState.Builder builder) {
      return explain(builder) == null;
    }

    @Override
    public String explain(CatalogState.Builder builder) {
      checkPaging("paging", block, window);
      return builder.snapshotBlock() != 0 ? "paging: already set"
          : builder.nextTableId() != 1 ? "paging: the catalog has had tables" : null;
    }

    @Override
    public void apply(CatalogState.Builder builder) {
      builder.setSnapshotPaging(block, window);
    }
  }
}
