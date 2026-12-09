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
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.intentlog.Intention;
import org.intentlog.LogView;
import org.intentlog.Replica;
import org.intentlog.StateMachine;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.ProtoWire;

/** What the contention driver (org.apache.iceberg.io.contention) reads of a catalog. */
public final class ContentionAccess {
  private ContentionAccess() {}

  /** How {@code catalog}'s commits ended since it opened its log. */
  public static CatalogLog.CommitCounts counts(LogCatalog catalog) {
    return catalog.log().counts();
  }

  /**
   * Tells {@code observer} of each compaction a commit through {@code catalog} makes after it
   * landed, on the committing thread ({@link CatalogLog#observeCompactions}).
   */
  public static void observeCompactions(
      LogCatalog catalog, org.intentlog.LogRuntime.CompactionObserver observer) {
    catalog.log().observeCompactions(observer);
  }

  /**
   * What {@code catalog} did with manifests' content (docs/INLINE_MANIFESTS.md), as it goes: how
   * many manifests it inlined, wrote to their files and why, and how many reads it served from
   * content, by where from; keyed for a column name. The supplier holds the counts, not the
   * catalog.
   */
  public static java.util.function.Supplier<Map<String, Long>> inlineManifestCounts(
      LogCatalog catalog) {
    InlineManifests.Counts counts = catalog.inlineManifestCounts();
    return () -> {
      Map<String, Long> keyed = new java.util.TreeMap<>();
      counts.all().forEach((what, n) -> keyed.merge(
          MANIFEST_COUNT_KEYS.getOrDefault(what, what.replaceAll("[^a-z]+", "_")), n, Long::sum));
      return keyed;
    };
  }

  /**
   * The estimated bytes of decoded forms {@code catalog} keeps of its inline tables, as it goes
   * (docs/CLIENT_MEMORY.md, the decoded budget's weights): what its budget bounds. The supplier
   * holds the catalog's residency, not the catalog.
   */
  public static java.util.function.LongSupplier decodedHeld(LogCatalog catalog) {
    DecodedResidency residency = catalog.inlineSnapshots().residency();
    return residency::held;
  }

  /** The key of each count (InlineManifests.Counts) for a driver's records. */
  static final Map<String, String> MANIFEST_COUNT_KEYS = Map.ofEntries(
      Map.entry(InlineManifests.Counts.INLINED, "inlined"),
      Map.entry(InlineManifests.Counts.WRITTEN_THROUGH, "written_through"),
      Map.entry(InlineManifests.Counts.SHED, "shed_update_size"),
      Map.entry(InlineManifests.Counts.SHED_RECORD, "shed_record_size"),
      Map.entry(InlineManifests.Counts.EXPORTED_POINTER, "exported_pointer"),
      Map.entry(InlineManifests.Counts.EXPORTED_LIST_FILE, "exported_list_file"),
      Map.entry(InlineManifests.Counts.EXPORTED_BUDGET, "exported_budget"),
      Map.entry(InlineManifests.Counts.EXPORTED_SCHEMA, "exported_schema"),
      Map.entry(InlineManifests.Counts.SERVED_BUFFER, "served_buffer"),
      Map.entry(InlineManifests.Counts.SERVED_ENTRY, "served_entry"),
      Map.entry(InlineManifests.Counts.SERVED_POOL, "served_pool"),
      Map.entry(InlineManifests.Counts.SERVED_PAGE, "served_page"),
      Map.entry(InlineManifests.Counts.SERVED_DROPPED, "served_dropped"));

  /**
   * {@code catalog}, minting its commits' ids from {@code clockMs} (LogCatalog#clock: before it is
   * initialized).
   */
  public static LogCatalog clocked(LogCatalog catalog, java.util.function.LongSupplier clockMs) {
    return catalog.clock(clockMs);
  }

  /** The newest replica {@code catalog} has read or committed in (its own state, unread). */
  public static Replica<CatalogState> newest(LogCatalog catalog) {
    return catalog.log().newest();
  }

  /** A fresh read of {@code catalog}'s log. */
  public static Replica<CatalogState> read(LogCatalog catalog) {
    return catalog.log().read();
  }

  /** The intention records after the checkpoint of the catalog object {@code bytes}. */
  public static int records(byte[] bytes) {
    LogView view = AtomicFileLog.decode(bytes);
    return view.records().size();
  }

  /** The catalog's state machine, for a driver that replays its records (IngestBench). */
  public static StateMachine<CatalogState, CatalogState.Builder, ? extends Intention<CatalogState.Builder>>
      machine() {
    return CatalogStateMachine.INSTANCE;
  }

  /**
   * The catalog checkpoint {@code checkpoint} (the log's envelope) with snapshot paging off: block
   * 0, its window kept, as a catalog created without paging holds it, so a replay of the records
   * after it seals no snapshot (docs/SNAPSHOT_PAGING.md). For the ingest benchmark, which replays
   * one log with its paging and without (IngestRun's snapshot_paging).
   */
  public static byte[] withoutSnapshotPaging(byte[] checkpoint) {
    return withSnapshotPaging(checkpoint, 0, -1);
  }

  /**
   * The catalog checkpoint {@code checkpoint} with snapshot paging at {@code block} and {@code
   * window} (a window below 0 keeps the checkpoint's), as a catalog created with that paging holds
   * it, so a replay of the records after it seals as that catalog's would. Refused for a
   * checkpoint whose tables have sealed a block: their history is in pages, not in the state.
   */
  public static byte[] withSnapshotPaging(byte[] checkpoint, int block, int window) {
    LogEnvelope.Checkpoint envelope = LogEnvelope.decodeCheckpoint(checkpoint);
    CatalogState state =
        CatalogStateMachine.INSTANCE.decodeCheckpoint(envelope.state()).build();
    if (state.allSealedBlocks().values().stream().anyMatch(blocks -> !blocks.isEmpty())) {
      throw new IllegalArgumentException(
          "A checkpoint whose tables have sealed snapshot blocks cannot change its paging");
    }
    CatalogState.Builder paged = CatalogStateMachine.INSTANCE.toBuilder(state)
        .setSnapshotPaging(block, window < 0 ? state.snapshotWindow() : window);
    return LogEnvelope.encodeCheckpoint(envelope.logId(), envelope.committed(),
        CatalogStateMachine.INSTANCE.encodeCheckpoint(paged.build()), envelope.through());
  }

  // catalog.proto InlineTable.sealed_blocks (ProtoCodec's INLINE_TBL_SEALED_BLOCKS)
  private static final int INLINE_TBL_SEALED_BLOCKS = 13;

  /**
   * Where the bytes of a catalog checkpoint's state (catalog.proto Checkpoint) go, counting each
   * field's value (not its tag and length): namespaces,
   * pointer-mode tables, namespace properties, and inline tables by field (metadata, manifest pool,
   * manifest lists, conflict state, sealed snapshot blocks, the rest), with the pool's entries,
   * the lists' count and the sealed blocks'.
   */
  public static Map<String, Long> checkpointSizes(byte[] state) {
    Map<String, Long> sizes = new LinkedHashMap<>();
    for (String key : List.of("namespaces", "pointer_tables", "namespace_properties",
        "inline_metadata", "inline_pool", "inline_lists", "inline_conflict", "inline_sealed",
        "inline_other", "other", "inline_tables", "pool_entries", "lists", "sealed_blocks")) {
      sizes.put(key, 0L);
    }
    try {
      ByteArrayInputStream in = new ByteArrayInputStream(state);
      while (in.available() > 0) {
        int tag = ProtoWire.readVarint(in);
        int field = tag >>> 3;
        if ((tag & 0x7) != 2) {
          int before = in.available();
          ProtoWire.skipField(in, tag & 0x7);
          sizes.merge("other", (long) (before - in.available()), Long::sum);
          continue;
        }
        byte[] value = ProtoWire.readLengthDelimitedBytes(in);
        if (field == ProtoCodec.CHECKPOINT_NAMESPACES) {
          sizes.merge("namespaces", (long) value.length, Long::sum);
        } else if (field == ProtoCodec.CHECKPOINT_TABLES) {
          sizes.merge("pointer_tables", (long) value.length, Long::sum);
        } else if (field == ProtoCodec.CHECKPOINT_NAMESPACE_PROPERTIES) {
          sizes.merge("namespace_properties", (long) value.length, Long::sum);
        } else if (field == ProtoCodec.CHECKPOINT_INLINE_TABLES) {
          sizes.merge("inline_tables", 1L, Long::sum);
          inlineTableSizes(value, sizes);
        } else {
          sizes.merge("other", (long) value.length, Long::sum);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return sizes;
  }

  private static void inlineTableSizes(byte[] table, Map<String, Long> sizes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(table);
    while (in.available() > 0) {
      int tag = ProtoWire.readVarint(in);
      int field = tag >>> 3;
      int before = in.available();
      if ((tag & 0x7) != 2) {
        ProtoWire.skipField(in, tag & 0x7);
        sizes.merge("inline_other", (long) (before - in.available()), Long::sum);
        continue;
      }
      long length = ProtoWire.readLengthDelimitedBytes(in).length;
      if (field == ProtoCodec.INLINE_TBL_METADATA) {
        sizes.merge("inline_metadata", length, Long::sum);
      } else if (field == ProtoCodec.INLINE_TBL_MANIFEST_POOL) {
        sizes.merge("inline_pool", length, Long::sum);
        sizes.merge("pool_entries", 1L, Long::sum);
      } else if (field == ProtoCodec.INLINE_TBL_SNAPSHOT_REFS) {
        sizes.merge("inline_lists", length, Long::sum);
        sizes.merge("lists", 1L, Long::sum);
      } else if (field == ProtoCodec.INLINE_TBL_CONFLICT_STATE) {
        sizes.merge("inline_conflict", length, Long::sum);
      } else if (field == INLINE_TBL_SEALED_BLOCKS) {
        sizes.merge("inline_sealed", length, Long::sum);
        sizes.merge("sealed_blocks", 1L, Long::sum);
      } else {
        sizes.merge("inline_other", length, Long::sum);
      }
    }
  }

  /** The bytes of the checkpoint of the catalog object {@code bytes}. */
  public static int checkpointBytes(byte[] bytes) {
    return AtomicFileLog.decode(bytes).checkpoint().map(c -> c.length).orElse(0);
  }
}
