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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.intentlog.ReplayCheckError;
import org.intentlog.StateMachine;

/**
 * The catalog's state, as replay of its log reaches it ({@link CatalogStateMachine}): namespaces
 * and their properties, tables, each with a pointer to its metadata file or its metadata (and
 * manifest lists) inline, and views, each with a pointer to its metadata file or its metadata
 * inline (docs/VIEWS.md). A namespace's tables and views share one set of names. Every namespace,
 * table and view has an id and a version, which each change to it bumps; a transaction's intention
 * names the versions it read. Immutable; the log's id and committed set are the {@link
 * org.intentlog.Replica}'s, not the state's.
 */
public class CatalogState {

  /** Id of the root namespace's row. Every catalog has one; it is never dropped. */
  static final int ROOT_ID = 0;

  /** The version a create gives what it creates: a namespace, a table or a view. */
  static final int FIRST_VERSION = 1;

  // ID tracking
  private final int nextNamespaceId;
  private final int nextTableId;
  private final int nextViewId;

  // Namespace state: id -> (parentId, name, version, removals, properties version)
  private final Map<Integer, NsEntry> namespaceById;
  private final Map<Namespace, Integer> namespaceLookup;

  // Table state: id -> (nsId, name, version, metadataLocation)
  private final Map<Integer, TblEntry> tableById;
  private final Map<TableIdentifier, Integer> tableLookup;

  // View state: id -> (nsId, name, version, its metadata's location or its metadata inline)
  private final Map<Integer, ViewEntry> viewById;
  private final Map<TableIdentifier, Integer> viewLookup;

  // Namespace properties: nsId -> (key -> value)
  private final Map<Integer, Map<String, String>> nsProperties;

  // Inline table metadata: tblId -> the table's metadata (encoded, or as replay keeps it).
  // Inline tables also appear in tableById with metadataLocation = null for lookup purposes.
  private final Map<Integer, InlineTable> tblInlineMetadata;
  private final Map<Integer, String> tblManifestPrefix;

  // Inline manifest list state: per-table pool of unique ManifestFile entries keyed by path,
  // and per-snapshot references into the pool. Present only when inline.manifests is enabled.
  // tblId -> (manifest path -> ManifestFile)
  private final Map<Integer, Map<String, ManifestFile>> manifestPool;
  // tblId -> (snapshotId -> list of manifest paths in the pool)
  private final Map<Integer, Map<Long, List<String>>> snapshotManifests;
  // tblId -> (manifest path -> its ordinal): each pooled manifest's number, assigned once, when
  // the table first pools it, from the table's counter, so that a list names manifests by numbers
  // a new manifest never changes (SNAPSHOT_PAGING.md, "Lists"); keys are the pool's
  private final Map<Integer, Map<String, Integer>> poolOrdinals;
  // tblId -> the ordinal the table's next newly pooled manifest takes
  private final Map<Integer, Integer> nextOrdinal;
  // tblId -> how many of its pooled entries are data manifests without a first row id (written
  // before the table's upgrade to v3); absent for none. Derived from the pool, never encoded
  private final Map<Integer, Integer> poolUnnumbered;
  // tblId -> (block -> its entry): the table's sealed snapshot blocks, whose snapshots, lists and
  // the entries only they name are in pages (SNAPSHOT_PAGING.md); each map immutable
  private final Map<Integer, java.util.SortedMap<Long, SnapshotPages.SealedBlock>> sealedBlocks;
  // The pages this state's records dropped (an emptied block, a table out of inline storage) that
  // no compactor has deleted yet: not encoded, as a state decoded from a checkpoint has none
  private final List<DroppedPage> droppedPages;

  // The catalog's conflict encoding, null until its first record sets one (then Lamport), and
  // the encoding's state of each table that has one: tblId -> state.
  private final ConflictEncodings.Config conflictEncoding;
  // Snapshot paging (SetSnapshotPaging): block 0 pages nothing
  private final int snapshotBlock;
  private final int snapshotWindow;
  private final Map<Integer, EncodingState> conflictStates;

  private CatalogState(Builder builder) {
    this.nextNamespaceId = builder.nextNamespaceId;
    this.nextTableId = builder.nextTableId;
    this.nextViewId = builder.nextViewId;
    this.namespaceById = builder.namespaceById.built();
    this.namespaceLookup = builder.namespaceLookup.built();
    this.tableById = builder.tableById.built();
    this.tableLookup = builder.tableLookup.built();
    this.viewById = builder.viewById.built();
    this.viewLookup = builder.viewLookup.built();
    this.nsProperties = builder.nsProperties.built();
    this.tblInlineMetadata = builder.tblInlineMetadata.built();
    this.tblManifestPrefix = builder.tblManifestPrefix.built();
    this.manifestPool = builder.manifestPool.built();
    this.snapshotManifests = builder.snapshotManifests.built();
    this.poolOrdinals = builder.poolOrdinals.built();
    this.nextOrdinal = builder.nextOrdinal.built();
    this.poolUnnumbered = builder.poolUnnumbered.built();
    this.sealedBlocks = builder.sealedBlocks.built();
    List<DroppedPage> dropped = new ArrayList<>();
    for (DroppedPage page : builder.droppedPages) {
      if (!page.deleted) {
        dropped.add(page);
      }
    }
    this.droppedPages = List.copyOf(dropped);
    this.conflictEncoding = builder.conflictEncoding;
    this.snapshotBlock = builder.snapshotBlock;
    this.snapshotWindow = builder.snapshotWindow;
    // The builder no longer changes them once built (Builder#build)
    this.conflictStates = builder.conflictStates.built();
  }

  /**
   * A builder that continues from this state, sharing what it holds: each of its maps but the
   * buckets the builder changes ({@link SharedMap}), a table's manifest lists and a namespace's
   * properties until the builder's first change to them, and inline metadata, which is immutable.
   * A record changes a few entries of a few of a catalog's maps, so a fold or a commit that
   * replays it onto this state copies only their buckets.
   */
  Builder toBuilder() {
    Builder builder = new Builder();
    builder.nextNamespaceId = nextNamespaceId;
    builder.nextTableId = nextTableId;
    builder.nextViewId = nextViewId;
    builder.namespaceById.share(namespaceById);
    builder.namespaceLookup.share(namespaceLookup);
    builder.tableById.share(tableById);
    builder.tableLookup.share(tableLookup);
    builder.viewById.share(viewById);
    builder.viewLookup.share(viewLookup);
    builder.nsProperties.share(nsProperties);
    builder.tblInlineMetadata.share(tblInlineMetadata);
    builder.tblManifestPrefix.share(tblManifestPrefix);
    builder.manifestPool.share(manifestPool);
    builder.snapshotManifests.share(snapshotManifests);
    builder.poolOrdinals.share(poolOrdinals);
    builder.nextOrdinal.share(nextOrdinal);
    builder.poolUnnumbered.share(poolUnnumbered);
    builder.sealedBlocks.share(sealedBlocks);
    builder.droppedPages.addAll(droppedPages);
    builder.conflictEncoding = conflictEncoding;
    builder.snapshotBlock = snapshotBlock;
    builder.snapshotWindow = snapshotWindow;
    builder.conflictStates.share(conflictStates);
    return builder;
  }

  /** The state of a catalog with no namespaces or tables: a log before its first record. */
  public static CatalogState empty() {
    return builder().build();
  }

  public static Builder builder() {
    return new Builder();
  }

  // ============================================================
  // Namespaces and tables by name
  // ============================================================

  /** The location of {@code table}'s metadata file; null if it is inline or does not exist. */
  public String location(TableIdentifier table) {
    Integer id = tableLookup.get(table);
    if (id == null) {
      return null;
    }
    TblEntry entry = tableById.get(id);
    return entry != null ? entry.metadataLocation : null;
  }

  public Set<Namespace> namespaces() {
    return namespaceLookup.keySet();
  }

  public boolean containsNamespace(Namespace ns) {
    return namespaceLookup.containsKey(ns);
  }

  public Map<String, String> namespaceProperties(Namespace ns) {
    Integer id = namespaceLookup.get(ns);
    if (id == null) {
      return ImmutableMap.of();
    }
    Map<String, String> props = nsProperties.get(id);
    return props != null ? props : ImmutableMap.of();
  }

  public List<TableIdentifier> tables() {
    return new ArrayList<>(tableLookup.keySet());
  }

  /** Whether the table exists, inline or with a metadata file. */
  public boolean containsTable(TableIdentifier table) {
    return tableLookup.containsKey(table);
  }

  /** Whether the table's metadata is inline, in the catalog. */
  public boolean isInlineTable(TableIdentifier table) {
    Integer id = tableLookup.get(table);
    return id != null && tblInlineMetadata.containsKey(id);
  }

  /** The table's inline metadata (encoded by its codec), or null if it is not inline. */
  public byte[] inlineMetadata(TableIdentifier table) {
    Integer id = tableLookup.get(table);
    return id != null ? inlineMetadata(id) : null;
  }

  public List<TableIdentifier> views() {
    return new ArrayList<>(viewLookup.keySet());
  }

  /** Whether the view exists, inline or with a metadata file. */
  public boolean containsView(TableIdentifier view) {
    return viewLookup.containsKey(view);
  }

  /** Whether a table or a view of the namespace holds the identifier's name. */
  public boolean nameTaken(TableIdentifier ident) {
    return tableLookup.containsKey(ident) || viewLookup.containsKey(ident);
  }

  public Integer viewId(TableIdentifier ident) {
    return viewLookup.get(ident);
  }

  public int viewVersion(int viewId) {
    ViewEntry entry = viewById.get(viewId);
    return entry != null ? entry.version : -1;
  }

  public ViewEntry viewEntry(int viewId) {
    return viewById.get(viewId);
  }

  /** The view's entry, or null if there is none of that name. */
  public ViewEntry viewEntry(TableIdentifier view) {
    Integer id = viewLookup.get(view);
    return id != null ? viewById.get(id) : null;
  }

  public int nextViewId() {
    return nextViewId;
  }

  Map<Integer, ViewEntry> viewById() {
    return viewById;
  }

  /**
   * The metadata location an inline view's load names at {@code version} (docs/VIEWS.md V11): a
   * sentinel no table's location parser reads ({@code inline://...} is a table's).
   */
  static String inlineViewLocation(TableIdentifier view, int id, int version) {
    return INLINE_VIEW_SCHEME + view + "#" + id + "." + version;
  }

  /** The scheme of an inline view's metadata location ({@link #inlineViewLocation}). */
  static final String INLINE_VIEW_SCHEME = "inline-view://";

  /**
   * The view id and version an inline view's metadata location names ({@link
   * #inlineViewLocation}); null for any other location, a metadata file's.
   */
  static int[] inlineViewVersion(String location) {
    if (location == null || !location.startsWith(INLINE_VIEW_SCHEME)) {
      return null;
    }
    int hash = location.lastIndexOf('#');
    int dot = location.lastIndexOf('.');
    if (hash < 0 || dot < hash) {
      return null;
    }
    try {
      return new int[] {
        Integer.parseInt(location.substring(hash + 1, dot)),
        Integer.parseInt(location.substring(dot + 1))
      };
    } catch (NumberFormatException e) {
      return null;
    }
  }

  // ============================================================
  // Ids, versions and inline storage
  // ============================================================

  public int nextNamespaceId() {
    return nextNamespaceId;
  }

  public int nextTableId() {
    return nextTableId;
  }

  public Integer namespaceId(Namespace ns) {
    return namespaceLookup.get(ns);
  }

  /** The version of namespace {@code nsId}'s children ({@link NsEntry#version}); -1 if it is gone. */
  public int namespaceVersion(int nsId) {
    NsEntry entry = namespaceById.get(nsId);
    return entry != null ? entry.version : -1;
  }

  /** The names namespace {@code nsId} has freed ({@link NsEntry#removals}); -1 if it is gone. */
  public int namespaceRemovals(int nsId) {
    NsEntry entry = namespaceById.get(nsId);
    return entry != null ? entry.removals : -1;
  }

  /**
   * The version of namespace {@code nsId}'s properties ({@link NsEntry#propertiesVersion}); -1 if
   * it is gone.
   */
  public int namespacePropertiesVersion(int nsId) {
    NsEntry entry = namespaceById.get(nsId);
    return entry != null ? entry.propertiesVersion : -1;
  }

  public NsEntry namespaceEntry(int nsId) {
    return namespaceById.get(nsId);
  }

  public Integer tableId(TableIdentifier ident) {
    return tableLookup.get(ident);
  }

  public int tableVersion(int tblId) {
    TblEntry entry = tableById.get(tblId);
    return entry != null ? entry.version : -1;
  }

  /** The name of table {@code tblId}, or null if there is no such table. */
  public TableIdentifier tableIdentifier(int tblId) {
    TblEntry entry = tableById.get(tblId);
    if (entry == null) {
      return null;
    }
    List<String> levels = new ArrayList<>();
    for (int cur = entry.namespaceId; cur != ROOT_ID; ) {
      NsEntry ns = namespaceById.get(cur);
      if (ns == null) {
        return null;
      }
      levels.add(ns.name);
      cur = ns.parentId;
    }
    Collections.reverse(levels);
    return TableIdentifier.of(Namespace.of(levels.toArray(new String[0])), entry.name);
  }

  public TblEntry tableEntry(int tblId) {
    return tableById.get(tblId);
  }

  Map<Integer, NsEntry> namespaceById() {
    return namespaceById;
  }

  Map<Integer, TblEntry> tableById() {
    return tableById;
  }

  Map<Integer, Map<String, String>> allNamespaceProperties() {
    return nsProperties;
  }

  /**
   * Returns inline metadata bytes for the given table ID, or null if not inline. A table replay
   * changed is encoded when first asked for.
   */
  public byte[] inlineMetadata(int tblId) {
    InlineTable table = tblInlineMetadata.get(tblId);
    return table != null ? table.bytes() : null;
  }

  /** The table's inline metadata, or null if it is not inline. */
  InlineTable inlineTable(int tblId) {
    return tblInlineMetadata.get(tblId);
  }

  /**
   * Returns the codec used to encode the bytes of {@link #inlineMetadata(int)}.
   * Only valid for inline tables; the wire format requires the codec tag to
   * be present alongside the inline metadata bytes.
   */
  public byte inlineMetadataCodec(int tblId) {
    InlineTable table = tblInlineMetadata.get(tblId);
    Preconditions.checkState(
        table != null, "Not an inline table or missing codec tag: %s", tblId);
    return table.codec();
  }

  /** Returns the manifest list prefix for the given inline table, or null. */
  /**
   * The manifest prefix an inline table gets when it goes inline (a create, or a return from
   * pointer storage): its metadata directory, which its manifests' names are relative to until
   * it leaves inline storage. A function of its metadata, so every replica gives the same.
   */
  static String manifestPrefix(InlineTable table) {
    TableFields fields;
    try {
      fields = table.fields();
    } catch (RuntimeException e) {
      // Replay never throws on a record's metadata, which only a load reads: a table whose
      // metadata does not decode gets the empty prefix, under which no name is written
      return "";
    }
    return IcebergPaths.metadataDirectory(fields.location, fields.properties());
  }

  public String manifestListPrefix(int tblId) {
    return tblManifestPrefix.get(tblId);
  }

  /** Returns true if the table is stored inline (metadata in catalog, not external file). */
  public boolean isInlineTable(int tblId) {
    return tblInlineMetadata.containsKey(tblId);
  }

  Map<Integer, InlineTable> allInlineTables() {
    return tblInlineMetadata;
  }

  Map<Integer, String> allManifestPrefixes() {
    return tblManifestPrefix;
  }

  /** Returns true if the table has inline manifest list data for the given snapshot. */
  public boolean hasInlineManifests(int tblId, long snapshotId) {
    Map<Long, List<String>> refs = snapshotManifests.get(tblId);
    return refs != null && refs.containsKey(snapshotId);
  }

  /** Returns the inline manifest list for the given table and snapshot, resolving from the pool. */
  public List<ManifestFile> inlineManifests(int tblId, long snapshotId) {
    Map<Long, List<String>> refs = snapshotManifests.get(tblId);
    if (refs == null) {
      return null;
    }
    List<String> paths = refs.get(snapshotId);
    if (paths == null) {
      return null;
    }
    Map<String, ManifestFile> pool = manifestPool.get(tblId);
    if (pool == null) {
      return ImmutableList.of();
    }
    ImmutableList.Builder<ManifestFile> result = ImmutableList.builder();
    for (String path : paths) {
      ManifestFile mf = pool.get(path);
      if (mf != null) {
        result.add(mf);
      }
    }
    return result.build();
  }

  /** Returns the manifest pool for the given table, or empty map. */
  Map<String, ManifestFile> manifestPool(int tblId) {
    Map<String, ManifestFile> pool = manifestPool.get(tblId);
    return pool != null ? pool : ImmutableMap.of();
  }

  /** Returns the snapshot manifest refs for the given table, or empty map. */
  Map<Long, List<String>> snapshotManifests(int tblId) {
    Map<Long, List<String>> refs = snapshotManifests.get(tblId);
    return refs != null ? refs : ImmutableMap.of();
  }

  /** The ordinals of the table's pooled manifests, by path, or an empty map. */
  Map<String, Integer> poolOrdinals(int tblId) {
    Map<String, Integer> ordinals = poolOrdinals.get(tblId);
    return ordinals != null ? ordinals : ImmutableMap.of();
  }

  /** The ordinal the table's next newly pooled manifest takes. */
  int nextOrdinal(int tblId) {
    return nextOrdinal.getOrDefault(tblId, 0);
  }

  /** Every table's pooled manifests' ordinals. */
  Map<Integer, Map<String, Integer>> allPoolOrdinals() {
    return poolOrdinals;
  }

  /** Every table's next ordinal. */
  Map<Integer, Integer> allNextOrdinals() {
    return nextOrdinal;
  }

  /** The table's sealed snapshot blocks, by block. */
  java.util.SortedMap<Long, SnapshotPages.SealedBlock> sealedBlocks(int tblId) {
    java.util.SortedMap<Long, SnapshotPages.SealedBlock> blocks = sealedBlocks.get(tblId);
    return blocks != null ? blocks : java.util.Collections.emptySortedMap();
  }

  /** Every table's sealed snapshot blocks. */
  Map<Integer, java.util.SortedMap<Long, SnapshotPages.SealedBlock>> allSealedBlocks() {
    return sealedBlocks;
  }

  /** A page a record dropped, until a compactor deletes it. */
  static final class DroppedPage {
    final String name;
    volatile boolean deleted;

    DroppedPage(String name) {
      this.name = name;
    }
  }

  /** The pages this state's records dropped that no compactor has deleted. */
  List<DroppedPage> droppedPages() {
    return droppedPages;
  }

  /**
   * The sealed block whose live ids hold {@code snapshotId}, or null: a search of the table's
   * index of them ({@link SnapshotPages.SealedBlockMap#blockOf}).
   */
  SnapshotPages.SealedBlock sealedBlockOf(int tblId, long snapshotId) {
    return blockOf(sealedBlocks(tblId), snapshotId);
  }

  /** The block of {@code blocks}, a table's, whose live ids hold {@code snapshotId}, or null. */
  static SnapshotPages.SealedBlock blockOf(
      java.util.SortedMap<Long, SnapshotPages.SealedBlock> blocks, long snapshotId) {
    return blocks instanceof SnapshotPages.SealedBlockMap
        ? ((SnapshotPages.SealedBlockMap) blocks).blockOf(snapshotId)
        : SnapshotPages.SealedBlockMap.scan(blocks, snapshotId);
  }

  /** Returns the full manifest pool map for checkpoint encoding. */
  Map<Integer, Map<String, ManifestFile>> allManifestPools() {
    return manifestPool;
  }

  /** Returns the full snapshot manifest refs map for checkpoint encoding. */
  Map<Integer, Map<Long, List<String>>> allSnapshotManifests() {
    return snapshotManifests;
  }

  /**
   * The name of the catalog's conflict encoding, or null if no record has set one: then replay
   * judges by the Lamport clock ({@link ConflictEncoding}).
   */
  public String conflictEncodingName() {
    return conflictEncoding != null ? conflictEncoding.name() : null;
  }

  /**
   * The catalog's conflict encoding as its first record named it, with its buckets; null if no
   * record has set one.
   */
  ConflictEncodings.Config conflictEncodingConfig() {
    return conflictEncoding;
  }

  /**
   * The sequence numbers in each block of a table's snapshots, or 0 if the catalog pages none
   * (docs/SNAPSHOT_PAGING.md, "Blocks").
   */
  public int snapshotBlock() {
    return snapshotBlock;
  }

  /** How far behind a table's last sequence number a block seals. */
  public int snapshotWindow() {
    return snapshotWindow;
  }

  /** The catalog's conflict encoding. */
  ConflictEncoding<Object> conflictEncoding() {
    return ConflictEncodings.of(
        conflictEncoding != null ? conflictEncoding : ConflictEncodings.LAMPORT);
  }

  /** The encoding's state of each table that has one, for checkpoint encoding. */
  Map<Integer, EncodingState> conflictStates() {
    return conflictStates;
  }

  /** What inline table {@code id}'s encoding in a checkpoint is a function of (CheckpointMemo). */
  CheckpointMemo.Inputs inlineInputs(int id) {
    return new CheckpointMemo.Inputs(
        tableById.get(id), tblInlineMetadata.get(id), tblManifestPrefix.getOrDefault(id, ""),
        manifestPool(id), snapshotManifests(id), poolOrdinals(id), nextOrdinal(id),
        conflictStates.get(id), conflictEncoding().stateCodec(), sealedBlocks(id));
  }

  // ============================================================
  // Entry types
  // ============================================================

  /**
   * A namespace's row: its parent and name; its version, its children's, which each create, drop
   * and rename of a table, a view or a child namespace in it (in or out) moves; its removals, the
   * names in it it has freed: each drop of a table, a view or a child namespace, and each rename
   * of a table or a view out of its name, adds one; and its properties' version, which each
   * property set or removed moves, in either form. Removals only grow, and a name in the namespace
   * is freed only by an action that adds to them, so a create that found its name taken, or the
   * count past what its writer read, finds the same on every later state (docs/SPEC.md, "Action
   * Verification Rules"). The two versions keep a namespace's children and its properties apart,
   * as a table's concerns are stamped apart: a versioned property change conflicts only with
   * another property change (one by key reads only that the namespace exists: docs/SPEC.md
   * "Property Changes"), and a create only with a change of the children.
   */
  public static class NsEntry {
    public final int parentId;
    public final String name;
    public final int version;
    public final int removals;
    public final int propertiesVersion;

    public NsEntry(int parentId, String name, int version) {
      this(parentId, name, version, 0, 0);
    }

    public NsEntry(int parentId, String name, int version, int removals, int propertiesVersion) {
      this.parentId = parentId;
      this.name = name;
      this.version = version;
      this.removals = removals;
      this.propertiesVersion = propertiesVersion;
    }
  }

  /**
   * A view's row: its namespace, name and version, and its metadata, which is whole in every
   * version (docs/VIEWS.md V2): a metadata file's location, or the metadata inline, Iceberg's view
   * JSON encoded by {@code codec} (only {@link InlineMetadataCodecs#TAG_JSON_GZIP}). Exactly one of
   * the two is set. An inline view's metadata is held as the bytes some version had and the
   * changes of its properties alone since, in log order ({@link ViewPropertyChange}), which replay
   * applies when something reads the metadata, or once {@link ViewPropertyChange#DEFERRED} have
   * gathered (docs/SPEC.md "Property Changes").
   */
  public static class ViewEntry {
    public final int namespaceId;
    public final String name;
    public final int version;
    public final String metadataLocation;
    // The bytes some version had, which pending changes, if any, change
    private final byte[] baseMetadata;
    public final byte codec;
    /**
     * The view's version when it last took its name or the form of its metadata (a rename; a
     * whole update or create that moved it between a metadata file and inline); 0 if neither
     * since its create. A change of its properties alone read at an earlier version is rejected.
     */
    public final int identityVersion;
    private final List<ViewPropertyChange> pending;
    // The metadata the pending changes make, once something read it
    private volatile byte[] made;

    ViewEntry(int namespaceId, String name, int version, ViewMetadataRef metadata) {
      this(namespaceId, name, version, metadata, 0);
    }

    ViewEntry(
        int namespaceId, String name, int version, ViewMetadataRef metadata, int identityVersion) {
      this(namespaceId, name, version, metadata.location(), metadata.inline(), metadata.codec(),
          identityVersion, List.of());
    }

    private ViewEntry(int namespaceId, String name, int version, String metadataLocation,
        byte[] baseMetadata, byte codec, int identityVersion, List<ViewPropertyChange> pending) {
      this.namespaceId = namespaceId;
      this.name = name;
      this.version = version;
      this.metadataLocation = metadataLocation;
      this.baseMetadata = baseMetadata;
      this.codec = codec;
      this.identityVersion = identityVersion;
      this.pending = pending;
    }

    /** Whether the view's metadata is inline. */
    public boolean isInline() {
      return baseMetadata != null;
    }

    /**
     * The view's inline metadata, by {@link #codec}, its pending property changes applied; null
     * for a view with a metadata file.
     */
    public byte[] inlineMetadata() {
      if (pending.isEmpty()) {
        return baseMetadata;
      }
      byte[] metadata = made;
      if (metadata == null) {
        metadata = ViewPropertyChange.make(baseMetadata, codec, pending);
        made = metadata;
      }
      return metadata;
    }

    /** The property changes it holds unapplied (for tests). */
    int pendingChanges() {
      return made != null ? 0 : pending.size();
    }

    /** This inline view at {@code newVersion}, with {@code change} of its properties. */
    ViewEntry withPropertyChange(int newVersion, ViewPropertyChange change) {
      byte[] metadata = made;
      List<ViewPropertyChange> changes = new ArrayList<>(metadata != null ? 1 : pending.size() + 1);
      if (metadata == null) {
        changes.addAll(pending);
        metadata = baseMetadata;
      }
      changes.add(change);
      if (changes.size() >= ViewPropertyChange.DEFERRED) {
        return new ViewEntry(namespaceId, name, newVersion, null,
            ViewPropertyChange.make(metadata, codec, changes), codec, identityVersion, List.of());
      }
      return new ViewEntry(namespaceId, name, newVersion, null, metadata, codec, identityVersion,
          List.copyOf(changes));
    }

    /** This view under a new name at {@code newVersion}, which it took its name at. */
    ViewEntry renamed(int newNamespaceId, String newName, int newVersion) {
      byte[] metadata = made;
      return metadata != null
          ? new ViewEntry(newNamespaceId, newName, newVersion, metadataLocation, metadata, codec,
              newVersion, List.of())
          : new ViewEntry(newNamespaceId, newName, newVersion, metadataLocation, baseMetadata,
              codec, newVersion, pending);
    }

    /** The view's metadata, as a record carries it. */
    ViewMetadataRef metadata() {
      return isInline()
          ? ViewMetadataRef.inline(inlineMetadata(), codec)
          : ViewMetadataRef.location(metadataLocation);
    }
  }

  /**
   * A view's metadata as a record or a checkpoint carries it: a metadata file's location, or the
   * metadata inline, encoded by {@code codec}. Either may be null in a malformed record, which
   * never applies.
   */
  public record ViewMetadataRef(String location, byte[] inline, byte codec) {
    /** A view's metadata in the file at {@code location}. */
    public static ViewMetadataRef location(String location) {
      return new ViewMetadataRef(location, null, InlineMetadataCodecs.TAG_JSON_GZIP);
    }

    /** A view's metadata inline, encoded by {@code codec}. */
    public static ViewMetadataRef inline(byte[] metadata, byte codec) {
      return new ViewMetadataRef(null, metadata, codec);
    }

    /**
     * Whether a view can hold this metadata: exactly one of the two, and inline metadata only by
     * the JSON codec (V4: the structural codec is a table codec).
     */
    public boolean wellFormed() {
      return (location == null) != (inline == null)
          && (inline == null || codec == InlineMetadataCodecs.TAG_JSON_GZIP);
    }

    /** The bytes the metadata holds in a record: what an eviction would take off it. */
    long bytes() {
      return inline != null ? inline.length : location != null ? location.length() : 0;
    }
  }

  public static class TblEntry {
    public final int namespaceId;
    public final String name;
    public final int version;
    public final String metadataLocation;
    // This version's encoding in a checkpoint, if a decode or an encode recorded it, which goes
    // with the row (CheckpointMemo)
    volatile CheckpointMemo.Encoded encoded;

    public TblEntry(int namespaceId, String name, int version, String metadataLocation) {
      this.namespaceId = namespaceId;
      this.name = name;
      this.version = version;
      this.metadataLocation = metadataLocation;
    }
  }

  // ============================================================
  // Builder
  // ============================================================

  public static class Builder implements StateMachine.Builder<CatalogState> {
    private int nextNamespaceId = 1;
    private int nextTableId = 1;
    private int nextViewId = 1;

    // Each map is shared with the state this builder continues until its first change here
    // (SharedMap)
    private final SharedMap<Integer, NsEntry> namespaceById = new SharedMap<>();
    private final SharedMap<Namespace, Integer> namespaceLookup = new SharedMap<>();
    private final SharedMap<Integer, TblEntry> tableById = new SharedMap<>();
    private final SharedMap<TableIdentifier, Integer> tableLookup = new SharedMap<>();
    private final SharedMap<Integer, ViewEntry> viewById = new SharedMap<>();
    private final SharedMap<TableIdentifier, Integer> viewLookup = new SharedMap<>();
    // A namespace's properties: shared with the state this builder continues until a change here,
    // which copies them first (ownedProperties)
    private final SharedMap<Integer, Map<String, String>> nsProperties = new SharedMap<>();
    private final Set<Integer> ownedProperties = new HashSet<>();
    private final SharedMap<Integer, InlineTable> tblInlineMetadata = new SharedMap<>();
    private final SharedMap<Integer, String> tblManifestPrefix = new SharedMap<>();
    // A table's manifest pool and lists: persistent maps, shared with the state this builder
    // continues; a change replaces the table's map with one sharing all but the changed path.
    // Each list is immutable.
    private final SharedMap<Integer, Map<String, ManifestFile>> manifestPool = new SharedMap<>();
    private final SharedMap<Integer, Map<Long, List<String>>> snapshotManifests =
        new SharedMap<>();
    // The pooled manifests' ordinals (persistent maps, as the pool) and each table's counter
    private final SharedMap<Integer, Map<String, Integer>> poolOrdinals = new SharedMap<>();
    private final SharedMap<Integer, Integer> nextOrdinal = new SharedMap<>();
    // How many of a table's pooled entries are data manifests without a first row id, if any
    private final SharedMap<Integer, Integer> poolUnnumbered = new SharedMap<>();
    private final SharedMap<Integer, java.util.SortedMap<Long, SnapshotPages.SealedBlock>>
        sealedBlocks = new SharedMap<>();
    private final List<DroppedPage> droppedPages = new ArrayList<>();
    private ConflictEncodings.Config conflictEncoding;
    private int snapshotBlock;
    private int snapshotWindow;
    // A table's encoding state: shared with the state this builder continues until the encoding
    // changes it here (conflictState), which copies it first (ownedStates)
    private final SharedMap<Integer, EncodingState> conflictStates = new SharedMap<>();
    private final Set<Integer> ownedStates = new HashSet<>();
    // Whether the namespace lookup may not match the entries. Every change keeps the lookups but
    // addNamespace, which leaves the namespace lookup to rebuildNamespaceLookup (build calls it
    // after one); the table and view lookups every change keeps, a checkpoint's rows included
    private boolean lookupsStale = false;

    Builder() {
      // The root namespace is an ordinary row with id 0, so it is versioned
      // like any other parent: creating or dropping a top-level namespace bumps
      // it. It cannot be created or dropped, and it is not addressable by name
      // (see rebuildNamespaceLookup). A decoded checkpoint replaces this default row.
      namespaceById.put(ROOT_ID, new NsEntry(ROOT_ID, "", 0));
    }

    public Builder setNextNamespaceId(int id) {
      this.nextNamespaceId = id;
      return this;
    }

    public Builder setNextTableId(int id) {
      this.nextTableId = id;
      return this;
    }

    public Builder setNextViewId(int id) {
      this.nextViewId = id;
      return this;
    }

    /**
     * Sizes the maps that hold an entry per table, pointer or inline (the tables, their lookup,
     * their encoding states), for about {@code tables} entries, as a checkpoint's decode expects
     * ({@link SharedMap#expect}): an empty builder's maps then fill without growing.
     */
    Builder expectTables(int tables) {
      tableById.expect(tables);
      tableLookup.expect(tables);
      conflictStates.expect(tables);
      return this;
    }

    /**
     * Sizes the maps that hold an entry per inline table (its metadata, manifest prefix, pool,
     * lists, ordinals) for about {@code tables} entries, as {@link #expectTables} does.
     */
    Builder expectInlineTables(int tables) {
      tblInlineMetadata.expect(tables);
      tblManifestPrefix.expect(tables);
      manifestPool.expect(tables);
      snapshotManifests.expect(tables);
      poolOrdinals.expect(tables);
      nextOrdinal.expect(tables);
      return this;
    }

    /** How many buckets the tables' map has (tests; {@link SharedMap#expect}). */
    int tableBucketCount() {
      return tableById.bucketCount();
    }

    /** The capacity the buckets of the tables' map take (tests). */
    int tableBucketCapacity() {
      return tableById.bucketCapacity();
    }

    /** How many buckets the inline tables' maps have (tests). */
    int inlineTableBucketCount() {
      return tblInlineMetadata.bucketCount();
    }

    /** The capacity the buckets of the inline tables' maps take (tests). */
    int inlineTableBucketCapacity() {
      return tblInlineMetadata.bucketCapacity();
    }

    public Builder addNamespace(int id, int parentId, String name, int version) {
      return addNamespace(id, parentId, name, version, 0);
    }

    /** Adds namespace {@code id}, which has freed {@code removals} names ({@link NsEntry}). */
    public Builder addNamespace(int id, int parentId, String name, int version, int removals) {
      return addNamespace(id, parentId, name, version, removals, 0);
    }

    /**
     * Adds namespace {@code id}, which has freed {@code removals} names, its properties at {@code
     * propertiesVersion} ({@link NsEntry}).
     */
    public Builder addNamespace(
        int id, int parentId, String name, int version, int removals, int propertiesVersion) {
      NsEntry entry = new NsEntry(parentId, name, version, removals, propertiesVersion);
      namespaceById.put(id, entry);
      // Keep nextNamespaceId monotone: a transaction-replayed CreateNamespaceAction
      // adds an id that wasn't reflected in the (older) checkpoint header, so the
      // checkpoint-derived nextNamespaceId would otherwise hand the same id out
      // again on the next commit and overwrite this entry.
      if (id >= nextNamespaceId) {
        nextNamespaceId = id + 1;
      }
      // The namespace lookup is rebuilt once the namespaces are added (rebuildNamespaceLookup)
      lookupsStale = true;
      return this;
    }

    /**
     * Rebuilds the namespace lookup, which {@link #addNamespace} leaves stale: call it once a
     * checkpoint's or a test's namespaces are added ({@link #build} does after any). The table and
     * view lookups need no rebuild: every change keeps them, as {@link #addTable} and {@link
     * #addView} do for a checkpoint's rows, each of which comes after its namespace.
     */
    public Builder rebuildNamespaceLookup() {
      // Straight into the lookup: a map built apart and copied in would hash each key twice more
      namespaceLookup.clear();
      namespaceLookupOfEntries(namespaceLookup);
      lookupsStale = false;
      return this;
    }

    private <M extends Map<Namespace, Integer>> M namespaceLookupOfEntries(M lookup) {
      for (Integer id : namespaceById.keySet()) {
        if (id != ROOT_ID) {  // the root is not a namespace callers can name
          lookup.put(buildNamespace(id), id);
        }
      }
      return lookup;
    }

    private Map<TableIdentifier, Integer> tableLookupOfEntries() {
      Map<Integer, Namespace> namespaces = new HashMap<>();
      Map<TableIdentifier, Integer> lookup = new HashMap<>();
      tableById.forEach((id, entry) -> lookup.put(
          TableIdentifier.of(namespaces.computeIfAbsent(entry.namespaceId, this::buildNamespace),
              entry.name),
          id));
      return lookup;
    }

    private Map<TableIdentifier, Integer> viewLookupOfEntries() {
      Map<Integer, Namespace> namespaces = new HashMap<>();
      Map<TableIdentifier, Integer> lookup = new HashMap<>();
      viewById.forEach((id, entry) -> lookup.put(
          TableIdentifier.of(namespaces.computeIfAbsent(entry.namespaceId, this::buildNamespace),
              entry.name),
          id));
      return lookup;
    }

    /** Fails unless the lookups this builder kept are those its entries make. */
    private void checkLookups() {
      Map<Namespace, Integer> namespaces = namespaceLookupOfEntries(new HashMap<>());
      Map<TableIdentifier, Integer> tables = tableLookupOfEntries();
      Map<TableIdentifier, Integer> views = viewLookupOfEntries();
      if (!namespaceLookup.equals(namespaces) || !tableLookup.equals(tables)
          || !viewLookup.equals(views)) {
        throw new ReplayCheckError(String.format(
            "The lookups a builder kept differ from its entries': namespaces %s, expected %s;"
                + " tables %s, expected %s; views %s, expected %s",
            namespaceLookup, namespaces, tableLookup, tables, viewLookup, views));
      }
    }

    public Builder removeNamespace(int id) {
      Preconditions.checkArgument(id != ROOT_ID, "Cannot remove the root namespace");
      // Find the lookup key before removing from namespaceById, since the path
      // needs the entry.
      if (namespaceById.containsKey(id)) {
        removeLookup(namespaceLookup, pathOrNull(id), id);
        namespaceById.remove(id);
        nsProperties.remove(id);
        ownedProperties.remove(id);
      }
      return this;
    }

    /**
     * The path of namespace {@code id}, or null if it or an ancestor is gone. A
     * transaction that drops a namespace and its child may apply the drops in
     * either order, so a removal cannot rely on the parent chain.
     */
    private Namespace pathOrNull(int id) {
      List<String> levels = new ArrayList<>();
      for (int cur = id; cur != ROOT_ID; ) {
        NsEntry entry = namespaceById.get(cur);
        if (entry == null) {
          return null;
        }
        levels.add(entry.name);
        cur = entry.parentId;
      }
      Collections.reverse(levels);
      return levels.isEmpty() ? Namespace.empty() : Namespace.of(levels.toArray(new String[0]));
    }

    private static <K> void removeLookup(Map<K, Integer> lookup, K key, int id) {
      if (key != null) {
        lookup.remove(key);
        return;
      }
      for (Map.Entry<K, Integer> entry : lookup.entrySet()) {
        if (entry.getValue() == id) {
          lookup.remove(entry.getKey());
          return;
        }
      }
    }

    private TableIdentifier tableKeyOrNull(TblEntry entry) {
      Namespace ns = pathOrNull(entry.namespaceId);
      return ns == null ? null : TableIdentifier.of(ns, entry.name);
    }

    private TableIdentifier viewKeyOrNull(ViewEntry entry) {
      Namespace ns = pathOrNull(entry.namespaceId);
      return ns == null ? null : TableIdentifier.of(ns, entry.name);
    }

    /** Adds view {@code id} with {@code metadata}, whole (a file's location, or inline). */
    Builder addView(int id, int namespaceId, String name, int version, ViewMetadataRef metadata) {
      viewById.put(id, new ViewEntry(namespaceId, name, version, metadata));
      viewLookup.put(TableIdentifier.of(buildNamespace(namespaceId), name), id);
      // As addTable: keep nextViewId ahead of any id that arrived via transaction replay
      if (id >= nextViewId) {
        nextViewId = id + 1;
      }
      return this;
    }

    /**
     * Adds view {@code id} as a checkpoint's row holds it: with {@code identityVersion}, its
     * version when it last took its name or its form.
     */
    Builder addView(int id, int namespaceId, String name, int version, ViewMetadataRef metadata,
        int identityVersion) {
      addView(id, namespaceId, name, version, metadata);
      viewById.put(id, new ViewEntry(namespaceId, name, version, metadata, identityVersion));
      return this;
    }

    /**
     * Sets view {@code id}'s metadata, whole, at {@code newVersion}: the version it takes its form
     * at, if it moves between a metadata file and inline.
     */
    Builder updateView(int id, int newVersion, ViewMetadataRef metadata) {
      ViewEntry old = viewById.get(id);
      if (old != null) {
        int identity = old.isInline() == (metadata.inline() != null)
            ? old.identityVersion : newVersion;
        viewById.put(id,
            new ViewEntry(old.namespaceId, old.name, newVersion, metadata, identity));
      }
      return this;
    }

    /** Changes inline view {@code id}'s properties alone, moving it to {@code newVersion}. */
    Builder changeViewProperties(int id, int newVersion, ViewPropertyChange change) {
      ViewEntry old = viewById.get(id);
      if (old != null) {
        viewById.put(id, old.withPropertyChange(newVersion, change));
      }
      return this;
    }

    /** Moves view {@code id} to a new name, keeping its id and metadata. */
    Builder renameView(int id, int newNamespaceId, String newName, int newVersion) {
      ViewEntry old = viewById.get(id);
      if (old == null) {
        return this;
      }
      removeLookup(viewLookup, viewKeyOrNull(old), id);
      viewById.put(id, old.renamed(newNamespaceId, newName, newVersion));
      viewLookup.put(TableIdentifier.of(buildNamespace(newNamespaceId), newName), id);
      return this;
    }

    Builder removeView(int id) {
      ViewEntry entry = viewById.remove(id);
      if (entry != null) {
        removeLookup(viewLookup, viewKeyOrNull(entry), id);
      }
      return this;
    }

    public int viewVersion(int viewId) {
      ViewEntry entry = viewById.get(viewId);
      return entry != null ? entry.version : -1;
    }

    public ViewEntry viewEntry(int viewId) {
      return viewById.get(viewId);
    }

    public Integer viewId(TableIdentifier ident) {
      return viewLookup.get(ident);
    }

    public int nextViewId() {
      return nextViewId;
    }

    /** Whether a view of namespace {@code nsId}, which exists, is named {@code name}. */
    public boolean viewNameTaken(int nsId, String name) {
      return viewLookup.containsKey(TableIdentifier.of(buildNamespace(nsId), name));
    }

    public Builder updateNamespaceVersion(int id, int newVersion) {
      NsEntry old = namespaceById.get(id);
      if (old != null) {
        namespaceById.put(id, new NsEntry(
            old.parentId, old.name, newVersion, old.removals, old.propertiesVersion));
      }
      return this;
    }

    /**
     * Increments the version of a namespace's children by one. Called from the applies of actions
     * that change them (a create, drop or rename in or out of it) so that concurrent or replayed
     * actions whose preconditions captured the pre-bump version fail {@code verify}.
     */
    public Builder bumpNamespaceVersion(int id) {
      NsEntry old = namespaceById.get(id);
      if (old != null) {
        namespaceById.put(id, new NsEntry(
            old.parentId, old.name, old.version + 1, old.removals, old.propertiesVersion));
      }
      return this;
    }

    /**
     * Counts a name freed in namespace {@code id} ({@link NsEntry#removals}): a table dropped or
     * renamed out of its name there, or a child namespace dropped. Called with the version's bump.
     */
    public Builder bumpNamespaceRemovals(int id) {
      NsEntry old = namespaceById.get(id);
      if (old != null) {
        namespaceById.put(id, new NsEntry(
            old.parentId, old.name, old.version, old.removals + 1, old.propertiesVersion));
      }
      return this;
    }

    /**
     * Increments the version of a namespace's properties by one ({@link
     * NsEntry#propertiesVersion}): a property set or removed.
     */
    public Builder bumpNamespacePropertiesVersion(int id) {
      NsEntry old = namespaceById.get(id);
      if (old != null) {
        namespaceById.put(id, new NsEntry(
            old.parentId, old.name, old.version, old.removals, old.propertiesVersion + 1));
      }
      return this;
    }

    public Builder addTable(int id, int namespaceId, String name, int version, String metadataLocation) {
      TblEntry entry = new TblEntry(namespaceId, name, version, metadataLocation);
      tableById.put(id, entry);

      Namespace ns = buildNamespace(namespaceId);
      tableLookup.put(TableIdentifier.of(ns, name), id);
      // Same monotonicity argument as addNamespace: keep nextTableId ahead of
      // any id that arrived via transaction replay.
      if (id >= nextTableId) {
        nextTableId = id + 1;
      }
      return this;
    }

    /**
     * Removes a table, with its inline metadata and manifest lists if it has them, and its
     * conflict encoding's state.
     */
    public Builder removeTable(int id) {
      TblEntry entry = tableById.remove(id);
      if (entry != null) {
        removeLookup(tableLookup, tableKeyOrNull(entry), id);
      }
      conflictStates.remove(id);
      ownedStates.remove(id);
      return removeInlineMetadata(id);
    }

    public Builder updateTableLocation(int id, int newVersion, String metadataLocation) {
      TblEntry old = tableById.get(id);
      if (old != null) {
        tableById.put(id, new TblEntry(old.namespaceId, old.name, newVersion, metadataLocation));
      }
      return this;
    }

    /**
     * Renames a table in place: keeps the id, swaps namespaceId/name/version, and
     * preserves the existing metadataLocation (inline tables carry null here).
     * Inline state (tblInlineMetadata, tblManifestPrefix, manifestPool,
     * snapshotManifests) is id-keyed and intentionally untouched. See SPEC_TM.md
     * "Rename".
     */
    public Builder renameTable(int id, int newNamespaceId, String newName, int newVersion) {
      TblEntry old = tableById.get(id);
      if (old == null) {
        return this;
      }
      removeLookup(tableLookup, tableKeyOrNull(old), id);
      tableById.put(id, new TblEntry(newNamespaceId, newName, newVersion, old.metadataLocation));
      Namespace newNs = buildNamespace(newNamespaceId);
      tableLookup.put(TableIdentifier.of(newNs, newName), id);
      return this;
    }

    /**
     * Adds an inline table (metadata stored in catalog, not external file).
     * The table is also added to tableById with null metadataLocation for lookup.
     */
    public Builder addInlineTable(
        int id, int namespaceId, String name, int version,
        byte[] metadata, String manifestListPrefix) {
      return addInlineTable(
          id, namespaceId, name, version, metadata,
          InlineMetadataCodecs.TAG_JSON_GZIP, manifestListPrefix);
    }

    /**
     * Adds an inline table with an explicit codec tag for the encoded metadata
     * bytes.
     */
    public Builder addInlineTable(
        int id, int namespaceId, String name, int version,
        byte[] metadata, byte metadataCodec, String manifestListPrefix) {
      // Add to tableById for lookup (null location marks it as inline)
      TblEntry entry = new TblEntry(namespaceId, name, version, null);
      tableById.put(id, entry);
      Namespace ns = buildNamespace(namespaceId);
      tableLookup.put(TableIdentifier.of(ns, name), id);
      // Store inline-specific data
      tblInlineMetadata.put(id, InlineTable.ofBytes(metadata, metadataCodec));
      tblManifestPrefix.put(id, manifestListPrefix);
      // Same monotonicity argument as addTable: keep nextTableId ahead of any id
      // that arrived via transaction replay. Without this, a fresh checkpoint
      // (post-CAS) carries nextTableId from before the inline table was created;
      // the next replay allocates the same id again and the second
      // createTableInline overwrites the first in tableById / tblInlineMetadata.
      // testListTables, testRenameTableDestinationTableAlreadyExists, and the
      // append+TM transaction tests' NoSuchTable errors all trace back to this.
      if (id >= nextTableId) {
        nextTableId = id + 1;
      }
      return this;
    }

    /**
     * Updates inline metadata and version, recording the codec used to encode
     * {@code metadata}. Preserves the manifest pool. A table that returns to
     * inline storage gets its metadata directory as its manifest prefix, as a
     * created one does ({@link CatalogState#manifestPrefix}).
     */
    public Builder updateInlineMetadata(int id, int newVersion, byte[] metadata, byte codec) {
      return updateInlineTable(id, newVersion, InlineTable.ofBytes(metadata, codec));
    }

    /** As {@link #updateInlineMetadata}, with the table's metadata as replay keeps it. */
    Builder updateInlineTable(int id, int newVersion, InlineTable table) {
      tblInlineMetadata.put(id, table);
      tblManifestPrefix.computeIfAbsent(id, k -> manifestPrefix(table));
      TblEntry old = tableById.get(id);
      if (old != null) {
        tableById.put(id, new TblEntry(old.namespaceId, old.name, newVersion, null));
      }
      return this;
    }

    /** Removes inline metadata for a table (e.g., when transitioning to pointer mode). */
    public Builder removeInlineMetadata(int id) {
      tblInlineMetadata.remove(id);
      tblManifestPrefix.remove(id);
      manifestPool.remove(id);
      snapshotManifests.remove(id);
      poolOrdinals.remove(id);
      nextOrdinal.remove(id);
      poolUnnumbered.remove(id);
      java.util.SortedMap<Long, SnapshotPages.SealedBlock> sealed = sealedBlocks.remove(id);
      if (sealed != null) {
        for (SnapshotPages.SealedBlock block : sealed.values()) {
          droppedPages.add(new DroppedPage(block.pageName(id)));
        }
      }
      return this;
    }

    /** The table's inline manifest lists, by snapshot. */
    Map<Long, List<String>> snapshotManifests(int tblId) {
      return lists(tblId);
    }

    /**
     * What holds the table's inline manifest lists (null for none): the same object until a change
     * to them, as each change replaces it.
     */
    Object listsKey(int tblId) {
      return snapshotManifests.get(tblId);
    }

    /** The table's sealed snapshot blocks, by block. */
    java.util.SortedMap<Long, SnapshotPages.SealedBlock> sealedBlocks(int tblId) {
      java.util.SortedMap<Long, SnapshotPages.SealedBlock> blocks = sealedBlocks.get(tblId);
      return blocks != null ? blocks : java.util.Collections.emptySortedMap();
    }

    /** Sets (or replaces) a sealed block of the table; one with no live id is dropped. */
    Builder setSealedBlock(int tblId, SnapshotPages.SealedBlock block) {
      java.util.SortedMap<Long, SnapshotPages.SealedBlock> before = sealedBlocks(tblId);
      if (block.liveIds.length == 0) {
        // Its last snapshot expired or came back: its page is garbage once a root drops it
        SnapshotPages.SealedBlock gone = before.get(block.block);
        if (gone != null) {
          droppedPages.add(new DroppedPage(gone.pageName(tblId)));
        }
      }
      SnapshotPages.SealedBlockMap blocks = SnapshotPages.SealedBlockMap.with(before, block);
      if (blocks == null) {
        sealedBlocks.remove(tblId);
      } else {
        sealedBlocks.put(tblId, blocks);
      }
      return this;
    }

    /**
     * The sealed block whose live ids hold {@code snapshotId}, or null: a search of the table's
     * index of them ({@link SnapshotPages.SealedBlockMap#blockOf}).
     */
    SnapshotPages.SealedBlock sealedBlockOf(int tblId, long snapshotId) {
      return blockOf(sealedBlocks(tblId), snapshotId);
    }

    // The replay check (fileio.catalog.replay.check, which surefire sets): a pool entry restated,
    // and lookups a builder kept that its entries would not make, fail
    private static final boolean POOL_CHECK = Boolean.getBoolean("fileio.catalog.replay.check");

    /**
     * Whether two manifest list entries agree in every field. Content (InlineManifests) is
     * compared only where both carry it: an entry without it states nothing of it, as a writer
     * naming a manifest it read from a file, or one whose content the catalog moved to its file.
     */
    static boolean samePoolEntry(ManifestFile a, ManifestFile b) {
      InlineManifests.Content ca = InlineManifests.contentOf(a);
      InlineManifests.Content cb = InlineManifests.contentOf(b);
      return (ca == null || cb == null || ca.equals(cb))
          && a.path().equals(b.path())
          && a.length() == b.length()
          && a.partitionSpecId() == b.partitionSpecId()
          && a.content() == b.content()
          && a.sequenceNumber() == b.sequenceNumber()
          && a.minSequenceNumber() == b.minSequenceNumber()
          && java.util.Objects.equals(a.snapshotId(), b.snapshotId())
          && java.util.Objects.equals(a.addedFilesCount(), b.addedFilesCount())
          && java.util.Objects.equals(a.existingFilesCount(), b.existingFilesCount())
          && java.util.Objects.equals(a.deletedFilesCount(), b.deletedFilesCount())
          && java.util.Objects.equals(a.addedRowsCount(), b.addedRowsCount())
          && java.util.Objects.equals(a.existingRowsCount(), b.existingRowsCount())
          && java.util.Objects.equals(a.deletedRowsCount(), b.deletedRowsCount())
          && samePartitions(a.partitions(), b.partitions())
          && sameBytes(a.keyMetadata(), b.keyMetadata())
          && java.util.Objects.equals(a.firstRowId(), b.firstRowId());
    }

    private static boolean samePartitions(
        List<ManifestFile.PartitionFieldSummary> a, List<ManifestFile.PartitionFieldSummary> b) {
      if (a == null || b == null) {
        return a == b;
      }
      if (a.size() != b.size()) {
        return false;
      }
      for (int i = 0; i < a.size(); i++) {
        ManifestFile.PartitionFieldSummary x = a.get(i);
        ManifestFile.PartitionFieldSummary y = b.get(i);
        if (x.containsNull() != y.containsNull()
            || !java.util.Objects.equals(x.containsNaN(), y.containsNaN())
            || !sameBytes(x.lowerBound(), y.lowerBound())
            || !sameBytes(x.upperBound(), y.upperBound())) {
          return false;
        }
      }
      return true;
    }

    private static boolean sameBytes(java.nio.ByteBuffer a, java.nio.ByteBuffer b) {
      if (a == null || b == null) {
        return a == b;
      }
      return java.util.Arrays.equals(
          org.apache.iceberg.util.ByteBuffers.toByteArray(a),
          org.apache.iceberg.util.ByteBuffers.toByteArray(b));
    }

    /** Every field of a manifest list entry. */
    static String poolEntry(ManifestFile m) {
      StringBuilder partitions = new StringBuilder("[");
      if (m.partitions() != null) {
        for (ManifestFile.PartitionFieldSummary p : m.partitions()) {
          partitions.append(String.format("(null=%s nan=%s lower=%s upper=%s)",
              p.containsNull(), p.containsNaN(), hex(p.lowerBound()), hex(p.upperBound())));
        }
      }
      partitions.append(']');
      return String.format(
          "path=%s length=%d spec=%d content=%s seq=%d min-seq=%d snapshot=%s"
              + " files=%s/%s/%s rows=%s/%s/%s partitions=%s key=%s first-row-id=%s inline=%s",
          m.path(), m.length(), m.partitionSpecId(), m.content(), m.sequenceNumber(),
          m.minSequenceNumber(), m.snapshotId(), m.addedFilesCount(), m.existingFilesCount(),
          m.deletedFilesCount(), m.addedRowsCount(), m.existingRowsCount(),
          m.deletedRowsCount(), m.partitions() == null ? null : partitions,
          hex(m.keyMetadata()), m.firstRowId(), InlineManifests.contentOf(m));
    }

    private static String hex(java.nio.ByteBuffer buffer) {
      if (buffer == null) {
        return null;
      }
      return java.util.HexFormat.of().formatHex(org.apache.iceberg.util.ByteBuffers.toByteArray(buffer));
    }

    /** The table's manifest pool, which a change replaces. */
    private PersistentMap<String, ManifestFile> pool(int tblId) {
      Map<String, ManifestFile> pool = manifestPool.get(tblId);
      return pool != null ? PersistentMap.copyOf(pool) : PersistentMap.empty();
    }

    /** The table's manifest lists, which a change replaces. */
    private PersistentMap<Long, List<String>> lists(int tblId) {
      Map<Long, List<String>> lists = snapshotManifests.get(tblId);
      return lists != null ? PersistentMap.copyOf(lists) : PersistentMap.empty();
    }

    /**
     * Adds a ManifestFile to the table's pool. A pooled path's entry never changes: the lists that
     * name the path share it (SPEC_ML.md, AddManifestDelta), and a record that would change it
     * does not apply ({@link #restatesPooledManifest}). A path added again with an equal entry
     * keeps the entry the pool holds, the same object, so what was made from it stays valid.
     */
    public Builder addManifestToPool(int tblId, ManifestFile manifest) {
      Map<String, ManifestFile> current = manifestPool.get(tblId);
      ManifestFile pooled = current != null ? current.get(manifest.path()) : null;
      if (pooled != null) {
        if (pooled == manifest || samePoolEntry(pooled, manifest)) {
          return this;
        }
        // replay rejects such a record; under the replay check, reaching here is a bug
        if (POOL_CHECK) {
          throw new ReplayCheckError(String.format(
              "table %d restates pooled manifest %s: %s -> %s",
              tblId, manifest.path(), poolEntry(pooled), poolEntry(manifest)));
        }
      }
      manifestPool.put(tblId, pool(tblId).plus(manifest.path(), manifest));
      countUnnumbered(tblId, pooled, manifest);
      if (pooled == null) {
        int ordinal = nextOrdinal.getOrDefault(tblId, 0);
        poolOrdinals.put(tblId, ordinals(tblId).plus(manifest.path(), ordinal));
        nextOrdinal.put(tblId, ordinal + 1);
      }
      return this;
    }

    /**
     * Drops the content of the table's pooled manifests at {@code paths}, which their writer wrote
     * to their files (INLINE_MANIFESTS.md MD4): each keeps its entry and ordinal, as a file. A path
     * the pool lacks, or holds without content, is passed over.
     */
    Builder exportManifests(int tblId, java.util.Collection<String> paths) {
      PersistentMap<String, ManifestFile> pool = null;
      for (String path : paths) {
        Map<String, ManifestFile> current = pool != null ? pool : manifestPool.get(tblId);
        ManifestFile entry = current != null ? current.get(path) : null;
        if (entry != null && InlineManifests.contentOf(entry) != null) {
          ManifestFile exported = InlineManifests.withoutContent(entry);
          pool = (pool != null ? pool : pool(tblId)).plus(path, exported);
          countUnnumbered(tblId, entry, exported);
        }
      }
      if (pool != null) {
        manifestPool.put(tblId, pool);
      }
      return this;
    }

    /**
     * Adds {@code manifest} to the table's pool with the ordinal a checkpoint gave it; the table's
     * counter is set apart ({@link #setNextOrdinal}).
     */
    Builder addManifestToPool(int tblId, ManifestFile manifest, int ordinal) {
      PersistentMap<String, ManifestFile> pool = pool(tblId);
      ManifestFile pooled = pool.get(manifest.path());
      manifestPool.put(tblId, pool.plus(manifest.path(), manifest));
      countUnnumbered(tblId, pooled, manifest);
      poolOrdinals.put(tblId, ordinals(tblId).plus(manifest.path(), ordinal));
      return this;
    }

    /** Whether {@code manifest} is a data manifest without a first row id. */
    static boolean unnumbered(ManifestFile manifest) {
      return manifest != null && manifest.content() == org.apache.iceberg.ManifestContent.DATA
          && manifest.firstRowId() == null;
    }

    /** Counts the table's pooled entry for a path going from {@code was} to {@code now}. */
    private void countUnnumbered(int tblId, ManifestFile was, ManifestFile now) {
      int change = (unnumbered(now) ? 1 : 0) - (unnumbered(was) ? 1 : 0);
      if (change != 0) {
        int count = poolUnnumbered.getOrDefault(tblId, 0) + change;
        if (count == 0) {
          poolUnnumbered.remove(tblId);
        } else {
          poolUnnumbered.put(tblId, count);
        }
      }
    }

    /**
     * How many of the table's pooled entries are data manifests without a first row id (written
     * before its upgrade to v3, which a commit's retry gives ids). Under the replay check, counted
     * again from the pool.
     */
    int poolUnnumbered(int tblId) {
      int count = poolUnnumbered.getOrDefault(tblId, 0);
      if (POOL_CHECK) {
        int counted = 0;
        for (ManifestFile entry : manifestPool(tblId).values()) {
          if (unnumbered(entry)) {
            counted++;
          }
        }
        if (counted != count) {
          throw new ReplayCheckError(String.format(
              "table %d counts %d pooled data manifests without row ids, and its pool holds %d",
              tblId, count, counted));
        }
      }
      return count;
    }

    /** Sets the ordinal the table's next newly pooled manifest takes, as a checkpoint holds it. */
    Builder setNextOrdinal(int tblId, int ordinal) {
      nextOrdinal.put(tblId, ordinal);
      return this;
    }

    /** The table's pooled manifests' ordinals, which a change replaces. */
    private PersistentMap<String, Integer> ordinals(int tblId) {
      Map<String, Integer> ordinals = poolOrdinals.get(tblId);
      return ordinals != null ? PersistentMap.copyOf(ordinals) : PersistentMap.empty();
    }

    /** Drops {@code paths} from the table's pool and their ordinals. */
    private void dropPooled(int tblId, java.util.Collection<String> paths) {
      PersistentMap<String, ManifestFile> pool = pool(tblId);
      PersistentMap<String, Integer> ordinals = ordinals(tblId);
      for (String path : paths) {
        if (poolUnnumbered.containsKey(tblId)) {
          countUnnumbered(tblId, pool.get(path), null);
        }
        pool = pool.minus(path);
        ordinals = ordinals.minus(path);
      }
      manifestPool.put(tblId, pool);
      poolOrdinals.put(tblId, ordinals);
    }

    /**
     * Whether a manifest update of table {@code tblId} names a path its pool holds with an entry
     * that differs from {@code resolved} in some field: an update that would change the entry every
     * list naming the path shares, which does not apply. {@code path} is the update's resolved path,
     * computed without resolving the entry, so a path the pool lacks costs a lookup.
     */
    public boolean restatesPooledManifest(
        int tblId, String path, java.util.function.Supplier<ManifestFile> resolved) {
      Map<String, ManifestFile> current = manifestPool.get(tblId);
      ManifestFile pooled = current != null ? current.get(path) : null;
      return pooled != null && !samePoolEntry(pooled, resolved.get());
    }

    private static String[] nonNull(String[] paths) {
      for (String path : paths) {
        java.util.Objects.requireNonNull(path);
      }
      return paths;
    }

    /** Sets the manifest list for a snapshot (list of manifest paths in the pool). */
    public Builder setSnapshotManifests(int tblId, long snapshotId, List<String> paths) {
      // one copy, kept as it is (List.copyOf's copies twice), refusing a null path as it does
      List<String> stored = paths instanceof ManifestLists.Stored
          ? paths : ManifestLists.whole(nonNull(paths.toArray(new String[0])));
      snapshotManifests.put(tblId, lists(tblId).plus(snapshotId, stored));
      return this;
    }

    /** Whether the table has an inline manifest list for {@code snapshotId}. */
    public boolean hasSnapshotManifests(int tblId, long snapshotId) {
      Map<Long, List<String>> refs = snapshotManifests.get(tblId);
      return refs != null && refs.containsKey(snapshotId);
    }

    /** The table's manifest pool, by path: every manifest its inline lists name. */
    Map<String, ManifestFile> manifestPool(int tblId) {
      Map<String, ManifestFile> pool = manifestPool.get(tblId);
      return pool != null ? pool : Map.of();
    }

    /** Returns true if the table has any manifest pool entries. */
    public boolean hasManifestPool(int tblId) {
      Map<String, ManifestFile> pool = manifestPool.get(tblId);
      return pool != null && !pool.isEmpty();
    }

    /** Returns the manifest paths for a snapshot, or empty list. */
    public List<String> snapshotManifestPaths(int tblId, long snapshotId) {
      Map<Long, List<String>> refs = snapshotManifests.get(tblId);
      if (refs == null) {
        return List.of();
      }
      List<String> paths = refs.get(snapshotId);
      return paths != null ? paths : List.of();
    }

    /**
     * Returns the set of snapshot ids for which this table has manifest ref
     * lists in the pool. Used by full-mode replay to reconcile pool refs
     * against the new {@code TableMetadata} (drop refs for snapshots that
     * are no longer present).
     */
    public Set<Long> snapshotManifestKeys(int tblId) {
      Map<Long, List<String>> refs = snapshotManifests.get(tblId);
      if (refs == null) {
        return java.util.Collections.emptySet();
      }
      return new HashSet<>(refs.keySet());
    }

    /**
     * Drops a snapshot's manifest ref list and GCs any pool entries no longer
     * referenced. Called from RemoveSnapshotsUpdate replay to prevent unbounded
     * pool growth after snapshot expiration (SPEC_ML.md).
     */
    public Builder removeSnapshotManifests(int tblId, long snapshotId) {
      return removeSnapshotManifests(tblId, List.of(snapshotId));
    }

    /**
     * Drops the manifest ref lists of {@code snapshotIds} and GCs the pool entries no remaining
     * list names, scanning the remaining lists once.
     */
    public Builder removeSnapshotManifests(int tblId, java.util.Collection<Long> snapshotIds) {
      return removeSnapshotManifests(tblId, snapshotIds, null);
    }

    /**
     * {@link #removeSnapshotManifests(int, java.util.Collection)}, where {@code named}, if not
     * null, is every path the removed lists name, each once (a sealed block's page's pool): the
     * candidates to drop, which are otherwise gathered from the lists path by path.
     */
    Builder removeSnapshotManifests(
        int tblId, java.util.Collection<Long> snapshotIds, Set<String> named) {
      Map<Long, List<String>> refs = snapshotManifests.get(tblId);
      if (refs == null) {
        return this;
      }
      List<List<String>> removed = new ArrayList<>();
      long removedPaths = 0;
      PersistentMap<Long, List<String>> lists = PersistentMap.copyOf(refs);
      for (long snapshotId : snapshotIds) {
        List<String> paths = lists.get(snapshotId);
        if (paths != null) {
          removed.add(paths);
          removedPaths += paths.size();
          lists = lists.minus(snapshotId);
        }
      }
      if (lists == refs) {
        return this;
      }
      snapshotManifests.put(tblId, lists);
      refs = lists;
      if (removedPaths == 0) {
        return this;
      }
      long keptPaths = 0;
      for (List<String> snapRefs : refs.values()) {
        keptPaths += snapRefs.size();
      }
      Map<String, ManifestFile> held = manifestPool.get(tblId);
      if (held != null && keptPaths + held.size() < removedPaths) {
        // An expiry of a long history (lists that each name every manifest since the table's
        // last rewrite): every pool entry is named by a list (SPEC_ML.md), so those no list
        // left names are the ones to drop, cheaper to find from the lists kept
        Set<String> kept = new HashSet<>();
        for (List<String> snapRefs : refs.values()) {
          kept.addAll(snapRefs);
        }
        List<String> unnamed = new ArrayList<>();
        for (String path : held.keySet()) {
          if (!kept.contains(path)) {
            unnamed.add(path);
          }
        }
        dropPooled(tblId, unnamed);
        return this;
      }
      Set<String> dropped = new HashSet<>();
      if (named != null) {
        dropped.addAll(named);
      }
      if (named == null || POOL_CHECK) {
        Set<String> gathered = new HashSet<>();
        for (List<String> paths : removed) {
          gathered.addAll(paths);
        }
        if (named != null && !gathered.equals(dropped)) {
          throw new ReplayCheckError(String.format(
              "table %d: the removed lists name %d manifests, and %d were given",
              tblId, gathered.size(), dropped.size()));
        }
        dropped = gathered;
      }
      // Paths still referenced by any remaining snapshot stay
      for (List<String> snapRefs : refs.values()) {
        for (String path : snapRefs) {
          dropped.remove(path);
        }
        if (dropped.isEmpty()) {
          return this;
        }
      }
      if (manifestPool.containsKey(tblId)) {
        dropPooled(tblId, dropped);
      }
      return this;
    }

    public boolean isInlineTable(int id) {
      return tblInlineMetadata.containsKey(id);
    }

    public byte[] inlineMetadata(int id) {
      InlineTable table = tblInlineMetadata.get(id);
      return table != null ? table.bytes() : null;
    }

    /** The table's inline metadata, or null if it is not inline. */
    InlineTable inlineTable(int id) {
      return tblInlineMetadata.get(id);
    }

    /**
     * The metadata location of inline table {@code id} at its version, as a client's load names
     * it ({@code LogCatalog.metadataLocation}); the metadata log of its next version records it.
     */
    String inlineLocation(int id) {
      return inlineLocation(id, tableVersion(id));
    }

    /** {@link #inlineLocation(int)} at version {@code version} of the table. */
    String inlineLocation(int id, int version) {
      TblEntry entry = tableById.get(id);
      TableIdentifier ident = entry != null ? tableKeyOrNull(entry) : null;
      return "inline://" + ident + "#" + id + "." + version;
    }

    /** Codec tag for the bytes returned by {@link #inlineMetadata(int)}. */
    public byte inlineMetadataCodec(int id) {
      InlineTable table = tblInlineMetadata.get(id);
      Preconditions.checkState(
          table != null, "Not an inline table or missing codec tag: %s", id);
      return table.codec();
    }

    public String manifestListPrefix(int id) {
      return tblManifestPrefix.get(id);
    }

    public Builder setNamespaceProperty(int namespaceId, String key, String value) {
      properties(namespaceId).put(key, value);
      return this;
    }

    public Builder removeNamespaceProperty(int namespaceId, String key) {
      Map<String, String> props = nsProperties.get(namespaceId);
      if (props != null && props.containsKey(key)) {
        properties(namespaceId).remove(key);
      }
      return this;
    }

    /** The namespace's properties, to change: copied first if a state shares them. */
    private Map<String, String> properties(int namespaceId) {
      Map<String, String> props = nsProperties.get(namespaceId);
      if (props == null || !ownedProperties.contains(namespaceId)) {
        props = props == null ? new HashMap<>() : new HashMap<>(props);
        nsProperties.put(namespaceId, props);
        ownedProperties.add(namespaceId);
      }
      return props;
    }

    public Integer namespaceId(Namespace ns) {
      return namespaceLookup.get(ns);
    }

    public int namespaceVersion(int nsId) {
      NsEntry entry = namespaceById.get(nsId);
      return entry != null ? entry.version : -1;
    }

    /** The names namespace {@code nsId} has freed ({@link NsEntry#removals}); -1 if it is gone. */
    public int namespaceRemovals(int nsId) {
      NsEntry entry = namespaceById.get(nsId);
      return entry != null ? entry.removals : -1;
    }

    /**
     * The version of namespace {@code nsId}'s properties ({@link NsEntry#propertiesVersion}); -1
     * if it is gone.
     */
    public int namespacePropertiesVersion(int nsId) {
      NsEntry entry = namespaceById.get(nsId);
      return entry != null ? entry.propertiesVersion : -1;
    }

    /** Whether a table of namespace {@code nsId}, which exists, is named {@code name}. */
    public boolean tableNameTaken(int nsId, String name) {
      // The table lookup is kept whole by every change, whatever the namespace lookup's state
      return tableLookup.containsKey(TableIdentifier.of(buildNamespace(nsId), name));
    }

    /** Whether a namespace of parent {@code parentId}, which exists, is named {@code name}. */
    public boolean namespaceNameTaken(int parentId, String name) {
      if (!lookupsStale) {
        Namespace parent = buildNamespace(parentId);
        String[] levels = java.util.Arrays.copyOf(parent.levels(), parent.length() + 1);
        levels[parent.length()] = name;
        return namespaceLookup.containsKey(Namespace.of(levels));
      }
      // after a namespace was added: by the entries, as a rebuild of the lookup would find it
      for (Map.Entry<Integer, NsEntry> entry : namespaceById.entrySet()) {
        if (entry.getKey() != ROOT_ID && entry.getValue().parentId == parentId
            && entry.getValue().name.equals(name)) {
          return true;
        }
      }
      return false;
    }

    public NsEntry namespaceEntry(int nsId) {
      return namespaceById.get(nsId);
    }

    public int nextNamespaceId() {
      return nextNamespaceId;
    }

    public int nextTableId() {
      return nextTableId;
    }

    public Integer tableId(TableIdentifier ident) {
      return tableLookup.get(ident);
    }

    public int tableVersion(int tblId) {
      TblEntry entry = tableById.get(tblId);
      return entry != null ? entry.version : -1;
    }

    public TblEntry tableEntry(int tblId) {
      return tableById.get(tblId);
    }

    public boolean namespaceExists(Namespace ns) {
      return namespaceLookup.containsKey(ns);
    }

    /** Sets the catalog's snapshot paging ({@link CatalogState#snapshotBlock}). */
    public Builder setSnapshotPaging(int block, int window) {
      this.snapshotBlock = block;
      this.snapshotWindow = window;
      return this;
    }

    public int snapshotBlock() {
      return snapshotBlock;
    }

    public int snapshotWindow() {
      return snapshotWindow;
    }

    /** Sets the catalog's conflict encoding ({@link CatalogState#conflictEncodingConfig}). */
    Builder setConflictEncoding(ConflictEncodings.Config config) {
      this.conflictEncoding = config;
      return this;
    }

    public String conflictEncodingName() {
      return conflictEncoding != null ? conflictEncoding.name() : null;
    }

    ConflictEncodings.Config conflictEncodingConfig() {
      return conflictEncoding;
    }

    /** The catalog's conflict encoding: the one its records set, else the Lamport clock. */
    ConflictEncoding<Object> conflictEncoding() {
      return ConflictEncodings.of(
          conflictEncoding != null ? conflictEncoding : ConflictEncodings.LAMPORT);
    }

    /**
     * The encoding's state of table {@code tblId}, which the encoding may change: its codec's empty
     * state if the encoding has not observed the table, which is kept from then on.
     */
    EncodingState conflictState(int tblId) {
      EncodingState.Codec codec = conflictEncoding().stateCodec();
      if (codec == EncodingState.Codec.NONE) {
        return EncodingState.NONE;
      }
      EncodingState state = conflictStates.get(tblId);
      if (state == null) {
        state = codec.empty();
      } else if (ownedStates.contains(tblId)) {
        return state;
      } else {
        state = state.copy();
      }
      conflictStates.put(tblId, state);
      ownedStates.add(tblId);
      return state;
    }

    /**
     * The encoding's state of table {@code tblId}, without keeping it: for a judgment, which does
     * not change the state.
     */
    EncodingState conflictStateOrEmpty(int tblId) {
      EncodingState state = conflictStates.get(tblId);
      return state != null ? state : conflictEncoding().stateCodec().empty();
    }

    /**
     * What inline table {@code id}'s encoding is a function of, as the state this builds now would
     * hold it (CheckpointMemo).
     */
    CheckpointMemo.Inputs inlineInputs(int id) {
      Map<String, ManifestFile> pool = manifestPool.get(id);
      Map<Long, List<String>> lists = snapshotManifests.get(id);
      Map<String, Integer> ordinals = poolOrdinals.get(id);
      return new CheckpointMemo.Inputs(
          tableById.get(id), tblInlineMetadata.get(id), tblManifestPrefix.getOrDefault(id, ""),
          pool != null ? pool : ImmutableMap.of(), lists != null ? lists : ImmutableMap.of(),
          ordinals != null ? ordinals : ImmutableMap.of(), nextOrdinal.getOrDefault(id, 0),
          conflictStates.get(id), conflictEncoding().stateCodec(), sealedBlocks(id));
    }

    /** Sets the encoding's state of table {@code tblId}, as a checkpoint holds it. */
    Builder setConflictState(int tblId, EncodingState state) {
      conflictStates.put(tblId, state);
      ownedStates.remove(tblId);
      return this;
    }

    public boolean tableExists(TableIdentifier ident) {
      return tableLookup.containsKey(ident);
    }

    private Namespace buildNamespace(int id) {
      if (id == 0) {
        return Namespace.empty();
      }
      NsEntry entry = namespaceById.get(id);
      if (entry == null) {
        throw new IllegalStateException("Unknown namespace ID: " + id);
      }
      Namespace parent = buildNamespace(entry.parentId);
      if (parent.isEmpty()) {
        return Namespace.of(entry.name);
      }
      String[] levels = new String[parent.length() + 1];
      System.arraycopy(parent.levels(), 0, levels, 0, parent.length());
      levels[parent.length()] = entry.name;
      return Namespace.of(levels);
    }

    @Override
    public CatalogState build() {
      if (lookupsStale) {
        rebuildNamespaceLookup();
      }
      if (POOL_CHECK) {
        checkLookups();
      }
      for (Integer id : ownedProperties) {
        nsProperties.put(id, Collections.unmodifiableMap(nsProperties.get(id)));
      }
      CatalogState state = new CatalogState(this);
      // The states built now share the encoding states and properties: a later change copies them
      // again
      ownedStates.clear();
      ownedProperties.clear();
      return state;
    }
  }
}
