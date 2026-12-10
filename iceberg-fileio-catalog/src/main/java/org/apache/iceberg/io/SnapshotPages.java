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
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.intentlog.ReplayCheckError;
import org.intentlog.wire.ProtoWire;

/**
 * A table's sealed snapshot blocks (docs/SNAPSHOT_PAGING.md, "The root and the pages"): the
 * entry the root keeps of each ({@link SealedBlock}: its live ids, the Merkle root of its
 * snapshots and the digest of its page), and the page that holds its snapshots, their manifest
 * lists and the pool entries those name (catalog.proto SnapshotPage). A page is a function of the
 * block's snapshots, lists and entries, so every replica that seals a block makes the same bytes,
 * under the same name. Replay never reads a page.
 */
final class SnapshotPages {
  private SnapshotPages() {}

  /** Bytes of a digest and of a Merkle hash: SHA-256, truncated, as the committed set's. */
  static final int DIGEST_BYTES = 16;

  /** The page layout this build reads (SnapshotPage.min_reader_version). */
  static final int READER_VERSION = 1;

  // SnapshotPage field numbers
  static final int PAGE_MIN_READER_VERSION = 1;
  static final int PAGE_TABLE_UUID = 2;
  static final int PAGE_TABLE_ID = 3;
  static final int PAGE_BLOCK = 4;
  static final int PAGE_SNAPSHOTS = 5;
  static final int PAGE_POOL = 6;
  static final int PAGE_LISTS = 7;
  static final int PAGE_TABLE_VERSION = 8;

  // SnapshotManifestRefs field numbers, as ProtoCodec's (a page's lists name its pool by index)
  private static final int SMR_SNAPSHOT_ID = 1;
  private static final int SMR_ORDINALS = 2;
  private static final int SMR_BASE = 3;
  private static final int SMR_REMOVED = 4;
  private static final int SMR_ADDED = 5;

  /** A sealed block as the root keeps it. Immutable but for its pending page's bytes. */
  static final class SealedBlock {
    final long block;
    /** The table's version at the record that sealed it. */
    final int version;
    final byte[] digest;
    final byte[] merkleRoot;
    /** How many snapshots it sealed: the leaves under its Merkle root. */
    final int leaves;
    /** The ids of its snapshots that have not expired, ascending. */
    final long[] liveIds;
    /** The page, if this replica sealed the block and no compactor has stored it yet. */
    final Pending pending;

    SealedBlock(
        long block, int version, byte[] digest, byte[] merkleRoot, int leaves, long[] liveIds,
        Pending pending) {
      Preconditions.checkArgument(digest.length == DIGEST_BYTES, "Invalid digest");
      Preconditions.checkArgument(merkleRoot.length == DIGEST_BYTES, "Invalid Merkle root");
      Preconditions.checkArgument(liveIds.length <= leaves, "More live ids than leaves");
      this.block = block;
      this.version = version;
      this.digest = digest;
      this.merkleRoot = merkleRoot;
      this.leaves = leaves;
      this.liveIds = liveIds;
      this.pending = pending;
    }

    /** The page's name in the log's page store. */
    String pageName(int tableId) {
      return SnapshotPages.pageName(tableId, version, block, digest);
    }

    boolean isLive(long snapshotId) {
      return Arrays.binarySearch(liveIds, snapshotId) >= 0;
    }

    /** This block without {@code snapshotId} among its live ids (it expired, or came back). */
    SealedBlock without(long snapshotId) {
      int at = Arrays.binarySearch(liveIds, snapshotId);
      if (at < 0) {
        return this;
      }
      long[] kept = new long[liveIds.length - 1];
      System.arraycopy(liveIds, 0, kept, 0, at);
      System.arraycopy(liveIds, at + 1, kept, at, liveIds.length - at - 1);
      return new SealedBlock(block, version, digest, merkleRoot, leaves, kept, pending);
    }

    /** As the root encodes it: whether {@code other} names the same page and live ids. */
    boolean sameEntry(SealedBlock other) {
      return block == other.block && version == other.version
          && Arrays.equals(digest, other.digest)
          && Arrays.equals(merkleRoot, other.merkleRoot) && leaves == other.leaves
          && Arrays.equals(liveIds, other.liveIds);
    }
  }

  /**
   * A table's sealed blocks, by block (an unmodifiable sorted map), and which block holds a
   * snapshot among its live ids ({@link #blockOf}), by an index of every live id: a search,
   * however many blocks the table has sealed. Snapshot ids are random, so no block's ids fall in a
   * range of their own; the index is every live id sorted, each with its block, made when first
   * asked. A map made from another by taking live ids out of a block, or a block out (an expiry,
   * a snapshot brought back), keeps the other's index: an entry for an id no block holds live any
   * more is found stale where it is looked at (the block it names, as this map holds it, must
   * hold the id live), and the index is made again once it holds as many stale entries as live
   * ones. A map that adds a block or live ids (a seal, a decode) makes its own when first asked.
   */
  static final class SealedBlockMap extends java.util.AbstractMap<Long, SealedBlock>
      implements java.util.SortedMap<Long, SealedBlock> {
    private final java.util.SortedMap<Long, SealedBlock> blocks;
    // The live ids of all its blocks
    private final long live;
    // Null until first asked; then made (or kept from the map this one was made from)
    private volatile Index index;

    private SealedBlockMap(java.util.SortedMap<Long, SealedBlock> blocks, long live, Index index) {
      this.blocks = java.util.Collections.unmodifiableSortedMap(blocks);
      this.live = live;
      this.index = index;
    }

    /**
     * {@code before}, a table's blocks, with {@code block} set (replacing the block of its number;
     * one with no live id is dropped): null if no block is left.
     */
    static SealedBlockMap with(java.util.SortedMap<Long, SealedBlock> before, SealedBlock block) {
      java.util.TreeMap<Long, SealedBlock> blocks = new java.util.TreeMap<>(before);
      SealedBlock replaced = block.liveIds.length == 0
          ? blocks.remove(block.block) : blocks.put(block.block, block);
      if (blocks.isEmpty()) {
        return null;
      }
      long live;
      Index index = null;
      if (before instanceof SealedBlockMap) {
        SealedBlockMap prior = (SealedBlockMap) before;
        live = prior.live - (replaced != null ? replaced.liveIds.length : 0)
            + block.liveIds.length;
        Index held = prior.index;
        if (held != null && replaced != null && isSubset(block.liveIds, replaced.liveIds)
            && held.size() < 2 * live + 64) {
          index = held;
        }
      } else {
        live = 0;
        for (SealedBlock each : blocks.values()) {
          live += each.liveIds.length;
        }
      }
      return new SealedBlockMap(blocks, live, index);
    }

    /** Whether every id of {@code ids} is in {@code of}, both ascending. */
    private static boolean isSubset(long[] ids, long[] of) {
      int at = 0;
      for (long id : ids) {
        while (at < of.length && of[at] < id) {
          at++;
        }
        if (at == of.length || of[at] != id) {
          return false;
        }
        at++;
      }
      return true;
    }

    /** The block whose live ids hold {@code snapshotId}, the lowest if several do; or null. */
    SealedBlock blockOf(long snapshotId) {
      Index held = index;
      if (held == null) {
        held = Index.of(blocks);
        index = held;
      }
      SealedBlock found = held.blockOf(snapshotId, blocks);
      if (CHECK && found != scan(blocks, snapshotId)) {
        throw new ReplayCheckError("The sealed block index finds " + (found != null ? found.block
            : null) + " for snapshot " + snapshotId + ", a scan of the blocks another");
      }
      return found;
    }

    /** Whether this map looks ids up in the index {@code other} made or kept (tests). */
    boolean sharesIndex(SealedBlockMap other) {
      return index != null && index == other.index;
    }

    /** The first block of {@code blocks} whose live ids hold {@code snapshotId}, or null. */
    static SealedBlock scan(java.util.SortedMap<Long, SealedBlock> blocks, long snapshotId) {
      for (SealedBlock block : blocks.values()) {
        if (block.isLive(snapshotId)) {
          return block;
        }
      }
      return null;
    }

    @Override
    public java.util.Comparator<? super Long> comparator() {
      return blocks.comparator();
    }

    @Override
    public java.util.SortedMap<Long, SealedBlock> subMap(Long fromKey, Long toKey) {
      return blocks.subMap(fromKey, toKey);
    }

    @Override
    public java.util.SortedMap<Long, SealedBlock> headMap(Long toKey) {
      return blocks.headMap(toKey);
    }

    @Override
    public java.util.SortedMap<Long, SealedBlock> tailMap(Long fromKey) {
      return blocks.tailMap(fromKey);
    }

    @Override
    public Long firstKey() {
      return blocks.firstKey();
    }

    @Override
    public Long lastKey() {
      return blocks.lastKey();
    }

    @Override
    public java.util.Set<Long> keySet() {
      return blocks.keySet();
    }

    @Override
    public java.util.Collection<SealedBlock> values() {
      return blocks.values();
    }

    @Override
    public java.util.Set<Map.Entry<Long, SealedBlock>> entrySet() {
      return blocks.entrySet();
    }

    @Override
    public int size() {
      return blocks.size();
    }

    @Override
    public boolean isEmpty() {
      return blocks.isEmpty();
    }

    @Override
    public boolean containsKey(Object key) {
      return blocks.containsKey(key);
    }

    @Override
    public SealedBlock get(Object key) {
      return blocks.get(key);
    }
  }

  /**
   * Every live id of a table's blocks, ascending, each with its block (by its place among the
   * blocks the index was made of): ids twice where two blocks hold one, the lower block first.
   */
  private static final class Index {
    private final long[] ids;
    private final int[] slots;
    private final long[] blockNumbers;

    private Index(long[] ids, int[] slots, long[] blockNumbers) {
      this.ids = ids;
      this.slots = slots;
      this.blockNumbers = blockNumbers;
    }

    int size() {
      return ids.length;
    }

    /** The index of {@code blocks}: their live ids merged, a block's after a lower block's. */
    static Index of(java.util.SortedMap<Long, SealedBlock> blocks) {
      long[] numbers = new long[blocks.size()];
      long[][] runs = new long[blocks.size()][];
      int[][] runSlots = new int[blocks.size()][];
      int slot = 0;
      for (SealedBlock block : blocks.values()) {
        numbers[slot] = block.block;
        runs[slot] = block.liveIds;
        int[] slots = new int[block.liveIds.length];
        Arrays.fill(slots, slot);
        runSlots[slot] = slots;
        slot++;
      }
      // merge the runs pairwise, a lower block's before a higher's at equal ids
      int count = runs.length;
      while (count > 1) {
        int merged = 0;
        for (int i = 0; i < count; i += 2) {
          if (i + 1 == count) {
            runs[merged] = runs[i];
            runSlots[merged] = runSlots[i];
          } else {
            long[] a = runs[i];
            long[] b = runs[i + 1];
            int[] as = runSlots[i];
            int[] bs = runSlots[i + 1];
            long[] ids = new long[a.length + b.length];
            int[] slots = new int[ids.length];
            int x = 0;
            int y = 0;
            for (int k = 0; k < ids.length; k++) {
              if (y == b.length || (x < a.length && a[x] <= b[y])) {
                ids[k] = a[x];
                slots[k] = as[x++];
              } else {
                ids[k] = b[y];
                slots[k] = bs[y++];
              }
            }
            runs[merged] = ids;
            runSlots[merged] = slots;
          }
          merged++;
        }
        count = merged;
      }
      return count == 0 ? new Index(new long[0], new int[0], numbers)
          : new Index(runs[0], runSlots[0], numbers);
    }

    /** The block of {@code blocks} the index names for {@code id} that holds it live, or null. */
    SealedBlock blockOf(long id, java.util.SortedMap<Long, SealedBlock> blocks) {
      int at = Arrays.binarySearch(ids, id);
      if (at < 0) {
        return null;
      }
      while (at > 0 && ids[at - 1] == id) {
        at--;
      }
      for (; at < ids.length && ids[at] == id; at++) {
        SealedBlock block = blocks.get(blockNumbers[slots[at]]);
        if (block != null && block.isLive(id)) {
          return block;
        }
      }
      return null;
    }
  }

  /** A page a replica sealed, held until a compactor stores it; then its bytes are dropped. */
  static final class Pending {
    private volatile byte[] bytes;

    Pending(byte[] bytes) {
      this.bytes = bytes;
    }

    /** The page's bytes, or null once stored. */
    byte[] bytes() {
      return bytes;
    }

    void stored() {
      this.bytes = null;
    }
  }

  /** A page, decoded. */
  static final class Page {
    final String tableUuid;
    final int tableId;
    final long block;
    /** Its snapshots, in the table's order. */
    final List<Snapshot> snapshots;
    /** Each snapshot's manifest list, if it has an inline one. */
    final Map<Long, List<ManifestFile>> lists;

    // How many entries its lists hold, all told
    private final int listEntries;
    // The bytes of the content its manifests hold (INLINE_MANIFESTS.md MD6), each manifest once
    private final long contentBytes;

    // Its snapshots as a load holds them, made once
    private List<Snapshot> loaded;
    // Its lists' entries by path, made once
    private Map<String, ManifestFile> byPath;

    Page(String tableUuid, int tableId, long block, List<Snapshot> snapshots,
        Map<Long, List<ManifestFile>> lists) {
      this.tableUuid = tableUuid;
      this.tableId = tableId;
      this.block = block;
      this.snapshots = snapshots;
      this.lists = lists;
      int entries = 0;
      long content = 0;
      java.util.Set<ManifestFile> counted =
          java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
      for (List<ManifestFile> list : lists.values()) {
        entries += list.size();
        for (ManifestFile entry : list) {
          InlineManifests.Content held = InlineManifests.contentOf(entry);
          if (held != null && counted.add(entry)) {
            content += held.size();
          }
        }
      }
      this.listEntries = entries;
      this.contentBytes = content;
    }

    /** The bytes of the content its manifests hold: what a catalog that keeps it weighs too. */
    long contentBytes() {
      return contentBytes;
    }

    /** How many entries its lists hold, all told: what a catalog that keeps it weighs. */
    int listEntries() {
      return listEntries;
    }

    /**
     * Its snapshots as a load holds them: each with a list as an InlineSnapshot holding
     * GenericManifestFile copies of its entries (Iceberg compares manifests by path), one copy
     * per entry; the others as they are.
     */
    synchronized List<Snapshot> loaded() {
      if (loaded == null) {
        Map<ManifestFile, ManifestFile> copies = new java.util.IdentityHashMap<>();
        List<Snapshot> made = new ArrayList<>(snapshots.size());
        for (Snapshot s : snapshots) {
          List<ManifestFile> list = lists.get(s.snapshotId());
          if (list == null) {
            made.add(s);
            continue;
          }
          List<ManifestFile> manifests = new ArrayList<>(list.size());
          for (ManifestFile entry : list) {
            manifests.add(copies.computeIfAbsent(
                entry, m -> org.apache.iceberg.GenericManifestFile.copyOf(m).build()));
          }
          made.add(new org.apache.iceberg.InlineSnapshot(
              s.sequenceNumber(), s.snapshotId(), s.parentId(), s.timestampMillis(),
              s.operation(), s.summary(), s.schemaId(), s.firstRowId(), s.addedRows(), s.keyId(),
              manifests));
        }
        loaded = List.copyOf(made);
      }
      return loaded;
    }

    /** The entry its lists hold for the manifest at {@code path}, with its content; or null. */
    synchronized ManifestFile manifest(String path) {
      if (byPath == null) {
        Map<String, ManifestFile> entries = new HashMap<>();
        for (List<ManifestFile> list : lists.values()) {
          for (ManifestFile entry : list) {
            entries.putIfAbsent(entry.path(), entry);
          }
        }
        byPath = entries;
      }
      return byPath.get(path);
    }

    /** How many of its lists' manifests carry their content. */
    synchronized int withContent() {
      manifest("");
      int count = 0;
      for (ManifestFile entry : byPath.values()) {
        if (InlineManifests.contentOf(entry) != null) {
          count++;
        }
      }
      return count;
    }
  }

  /**
   * A page a sealed block names that the store does not hold: lost, if the table still names it,
   * or collected since the state that named it was read (SNAPSHOT_PAGING.md, "Page GC"), which
   * the catalog tells apart.
   */
  static final class MissingPage extends IllegalStateException {
    final String name;
    final int tableId;

    MissingPage(String name, int tableId) {
      super("Page " + name + " of a sealed block with live snapshots does not exist");
      this.name = name;
      this.tableId = tableId;
    }
  }

  /**
   * Reads and decodes the page of {@code block}, sealed block of table {@code tableId}: the bytes
   * this replica sealed it with, if no compactor has stored them yet (until the next root, a
   * page exists only in the replicas that replayed its seal), else from {@code store}. A page the
   * store lacks is never taken for empty: its block's snapshots are live, and a load needs them.
   *
   * @throws MissingPage if the store holds no such page
   */
  static Page read(
      org.intentlog.PageStore store, int tableId, SealedBlock block, String prefix) {
    String name = block.pageName(tableId);
    byte[] bytes = block.pending != null ? block.pending.bytes() : null;
    if (bytes == null) {
      Preconditions.checkState(store != null, "No page store holds page %s", name);
      bytes = store.get(name).orElseThrow(() -> new MissingPage(name, tableId));
    }
    return decode(name, tableId, block.block, bytes, prefix);
  }

  /**
   * {@code snap.<table id>.<version>.<block>.<digest>}, the version the table's at the record that
   * sealed it: no committed-set page parses so (pageTop).
   */
  static String pageName(int tableId, int version, long block, byte[] digest) {
    return "snap." + tableId + "." + version + "." + block + "."
        + java.util.HexFormat.of().formatHex(digest);
  }

  /** A page name's table id, version and block, or null if it names no snapshot page. */
  static long[] parseName(String name) {
    String[] parts = name.split("\\.", -1);
    if (parts.length != 5 || !parts[0].equals("snap")
        || parts[4].length() != 2 * DIGEST_BYTES) {
      return null;
    }
    try {
      java.util.HexFormat.of().parseHex(parts[4]);
      return new long[] {
          Integer.parseInt(parts[1]), Integer.parseInt(parts[2]), Long.parseLong(parts[3])};
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  /** The block a sequence number falls in: blocks of {@code block} sequence numbers. */
  static long blockOf(long sequenceNumber, int block) {
    return sequenceNumber / block;
  }

  /**
   * The highest block sealed at a table's last sequence number {@code last}: block k seals once
   * (k + 1) * block + window <= last. -1 if none.
   */
  static long sealedThrough(long last, int block, int window) {
    long behind = last - window;
    return behind < block ? -1L : behind / block - 1L;
  }

  /**
   * Seals block {@code block} of table {@code tableId} at the record that makes it version {@code
   * tableVersion} (which the page holds, so a table that leaves inline storage and comes back
   * seals its blocks under new names): {@code snapshots}, in the table's order,
   * each with its list in {@code lists} (paths, if it has an inline one) of entries in {@code
   * pool}, whose paths are under {@code prefix}. The entry holds the page, pending.
   */
  static SealedBlock seal(
      String tableUuid,
      int tableId,
      int tableVersion,
      long block,
      List<Snapshot> snapshots,
      Map<Long, List<String>> lists,
      Map<String, ManifestFile> pool,
      String prefix) {
    return seal(tableUuid, tableId, tableVersion, block, snapshots, lists, pool, prefix, null);
  }

  /**
   * {@link #seal(String, int, int, long, List, Map, Map, String)}, adding to {@code named}, if not
   * null, the path of each manifest the block's lists name: the page's pool.
   */
  static SealedBlock seal(
      String tableUuid,
      int tableId,
      int tableVersion,
      long block,
      List<Snapshot> snapshots,
      Map<Long, List<String>> lists,
      Map<String, ManifestFile> pool,
      String prefix,
      java.util.Collection<String> named) {
    // The page's pool: each entry a list names, once, in the order first named, each looked up in
    // the table's pool once; and each list as indices into it (null: no inline list)
    Map<String, Integer> index = new HashMap<>();
    List<ManifestFile> pooled = new ArrayList<>();
    int[][] listedOf = new int[snapshots.size()][];
    // where each snapshot of the block with a list is in it
    Map<Long, Integer> sealing = new HashMap<>();
    for (int s = 0; s < snapshots.size(); s++) {
      Snapshot snapshot = snapshots.get(s);
      List<String> list = lists.get(snapshot.snapshotId());
      if (list == null) {
        continue;
      }
      // A fast append's list is its new manifests, then its parent's whole list, the same
      // objects: those are indexed as the parent's were, without a lookup
      Integer parent = snapshot.parentId() != null ? sealing.get(snapshot.parentId()) : null;
      List<String> parentList = parent != null ? lists.get(snapshot.parentId()) : null;
      int kept = parentList != null && endsWith(list, parentList) ? parentList.size() : 0;
      int fresh = list.size() - kept;
      int[] listed = new int[list.size()];
      for (int i = 0; i < fresh; i++) {
        String path = list.get(i);
        Integer at = index.get(path);
        if (at == null) {
          ManifestFile entry = pool.get(path);
          Preconditions.checkState(entry != null,
              "Table %s lists a manifest it has not pooled: %s", tableId, path);
          at = pooled.size();
          index.put(path, at);
          pooled.add(entry);
        }
        listed[i] = at;
      }
      if (kept > 0) {
        System.arraycopy(listedOf[parent], 0, listed, fresh, kept);
      }
      listedOf[s] = listed;
      sealing.put(snapshot.snapshotId(), s);
    }
    if (named != null) {
      named.addAll(index.keySet());
    }
    try {
      ByteArrayOutputStream out = new BytesOut();
      ProtoWire.writeVarint(out, PAGE_MIN_READER_VERSION, READER_VERSION);
      ProtoWire.writeString(out, PAGE_TABLE_UUID, tableUuid);
      ProtoWire.writeVarint(out, PAGE_TABLE_ID, tableId);
      ProtoWire.writeVarint(out, PAGE_TABLE_VERSION, tableVersion);
      ProtoWire.writeVarint64(out, PAGE_BLOCK, block);
      ProtoWire.writeBytes(out, PAGE_SNAPSHOTS,
          InlineMetadataIO.gzip(StructuralInlineMetadataCodec.encodeSnapshotsBlock(snapshots)));
      // Each entry encoded once: the page's pool, and the leaves of the lists that name it
      byte[][] entries = new byte[pooled.size()][];
      for (int entry = 0; entry < entries.length; entry++) {
        entries[entry] = ProtoCodec.encodeManifestFileEntry(pooled.get(entry), prefix);
        ProtoWire.writeLengthDelimited(out, PAGE_POOL, entries[entry]);
      }
      // Lists in page order, each whole or as a change of its parent's in the page
      Map<Long, Integer> at = new HashMap<>();
      List<int[]> encoded = new ArrayList<>();
      int[] scratch = new int[pooled.size()];
      int position = 0;
      for (int s = 0; s < snapshots.size(); s++) {
        Snapshot snapshot = snapshots.get(s);
        int[] listed = listedOf[s];
        if (listed == null) {
          continue;
        }
        Integer base = snapshot.parentId() != null ? at.get(snapshot.parentId()) : null;
        ManifestLists.Change change = null;
        if (base != null) {
          change = ManifestLists.diff(encoded.get(base), listed, scratch);
          if (change.cost() >= listed.length) {
            change = null;
          }
        }
        ProtoWire.writeLengthDelimited(out, PAGE_LISTS, change != null
            ? encodeChange(snapshot.snapshotId(), position - base, change, listed)
            : encodeWhole(snapshot.snapshotId(), listed));
        at.put(snapshot.snapshotId(), position);
        encoded.add(listed);
        position++;
      }
      byte[] page = out.toByteArray();
      long[] live = snapshots.stream().mapToLong(Snapshot::snapshotId).sorted().toArray();
      List<byte[]> leaves = new ArrayList<>(snapshots.size());
      MessageDigest sha = sha256();
      BytesOut leaf = new BytesOut(256);
      for (int s = 0; s < snapshots.size(); s++) {
        Snapshot snapshot = snapshots.get(s);
        byte[] hash = leafHash(sha, leaf, snapshot, listedOf[s], entries);
        if (CHECK) {
          byte[] reference = leafHash(
              leaf(snapshot, resolve(lists.get(snapshot.snapshotId()), pool), prefix));
          if (!Arrays.equals(hash, reference)) {
            throw new org.intentlog.ReplayCheckError("Snapshot " + snapshot.snapshotId()
                + "'s leaf from its page's entries is not its leaf");
          }
        }
        leaves.add(hash);
      }
      return new SealedBlock(block, tableVersion, digest(page), merkleRoot(leaves),
          snapshots.size(), live, new Pending(page));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Whether sealing checks each leaf against {@link #leaf} (the replay check). */
  private static final boolean CHECK = Boolean.getBoolean("fileio.catalog.replay.check");

  /**
   * {@link #leafHash} of {@code snapshot}'s {@link #leaf}, its list ({@code listed}, null if it has
   * no inline one) as indices into {@code entries}, each an encoded entry: the leaf written into
   * {@code buffer} from the entries as they are, none encoded again.
   */
  private static byte[] leafHash(MessageDigest sha, BytesOut buffer, Snapshot snapshot,
      int[] listed, byte[][] entries) throws IOException {
    buffer.reset();
    ProtoWire.writeBytes(buffer, 1, StructuralInlineMetadataCodec.encodeSnapshotsBlock(
        List.of(snapshot)));
    if (listed != null) {
      ProtoWire.writeVarint(buffer, 2, listed.length);
      for (int index : listed) {
        ProtoWire.writeLengthDelimited(buffer, 3, entries[index]);
      }
    }
    sha.reset();
    sha.update((byte) 0);
    buffer.digestInto(sha);
    return Arrays.copyOf(sha.digest(), DIGEST_BYTES);
  }

  private static List<ManifestFile> resolve(List<String> list, Map<String, ManifestFile> pool) {
    if (list == null) {
      return null;
    }
    List<ManifestFile> manifests = new ArrayList<>(list.size());
    for (String path : list) {
      manifests.add(pool.get(path));
    }
    return manifests;
  }

  /**
   * Whether {@code list} ends with {@code tail}'s entries, the same objects in the same order: a
   * comparison of references, which reads none of the strings.
   */
  private static boolean endsWith(List<String> list, List<String> tail) {
    int from = list.size() - tail.size();
    if (from < 0) {
      return false;
    }
    for (int i = 0; i < tail.size(); i++) {
      if (list.get(from + i) != tail.get(i)) {
        return false;
      }
    }
    return true;
  }

  private static byte[] encodeWhole(long snapshotId, int[] indices) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    ProtoWire.writeFixed64(out, SMR_SNAPSHOT_ID, snapshotId);
    if (indices.length > 0) {
      ProtoWire.writeLengthDelimited(out, SMR_ORDINALS, packed(indices));
    }
    return out.toByteArray();
  }

  private static byte[] encodeChange(
      long snapshotId, int base, ManifestLists.Change change, int[] indices) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    ProtoWire.writeFixed64(out, SMR_SNAPSHOT_ID, snapshotId);
    ProtoWire.writeVarint(out, SMR_BASE, base);
    if (change.removed.length > 0) {
      ProtoWire.writeLengthDelimited(out, SMR_REMOVED, packed(change.removed));
    }
    if (change.added.length > 0) {
      int[] pairs = new int[2 * change.added.length];
      for (int i = 0; i < change.added.length; i++) {
        pairs[2 * i] = change.added[i];
        pairs[2 * i + 1] = indices[change.added[i]];
      }
      ProtoWire.writeLengthDelimited(out, SMR_ADDED, packed(pairs));
    }
    return out.toByteArray();
  }

  private static byte[] packed(int[] values) throws IOException {
    ByteArrayOutputStream out = new BytesOut();
    for (int value : values) {
      ProtoWire.writeRawVarint(out, value);
    }
    return out.toByteArray();
  }

  /**
   * The page {@code bytes}, decoded, its paths under {@code prefix}; checks that it is the page
   * {@code name} names: its digest, its table and its block.
   *
   * @throws IllegalStateException if it is not
   */
  static Page decode(String name, int tableId, long block, byte[] bytes, String prefix) {
    long[] named = parseName(name);
    Preconditions.checkState(named != null
            && pageName(tableId, (int) named[1], block, digest(bytes)).equals(name),
        "Page %s holds other bytes (table %s, block %s)", name, tableId, block);
    try {
      ByteArrayInputStream in = new ByteArrayInputStream(bytes);
      String uuid = null;
      int table = -1;
      long pageBlock = -1;
      List<Snapshot> snapshots = List.of();
      List<ManifestFile> pool = new ArrayList<>();
      List<byte[]> lists = new ArrayList<>();
      while (in.available() > 0) {
        int tag = ProtoWire.readVarint(in);
        switch (tag >>> 3) {
          case PAGE_MIN_READER_VERSION:
            int version = ProtoWire.readVarint(in);
            Preconditions.checkState(version <= READER_VERSION,
                "Page %s needs reader version %s; this build reads %s", name, version,
                READER_VERSION);
            break;
          case PAGE_TABLE_UUID:
            uuid = ProtoWire.readString(in);
            break;
          case PAGE_TABLE_ID:
            table = ProtoWire.readVarint(in);
            break;
          case PAGE_BLOCK:
            pageBlock = ProtoWire.readVarint64(in);
            break;
          case PAGE_SNAPSHOTS:
            snapshots = StructuralInlineMetadataCodec.decodeSnapshotsBlock(
                InlineMetadataIO.gunzip(ProtoWire.readLengthDelimitedBytes(in)));
            break;
          case PAGE_POOL:
            pool.add(ProtoCodec.decodeManifestFileEntry(
                ProtoWire.readLengthDelimitedBytes(in), prefix));
            break;
          case PAGE_LISTS:
            lists.add(ProtoWire.readLengthDelimitedBytes(in));
            break;
          default:
            ProtoWire.skipField(in, tag & 0x7);
        }
      }
      Preconditions.checkState(table == tableId && pageBlock == block,
          "Page %s is of table %s block %s", name, table, pageBlock);
      Map<Long, List<ManifestFile>> decoded = new HashMap<>();
      List<int[]> before = new ArrayList<>();
      for (byte[] list : lists) {
        decodeList(name, list, pool, before, decoded);
      }
      return new Page(uuid, table, pageBlock, snapshots, decoded);
    } catch (IOException e) {
      throw new UncheckedIOException("Page " + name + " does not decode", e);
    }
  }

  private static void decodeList(String name, byte[] bytes, List<ManifestFile> pool,
      List<int[]> before, Map<Long, List<ManifestFile>> decoded) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    long snapshotId = 0;
    int base = 0;
    List<Integer> whole = new ArrayList<>();
    List<Integer> removed = new ArrayList<>();
    List<Integer> added = new ArrayList<>();
    while (in.available() > 0) {
      int tag = ProtoWire.readVarint(in);
      switch (tag >>> 3) {
        case SMR_SNAPSHOT_ID:
          snapshotId = ProtoWire.readFixed64(in);
          break;
        case SMR_ORDINALS:
          unpack(ProtoWire.readLengthDelimitedBytes(in), whole);
          break;
        case SMR_BASE:
          base = ProtoWire.readVarint(in);
          break;
        case SMR_REMOVED:
          unpack(ProtoWire.readLengthDelimitedBytes(in), removed);
          break;
        case SMR_ADDED:
          unpack(ProtoWire.readLengthDelimitedBytes(in), added);
          break;
        default:
          ProtoWire.skipField(in, tag & 0x7);
      }
    }
    int[] indices;
    if (base == 0) {
      indices = whole.stream().mapToInt(Integer::intValue).toArray();
    } else {
      Preconditions.checkState(base <= before.size() && added.size() % 2 == 0,
          "Page %s: a malformed list for snapshot %s", name, snapshotId);
      int[] baseList = before.get(before.size() - base);
      int[] removedAt = removed.stream().mapToInt(Integer::intValue).toArray();
      int[] positions = new int[added.size() / 2];
      int[] addedIndices = new int[positions.length];
      for (int i = 0; i < positions.length; i++) {
        positions[i] = added.get(2 * i);
        addedIndices[i] = added.get(2 * i + 1);
      }
      Preconditions.checkState(ManifestLists.isChange(baseList.length, removedAt, positions),
          "Page %s: a malformed list for snapshot %s", name, snapshotId);
      indices = applyIndices(baseList, removedAt, positions, addedIndices);
    }
    List<ManifestFile> manifests = new ArrayList<>(indices.length);
    for (int index : indices) {
      Preconditions.checkState(index >= 0 && index < pool.size(),
          "Page %s: snapshot %s lists entry %s of %s", name, snapshotId, index, pool.size());
      manifests.add(pool.get(index));
    }
    before.add(indices);
    decoded.put(snapshotId, List.copyOf(manifests));
  }

  private static int[] applyIndices(int[] base, int[] removed, int[] positions, int[] added) {
    int size = base.length - removed.length + positions.length;
    int[] list = new int[size];
    int nextRemoved = 0;
    int nextAdded = 0;
    int fromBase = 0;
    for (int position = 0; position < size; position++) {
      if (nextAdded < positions.length && positions[nextAdded] == position) {
        list[position] = added[nextAdded++];
        continue;
      }
      while (nextRemoved < removed.length && removed[nextRemoved] == fromBase) {
        nextRemoved++;
        fromBase++;
      }
      list[position] = base[fromBase++];
    }
    return list;
  }

  private static void unpack(byte[] bytes, List<Integer> values) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    while (in.available() > 0) {
      values.add(ProtoWire.readVarint(in));
    }
  }

  /**
   * Why the list of the snapshot {@code back} brings inline cannot join the pool of table {@code
   * tblId}, or null: it names a manifest with another entry than the pool holds for it, as a list
   * from before the table's upgrade to v3 does whose manifest a later inline list pools with row
   * ids (Bug 130 (bring-back restates pooled manifest)); or than the list of a snapshot its record
   * brings back before it, as the two lists do once each has sealed in its own page (Bug 184
   * (replay kept restated brought-back entry)). The brought-back lists join the pool in their
   * record's order, before the lists it sends, and a pooled path's entry never changes, so such a
   * record does not apply; its writer writes a metadata file instead. The pool holds a path only
   * while an inline list names it, so a later version may say otherwise of the same leaf: a record
   * that brings snapshots back applies only on its base (Landing's unmergeable; Bug 185 (late
   * copy passed pool check)), where the table is as its writer read it. {@code earlier} holds the
   * entries of the lists brought back before, by path, with their snapshots' ids; this list's are
   * added.
   */
  static String restatedByLeaf(
      CatalogState.Builder builder, int tblId, BroughtBack back, String prefix,
      Map<String, Map.Entry<Long, ManifestFile>> earlier) {
    Leaf leaf = decodeLeaf(back.leaf, prefix != null ? prefix : "");
    if (leaf.manifests == null) {
      return null;
    }
    for (ManifestFile manifest : leaf.manifests) {
      if (builder.restatesPooledManifest(tblId, manifest.path(), () -> manifest)) {
        return "pooled manifest " + manifest.path();
      }
      Map.Entry<Long, ManifestFile> named =
          earlier.putIfAbsent(manifest.path(), Map.entry(back.snapshotId, manifest));
      if (named != null && !CatalogState.Builder.samePoolEntry(named.getValue(), manifest)) {
        return "manifest " + manifest.path() + " of snapshot " + named.getKey();
      }
    }
    return null;
  }

  /**
   * The entries the lists {@code back} brings inline name, by path: the entries the pool holds for
   * them once the record's brought-back lists have joined it, which {@link #restatedByLeaf} has
   * found to agree.
   */
  static Map<String, ManifestFile> broughtBackEntries(List<BroughtBack> back, String prefix) {
    Map<String, ManifestFile> entries = new HashMap<>();
    for (BroughtBack brought : back) {
      List<ManifestFile> list = decodeLeaf(brought.leaf, prefix != null ? prefix : "").manifests;
      if (list != null) {
        for (ManifestFile manifest : list) {
          entries.putIfAbsent(manifest.path(), manifest);
        }
      }
    }
    return entries;
  }

  /**
   * A sealed snapshot a record brings back inline ("Bringing a sealed snapshot back"): its leaf,
   * its place among its block's leaves, and the sibling hashes up to the block's Merkle root, so
   * replay checks it against the root without reading the page.
   */
  static final class BroughtBack {
    final long snapshotId;
    final long block;
    final int index;
    final byte[] leaf;
    final List<byte[]> proof;

    BroughtBack(long snapshotId, long block, int index, byte[] leaf, List<byte[]> proof) {
      this.snapshotId = snapshotId;
      this.block = block;
      this.index = index;
      this.leaf = leaf;
      this.proof = List.copyOf(proof);
    }

    /**
     * Whether this proves its snapshot is in {@code sealed}, live: the leaf names the snapshot,
     * and hashes up to the block's root from its place.
     */
    boolean proves(SealedBlock sealed, String prefix) {
      if (sealed == null || sealed.block != block || !sealed.isLive(snapshotId)
          || !verify(leaf, index, sealed.leaves, proof, sealed.merkleRoot)) {
        return false;
      }
      try {
        return decodeLeaf(leaf, prefix).snapshot.snapshotId() == snapshotId;
      } catch (RuntimeException e) {
        return false;
      }
    }
  }

  /** What a leaf holds: a snapshot, and its list (null if it had no inline one). */
  static final class Leaf {
    final Snapshot snapshot;
    final List<ManifestFile> manifests;

    Leaf(Snapshot snapshot, List<ManifestFile> manifests) {
      this.snapshot = snapshot;
      this.manifests = manifests;
    }
  }

  /** The proof a writer sends to bring back snapshot {@code snapshotId} of {@code page}. */
  static BroughtBack bringBack(Page page, long snapshotId, String prefix) {
    List<byte[]> leaves = new ArrayList<>(page.snapshots.size());
    int index = -1;
    for (int i = 0; i < page.snapshots.size(); i++) {
      Snapshot snapshot = page.snapshots.get(i);
      byte[] leaf = leaf(snapshot, page.lists.get(snapshot.snapshotId()), prefix);
      leaves.add(leafHash(leaf));
      if (snapshot.snapshotId() == snapshotId) {
        index = i;
      }
    }
    Preconditions.checkArgument(index >= 0, "Page of block %s lacks snapshot %s", page.block,
        snapshotId);
    Snapshot snapshot = page.snapshots.get(index);
    return new BroughtBack(snapshotId, page.block, index,
        leaf(snapshot, page.lists.get(snapshotId), prefix), proof(leaves, index));
  }

  /** The snapshot and list a leaf holds, paths under {@code prefix}. */
  static Leaf decodeLeaf(byte[] leaf, String prefix) {
    try {
      ByteArrayInputStream in = new ByteArrayInputStream(leaf);
      Snapshot snapshot = null;
      List<ManifestFile> manifests = null;
      while (in.available() > 0) {
        int tag = ProtoWire.readVarint(in);
        switch (tag >>> 3) {
          case 1:
            List<Snapshot> block = StructuralInlineMetadataCodec.decodeSnapshotsBlock(
                ProtoWire.readLengthDelimitedBytes(in));
            Preconditions.checkState(block.size() == 1, "A leaf holds %s snapshots", block.size());
            snapshot = block.get(0);
            break;
          case 2:
            manifests = new ArrayList<>(ProtoWire.readVarint(in));
            break;
          case 3:
            Preconditions.checkState(manifests != null, "A leaf's entry before its count");
            manifests.add(ProtoCodec.decodeManifestFileEntry(
                ProtoWire.readLengthDelimitedBytes(in), prefix));
            break;
          default:
            ProtoWire.skipField(in, tag & 0x7);
        }
      }
      Preconditions.checkState(snapshot != null, "A leaf without a snapshot");
      return new Leaf(snapshot, manifests);
    } catch (IOException e) {
      throw new UncheckedIOException("A leaf does not decode", e);
    }
  }

  // ============================================================
  // Leaves and the Merkle tree ("Bringing a sealed snapshot back")
  // ============================================================

  /**
   * A snapshot's leaf: its canonical encoding, standalone (a block of it alone), then each entry
   * of its list resolved (none if it has no inline list), paths under {@code prefix}.
   */
  static byte[] leaf(Snapshot snapshot, List<ManifestFile> manifests, String prefix) {
    try {
      ByteArrayOutputStream out = new BytesOut();
      ProtoWire.writeBytes(out, 1, StructuralInlineMetadataCodec.encodeSnapshotsBlock(
          List.of(snapshot)));
      if (manifests != null) {
        ProtoWire.writeVarint(out, 2, manifests.size());
        for (ManifestFile manifest : manifests) {
          ProtoWire.writeLengthDelimited(out, 3, ProtoCodec.encodeManifestFileEntry(manifest,
              prefix));
        }
      }
      return out.toByteArray();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static byte[] leafHash(byte[] leaf) {
    return hash((byte) 0, leaf);
  }

  /**
   * The Merkle root of {@code leaves} (their hashes, in order): each level pairs neighbours,
   * hashing the two; an odd last node rises as it is. An empty block's root hashes nothing.
   */
  static byte[] merkleRoot(List<byte[]> leaves) {
    if (leaves.isEmpty()) {
      return hash((byte) 2, new byte[0]);
    }
    List<byte[]> level = leaves;
    while (level.size() > 1) {
      List<byte[]> up = new ArrayList<>((level.size() + 1) / 2);
      for (int i = 0; i < level.size(); i += 2) {
        up.add(i + 1 < level.size() ? node(level.get(i), level.get(i + 1)) : level.get(i));
      }
      level = up;
    }
    return level.get(0);
  }

  /** The siblings leaf {@code index} hashes with on its way to the root, bottom first. */
  static List<byte[]> proof(List<byte[]> leaves, int index) {
    List<byte[]> siblings = new ArrayList<>();
    List<byte[]> level = leaves;
    int at = index;
    while (level.size() > 1) {
      int sibling = at ^ 1;
      if (sibling < level.size()) {
        siblings.add(level.get(sibling));
      }
      List<byte[]> up = new ArrayList<>((level.size() + 1) / 2);
      for (int i = 0; i < level.size(); i += 2) {
        up.add(i + 1 < level.size() ? node(level.get(i), level.get(i + 1)) : level.get(i));
      }
      level = up;
      at /= 2;
    }
    return siblings;
  }

  /**
   * Whether {@code leaf}, the {@code index}-th of {@code count}, hashes up to {@code root} with
   * {@code proof}.
   */
  static boolean verify(byte[] leaf, int index, int count, List<byte[]> proof, byte[] root) {
    if (index < 0 || index >= count) {
      return false;
    }
    byte[] hash = leafHash(leaf);
    int at = index;
    int size = count;
    int used = 0;
    while (size > 1) {
      int sibling = at ^ 1;
      if (sibling < size) {
        if (used >= proof.size()) {
          return false;
        }
        byte[] other = proof.get(used++);
        hash = (at & 1) == 0 ? node(hash, other) : node(other, hash);
      }
      at /= 2;
      size = (size + 1) / 2;
    }
    return used == proof.size() && Arrays.equals(hash, root);
  }

  private static byte[] node(byte[] left, byte[] right) {
    byte[] both = new byte[left.length + right.length];
    System.arraycopy(left, 0, both, 0, left.length);
    System.arraycopy(right, 0, both, left.length, right.length);
    return hash((byte) 1, both);
  }

  /** SHA-256 of a domain byte and {@code bytes}, truncated. */
  private static byte[] hash(byte domain, byte[] bytes) {
    MessageDigest sha = sha256();
    sha.update(domain);
    sha.update(bytes);
    return Arrays.copyOf(sha.digest(), DIGEST_BYTES);
  }

  /** A page's digest: SHA-256 of its bytes, truncated. */
  static byte[] digest(byte[] page) {
    return Arrays.copyOf(sha256().digest(page), DIGEST_BYTES);
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
