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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.util.SerializableSupplier;

/**
 * A paged table's snapshots as a copy of the table carries them to a worker
 * (org.apache.iceberg.ShippableSnapshots; docs/SNAPSHOT_PAGING.md, "Loads"): its inline snapshots
 * and their lists, encoded as a page, and where each sealed block's page is, which the worker
 * reads through the catalog's FileIO when something asks for the history. A block the driver
 * sealed that no compactor has stored yet goes with its page's bytes. Each page read there joins
 * the table's index of what its pages hold ({@link PagedManifests}), the one every FileIO of the
 * table serves from: one serialization of a table keeps the index its FileIO and this share. It
 * holds no FileIO of the operations whose load made it, which would hold their last read
 * (Bug 171). Only data and FileIOs, so Java serialization and Kryo both copy it.
 */
final class PagedSnapshots implements SerializableSupplier<List<Snapshot>> {
  private final int tableId;
  private final String prefix;
  private final byte[] inline;
  private final long[] blocks;
  private final String[] names;
  // Each block's page as a file, or (a block not stored yet) its bytes
  private final String[] locations;
  private final byte[][] pending;
  private final long[][] liveIds;
  // The catalog's FileIO, which reads the pages
  private final FileIO io;
  // The table's index of what its pages hold, which its FileIOs serve from; null if none
  private final PagedManifests paged;
  private transient volatile List<Snapshot> made;

  private PagedSnapshots(
      int tableId, String prefix, byte[] inline, long[] blocks, String[] names,
      String[] locations, byte[][] pending, long[][] liveIds, FileIO io, PagedManifests paged) {
    this.tableId = tableId;
    this.prefix = prefix;
    this.inline = inline;
    this.blocks = blocks;
    this.names = names;
    this.locations = locations;
    this.pending = pending;
    this.liveIds = liveIds;
    this.io = io;
    this.paged = paged;
  }

  /**
   * The shipped form of table {@code tableId}'s snapshots: {@code inlineSnapshots} with their
   * {@code lists} of {@code pool}'s entries, and the {@code sealed} blocks' pages, as {@code
   * store} places them for {@code io}, the catalog's FileIO, the pages read joining {@code paged},
   * the table's index of what its pages hold; null if the store's pages are not files.
   */
  static PagedSnapshots of(
      String uuid, int tableId, String prefix, List<Snapshot> inlineSnapshots,
      Map<Long, List<String>> lists, Map<String, ManifestFile> pool,
      Map<Long, SnapshotPages.SealedBlock> sealed, org.intentlog.PageStore store, FileIO io,
      PagedManifests paged) {
    int count = sealed.size();
    long[] blocks = new long[count];
    String[] names = new String[count];
    String[] locations = new String[count];
    byte[][] pending = new byte[count][];
    long[][] live = new long[count][];
    int i = 0;
    for (SnapshotPages.SealedBlock block : sealed.values()) {
      blocks[i] = block.block;
      names[i] = block.pageName(tableId);
      pending[i] = block.pending != null ? block.pending.bytes() : null;
      if (pending[i] == null) {
        locations[i] = store != null ? store.location(names[i]) : null;
        if (locations[i] == null) {
          return null;
        }
      }
      live[i] = block.liveIds;
      i++;
    }
    byte[] page = SnapshotPages.seal(
            uuid, tableId, 0, -1L, inlineSnapshots, lists, pool, prefix)
        .pending.bytes();
    return new PagedSnapshots(
        tableId, prefix, page, blocks, names, locations, pending, live, io, paged);
  }

  @Override
  public List<Snapshot> get() {
    List<Snapshot> snapshots = made;
    if (snapshots == null) {
      synchronized (this) {
        snapshots = made;
        if (snapshots == null) {
          snapshots = make();
          made = snapshots;
        }
      }
    }
    return snapshots;
  }

  private List<Snapshot> make() {
    String inlinedName = SnapshotPages.pageName(tableId, 0, -1L, SnapshotPages.digest(inline));
    SnapshotPages.Page inlined =
        SnapshotPages.decode(inlinedName, tableId, -1L, inline, prefix);
    serve(inlinedName, inlined, new PagedManifests.PageAt(-1L, prefix, null, inline, true));
    List<Snapshot> every = new ArrayList<>(inlined.loaded());
    for (int i = 0; i < blocks.length; i++) {
      byte[] bytes = pending[i] != null ? pending[i] : read(locations[i]);
      SnapshotPages.Page page = SnapshotPages.decode(names[i], tableId, blocks[i], bytes, prefix);
      serve(names[i], page, new PagedManifests.PageAt(
          blocks[i], prefix, locations[i], pending[i], pending[i] != null));
      for (Snapshot snapshot : page.loaded()) {
        if (Arrays.binarySearch(liveIds[i], snapshot.snapshotId()) >= 0) {
          every.add(snapshot);
        }
      }
    }
    every.sort(Comparator.comparingLong(Snapshot::sequenceNumber));
    return List.copyOf(every);
  }

  /**
   * Has the table's FileIOs serve the content of the manifests {@code page}, named {@code name} and
   * at {@code at}, holds: the snapshots it makes hold copies of its entries without it
   * (INLINE_MANIFESTS.md MD6). The index is the one the table's FileIO serves from where it was
   * shipped with the table, which one serialization of both keeps.
   */
  private void serve(String name, SnapshotPages.Page page, PagedManifests.PageAt at) {
    if (paged != null) {
      paged.add(name, page, at);
    }
  }

  /** A page's bytes; a page that does not exist fails the read, never reads as empty. */
  private byte[] read(String location) {
    InputFile file = io.newInputFile(location);
    try (SeekableInputStream in = file.newStream()) {
      return in.readAllBytes();
    } catch (IOException e) {
      throw new UncheckedIOException("Reading page " + location + " failed", e);
    }
  }
}
