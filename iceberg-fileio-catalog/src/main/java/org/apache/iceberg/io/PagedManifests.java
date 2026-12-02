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
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.exceptions.NotFoundException;

/**
 * Where the content of a paged table's sealed manifests is (docs/INLINE_MANIFESTS.md MD6): for
 * each manifest with content that the table's pages read so far hold, a page that holds it (a
 * manifest is in the page of each sealed snapshot whose list names it), and where each such page
 * is. Iceberg holds copies of a page's entries, without their content, so the
 * table's FileIO finds a sealed manifest's content by its path here, in the page: one its catalog
 * keeps (within its budget for decoded forms), else read again. It holds no content itself.
 *
 * <p>Its catalog keeps one for each table, which every FileIO of the table shares, for the pages of
 * the newest version of the table it loaded: a page the table no longer names (its snapshots
 * expired, the table dropped) leaves it. It keeps the content of the sealed manifests that a
 * commit of its catalog removed (an expiry's, a drop's with purge), read before the commit was
 * sent, until a delete of the manifest or the table's next such commit: the commit's cleanup reads
 * them after it, when the compaction that may follow the commit has deleted their pages. A copy of the table shipped to a worker ({@code
 * SerializableTable}) takes it along with the FileIO, and reads a page there, through the FileIO,
 * when something reads one of its manifests; a page that is gone by then reads as no content, as a
 * manifest file deleted since would. Plain data, so Java serialization and Kryo both copy it.
 */
final class PagedManifests implements Serializable {
  // The pages a copy keeps, the most recently read
  private static final int COPY_PAGES = 8;

  /**
   * Where a page is: its block, the prefix its paths are relative to, and a file of the page store
   * or, until a compactor stores it (or where the store's pages are not files), its bytes.
   */
  static final class PageAt implements Serializable {
    private final long block;
    private final String prefix;
    private final String location;
    private final byte[] bytes;
    // Whether its bytes are those of a page no compactor has stored yet
    private final boolean pending;

    PageAt(long block, String prefix, String location, byte[] bytes, boolean pending) {
      this.block = block;
      this.prefix = prefix;
      this.location = location;
      this.bytes = bytes;
      this.pending = pending;
    }

    long block() {
      return block;
    }

    String prefix() {
      return prefix;
    }

    /** The page's bytes, if it holds them: else the page is at {@link #location}. */
    byte[] bytes() {
      return bytes;
    }

    /** Whether it holds the page's bytes, which a stored page's need not. */
    boolean holdsBytes() {
      return bytes != null;
    }
  }

  /** How a catalog reads a page: from its cache, else its page store. */
  interface Reader {
    /**
     * The page {@code name}, at {@code at}.
     *
     * @throws SnapshotPages.MissingPage if no store holds it
     */
    SnapshotPages.Page page(String name, PageAt at);
  }

  private final int tableId;
  // path -> the name of a page that holds its manifest's content, one of those it indexes that do
  private final ConcurrentHashMap<String, String> pageOf = new ConcurrentHashMap<>();
  // page name -> the paths of the manifests with content it holds: where a path whose page goes
  // finds another that holds it too (plain lists: Kryo rebuilds no immutable one)
  private final ConcurrentHashMap<String, ArrayList<String>> pathsOf = new ConcurrentHashMap<>();
  // page name -> where it is
  private final ConcurrentHashMap<String, PageAt> pages = new ConcurrentHashMap<>();
  // The version of the table whose pages these are
  private volatile int version = -1;
  // The content of the sealed manifests the catalog's last commit that removed some removed, by
  // path, each until a delete of the manifest, and the schemas and specs of the version it left,
  // which regenerate it: the commit may have removed them
  private volatile ConcurrentHashMap<String, InlineMetadataFileIO.Held> retired =
      new ConcurrentHashMap<>();
  private volatile InlineMetadataFileIO.Served retiredContext = InlineMetadataFileIO.Served.NONE;
  // The catalog's reader of pages; null on a copy, which reads them through its FileIO
  private transient volatile Reader reader;
  // A copy's pages read, the most recently used few
  private transient volatile Map<String, SnapshotPages.Page> read;

  PagedManifests(int tableId, Reader reader) {
    this.tableId = tableId;
    this.reader = reader;
  }

  /**
   * Indexes the manifests with content that {@code page}, named {@code name} and at {@code at},
   * holds, unless it has already.
   */
  synchronized void add(String name, SnapshotPages.Page page, PageAt at) {
    if (pages.containsKey(name)) {
      return;
    }
    Set<String> held = new LinkedHashSet<>();
    for (List<ManifestFile> list : page.lists.values()) {
      for (ManifestFile manifest : list) {
        if (InlineManifests.contentOf(manifest) != null) {
          held.add(manifest.path());
        }
      }
    }
    pathsOf.put(name, new ArrayList<>(held));
    pages.put(name, at);
    for (String path : held) {
      pageOf.putIfAbsent(path, name);
    }
    if (reader == null) {
      copyPages().put(name, page);
    }
  }

  /**
   * Keeps {@code content}, that of the sealed manifests a commit of the catalog removed, by path,
   * in place of what the last such commit removed, with {@code context}, the schemas and specs of
   * the version the commit left; nothing if it is empty.
   */
  void retire(
      Map<String, InlineMetadataFileIO.Held> content, InlineMetadataFileIO.Served context) {
    if (!content.isEmpty()) {
      retiredContext = context;
      retired = new ConcurrentHashMap<>(content);
    }
  }

  /** The content it keeps of the manifest at {@code path} a commit retired; null if none. */
  InlineMetadataFileIO.Held retiredHeld(String path) {
    return retired.get(path);
  }

  /**
   * The file of the manifest at {@code path} a commit retired, regenerated with the schemas and
   * specs of the version that commit left; null if it keeps none.
   */
  byte[] retiredFile(String path) {
    InlineMetadataFileIO.Held kept = retired.get(path);
    return kept != null ? retiredContext.regenerate(kept) : null;
  }

  /** Whether it keeps the content of sealed manifests a commit removed. */
  boolean retiring() {
    return !retired.isEmpty();
  }

  /** Forgets what it keeps of the manifest at {@code path}, which a cleanup deleted. */
  void deleted(String path) {
    Map<String, InlineMetadataFileIO.Held> kept = retired;
    if (!kept.isEmpty()) {
      kept.remove(path);
    }
  }

  /** Whether it has indexed the page {@code name}. */
  boolean has(String name) {
    return pages.containsKey(name);
  }

  /**
   * Keeps only the pages of {@code live}, the sealed blocks of the table's version {@code newer}
   * by page name, if that is newer than the version it has them of; a page whose bytes it holds as
   * no compactor had stored it then is placed by {@code at} again once one has.
   */
  void retain(
      int newer, Map<String, SnapshotPages.SealedBlock> live,
      java.util.function.Function<SnapshotPages.SealedBlock, PageAt> at) {
    if (newer <= version) {
      return;
    }
    synchronized (this) {
      if (newer <= version) {
        return;
      }
      Set<String> gone = new HashSet<>(pages.keySet());
      gone.removeAll(live.keySet());
      forget(gone);
      pages.replaceAll((name, where) -> where.pending && live.get(name).pending == null
          ? at.apply(live.get(name)) : where);
      version = newer;
    }
  }

  /**
   * Forgets the pages {@code gone}: a manifest one of them held reads from another page it indexes
   * that holds it too, if one does. A read meanwhile finds the one page or the other.
   */
  private synchronized void forget(Set<String> gone) {
    if (gone.isEmpty()) {
      return;
    }
    Set<String> orphaned = new HashSet<>();
    for (String name : gone) {
      List<String> paths = pathsOf.get(name);
      if (paths == null) {
        continue;
      }
      for (String path : paths) {
        if (name.equals(pageOf.get(path))) {
          orphaned.add(path);
        }
      }
    }
    for (Map.Entry<String, ArrayList<String>> entry : pathsOf.entrySet()) {
      if (orphaned.isEmpty()) {
        break;
      }
      if (!gone.contains(entry.getKey())) {
        for (String path : entry.getValue()) {
          if (orphaned.remove(path)) {
            pageOf.put(path, entry.getKey());
          }
        }
      }
    }
    for (String path : orphaned) {
      pageOf.remove(path);
    }
    for (String name : gone) {
      pages.remove(name);
      pathsOf.remove(name);
    }
  }

  /** Whether it has the pages of a version of the table before {@code newer}. */
  boolean before(int newer) {
    return version < newer;
  }

  /** Whether it indexes no page. */
  boolean isEmpty() {
    return pages.isEmpty();
  }

  /** Whether a page it indexes holds the content of a manifest. */
  boolean holdsContent() {
    return !pageOf.isEmpty();
  }

  /** The names of the pages it indexes. */
  java.util.Set<String> pageNames() {
    return Collections.unmodifiableSet(pages.keySet());
  }

  /**
   * The content of the manifest at {@code path}, from a page that holds it, which a copy reads
   * through {@code io}; null if no page it indexes holds it, or each that did is gone (what a
   * commit retired: {@link #retiredFile}).
   */
  InlineMetadataFileIO.Held held(String path, FileIO io) {
    while (true) {
      String name = pageOf.get(path);
      PageAt at = name != null ? pages.get(name) : null;
      if (at == null) {
        return null;
      }
      SnapshotPages.Page page;
      try {
        page = page(name, at, io);
      } catch (SnapshotPages.MissingPage | NotFoundException e) {
        // collected since, as a manifest file deleted since: another page may hold it still
        forget(Set.of(name));
        continue;
      }
      ManifestFile manifest = page.manifest(path);
      return manifest != null ? InlineMetadataFileIO.Held.of(manifest) : null;
    }
  }

  private SnapshotPages.Page page(String name, PageAt at, FileIO io) {
    Reader catalogs = reader;
    if (catalogs != null) {
      return catalogs.page(name, at);
    }
    Map<String, SnapshotPages.Page> kept = copyPages();
    SnapshotPages.Page page = kept.get(name);
    if (page == null) {
      byte[] bytes = at.holdsBytes() ? at.bytes : read(io, at.location);
      page = SnapshotPages.decode(name, tableId, at.block, bytes, at.prefix);
      kept.put(name, page);
    }
    return page;
  }

  private Map<String, SnapshotPages.Page> copyPages() {
    Map<String, SnapshotPages.Page> kept = read;
    if (kept == null) {
      synchronized (this) {
        kept = read;
        if (kept == null) {
          kept = Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, SnapshotPages.Page> eldest) {
              return size() > COPY_PAGES;
            }
          });
          read = kept;
        }
      }
    }
    return kept;
  }

  /** A page's bytes, read as a file; one that does not exist fails as {@link NotFoundException}. */
  private static byte[] read(FileIO io, String location) {
    if (location == null) {
      throw new NotFoundException("No file holds the page");
    }
    try (SeekableInputStream in = io.newInputFile(location).newStream()) {
      return in.readAllBytes();
    } catch (IOException e) {
      throw new UncheckedIOException("Reading page " + location + " failed", e);
    }
  }
}
