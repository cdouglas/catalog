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
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.hadoop.Configurable;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

/**
 * The FileIO of a {@link FileIOCatalog} table: its catalog's, except that the synthetic location
 * of the table's current inline metadata ({@code inline://<table>#<id>.<version>}) reads as a file
 * of the metadata's stored length. Iceberg's metadata tables (snapshots, history, refs,
 * partitions, manifests, all_manifests, metadata_log_entries) record the length of the table's
 * metadata file, and failed on an inline table without it. No metadata file is there, so it
 * cannot be opened. The versions the table's operations held just before the current one read
 * so too, each with its own length, as a pointer table's earlier metadata files stay in the store:
 * an engine reads one as a static table after a commit (Spark's {@code expire_snapshots} lists the
 * files of the version it expired from; docs/ENGINE_INTEGRATION.md E6). Everything else goes to
 * the catalog's FileIO; {@link #of} keeps the prefix and bulk operations it supports. A copy
 * serialized to a worker with the table (as Spark and Flink ship one) keeps the length of the
 * metadata the table had when serialized, and no earlier version's.
 *
 * <p>A copy may also be built again from its class and {@link #properties()}, which name the
 * catalog's FileIO ({@link #DELEGATE_IMPL}): Iceberg ships the tasks of the metadata tables that
 * read manifests ({@code files}, {@code entries}, {@code all_manifests} and their kin) as JSON
 * ({@code ScanTaskParser}, {@link FileIOParser}), as Flink's {@code IcebergSource} ships every
 * split, and the reader loads the FileIO by name ({@link CatalogUtil#loadFileIO}), as an engine
 * loads any FileIO (docs/ENGINE_INTEGRATION.md E8). Such a copy is the catalog's FileIO alone, built
 * from its properties: those tasks read manifests, never an inline location, which it reads as no
 * file. Use {@link #of} to wrap a FileIO; the public constructors are for loading by name.
 */
public class InlineMetadataFileIO implements FileIO, Configurable<Object> {

  /**
   * The property of {@link #properties()} that names the class of the catalog's FileIO, which a
   * copy built from its properties loads with the rest of them.
   */
  public static final String DELEGATE_IMPL = "fileio.catalog.table-io.delegate-impl";

  /**
   * A table's inline metadata: its synthetic location and stored length. The length may be made on
   * first use: a load of a table that replay holds only as fields need not encode it. A copy made
   * by Java serialization holds the length; one made otherwise (Kryo) before anything asked for it
   * reports 0, which Iceberg reads only as a metadata table's task size.
   */
  static final class Metadata implements Serializable {
    private final String location;
    // the length, or -1 until the supplier below makes it
    private volatile long length;
    private transient LongSupplier lengthSupplier;

    Metadata(String location, long length) {
      this.location = location;
      this.length = length;
    }

    Metadata(String location, LongSupplier length) {
      this.location = location;
      this.length = -1;
      this.lengthSupplier = length;
    }

    long length() {
      long known = length;
      if (known < 0) {
        LongSupplier supplier = lengthSupplier;
        known = supplier != null ? supplier.getAsLong() : 0;
        this.length = known;
        this.lengthSupplier = null;
      }
      return known;
    }

    private void writeObject(ObjectOutputStream out) throws IOException {
      length();
      out.defaultWriteObject();
    }
  }

  /**
   * The inline tables a catalog dropped keeping their files, each by the location of the version
   * its drop removed, with the metadata file the drop wrote that version to ({@link
   * LogCatalogProperties#DROP_MATERIALIZE}), or none. An engine that purges a table itself after
   * dropping it, as Spark's {@code DROP TABLE ... PURGE} does on a catalog that is not REST, reads
   * the location it loaded the table at through the table's FileIO, which reads it as that file
   * (docs/ENGINE_INTEGRATION.md E4). The engine reads it right after its drop, so a catalog keeps
   * only its latest drops.
   */
  static final class Dropped {
    private static final int LIMIT = 1024;

    /** A table's drop: the table, the location of the version dropped, and its file, or null. */
    record Drop(String table, String location, String written) {}

    // by table: the inline location up to its version, inline://<table>#<id>
    private final Map<String, Drop> drops =
        Collections.synchronizedMap(
            new LinkedHashMap<>() {
              @Override
              protected boolean removeEldestEntry(Map.Entry<String, Drop> eldest) {
                return size() > LIMIT;
              }
            });

    /** Records that {@code table}'s version at {@code location} was dropped, and its file. */
    void record(String table, String location, String written) {
      String key = tableOf(location);
      if (key != null) {
        drops.put(key, new Drop(table, location, written));
      }
    }

    /** The drop of the table whose version {@code location} names, or null if none was seen. */
    Drop of(String location) {
      String key = tableOf(location);
      return key != null ? drops.get(key) : null;
    }

    /** {@code inline://<table>#<id>} of {@code inline://<table>#<id>.<version>}, or null. */
    private static String tableOf(String location) {
      int hash = location.lastIndexOf('#');
      int dot = hash < 0 ? -1 : location.indexOf('.', hash);
      return dot < 0 ? null : location.substring(0, dot);
    }
  }

  /**
   * How many versions before the current one read as files. An engine reads the version it held
   * before its own commit, which the commit's retries may have moved past a version or two (four
   * retries by default), so this keeps a few: each holds the table as replay had it until its
   * length is asked for.
   */
  static final int EARLIER_VERSIONS = 8;

  // the catalog's FileIO; null only in a copy loaded by name until its initialize
  private FileIO io;
  // the Hadoop configuration a copy loaded by name passes to the FileIO it loads
  private transient Object conf = null;
  // The table's current inline metadata, or null if its metadata is in a file: data its
  // operations set on each load, which a copy serialized (by Java or Kryo) keeps as it was
  private volatile Metadata current = null;
  // The inline versions the table's operations held before the current one, by location, the
  // latest last; null in a copy serialized to a worker
  private transient volatile Map<String, Metadata> earlier = null;
  // The drops of the catalog whose table this is: null in a copy serialized to a worker, which
  // reads no dropped table's metadata
  private transient volatile Dropped dropped = null;

  static InlineMetadataFileIO of(FileIO io) {
    return io instanceof DelegateFileIO ? new WithPrefixAndBulk(io) : new InlineMetadataFileIO(io);
  }

  private InlineMetadataFileIO(FileIO io) {
    this.io = io;
  }

  /**
   * A copy to be loaded by name: {@link #initialize} loads the FileIO its properties name
   * ({@link #DELEGATE_IMPL}) with the rest of them.
   */
  public InlineMetadataFileIO() {
    this.io = null;
  }

  /**
   * Sets the table's current inline metadata, as a load of the table found it; the one it
   * replaces is kept as an earlier version.
   */
  synchronized void current(Metadata metadata) {
    Metadata replaced = current;
    if (replaced != null && (metadata == null || !replaced.location.equals(metadata.location))) {
      Map<String, Metadata> versions = earlier;
      if (versions == null) {
        versions =
            Collections.synchronizedMap(
                new LinkedHashMap<>() {
                  @Override
                  protected boolean removeEldestEntry(Map.Entry<String, Metadata> eldest) {
                    return size() > EARLIER_VERSIONS;
                  }
                });
        this.earlier = versions;
      }
      versions.remove(replaced.location);
      versions.put(replaced.location, replaced);
    }
    this.current = metadata;
  }

  /** The table's inline metadata at {@code location}: the current version's, an earlier one's. */
  private Metadata held(String location) {
    Metadata metadata = current;
    if (metadata != null && metadata.location.equals(location)) {
      return metadata;
    }
    Map<String, Metadata> versions = earlier;
    return versions != null ? versions.get(location) : null;
  }

  /** Reads the versions {@code drops} names as the files their drops wrote. */
  void readsDropsFrom(Dropped drops) {
    this.dropped = drops;
  }

  FileIO delegate() {
    return io;
  }

  /**
   * An inline location names no object of the store: the table's current one, and the versions its
   * operations held just before, are files with a length but no content, a version its catalog
   * dropped is the file the drop wrote it to, and any other is no file, without asking the store.
   */
  @Override
  public InputFile newInputFile(String path) {
    if (!path.startsWith("inline://")) {
      return io.newInputFile(path);
    }
    Metadata metadata = held(path);
    boolean isHeld = metadata != null;
    Dropped drops = dropped;
    Dropped.Drop drop = drops != null ? drops.of(path) : null;
    if (drop != null && path.equals(drop.location())) {
      return drop.written() != null
          ? io.newInputFile(drop.written())
          : new Unreadable(
              path,
              String.format(
                  "the catalog dropped %s without writing it to a file (%s is off, or %s dropped "
                      + "it after its write failed), so nothing here reaches its files",
                  drop.table(),
                  LogCatalogProperties.DROP_MATERIALIZE,
                  LogCatalogProperties.DROP_FORCE));
    }
    if (drop != null && isHeld) {
      // the table changed after this version was loaded, and the drop removed a later one
      return new Unreadable(
          path,
          String.format(
              "the catalog dropped %s at a later version, %s, %s",
              drop.table(),
              drop.location(),
              drop.written() != null
                  ? "which it wrote to " + drop.written()
                  : "which it wrote to no file"));
    }
    return isHeld ? new InlineMetadataFile(path, metadata.length()) : new NoFile(path);
  }

  @Override
  public InputFile newInputFile(String path, long length) {
    return path.startsWith("inline://") ? newInputFile(path) : io.newInputFile(path, length);
  }

  @Override
  public OutputFile newOutputFile(String path) {
    return io.newOutputFile(path);
  }

  /** Deletes {@code path}; an inline location names no file, so there is nothing to delete. */
  @Override
  public void deleteFile(String path) {
    if (!path.startsWith("inline://")) {
      io.deleteFile(path);
    }
  }

  /** The catalog's FileIO's properties, and its class ({@link #DELEGATE_IMPL}). */
  @Override
  public Map<String, String> properties() {
    Map<String, String> properties = Maps.newHashMap(io.properties());
    properties.put(DELEGATE_IMPL, io.getClass().getName());
    return ImmutableMap.copyOf(properties);
  }

  /**
   * In a copy loaded by name, loads the FileIO {@link #DELEGATE_IMPL} names with the other
   * properties; otherwise initializes the catalog's FileIO with them.
   */
  @Override
  public void initialize(Map<String, String> properties) {
    Map<String, String> delegateProperties = Maps.newHashMap(properties);
    String impl = delegateProperties.remove(DELEGATE_IMPL);
    if (io != null) {
      io.initialize(delegateProperties);
      return;
    }
    Preconditions.checkArgument(
        impl != null, "Cannot load %s: no %s", getClass().getName(), DELEGATE_IMPL);
    FileIO delegate = CatalogUtil.loadFileIO(impl, delegateProperties, conf);
    if (this instanceof DelegateFileIO && !(delegate instanceof DelegateFileIO)) {
      delegate.close();
      throw new IllegalArgumentException(
          String.format(
              "Cannot load %s: %s has no prefix and bulk operations (%s)",
              getClass().getName(), impl, DelegateFileIO.class.getName()));
    }
    this.io = delegate;
  }

  /** Keeps a Hadoop configuration for the FileIO a copy loaded by name loads. */
  @Override
  public void setConf(Object newConf) {
    this.conf = newConf;
  }

  @Override
  public void close() {
    io.close();
  }

  /** An inline location that is no file: neither the table's current version nor a dropped one. */
  private static final class NoFile implements InputFile {
    private final String location;

    NoFile(String location) {
      this.location = location;
    }

    @Override
    public long getLength() {
      throw notFound();
    }

    @Override
    public SeekableInputStream newStream() {
      throw notFound();
    }

    private NotFoundException notFound() {
      return new NotFoundException(
          "No file at %s: a version of an inline table, stored in its catalog", location);
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public boolean exists() {
      return false;
    }
  }

  /**
   * A version of a dropped table that cannot be read, and why. Asking whether it exists fails too:
   * an engine asks that only to purge the table, and a purge that found nothing would leave its
   * files without a word.
   */
  private static final class Unreadable implements InputFile {
    private final String location;
    private final String why;

    Unreadable(String location, String why) {
      this.location = location;
      this.why = why;
    }

    private NotFoundException unreadable() {
      return new NotFoundException("Cannot read %s: %s", location, why);
    }

    @Override
    public long getLength() {
      throw unreadable();
    }

    @Override
    public SeekableInputStream newStream() {
      throw unreadable();
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public boolean exists() {
      throw unreadable();
    }
  }

  /** The table's inline metadata, as a file that has a length but no readable content. */
  private static final class InlineMetadataFile implements InputFile {
    private final String location;
    private final long length;

    InlineMetadataFile(String location, long length) {
      this.location = location;
      this.length = length;
    }

    @Override
    public long getLength() {
      return length;
    }

    @Override
    public SeekableInputStream newStream() {
      throw new UnsupportedOperationException(
          "Inline table metadata is stored in the catalog, not in a file: " + location);
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public boolean exists() {
      return true;
    }
  }

  /** For a catalog FileIO with prefix and bulk operations, which this passes on. */
  public static final class WithPrefixAndBulk extends InlineMetadataFileIO
      implements DelegateFileIO {

    private WithPrefixAndBulk(FileIO io) {
      super(io);
    }

    /** A copy to be loaded by name, as {@link InlineMetadataFileIO#InlineMetadataFileIO()}. */
    public WithPrefixAndBulk() {
      super();
    }

    private DelegateFileIO prefixAndBulk() {
      return (DelegateFileIO) delegate();
    }

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
      return prefixAndBulk().listPrefix(prefix);
    }

    @Override
    public void deletePrefix(String prefix) {
      prefixAndBulk().deletePrefix(prefix);
    }

    @Override
    public void deleteFiles(Iterable<String> pathsToDelete) {
      Iterable<String> files = Iterables.filter(pathsToDelete, path -> !path.startsWith("inline://"));
      if (!Iterables.isEmpty(files)) {
        prefixAndBulk().deleteFiles(files);
      }
    }
  }
}
