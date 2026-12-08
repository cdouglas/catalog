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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.zip.CRC32;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.util.JsonUtil;

/**
 * Manifests whose content the catalog holds in their pool entries (docs/INLINE_MANIFESTS.md). The
 * content is the body of the Avro file the manifest's writer wrote, verbatim: every block, still
 * compressed by the writer's codec, with its sync marker. Everything else in the file, its header,
 * is a function of the table: the header Iceberg's {@code ManifestWriter} writes for the
 * manifest's format version, content and spec, bound to the schema it was written with, which the
 * content names by id and by its header's digest (Iceberg may give a later schema the id of one an
 * expiry removed). So a manifest regenerates byte for byte ({@link #regenerate}), and a writer
 * inlines one only where it does ({@link #inlinable}).
 */
final class InlineManifests {
  private InlineManifests() {}

  /** Avro's object container magic. */
  private static final byte[] MAGIC = {'O', 'b', 'j', 1};
  private static final int SYNC = 16;
  private static final String AVRO_CODEC = "avro.codec";
  private static final String FORMAT_VERSION = "format-version";
  private static final String SCHEMA = "schema";
  /** The codec of Iceberg's manifests by default (gzip): content names any other. */
  static final String DEFLATE = "deflate";
  /**
   * The other codecs of the manifests Iceberg's writer writes ({@code
   * write.manifest.compression-codec}: uncompressed, snappy, zstd), as Avro names them.
   */
  static final java.util.Set<String> NAMED_CODECS = java.util.Set.of("null", "snappy", "zstandard");
  /** The format versions Iceberg's manifest writer writes. */
  static final int MIN_FORMAT_VERSION = 1;
  static final int MAX_FORMAT_VERSION = 3;

  /**
   * A manifest's content: the body of its writer's Avro file, what its header is made of beyond
   * the table's spec, which the pool entry names, and the header's digest.
   */
  static final class Content implements Serializable {
    private final int formatVersion;
    private final int schemaId;
    private final String codec;
    private final byte[] body;
    private final int headerDigest;

    Content(int formatVersion, int schemaId, String codec, byte[] body, int headerDigest) {
      this.formatVersion = formatVersion;
      this.schemaId = schemaId;
      this.codec = codec;
      this.body = body;
      this.headerDigest = headerDigest;
    }

    /** The table format version the manifest was written for. */
    int formatVersion() {
      return formatVersion;
    }

    /** The id of the schema the manifest's spec was bound to (its header's {@code schema}). */
    int schemaId() {
      return schemaId;
    }

    /** The Avro codec of the body's blocks. */
    String codec() {
      return codec;
    }

    /** The file past its header: the blocks, each ending in the file's sync marker. */
    byte[] body() {
      return body;
    }

    /**
     * The CRC-32 of its writer's header, up to the sync marker ({@link #digest}): a header made
     * from the table is that header only if the schema of {@link #schemaId} there is the one it
     * was written with, which a later schema that took the id of a removed one is not.
     */
    int headerDigest() {
      return headerDigest;
    }

    /** The bytes it adds to a pool entry, about. */
    int size() {
      return body.length + 13;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof Content)) {
        return false;
      }
      Content that = (Content) o;
      return formatVersion == that.formatVersion
          && schemaId == that.schemaId
          && codec.equals(that.codec)
          && headerDigest == that.headerDigest
          && Arrays.equals(body, that.body);
    }

    @Override
    public int hashCode() {
      return Objects.hash(formatVersion, schemaId, codec, headerDigest, Arrays.hashCode(body));
    }

    @Override
    public String toString() {
      return String.format(
          "v%d schema %d %s %d bytes", formatVersion, schemaId, codec, body.length);
    }
  }

  /**
   * {@code manifest} without its content, if it carries any: its entry as the pool holds a
   * manifest that is a file (MD4).
   */
  static ManifestFile withoutContent(ManifestFile manifest) {
    if (manifest instanceof ProtoCodec.DecodedManifestFile) {
      return ((ProtoCodec.DecodedManifestFile) manifest).withoutContent();
    }
    if (manifest instanceof WithContent) {
      return withoutContent(((WithContent) manifest).manifest());
    }
    return manifest;
  }

  /** A manifest a writer commits, with its content. */
  static final class WithContent implements ManifestFile {
    private final ManifestFile manifest;
    private final Content content;

    WithContent(ManifestFile manifest, Content content) {
      this.manifest = manifest;
      this.content = content;
    }

    Content inlineContent() {
      return content;
    }

    ManifestFile manifest() {
      return manifest;
    }

    @Override public String path() { return manifest.path(); }
    @Override public long length() { return manifest.length(); }
    @Override public int partitionSpecId() { return manifest.partitionSpecId(); }
    @Override public ManifestContent content() { return manifest.content(); }
    @Override public long sequenceNumber() { return manifest.sequenceNumber(); }
    @Override public long minSequenceNumber() { return manifest.minSequenceNumber(); }
    @Override public Long snapshotId() { return manifest.snapshotId(); }
    @Override public Integer addedFilesCount() { return manifest.addedFilesCount(); }
    @Override public Long addedRowsCount() { return manifest.addedRowsCount(); }
    @Override public Integer existingFilesCount() { return manifest.existingFilesCount(); }
    @Override public Long existingRowsCount() { return manifest.existingRowsCount(); }
    @Override public Integer deletedFilesCount() { return manifest.deletedFilesCount(); }
    @Override public Long deletedRowsCount() { return manifest.deletedRowsCount(); }
    @Override public List<PartitionFieldSummary> partitions() { return manifest.partitions(); }
    @Override public ByteBuffer keyMetadata() { return manifest.keyMetadata(); }
    @Override public Long firstRowId() { return manifest.firstRowId(); }
    @Override public ManifestFile copy() { return new WithContent(manifest.copy(), content); }
  }

  /**
   * What a catalog did with manifests' content, by what: how many manifests it inlined, wrote to
   * their files and why, and served and from where. For its tests' reach statistics, and for
   * measurements.
   */
  static final class Counts {
    /** A commit staged a manifest with its content. */
    static final String INLINED = "inlined";
    /** A producer's manifest went to its file as written: too large, or not one a writer inlines. */
    static final String WRITTEN_THROUGH = "written through";
    /** A record past the update size wrote a manifest to its file instead of inlining it (MD3). */
    static final String SHED = "shed for the update size";
    /**
     * A record past its log's bound wrote a manifest to its file instead of inlining it, before
     * evicting any table (MD3).
     */
    static final String SHED_RECORD = "shed for the record size";
    /** A table written out as a pointer table's (an eviction, a non-purge drop) wrote it (MD7). */
    static final String EXPORTED_POINTER = "written for a pointer table";
    /** A commit whose new snapshot has a list file wrote it (MD7). */
    static final String EXPORTED_LIST_FILE = "written for a list file";
    /** A commit past its writer's budget for the table's content wrote it (MD4). */
    static final String EXPORTED_BUDGET = "written for the table's budget";
    /** A commit removing the schema it was written with wrote it (MD9). */
    static final String EXPORTED_SCHEMA = "written for a removed schema";
    /** A read was served from a producer's buffer, before its commit landed. */
    static final String SERVED_BUFFER = "served from a buffer";
    /** A read was served from content its entry carries (a page's entry, a writer's). */
    static final String SERVED_ENTRY = "served from its entry";
    /** A read was served from the pool of the table's last load. */
    static final String SERVED_POOL = "served from the pool";
    /** A read was served from what pages the catalog read hold (MD6). */
    static final String SERVED_PAGE = "served from a page";
    /** A read was served from a pool a load dropped lately (an expiry's cleanup: MD1). */
    static final String SERVED_DROPPED = "served from a dropped pool";
    /**
     * A read of a manifest whose content the table's operations hold from the version they loaded
     * went to its file: the catalog's newest read no longer reaches it (MD1).
     */
    static final String NOT_SERVED_GONE = "not served: gone since the load";

    private final java.util.concurrent.ConcurrentMap<String, java.util.concurrent.atomic.LongAdder>
        counts = new java.util.concurrent.ConcurrentHashMap<>();

    void add(String what, long n) {
      if (n > 0) {
        counts.computeIfAbsent(what, k -> new java.util.concurrent.atomic.LongAdder()).add(n);
      }
    }

    void add(String what) {
      add(what, 1);
    }

    /** How many manifests {@code what} counts. */
    long get(String what) {
      java.util.concurrent.atomic.LongAdder count = counts.get(what);
      return count != null ? count.sum() : 0;
    }

    /** Every count, by what. */
    Map<String, Long> all() {
      Map<String, Long> all = new java.util.TreeMap<>();
      counts.forEach((what, count) -> all.put(what, count.sum()));
      return all;
    }
  }

  /**
   * The manifests a catalog's snapshot producers wrote that are not files yet, by path
   * (INLINE_MANIFESTS.md MD5): each until its commit lands with its content or Iceberg deletes
   * it (a producer's cleanup), or it goes to its file, which it does as it is written if its body
   * is larger than {@code maxBytes} or it cannot be inlined at all.
   */
  static final class Buffers {
    private final int maxBytes;
    // The most content, in bytes of bodies, a table's pool holds after a commit (MD4)
    private final long tableBytes;
    private final Counts counts;
    private final java.util.concurrent.ConcurrentMap<String, byte[]> files =
        new java.util.concurrent.ConcurrentHashMap<>();
    // The manifests a catalog transaction's commit pooled, by path, until a load of their table
    // serves its pool (landedThrough): the transaction's expiries clean up once it has landed,
    // through the FileIOs of the tables it loaded, which serve their pools as they were before it
    private final java.util.concurrent.ConcurrentMap<String, Landed> landed =
        new java.util.concurrent.ConcurrentHashMap<>();

    /** A manifest a catalog transaction's commit pooled: its table's id, and its file. */
    private record Landed(int table, byte[] file) {}

    Buffers(int maxBytes, Counts counts) {
      this(maxBytes, Integer.MAX_VALUE, counts);
    }

    Buffers(int maxBytes, long tableBytes, Counts counts) {
      this.maxBytes = maxBytes;
      this.tableBytes = tableBytes;
      this.counts = counts;
    }

    /** The largest body a commit inlines. */
    int maxBytes() {
      return maxBytes;
    }

    /** The most content a table's pool holds after a commit (MD4). */
    long tableBytes() {
      return tableBytes;
    }

    /** The bytes of the manifest written at {@code path}, if it is held here; else null. */
    byte[] get(String path) {
      byte[] file = files.get(path);
      if (file == null) {
        Landed pooled = landed.get(path);
        file = pooled != null ? pooled.file() : null;
      }
      return file;
    }

    /**
     * Takes the manifest a producer wrote at {@code path}: holds it, or writes it to its file
     * through {@code io} if it could never be inlined.
     */
    void written(String path, byte[] file, FileIO io) {
      Content content = content(file);
      if (content == null || content.body().length > maxBytes) {
        write(path, file, io);
        counts.add(Counts.WRITTEN_THROUGH);
      } else {
        files.put(path, file);
      }
    }

    /**
     * Whether the manifest at {@code path} was held here, its commit not landed, so that it has no
     * file; it no longer is held. One a catalog transaction's commit pooled may have a file, which
     * another writer wrote (a commit that moved its table to a metadata file, MD7): false, and the
     * caller deletes the file.
     */
    boolean remove(String path) {
      landed.remove(path);
      return files.remove(path) != null;
    }

    /**
     * Writes the manifest held at {@code path}, if any, to its file through {@code io}: a commit
     * names it without its content. It is a file from then on, which Iceberg's producer cleans
     * up as any manifest it wrote.
     */
    void flush(String path, FileIO io) {
      byte[] file = files.get(path);
      if (file != null) {
        write(path, file, io);
        files.remove(path, file);
      }
    }

    /**
     * Forgets the manifests held here at {@code paths}, which a table's commit that landed inlined:
     * its table's pool holds them, or their files do.
     */
    void forget(java.util.Collection<String> paths) {
      paths.forEach(files::remove);
    }

    /**
     * Forgets every manifest held here that {@code pooled} names, and those a catalog transaction
     * pooled for table {@code table}: a load of the table serves its pool, which holds them.
     */
    void landed(int table, java.util.function.Predicate<String> pooled) {
      if (!files.isEmpty()) {
        files.keySet().removeIf(pooled);
      }
      if (!landed.isEmpty()) {
        landed.values().removeIf(manifest -> manifest.table() == table);
      }
    }

    /**
     * Keeps every manifest held here that {@code pooled} names, of table {@code table}, as landed:
     * a catalog transaction's commit pooled them, and its expiries' cleanups, which run once it has
     * landed, read them through FileIOs that serve the table's pool as it was before (Bug 162). A
     * load of the table forgets them ({@link #landed(int, java.util.function.Predicate)}).
     */
    void landedThrough(int table, java.util.function.Predicate<String> pooled) {
      files.forEach((path, file) -> {
        if (pooled.test(path) && files.remove(path, file)) {
          landed.put(path, new Landed(table, file));
        }
      });
    }

    /** The paths of the manifests a catalog transaction's commit pooled, kept as landed (tests). */
    java.util.Set<String> landedPaths() {
      return java.util.Set.copyOf(landed.keySet());
    }

    /** How many manifests are held (tests). */
    int size() {
      return files.size();
    }

    /** The paths of the manifests held (tests). */
    java.util.Set<String> paths() {
      return java.util.Set.copyOf(files.keySet());
    }

    static void write(String path, byte[] file, FileIO io) {
      try (PositionOutputStream out = io.newOutputFile(path).createOrOverwrite()) {
        out.write(file);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  /** The content {@code manifest} carries: a pool entry's, or a writer's; null if none. */
  static Content contentOf(ManifestFile manifest) {
    if (manifest instanceof ProtoCodec.DecodedManifestFile) {
      return ((ProtoCodec.DecodedManifestFile) manifest).inlineContent();
    }
    if (manifest instanceof WithContent) {
      return ((WithContent) manifest).inlineContent();
    }
    return null;
  }

  /** An Avro object container's header: its metadata, in order, and where its body starts. */
  private static final class Header {
    private final Map<String, byte[]> meta;
    private final int length;

    private Header(Map<String, byte[]> meta, int length) {
      this.meta = meta;
      this.length = length;
    }

    String string(String key) {
      byte[] value = meta.get(key);
      return value != null ? new String(value, StandardCharsets.UTF_8) : null;
    }
  }

  /** The header of the Avro file {@code file}, or null if it is not one. */
  private static Header header(byte[] file) {
    if (file.length < MAGIC.length + 1 + SYNC
        || !Arrays.equals(file, 0, MAGIC.length, MAGIC, 0, MAGIC.length)) {
      return null;
    }
    int[] at = {MAGIC.length};
    Map<String, byte[]> meta = new LinkedHashMap<>();
    try {
      while (true) {
        long count = readLong(file, at);
        if (count == 0) {
          break;
        }
        if (count < 0) {
          count = -count;
          readLong(file, at); // the block's size in bytes
        }
        for (long i = 0; i < count; i++) {
          String key = new String(readBytes(file, at), StandardCharsets.UTF_8);
          meta.put(key, readBytes(file, at));
        }
      }
    } catch (IndexOutOfBoundsException | IllegalArgumentException e) {
      return null;
    }
    int end = at[0] + SYNC;
    return end <= file.length ? new Header(meta, end) : null;
  }

  /**
   * What makes {@code body} no body of an Avro file a writer wrote, or null if nothing does: a
   * body is blocks, each of some entries in some bytes and ending in the file's sync marker, and
   * nothing after the last. Walks the blocks' framing; decompresses nothing.
   */
  static String malformedBody(byte[] body) {
    if (body.length == 0) {
      return "an empty body";
    }
    int[] at = {0};
    try {
      while (at[0] < body.length) {
        long count = readLong(body, at);
        long size = readLong(body, at);
        if (count <= 0 || size <= 0) {
          return "a block of " + count + " entries in " + size + " bytes";
        }
        if (size > body.length - at[0] - SYNC) {
          return "a body cut short";
        }
        int sync = at[0] + (int) size;
        if (!Arrays.equals(body, sync, sync + SYNC, body, body.length - SYNC, body.length)) {
          return "blocks of two sync markers";
        }
        at[0] = sync + SYNC;
      }
    } catch (IndexOutOfBoundsException | IllegalArgumentException e) {
      return "a body cut short";
    }
    return null;
  }

  /**
   * The content of {@code file}, a manifest as Iceberg's {@code ManifestWriter} writes one; null
   * if it is not an Avro manifest this holds (another format, an encrypted one, one whose header
   * does not say the schema it was written with).
   */
  static Content content(byte[] file) {
    Header header = header(file);
    if (header == null || header.length + SYNC > file.length) {
      return null;
    }
    String version = header.string(FORMAT_VERSION);
    String schema = header.string(SCHEMA);
    if (version == null || schema == null) {
      return null;
    }
    int formatVersion;
    int schemaId;
    try {
      formatVersion = Integer.parseInt(version);
      com.fasterxml.jackson.databind.JsonNode node = JsonUtil.mapper().readTree(schema);
      com.fasterxml.jackson.databind.JsonNode id = node.get("schema-id");
      if (id == null || !id.isInt()) {
        return null;
      }
      schemaId = id.asInt();
    } catch (IOException | NumberFormatException e) {
      return null;
    }
    String codec = header.string(AVRO_CODEC);
    byte[] body = Arrays.copyOfRange(file, header.length, file.length);
    // The body's last sync marker is the header's, which regeneration takes from it
    if (!Arrays.equals(
        file, header.length - SYNC, header.length, body, body.length - SYNC, body.length)) {
      return null;
    }
    return new Content(formatVersion, schemaId, codec != null ? codec : "null", body,
        digest(file, header.length - SYNC));
  }

  /** The digest of a header: the CRC-32 of its first {@code length} bytes. */
  static int digest(byte[] header, int length) {
    CRC32 crc = new CRC32();
    crc.update(header, 0, length);
    return (int) crc.getValue();
  }

  /**
   * The manifest file {@code content} is the body of, for a manifest of {@code kind} written with
   * {@code spec} (the table's, bound to any schema) bound to {@code schema}, the table's schema of
   * the id the content names: {@link #header}, the body's last sync marker, then the body. Null if
   * that header is not the one its writer wrote: {@code schema} is not the schema it was written
   * with, but a later one Iceberg gave the id of one an expiry removed (it numbers a new schema
   * one past the highest the table has), whose removal wrote the manifest to its file.
   */
  static byte[] regenerate(
      Content content, ManifestContent kind, PartitionSpec spec, Schema schema) {
    return regenerate(content, header(content.formatVersion(), kind, spec, schema, content.codec()));
  }

  /** {@link #regenerate} with the header for {@code content}, as {@link #header} makes it. */
  static byte[] regenerate(Content content, byte[] header) {
    if (digest(header, header.length) != content.headerDigest()) {
      return null;
    }
    byte[] body = content.body();
    byte[] file = Arrays.copyOf(header, header.length + SYNC + body.length);
    System.arraycopy(body, body.length - SYNC, file, header.length, SYNC);
    System.arraycopy(body, 0, file, header.length + SYNC, body.length);
    return file;
  }

  /**
   * The header Iceberg's manifest writer writes for a manifest of {@code kind} at {@code
   * formatVersion} with {@code spec} bound to {@code schema}, with Avro codec {@code codec}, up to
   * its sync marker: a function of its arguments, which a reader may cache.
   */
  static byte[] header(
      int formatVersion, ManifestContent kind, PartitionSpec spec, Schema schema, String codec) {
    Header empty = header(emptyManifest(formatVersion, kind, spec, schema));
    if (empty == null) {
      throw new IllegalStateException("Iceberg's manifest writer wrote no Avro header");
    }
    Map<String, byte[]> meta = new LinkedHashMap<>(empty.meta);
    meta.put(AVRO_CODEC, codec.getBytes(StandardCharsets.UTF_8));
    ByteArrayOutputStream out = new ByteArrayOutputStream(empty.length);
    out.write(MAGIC, 0, MAGIC.length);
    writeLong(out, meta.size());
    for (Map.Entry<String, byte[]> entry : meta.entrySet()) {
      writeBytes(out, entry.getKey().getBytes(StandardCharsets.UTF_8));
      writeBytes(out, entry.getValue());
    }
    writeLong(out, 0);
    return out.toByteArray();
  }

  /** Whether {@code path} is a name Iceberg's snapshot producers give manifests. */
  static boolean isManifestName(String path) {
    int slash = path.lastIndexOf('/');
    return IcebergPaths.manifestName(path.substring(0, slash + 1), path) != null;
  }

  /**
   * The content of {@code file} if it regenerates to {@code file} byte for byte from {@code
   * spec} and {@code schemas} (a table's, which must hold the schema the file was written with);
   * else null, and the manifest is a file.
   */
  static Content inlinable(
      byte[] file, ManifestContent kind, PartitionSpec spec, Map<Integer, Schema> schemas) {
    Content content = content(file);
    if (content == null || spec == null) {
      return null;
    }
    Schema schema = schemas.get(content.schemaId());
    if (schema == null) {
      return null;
    }
    try {
      return Arrays.equals(file, regenerate(content, kind, spec, schema)) ? content : null;
    } catch (RuntimeException e) {
      return null;
    }
  }

  /** The manifest Iceberg's writer writes with no entries: its header alone. */
  private static byte[] emptyManifest(
      int formatVersion, ManifestContent kind, PartitionSpec spec, Schema schema) {
    PartitionSpec bound = spec.toUnbound().bind(schema, true);
    InMemoryOutputFile out = new InMemoryOutputFile("inline-manifest-header.avro");
    try {
      if (kind == ManifestContent.DELETES) {
        ManifestWriter<?> writer = ManifestFiles.writeDeleteManifest(
            formatVersion, bound, EncryptedFiles.plainAsEncryptedOutput(out), 0L);
        writer.close();
      } else {
        ManifestWriter<?> writer = ManifestFiles.write(
            formatVersion, bound, EncryptedFiles.plainAsEncryptedOutput(out), 0L);
        writer.close();
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return out.toByteArray();
  }

  // Avro's binary encoding: longs zigzag varints, bytes and strings length-prefixed

  private static long readLong(byte[] b, int[] at) {
    long raw = 0;
    int shift = 0;
    while (true) {
      byte next = b[at[0]++];
      raw |= (long) (next & 0x7f) << shift;
      if ((next & 0x80) == 0) {
        break;
      }
      shift += 7;
      if (shift > 63) {
        throw new IllegalArgumentException("varint too long");
      }
    }
    return (raw >>> 1) ^ -(raw & 1);
  }

  private static byte[] readBytes(byte[] b, int[] at) {
    long length = readLong(b, at);
    if (length < 0 || at[0] + length > b.length) {
      throw new IllegalArgumentException("bad length " + length);
    }
    byte[] value = Arrays.copyOfRange(b, at[0], at[0] + (int) length);
    at[0] += (int) length;
    return value;
  }

  private static void writeLong(ByteArrayOutputStream out, long value) {
    long raw = (value << 1) ^ (value >> 63);
    while ((raw & ~0x7fL) != 0) {
      out.write((int) ((raw & 0x7f) | 0x80));
      raw >>>= 7;
    }
    out.write((int) raw);
  }

  private static void writeBytes(ByteArrayOutputStream out, byte[] value) {
    writeLong(out, value.length);
    out.write(value, 0, value.length);
  }
}
