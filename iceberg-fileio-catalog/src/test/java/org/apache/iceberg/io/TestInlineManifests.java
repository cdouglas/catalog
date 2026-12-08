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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** A manifest's content regenerates its writer's file byte for byte (INLINE_MANIFESTS.md MI3). */
class TestInlineManifests {
  private static final Schema V0 = new Schema(
      0,
      List.of(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "ts", Types.TimestampType.withZone()),
          Types.NestedField.optional(3, "category", Types.StringType.get())));
  // V0 with a column added, as a schema update makes it
  private static final Schema V1 = new Schema(
      1,
      List.of(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "ts", Types.TimestampType.withZone()),
          Types.NestedField.optional(3, "category", Types.StringType.get()),
          Types.NestedField.optional(4, "amount", Types.DoubleType.get())));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(V0).withSpecId(3).day("ts").identity("category").build();

  static Stream<Arguments> manifests() {
    List<Arguments> cases = Lists.newArrayList();
    for (int formatVersion = 1; formatVersion <= 3; formatVersion++) {
      // zstd too, where zstd-jni is on the classpath (it is not on this module's)
      for (String codec : List.of("gzip", "snappy", "uncompressed")) {
        for (int files : new int[] {1, 300}) {
          cases.add(Arguments.of(formatVersion, codec, files, ManifestContent.DATA));
          if (formatVersion == 2) {
            cases.add(Arguments.of(formatVersion, codec, files, ManifestContent.DELETES));
          }
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "v{0} {1} {2} files {3}")
  @MethodSource("manifests")
  void aManifestRegeneratesByteForByte(
      int formatVersion, String codec, int files, ManifestContent kind) throws IOException {
    PartitionSpec spec = SPEC.toUnbound().bind(V1);
    byte[] file = write(formatVersion, spec, codec, files, kind);

    InlineManifests.Content content = InlineManifests.content(file);
    assertThat(content).isNotNull();
    assertThat(content.schemaId()).isEqualTo(1);
    assertThat(content.formatVersion()).isEqualTo(formatVersion);
    // the table's spec object is bound to whatever schema is current; the header to the writer's
    assertThat(InlineManifests.regenerate(content, kind, SPEC, V1)).isEqualTo(file);
    assertThat(InlineManifests.inlinable(file, kind, SPEC, Map.of(0, V0, 1, V1)))
        .isEqualTo(content);
    // the body is all a pool entry carries of the file: the header is the table's
    assertThat(content.body().length).isLessThan(file.length);
  }

  @Test
  void anEmptyManifestIsAFile() throws IOException {
    // no block, so no sync marker to take the header's from
    byte[] file = write(2, SPEC.toUnbound().bind(V1), "gzip", 0, ManifestContent.DATA);
    assertThat(InlineManifests.content(file)).isNull();
  }

  @Test
  void aManifestDoesNotRegenerateFromAnotherSchema() throws IOException {
    byte[] file = write(2, SPEC.toUnbound().bind(V1), "gzip", 3, ManifestContent.DATA);
    InlineManifests.Content content = InlineManifests.content(file);

    assertThat(InlineManifests.regenerate(content, ManifestContent.DATA, SPEC, V0))
        .isNotEqualTo(file);
    // a table that lacks the schema the manifest was written with cannot inline it
    assertThat(InlineManifests.inlinable(file, ManifestContent.DATA, SPEC, Map.of(0, V0)))
        .isNull();
  }

  /**
   * A schema with the id of the one the manifest was written with, but another (Iceberg gives a
   * new schema the id of one an expiry removed, if it was the highest): the header made with it
   * is not the writer's, and nothing regenerates (Bug 189 (reused schema id regenerates)).
   */
  @Test
  void aManifestDoesNotRegenerateFromAnotherSchemaOfItsSchemasId() throws IOException {
    byte[] file = write(2, SPEC.toUnbound().bind(V1), "gzip", 3, ManifestContent.DATA);
    InlineManifests.Content content = InlineManifests.content(file);
    // V1's id, but V0's columns and a column V1 lacks: as long as V1's JSON, too
    Schema other = new Schema(
        1,
        List.of(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withZone()),
            Types.NestedField.optional(3, "category", Types.StringType.get()),
            Types.NestedField.optional(5, "amount", Types.DoubleType.get())));

    assertThat(InlineManifests.regenerate(content, ManifestContent.DATA, SPEC, other)).isNull();
    assertThat(InlineManifests.inlinable(file, ManifestContent.DATA, SPEC, Map.of(1, other)))
        .isNull();
    assertThat(InlineManifests.regenerate(content, ManifestContent.DATA, SPEC, V1))
        .isEqualTo(file);
  }

  @Test
  void aRegeneratedManifestReadsToItsWritersEntries() throws IOException {
    PartitionSpec spec = SPEC.toUnbound().bind(V1);
    InMemoryOutputFile out = new InMemoryOutputFile("mem://t/metadata/m.avro");
    ManifestWriter<DataFile> writer = ManifestFiles.write(
        2, spec, EncryptedFiles.plainAsEncryptedOutput(out), 7L, Map.of());
    try (ManifestWriter<DataFile> w = writer) {
      for (int i = 0; i < 20; i++) {
        w.add(dataFile(spec, i));
      }
    }
    byte[] file = out.toByteArray();
    InlineManifests.Content content = InlineManifests.content(file);
    byte[] regenerated = InlineManifests.regenerate(content, ManifestContent.DATA, SPEC, V1);

    List<String> written = paths(file, writer.toManifestFile(), spec);
    assertThat(written).hasSize(20);
    assertThat(paths(regenerated, writer.toManifestFile(), spec)).isEqualTo(written);
    // read as InlineSnapshot reads one, by its header's spec and schema
    assertThat(paths(regenerated, writer.toManifestFile(), null)).isEqualTo(written);
  }

  @Test
  void contentRoundTripsThroughAPoolEntry() throws IOException {
    PartitionSpec spec = SPEC.toUnbound().bind(V1);
    InMemoryOutputFile out = new InMemoryOutputFile("s3://bucket/t/metadata/m0.avro");
    ManifestWriter<DataFile> writer = ManifestFiles.write(
        2, spec, EncryptedFiles.plainAsEncryptedOutput(out), 7L, Map.of());
    try (ManifestWriter<DataFile> w = writer) {
      w.add(dataFile(spec, 0));
    }
    ManifestFile manifest = writer.toManifestFile();
    InlineManifests.Content content = InlineManifests.content(out.toByteArray());
    ManifestFile entry = new InlineManifests.WithContent(manifest, content);

    ManifestFile decoded = ProtoCodec.decodeManifestFileEntry(
        ProtoCodec.encodeManifestFileEntry(entry, ""), "");

    assertThat(InlineManifests.contentOf(decoded)).isEqualTo(content);
    assertThat(CatalogState.Builder.samePoolEntry(decoded, entry)).isTrue();
    // an entry without content states nothing of it
    assertThat(CatalogState.Builder.samePoolEntry(decoded, manifest)).isTrue();
    InlineManifests.Content other = new InlineManifests.Content(
        2, 1, InlineManifests.DEFLATE, new byte[] {1, 2, 3}, content.headerDigest());
    assertThat(CatalogState.Builder.samePoolEntry(
            decoded, new InlineManifests.WithContent(manifest, other)))
        .isFalse();
  }

  /**
   * Content no writer sends fails the read, naming it, as any value of a record no writer sends
   * does (ProtoCodec.UndefinedValueException): a writer inlines only a manifest Iceberg's writer
   * wrote and that regenerates byte for byte, so the format versions, codecs and bodies of
   * Iceberg's manifests are the only ones.
   */
  static Stream<Arguments> contentNoWriterSends() throws IOException {
    PartitionSpec spec = SPEC.toUnbound().bind(V1);
    byte[] body = InlineManifests.content(
        write(2, spec, "gzip", 3, ManifestContent.DATA)).body();
    byte[] otherSync = body.clone();
    otherSync[otherSync.length - 1] ^= 1;
    ByteArrayOutputStream emptyBlock = new ByteArrayOutputStream();
    emptyBlock.write(0); // no entries
    emptyBlock.write(0); // of no bytes
    emptyBlock.writeBytes(Arrays.copyOfRange(body, body.length - 16, body.length));
    byte[] dataEntry = dataEntry();
    return Stream.of(
        Arguments.of("no format version", dataEntry,
            digested().varint(2, 1).bytes(4, body)),
        Arguments.of("format version 0", dataEntry,
            digested().varint(1, 0).varint(2, 1).bytes(4, body)),
        Arguments.of("format version 4", dataEntry,
            digested().varint(1, 4).varint(2, 1).bytes(4, body)),
        Arguments.of("a delete manifest at format version 1", deleteEntry(),
            digested().varint(1, 1).varint(2, 1).bytes(4, body)),
        Arguments.of("a negative schema id", dataEntry,
            digested().varint(1, 2).varint(2, -1).bytes(4, body)),
        Arguments.of("deflate, named", dataEntry,
            digested().varint(1, 2).varint(2, 1).string(3, "deflate").bytes(4, body)),
        Arguments.of("a codec Iceberg does not write", dataEntry,
            digested().varint(1, 2).varint(2, 1).string(3, "bzip2").bytes(4, body)),
        Arguments.of("an empty codec", dataEntry,
            digested().varint(1, 2).varint(2, 1).string(3, "").bytes(4, body)),
        Arguments.of("no body", dataEntry,
            digested().varint(1, 2).varint(2, 1)),
        Arguments.of("no header digest", dataEntry,
            new Proto().varint(1, 2).varint(2, 1).bytes(4, body)),
        Arguments.of("an empty body", dataEntry,
            digested().varint(1, 2).varint(2, 1).bytes(4, new byte[0])),
        Arguments.of("a body cut short", dataEntry,
            digested().varint(1, 2).varint(2, 1)
                .bytes(4, Arrays.copyOf(body, body.length - 1))),
        Arguments.of("a body with bytes past its last block", dataEntry,
            digested().varint(1, 2).varint(2, 1)
                .bytes(4, Arrays.copyOf(body, body.length + 1))),
        Arguments.of("blocks of two sync markers", dataEntry,
            digested().varint(1, 2).varint(2, 1).bytes(4, concat(body, otherSync))),
        Arguments.of("a block of no entries", dataEntry,
            digested().varint(1, 2).varint(2, 1)
                .bytes(4, concat(body, emptyBlock.toByteArray()))),
        Arguments.of("an encrypted manifest's", encryptedEntry(),
            digested().varint(1, 2).varint(2, 1).bytes(4, body)));
  }

  /** An InlineManifest's fields with a header digest, which every writer sends. */
  private static Proto digested() {
    return new Proto().fixed32(5, 0);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("contentNoWriterSends")
  void contentNoWriterSendsFailsTheRead(String what, byte[] entry, Proto inline) {
    byte[] bytes = concat(entry, new Proto().bytes(21, inline.toByteArray()).toByteArray());
    assertThatThrownBy(() -> ProtoCodec.decodeManifestFileEntry(bytes, ""))
        .isInstanceOf(ProtoCodec.UndefinedValueException.class)
        .hasMessageContaining("inline manifest");
  }

  private static final String PREFIX = "s3://bucket/t/metadata/";
  private static final String NAMED = PREFIX + "0f9e8d7c-6b5a-4938-8271-605f4e3d2c1b-m3.avro";

  /**
   * An export (MD4) names a manifest a producer named under the table's prefix by its UUID and
   * number, and any other by its path, which resolve under the prefix where the record lands.
   */
  @Test
  void anExportRoundTripsItsNames() {
    String elsewhere = "s3://other/m.avro";
    InlineDeltaCodec.DecodedDelta decoded = InlineDeltaCodec.decodeDelta(InlineDeltaCodec.encodeDelta(
        List.of(new InlineDeltaCodec.ExportManifestsUpdate(List.of(NAMED, elsewhere), PREFIX)),
        1L));

    InlineDeltaCodec.ExportManifestsUpdate export =
        (InlineDeltaCodec.ExportManifestsUpdate) decoded.updates.get(0);
    assertThat(export.paths(PREFIX)).containsExactly(NAMED, elsewhere);
    assertThat(decoded.unresolvedNames(PREFIX)).isNull();
    assertThat(decoded.unresolvedNames("s3://bucket/u/metadata/")).isNotNull();
  }

  /** An export naming no manifest, one twice, or a name in no form a writer sends fails the read. */
  static Stream<Arguments> exportsNoWriterSends() {
    byte[] uuid = new byte[16];
    Proto named = new Proto().bytes(1, uuid).varint(2, 3);
    return Stream.of(
        Arguments.of("none", new Proto()),
        Arguments.of("one twice",
            new Proto().bytes(1, named.toByteArray()).bytes(1, named.toByteArray())),
        Arguments.of("a name of no form", new Proto().bytes(1, new byte[0])),
        Arguments.of("a name in both forms", new Proto().bytes(1,
            new Proto().bytes(1, uuid).varint(2, 3).string(3, "s3://b/m.avro").toByteArray())),
        Arguments.of("a uuid without a number",
            new Proto().bytes(1, new Proto().bytes(1, uuid).toByteArray())),
        Arguments.of("a number without a uuid",
            new Proto().bytes(1, new Proto().varint(2, 3).toByteArray())),
        Arguments.of("a uuid of 15 bytes",
            new Proto().bytes(1, new Proto().bytes(1, new byte[15]).varint(2, 3).toByteArray())));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("exportsNoWriterSends")
  void anExportNoWriterSendsFailsTheRead(String what, Proto export) {
    byte[] delta = new Proto()
        .varint(2, 1)
        .bytes(1, new Proto().bytes(20, export.toByteArray()).toByteArray())
        .toByteArray();
    assertThatThrownBy(() -> InlineDeltaCodec.decodeDelta(delta))
        .isInstanceOf(ProtoCodec.UndefinedValueException.class)
        .hasMessageContaining("export");
  }

  /**
   * An export drops the content of the pooled entries it names, which keep their entries as
   * files; it passes over a path the pool lacks or holds without content (another writer's export
   * landed first, or the manifest left the pool since).
   */
  @Test
  void anExportDropsPooledContentAndPassesOverTheRest() throws IOException {
    PartitionSpec spec = SPEC.toUnbound().bind(V1);
    InMemoryOutputFile out = new InMemoryOutputFile(NAMED);
    ManifestWriter<DataFile> writer = ManifestFiles.write(
        2, spec, EncryptedFiles.plainAsEncryptedOutput(out), 7L, Map.of());
    try (ManifestWriter<DataFile> w = writer) {
      w.add(dataFile(spec, 0));
    }
    ManifestFile manifest = writer.toManifestFile();
    ManifestFile entry = ProtoCodec.decodeManifestFileEntry(ProtoCodec.encodeManifestFileEntry(
        new InlineManifests.WithContent(manifest, InlineManifests.content(out.toByteArray())),
        ""), "");
    CatalogState.Builder builder = CatalogState.builder();
    builder.addManifestToPool(1, entry);

    builder.exportManifests(1, List.of(NAMED, PREFIX + "gone.avro"));
    ManifestFile exported = builder.build().manifestPool(1).get(NAMED);
    assertThat(InlineManifests.contentOf(exported)).isNull();
    assertThat(CatalogState.Builder.samePoolEntry(exported, entry)).isTrue();

    CatalogState.Builder again = builder.build().toBuilder();
    again.exportManifests(1, List.of(NAMED));
    assertThat(again.build().manifestPool(1).get(NAMED)).isSameAs(exported);
  }

  @Test
  void contentOfManyBlocksAndAnUnknownFieldDecodes() throws IOException {
    // uncompressed, 2,000 entries pass Avro's sync interval: several blocks, one sync marker
    PartitionSpec spec = SPEC.toUnbound().bind(V1);
    InlineManifests.Content content = InlineManifests.content(
        write(2, spec, "uncompressed", 2000, ManifestContent.DATA));
    byte[] body = content.body();
    byte[] sync = Arrays.copyOfRange(body, body.length - 16, body.length);
    int syncs = 0;
    for (int i = 0; i + 16 <= body.length; i++) {
      if (Arrays.equals(body, i, i + 16, sync, 0, 16)) {
        syncs += 1;
      }
    }
    assertThat(syncs).isGreaterThan(1);
    Proto inline = new Proto().varint(1, 2).varint(2, 1).string(3, "null").bytes(4, body)
        .fixed32(5, content.headerDigest())
        .varint(9, 7); // a field a later writer may add: skipped
    byte[] bytes = concat(dataEntry(), new Proto().bytes(21, inline.toByteArray()).toByteArray());

    assertThat(InlineManifests.contentOf(ProtoCodec.decodeManifestFileEntry(bytes, "")))
        .isEqualTo(content);
  }

  private static byte[] dataEntry() throws IOException {
    return ProtoCodec.encodeManifestFileEntry(
        new ProtoCodec.DecodedManifestFile("s3://bucket/t/metadata/m0.avro", 1000, 3, 0, 1, 1, 7L,
            1, 0, 0, 10, 0, 0, List.of(), null, null), "");
  }

  private static byte[] deleteEntry() throws IOException {
    return ProtoCodec.encodeManifestFileEntry(
        new ProtoCodec.DecodedManifestFile("s3://bucket/t/metadata/m1.avro", 1000, 3, 1, 1, 1, 7L,
            1, 0, 0, 10, 0, 0, List.of(), null, null), "");
  }

  private static byte[] encryptedEntry() throws IOException {
    return ProtoCodec.encodeManifestFileEntry(
        new ProtoCodec.DecodedManifestFile("s3://bucket/t/metadata/m2.avro", 1000, 3, 0, 1, 1, 7L,
            1, 0, 0, 10, 0, 0, List.of(), new byte[] {1, 2, 3}, null), "");
  }

  private static byte[] concat(byte[] a, byte[] b) {
    byte[] both = Arrays.copyOf(a, a.length + b.length);
    System.arraycopy(b, 0, both, a.length, b.length);
    return both;
  }

  /** Protobuf fields as bytes, written whatever they hold. */
  static final class Proto {
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();

    Proto varint(int field, long value) {
      raw(((long) field << 3));
      raw(value);
      return this;
    }

    Proto bytes(int field, byte[] value) {
      raw(((long) field << 3) | 2);
      raw(value.length);
      out.writeBytes(value);
      return this;
    }

    Proto string(int field, String value) {
      return bytes(field, value.getBytes(StandardCharsets.UTF_8));
    }

    Proto fixed32(int field, int value) {
      raw(((long) field << 3) | 5);
      for (int i = 0; i < 4; i++) {
        out.write((value >>> (8 * i)) & 0xFF);
      }
      return this;
    }

    byte[] toByteArray() {
      return out.toByteArray();
    }

    private void raw(long value) {
      long v = value;
      while ((v & ~0x7FL) != 0) {
        out.write((int) ((v & 0x7F) | 0x80));
        v >>>= 7;
      }
      out.write((int) v);
    }
  }

  private static byte[] write(
      int formatVersion, PartitionSpec spec, String codec, int files, ManifestContent kind)
      throws IOException {
    InMemoryOutputFile out = new InMemoryOutputFile("mem://t/metadata/m.avro");
    Map<String, String> props = Map.of(TableProperties.AVRO_COMPRESSION, codec);
    if (kind == ManifestContent.DELETES) {
      ManifestWriter<DeleteFile> writer = ManifestFiles.writeDeleteManifest(
          formatVersion, spec, EncryptedFiles.plainAsEncryptedOutput(out), 7L, props);
      try (ManifestWriter<DeleteFile> w = writer) {
        for (int i = 0; i < files; i++) {
          w.add(FileMetadata.deleteFileBuilder(spec)
              .ofPositionDeletes()
              .withPath("s3://bucket/t/data/d" + i + ".parquet")
              .withFormat(FileFormat.PARQUET)
              .withFileSizeInBytes(100 + i)
              .withRecordCount(1 + i)
              .withPartitionPath("ts_day=2026-11-30/category=c" + (i % 7))
              .build());
        }
      }
    } else {
      ManifestWriter<DataFile> writer = ManifestFiles.write(
          formatVersion, spec, EncryptedFiles.plainAsEncryptedOutput(out), 7L, props);
      try (ManifestWriter<DataFile> w = writer) {
        for (int i = 0; i < files; i++) {
          w.add(dataFile(spec, i));
        }
      }
    }
    return out.toByteArray();
  }

  private static DataFile dataFile(PartitionSpec spec, int i) {
    return DataFiles.builder(spec)
        .withPath("s3://bucket/t/data/f" + i + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(1000 + i)
        .withRecordCount(10 + i)
        .withPartitionPath("ts_day=2026-11-30/category=c" + (i % 7))
        .build();
  }

  private static List<String> paths(byte[] file, ManifestFile manifest, PartitionSpec spec)
      throws IOException {
    List<String> paths = Lists.newArrayList();
    try (var reader = ManifestFiles.read(
        manifest, new BytesIO(file), spec != null ? Map.of(spec.specId(), spec) : null)) {
      for (DataFile f : reader) {
        paths.add(f.location());
      }
    }
    return paths;
  }

  /** A FileIO that reads one file's bytes at any path. */
  private static final class BytesIO implements FileIO {
    private final byte[] bytes;

    BytesIO(byte[] bytes) {
      this.bytes = bytes;
    }

    @Override
    public InputFile newInputFile(String path) {
      return new InMemoryInputFile(path, bytes);
    }

    @Override
    public OutputFile newOutputFile(String path) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void deleteFile(String path) {
      throw new UnsupportedOperationException();
    }
  }

}
