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

import java.io.IOException;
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
        2, 1, InlineManifests.DEFLATE, new byte[] {1, 2, 3});
    assertThat(CatalogState.Builder.samePoolEntry(
            decoded, new InlineManifests.WithContent(manifest, other)))
        .isFalse();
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
