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

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.BucketUtil;
import org.junit.jupiter.api.Test;

/**
 * How the conflict encodings bucket refs and partitions: by Iceberg's own bucket hash, with the
 * hash and the bucket counts named by the catalog's first record ({@code SetConflictEncoding}) and
 * kept in its checkpoints, so a reader takes them from the log, not from its code.
 */
class TestConflictBuckets {
  private static final String WAREHOUSE = "mem:///wh";

  private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

  private LogCatalog catalog(Map<String, String> properties) {
    return LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "buckets", properties);
  }

  /** The table spec's vector (Appendix B): the hash of the string "iceberg". */
  @Test
  void theHashIsTheSpecs() {
    assertThat(BucketUtil.hash("iceberg")).isEqualTo(1210000089);
    assertThat(BucketHash.MURMUR3_X86_32.bucket("iceberg", 4096))
        .isEqualTo(1210000089 % 4096);
  }

  /** A ref's bucket is Iceberg's bucket transform of its name as a string, at any count. */
  @Test
  void aRefsBucketIsIcebergsBucketOfItsName() {
    List<String> names = Arrays.asList(
        "main", "audit", "b", "wap-1f3e", "", "branch with spaces", "ünïcødé", "😀 emoji",
        "x".repeat(300));
    for (int buckets : new int[] {1, 7, 16, 64, 4096}) {
      Transform<CharSequence, Integer> bucket = Transforms.bucket(buckets);
      for (String name : names) {
        assertThat(BucketHash.MURMUR3_X86_32.bucket(name, buckets))
            .as("%s in %d buckets", name, buckets)
            .isEqualTo(bucket.bind(Types.StringType.get()).apply(name));
      }
    }
    ConcernStamps.Layout layout =
        layout(ConflictEncodings.byName(ConcernVectorEncoding.NAME));
    assertThat(layout.bucket("main"))
        .isEqualTo(Transforms.<CharSequence>bucket(16).bind(Types.StringType.get()).apply("main"));
  }

  /** NONE hashes nothing, and numbers outside catalog.proto's enum are unknown. */
  @Test
  void hashesAreNumberedAsCatalogProtoNumbersThem() {
    assertThat(BucketHash.of(0)).isEqualTo(BucketHash.NONE);
    assertThat(BucketHash.of(1)).isEqualTo(BucketHash.MURMUR3_X86_32);
    assertThatThrownBy(() -> BucketHash.of(2)).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> BucketHash.NONE.bucket("main", 16))
        .isInstanceOf(IllegalStateException.class);
  }

  /**
   * The writer that creates a catalog names the hash and its encoding's bucket counts, from its
   * properties, in the first record (0 and none for what the encoding does not bucket); a
   * checkpoint keeps them, a catalog that opens the log later uses the log's whatever it is
   * configured with, and the state's layout has the counts.
   */
  @Test
  void theFirstRecordNamesTheBuckets() {
    Map<String, String> properties = new HashMap<>();
    properties.put(LogCatalogProperties.CONFLICT_ENCODING, PartitionVectorEncoding.NAME);
    properties.put(LogCatalogProperties.CONFLICT_REF_BUCKETS, "8");
    properties.put(LogCatalogProperties.CONFLICT_PARTITION_BUCKETS, "32");
    LogCatalog first = catalog(properties);
    CatalogState state = first.log().read().state();
    ConflictEncodings.Config named = new ConflictEncodings.Config(
        PartitionVectorEncoding.NAME, BucketHash.MURMUR3_X86_32, 8, 32);
    assertThat(state.conflictEncodingConfig()).isEqualTo(named);
    assertThat(layout(state.conflictEncoding()).size())
        .isEqualTo(6 + 3 * 8 + 3 * 32);

    LogCatalog second = catalog(Map.of(
        LogCatalogProperties.CONFLICT_ENCODING, ConcernVectorEncoding.NAME,
        LogCatalogProperties.CONFLICT_REF_BUCKETS, "64"));
    assertThat(second.log().read().state().conflictEncodingConfig()).isEqualTo(named);
    first.createNamespace(Namespace.of("ns"));

    byte[] checkpoint = CatalogStateMachine.INSTANCE.encodeCheckpoint(state);
    CatalogState decoded = CatalogStateMachine.INSTANCE.decodeCheckpoint(checkpoint).build();
    assertThat(decoded.conflictEncodingConfig()).isEqualTo(named);
  }

  /** What an encoding does not bucket, its configuration says nothing of. */
  @Test
  void anEncodingNamesOnlyWhatItBuckets() {
    Map<String, String> properties = Map.of(
        LogCatalogProperties.CONFLICT_REF_BUCKETS, "8",
        LogCatalogProperties.CONFLICT_PARTITION_BUCKETS, "32");
    assertThat(config(LamportEncoding.NAME, properties))
        .isEqualTo(new ConflictEncodings.Config(LamportEncoding.NAME, BucketHash.NONE, 0, 0));
    assertThat(config(LamportMinusPropertiesEncoding.NAME, properties)).isEqualTo(
        new ConflictEncodings.Config(
            LamportMinusPropertiesEncoding.NAME, BucketHash.NONE, 0, 0));
    assertThat(config(ManifestWindowEncoding.NAME, properties)).isEqualTo(
        new ConflictEncodings.Config(
            ManifestWindowEncoding.NAME, BucketHash.MURMUR3_X86_32, 8, 0));
    assertThat(config(BlindAppendEncoding.NAME, Map.of())).isEqualTo(
        new ConflictEncodings.Config(BlindAppendEncoding.NAME, BucketHash.MURMUR3_X86_32,
            LogCatalogProperties.DEFAULT_CONFLICT_REF_BUCKETS,
            LogCatalogProperties.DEFAULT_CONFLICT_PARTITION_BUCKETS));
    assertThat(LogCatalogProperties.conflictEncoding(null))
        .isEqualTo(ConflictEncodings.defaults(LogCatalogProperties.DEFAULT_CONFLICT_ENCODING));
  }

  /** A catalog is not created with buckets its encoding cannot take. */
  @Test
  void propertiesNameValidBuckets() {
    for (Map<String, String> bad : List.of(
        Map.of(LogCatalogProperties.CONFLICT_REF_BUCKETS, "0"),
        Map.of(LogCatalogProperties.CONFLICT_REF_BUCKETS, "4097"),
        Map.of(LogCatalogProperties.CONFLICT_PARTITION_BUCKETS, "-1",
            LogCatalogProperties.CONFLICT_ENCODING, BlindAppendEncoding.NAME),
        Map.of(LogCatalogProperties.CONFLICT_BUCKET_HASH, "none"),
        Map.of(LogCatalogProperties.CONFLICT_BUCKET_HASH, "crc32"))) {
      assertThatThrownBy(() -> LogCatalogProperties.conflictEncoding(bad))
          .as("%s", bad)
          .isInstanceOf(IllegalArgumentException.class);
    }
    assertThat(LogCatalogProperties.conflictEncoding(
            Map.of(LogCatalogProperties.CONFLICT_BUCKET_HASH, "MURMUR3_X86_32",
                LogCatalogProperties.CONFLICT_REF_BUCKETS, "4096")).refBuckets())
        .isEqualTo(4096);
  }

  /**
   * SetConflictEncoding applies only to a configuration of its encoding: what it buckets in 1 to
   * 4,096 buckets by a hash, nothing else bucketed, no hash for an encoding that buckets nothing.
   */
  @Test
  void aMalformedChoiceDoesNotApply() {
    BucketHash murmur = BucketHash.MURMUR3_X86_32;
    for (ConflictEncodings.Config bad : List.of(
        new ConflictEncodings.Config(ConcernVectorEncoding.NAME, murmur, 0, 0),
        new ConflictEncodings.Config(ConcernVectorEncoding.NAME, BucketHash.NONE, 16, 0),
        new ConflictEncodings.Config(ConcernVectorEncoding.NAME, murmur, 4097, 0),
        new ConflictEncodings.Config(ConcernVectorEncoding.NAME, murmur, 16, 64),
        new ConflictEncodings.Config(BlindAppendEncoding.NAME, murmur, 16, 0),
        new ConflictEncodings.Config(PartitionVectorEncoding.NAME, murmur, 16, 4097),
        new ConflictEncodings.Config(LamportEncoding.NAME, murmur, 0, 0),
        new ConflictEncodings.Config(
            LamportMinusPropertiesEncoding.NAME, BucketHash.NONE, 16, 0))) {
      ProtoCodec.SetConflictEncodingAction action = new ProtoCodec.SetConflictEncodingAction(bad);
      assertThat(action.verify(CatalogState.builder())).as("%s", bad).isFalse();
      assertThat(action.explain(CatalogState.builder())).as("%s", bad)
          .isEqualTo("encoding: malformed");
      assertThatThrownBy(() -> ConflictEncodings.of(bad))
          .isInstanceOf(IllegalArgumentException.class);
    }
    ConflictEncodings.Config good =
        new ConflictEncodings.Config(PartitionVectorEncoding.NAME, murmur, 1, 4096);
    assertThat(new ProtoCodec.SetConflictEncodingAction(good).verify(CatalogState.builder()))
        .isTrue();
    assertThat(layout(ConflictEncodings.of(good)).size())
        .isEqualTo(6 + 3 + 3 * 4096);
    assertThat(ConflictEncodings.of(good)).isSameAs(ConflictEncodings.of(good));
  }

  /** A hash or an encoding this build does not know fails the read: its replay could differ. */
  @Test
  void anUnknownHashOrNameFailsTheRead() {
    ConflictEncodings.Config config = ConflictEncodings.defaults(ManifestWindowEncoding.NAME);
    byte[] record = ProtoCodec.encodeIntention(new ProtoCodec.CatalogIntention(
        List.of(new ProtoCodec.SetConflictEncodingAction(config))));
    assertThat(((ProtoCodec.SetConflictEncodingAction)
            ProtoCodec.decodeIntention(record).actions().get(0)).config)
        .isEqualTo(config);
    byte[] unknownHash = replaceOnce(record, new byte[] {0x10, 0x01}, new byte[] {0x10, 0x02});
    assertThatThrownBy(() -> ProtoCodec.decodeIntention(unknownHash))
        .hasStackTraceContaining("Unknown bucket hash: 2");

    ProtoCodec.SetConflictEncodingAction unknown = new ProtoCodec.SetConflictEncodingAction(
        new ConflictEncodings.Config("no-such-encoding", BucketHash.NONE, 0, 0));
    assertThatThrownBy(() -> unknown.verify(CatalogState.builder()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no-such-encoding");
  }

  /** {@code bytes} with its one occurrence of {@code from} replaced by {@code to}. */
  private static byte[] replaceOnce(byte[] bytes, byte[] from, byte[] to) {
    int at = -1;
    for (int i = 0; i + from.length <= bytes.length; i++) {
      if (Arrays.equals(Arrays.copyOfRange(bytes, i, i + from.length), from)) {
        assertThat(at).as("one occurrence").isEqualTo(-1);
        at = i;
      }
    }
    assertThat(at).as("an occurrence").isNotNegative();
    byte[] out = bytes.clone();
    System.arraycopy(to, 0, out, at, to.length);
    return out;
  }

  private static ConcernStamps.Layout layout(ConflictEncoding<?> encoding) {
    return ((ConcernEncoding) encoding).layout();
  }

  private static ConflictEncodings.Config config(String encoding, Map<String, String> properties) {
    Map<String, String> with = new HashMap<>(properties);
    with.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
    return LogCatalogProperties.conflictEncoding(with);
  }
}
