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
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.InlineDeltaSnapshots;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

/**
 * A snapshot block's summaries ({@link SummaryBlock}): any summaries, of any
 * keys in any order, decode as the parser reads each snapshot's JSON and encode again as the same
 * bytes (I11); each column takes its form of fewest bytes; the bytes of a small block are as the
 * format says; and a read refuses what no writer writes.
 */
public class TestSummaryBlock {
  private static final String[] TEXTS = {
      "spark", "flink", "", "007", "-0", "+1", "1e3", "9223372036854775808",
      "Apache Iceberg 1.10.0", "ünïcode", "a,b"};
  private static final String[] KEYS = {
      "added-data-files", "total-records", "iceberg-version", "engine-name", "spark.app.id",
      "flink.max-committed-checkpoint-id", "deleted-data-files", "x", "operation"};

  private static Snapshot snapshot(int i, String operation, Map<String, String> summary) {
    return InlineDeltaSnapshots.parsed(
        i + 1, 1_000L + i, i == 0 ? null : 999L + i, 1_700_000_000_000L + i, operation,
        summary, 0, "mem:///w/metadata/snap-" + (1_000L + i)
            + "-1-00000000-0000-0000-0000-000000000001.avro",
        null, null, null);
  }

  /** A random block: shapes from a few key lists in random orders, values of every kind. */
  private static List<Snapshot> randomBlock(Random random, int n) {
    int shapes = 1 + random.nextInt(4);
    List<List<String>> keyLists = new ArrayList<>();
    for (int s = 0; s < shapes; s++) {
      List<String> keys = new ArrayList<>();
      for (String key : KEYS) {
        if (random.nextInt(3) > 0 && !key.equals("operation")) {
          keys.add(random.nextInt(keys.size() + 1), key);
        }
      }
      keyLists.add(keys);
    }
    int distinct = 1 + random.nextInt(random.nextBoolean() ? 3 : n + 1);
    long total = random.nextInt(1000) - 500;
    List<Snapshot> snapshots = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      List<String> keys = keyLists.get(random.nextInt(shapes));
      Map<String, String> summary = new LinkedHashMap<>();
      total += random.nextInt(3) == 0 ? random.nextLong() >> random.nextInt(64) : random.nextInt(9);
      for (String key : keys) {
        String value;
        switch (random.nextInt(6)) {
          case 0:
            value = TEXTS[random.nextInt(TEXTS.length)];
            break;
          case 1:
            value = "v" + random.nextInt(distinct);
            break;
          case 2:
            value = String.valueOf(total);
            break;
          case 3:
            value = String.valueOf(random.nextInt(distinct));
            break;
          default:
            value = key.hashCode() % 2 == 0 ? String.valueOf(random.nextInt(4)) : "same";
        }
        summary.put(key, value);
      }
      // a snapshot without an operation has no summary (Iceberg's JSON writes none)
      if (random.nextInt(8) == 0) {
        snapshots.add(snapshot(i, null, random.nextBoolean() ? null : ImmutableMap.of()));
        continue;
      }
      String operation = random.nextBoolean() ? DataOperations.APPEND : DataOperations.DELETE;
      snapshots.add(snapshot(i, operation, ImmutableMap.copyOf(summary)));
    }
    return snapshots;
  }

  private static byte[] encode(List<Snapshot> snapshots) {
    return StructuralInlineMetadataCodec.encodeSnapshotsBlock(snapshots);
  }

  @Test
  public void anyBlockDecodesAsTheParserReadsItAndEncodesAsItWas() {
    Random random = new Random(20261209);
    for (int t = 0; t < 2_000; t++) {
      List<Snapshot> snapshots = randomBlock(random, 1 + random.nextInt(t % 10 == 0 ? 600 : 40));
      byte[] block = encode(snapshots);
      List<Snapshot> decoded = StructuralInlineMetadataCodec.decodeSnapshotsBlock(block);
      assertThat(decoded).hasSameSizeAs(snapshots);
      for (int i = 0; i < snapshots.size(); i++) {
        Snapshot want = SnapshotParser.fromJson(SnapshotParser.toJson(snapshots.get(i)));
        Snapshot got = decoded.get(i);
        assertThat(got.operation()).as("try %s snapshot %s", t, i).isEqualTo(want.operation());
        if (want.summary() == null) {
          assertThat(got.summary()).isNull();
        } else {
          assertThat(new ArrayList<>(got.summary().entrySet()))
              .as("try %s snapshot %s", t, i)
              .isEqualTo(new ArrayList<>(want.summary().entrySet()));
        }
        assertThat(SnapshotParser.toJson(got)).isEqualTo(SnapshotParser.toJson(want));
      }
      assertThat(encode(decoded)).as("try %s", t).isEqualTo(block);
    }
  }

  /** The forms a block's columns take. */
  @Test
  public void aSnapshotAloneIsWhatABlockOfItWouldBe() {
    Random random = new Random(20261210);
    for (int t = 0; t < 200; t++) {
      List<Snapshot> snapshots = randomBlock(random, 1 + random.nextInt(40));
      // as written, and as a replica holds them
      List<Snapshot> decoded = StructuralInlineMetadataCodec.decodeSnapshotsBlock(encode(snapshots));
      for (List<Snapshot> each : List.of(snapshots, decoded)) {
        for (Snapshot snapshot : each) {
          ByteArrayOutputStream one = new ByteArrayOutputStream();
          SummaryBlock.writeOne(one, snapshot);
          ByteArrayOutputStream block = new ByteArrayOutputStream();
          SummaryBlock.writeBlock(block, List.of(snapshot));
          assertThat(one.toByteArray()).as("try %s", t).isEqualTo(block.toByteArray());
        }
      }
    }
  }

  private static Map<String, Integer> forms(List<Snapshot> snapshots) {
    byte[] block = encode(snapshots);
    // the key table follows the paths: find it by the first key's name
    Map<String, Integer> forms = new LinkedHashMap<>();
    List<String> keys = new ArrayList<>();
    keys.add("operation");
    keys.addAll(snapshots.get(0).summary().keySet());
    for (String key : keys) {
      String name = (char) key.length() + key;
      int at = indexOf(block, name);
      forms.put(key, block[at + name.length()] & 0xFF);
    }
    return forms;
  }

  @Test
  public void eachColumnTakesItsFormOfFewestBytes() {
    List<Snapshot> snapshots = new ArrayList<>();
    String[] versions = {"Apache Iceberg 1.10.0", "Apache Iceberg 1.9.2", "Apache Iceberg 1.8.1"};
    long total = 0;
    for (int i = 0; i < 256; i++) {
      total += 1_000 + i * 7;
      Map<String, String> summary = new LinkedHashMap<>();
      summary.put("one-version", versions[0]);
      summary.put("three-versions", versions[i % 3]);
      summary.put("app-per-commit", "application_1733700000000_" + i);
      summary.put("constant", "1");
      summary.put("total", String.valueOf(total));
      summary.put("random", String.valueOf((i * 2_654_435_761L) % 1_000_003));
      snapshots.add(snapshot(i, DataOperations.APPEND, summary));
    }
    assertThat(forms(snapshots)).containsExactly(
        Map.entry("operation", SummaryBlock.TEXT_DICT),
        Map.entry("one-version", SummaryBlock.TEXT_DICT),
        Map.entry("three-versions", SummaryBlock.TEXT_DICT),
        Map.entry("app-per-commit", SummaryBlock.TEXT_RAW),
        Map.entry("constant", SummaryBlock.INT_DICT),
        Map.entry("total", SummaryBlock.INT_DELTA),
        Map.entry("random", SummaryBlock.INT_RAW));
  }

  /** The parts of {@link #small}'s summaries as the format says they are written, in hex. */
  private static Map<String, String> smallParts() {
    Map<String, String> parts = new LinkedHashMap<>();
    parts.put("keys", "03");
    parts.put("key operation", "09" + "6f7065726174696f6e" + "05"); // a text dictionary
    parts.put("key v", "01" + "76" + "05"); // a text dictionary
    parts.put("key n", "01" + "6e" + "00"); // raw integers (3 bytes; deltas tie, a dictionary 4)
    parts.put("shapes", "02");
    parts.put("shape 0", "03" + "00" + "01" + "02"); // operation, v, n
    parts.put("shape 1", "02" + "00" + "02"); // operation, n
    parts.put("snapshots' shapes", "02"); // a bit each: 0, 1, 0
    parts.put("operation", "02" + "06617070656e64" + "0664656c657465" + "02"); // append, delete
    parts.put("v", "01" + "0178"); // x alone: no index bits
    parts.put("n", "0a" + "06" + "0a"); // 5, 3, 5
    return parts;
  }

  /** Two shapes: an append with a version and a count, a delete with the count alone. */
  private static List<Snapshot> small() {
    return List.of(
        snapshot(0, DataOperations.APPEND, ImmutableMap.of("v", "x", "n", "5")),
        snapshot(1, DataOperations.DELETE, ImmutableMap.of("n", "3")),
        snapshot(2, DataOperations.APPEND, ImmutableMap.of("v", "x", "n", "5")));
  }

  @Test
  public void aBlockIsTheBytesTheFormatSays() {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    SummaryBlock.write(out, small());
    assertThat(HexFormat.of().formatHex(out.toByteArray()))
        .isEqualTo(String.join("", smallParts().values()));
    assertThat(read(String.join("", smallParts().values()), 3)).isNotNull();
  }

  @Test
  public void aBlockOfOneShapeNamesNone() {
    List<Snapshot> snapshots = List.of(
        snapshot(0, DataOperations.APPEND, ImmutableMap.of("v", "x", "n", "5")),
        snapshot(1, DataOperations.APPEND, ImmutableMap.of("v", "x", "n", "3")));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    SummaryBlock.write(out, snapshots);
    assertThat(HexFormat.of().formatHex(out.toByteArray())).isEqualTo(
        "03" + "096f7065726174696f6e05" + "017605" + "016e00"
            + "01" // one shape, every key in order: no shape, no snapshot's shape
            + "01" + "06617070656e64" // append alone: no index bits
            + "01" + "0178" // x alone
            + "0a" + "06"); // 5, 3: raw (deltas tie, a dictionary is 4 bytes)
  }

  @Test
  public void aReadRefusesWhatNoWriterWrites() {
    Map<String, Map<String, String>> bad = new LinkedHashMap<>();
    bad.put("a form no writer writes", Map.of("key n", "01" + "6e" + "03"));
    bad.put("a key twice", Map.of("key v", "01" + "6e" + "05"));
    bad.put("a key out of its order", Map.of("shape 0", "03" + "00" + "02" + "01"));
    bad.put("a key twice in a shape", Map.of("shape 0", "03" + "00" + "01" + "01"));
    bad.put("a key index past the keys", Map.of("shape 1", "02" + "00" + "03"));
    bad.put("a shape twice", Map.of("shape 1", "03" + "00" + "01" + "02"));
    // three shapes, of two bits: 0, 1, 3
    bad.put("a snapshot's shape past the shapes",
        Map.of("shapes", "03", "shape 1", "02" + "00" + "02" + "01" + "00",
            "snapshots' shapes", "34"));
    bad.put("shapes out of their order", Map.of("snapshots' shapes", "05"));
    bad.put("a shape unused", Map.of("snapshots' shapes", "00"));
    bad.put("unused bits set", Map.of("snapshots' shapes", "0a"));
    bad.put("a dictionary value twice",
        Map.of("operation", "02" + "06617070656e64" + "06617070656e64" + "02"));
    bad.put("a dictionary larger than its column",
        Map.of("v", "03" + "0178" + "0179" + "017a" + "00"));
    bad.put("a dictionary value unused",
        Map.of("operation", "02" + "06617070656e64" + "0664656c657465" + "00"));
    for (Map.Entry<String, Map<String, String>> entry : bad.entrySet()) {
      Map<String, String> parts = smallParts();
      parts.putAll(entry.getValue());
      String hex = String.join("", parts.values());
      assertThatThrownBy(() -> read(hex, 3))
          .as(entry.getKey())
          .isInstanceOf(IllegalStateException.class)
          .hasMessageStartingWith("structural snapshot block: summaries:");
    }
  }

  @Test
  public void aReadRefusesAColumnInAFormNoWriterChooses() {
    Map<String, Map<String, String>> bad = new LinkedHashMap<>();
    // append, delete, append: raw is 21 bytes, the dictionary 16
    bad.put("text raw where a dictionary is fewer bytes", Map.of(
        "key operation", "09" + "6f7065726174696f6e" + "01",
        "operation", "06617070656e64" + "0664656c657465" + "06617070656e64"));
    // x, x: raw is 4 bytes, the dictionary 3
    bad.put("text raw for one value twice", Map.of("key v", "01" + "76" + "01", "v", "0178" + "0178"));
    // 5, 3, 5: raw and deltas (10, 3, 4) are 3 bytes each, the dictionary 4
    bad.put("deltas that tie raw", Map.of("key n", "01" + "6e" + "02", "n", "0a" + "03" + "04"));
    bad.put("a dictionary where raw is fewer bytes",
        Map.of("key n", "01" + "6e" + "04", "n", "02" + "0a" + "06" + "02"));
    bad.put("integers as text", Map.of("key n", "01" + "6e" + "01", "n", "0135" + "0133" + "0135"));
    for (Map.Entry<String, Map<String, String>> entry : bad.entrySet()) {
      Map<String, String> parts = smallParts();
      parts.putAll(entry.getValue());
      String hex = String.join("", parts.values());
      assertThatThrownBy(() -> read(hex, 3))
          .as(entry.getKey())
          .isInstanceOf(ProtoCodec.UndefinedValueException.class)
          .hasMessageStartingWith("structural snapshot block: summaries:");
    }
    // the operation after another key: v, operation, n, in each shape and in one alone
    String afterV = "03" + "0176" + "05" + "096f7065726174696f6e" + "05" + "016e00"
        + "02" + "03" + "00" + "01" + "02" + "02" + "01" + "02" + "02"
        + "01" + "0178" + "02" + "06617070656e64" + "0664656c657465" + "02" + "0a" + "06" + "0a";
    String alone = "02" + "0176" + "01" + "096f7065726174696f6e" + "01" + "01"
        + "0178" + "06617070656e64";
    assertThatThrownBy(() -> read(afterV, 3))
        .isInstanceOf(ProtoCodec.UndefinedValueException.class)
        .hasMessageContaining("operation after");
    assertThatThrownBy(() -> read(alone, 1))
        .isInstanceOf(ProtoCodec.UndefinedValueException.class)
        .hasMessageContaining("operation after");
  }

  private static SummaryBlock read(String hex, int n) {
    StructuralInlineMetadataCodec.Cursor cursor =
        new StructuralInlineMetadataCodec.Cursor(HexFormat.of().parseHex(hex));
    SummaryBlock block = SummaryBlock.read(cursor, n);
    if (cursor.remaining() != 0) {
      throw new AssertionError("bytes left: " + cursor.remaining());
    }
    return block;
  }

  @Test
  public void aBlocksSummariesShareTheirShapesColumns() {
    List<Snapshot> snapshots = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      snapshots.add(snapshot(i, i % 3 == 2 ? DataOperations.DELETE : DataOperations.APPEND,
          i % 3 == 2 ? ImmutableMap.of("n", "3") : ImmutableMap.of("v", "x" + (i % 2), "n", "5")));
    }
    List<Snapshot> decoded = StructuralInlineMetadataCodec.decodeSnapshotsBlock(encode(snapshots));
    assertThat(decoded).allMatch(s -> s.summary() instanceof SummaryMap);
    // the dictionary's values are one string each
    assertThat(decoded.get(3).summary().get("v")).isSameAs(decoded.get(1).summary().get("v"));
    assertThat(decoded.get(4).operation()).isSameAs(decoded.get(0).operation());
    assertThat(((SummaryMap) decoded.get(4).summary()).keys())
        .isSameAs(((SummaryMap) decoded.get(0).summary()).keys());
    assertThat(((SummaryMap) decoded.get(5).summary()).keys())
        .isSameAs(((SummaryMap) decoded.get(2).summary()).keys());
  }

  private static int indexOf(byte[] bytes, String part) {
    byte[] want = part.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1);
    outer:
    for (int i = 0; i + want.length <= bytes.length; i++) {
      for (int j = 0; j < want.length; j++) {
        if (bytes[i + j] != want[j]) {
          continue outer;
        }
      }
      return i;
    }
    throw new AssertionError("not found: " + part);
  }
}
