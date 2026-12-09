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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.InlineDeltaSnapshots;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

/**
 * Snapshot summaries as a replica keeps them ({@link SummaryMap}): a snapshot decoded from a block
 * with uniform keys holds a row of the block's columns, and one a record adds (or one of a block
 * whose keys differ) a summary of its own. Either reads as the ImmutableMap of its entries (the
 * parser's of the snapshot's JSON) in every way a Map is read, refuses every change, serializes as
 * that ImmutableMap, and encodes back to the block it was decoded from (I11).
 */
public class TestSummaryMap {
  private static final String VERSION =
      "Apache Iceberg 1.12.0-atomicio-SNAPSHOT (commit 992b999415ef1849d4ec7c3ef1e2edd81af6e17d)";

  /** Appends whose summaries have the same keys in the same order, as a writer's do. */
  private static List<Snapshot> appends(int count) {
    List<Snapshot> snapshots = new ArrayList<>();
    long total = 0;
    for (int i = 0; i < count; i++) {
      total += 1_000 + i;
      Map<String, String> summary = new LinkedHashMap<>();
      summary.put("added-data-files", "1");
      summary.put("added-records", String.valueOf(1_000 + i));
      summary.put("total-records", String.valueOf(total));
      summary.put("changed-partition-count", "1");
      summary.put("iceberg-version", VERSION);
      summary.put("total-position-deletes", "0");
      summary.put("engine-name", i % 3 == 0 ? "spark" : "flink");
      summary.put("total-files-size", String.valueOf(-5L * i)); // negative integers too
      snapshots.add(snapshot(i, DataOperations.APPEND, summary));
    }
    return snapshots;
  }

  private static Snapshot snapshot(int i, String operation, Map<String, String> summary) {
    return InlineDeltaSnapshots.parsed(
        i + 1, 1_000L + i, i == 0 ? null : 999L + i, 1_700_000_000_000L + i, operation,
        summary == null ? null : ImmutableMap.copyOf(summary), 0,
        "mem:///w/metadata/snap-" + (1_000L + i) + "-1-00000000-0000-0000-0000-000000000001.avro",
        null, null, null);
  }

  /** The snapshots the parser makes of each one's JSON: the reference a decode must equal. */
  private static List<Snapshot> parsed(List<Snapshot> snapshots) {
    List<Snapshot> out = new ArrayList<>();
    for (Snapshot snapshot : snapshots) {
      out.add(SnapshotParser.fromJson(SnapshotParser.toJson(snapshot)));
    }
    return out;
  }

  private static List<Snapshot> roundTrip(List<Snapshot> snapshots) {
    return StructuralInlineMetadataCodec.decodeSnapshotsBlock(
        StructuralInlineMetadataCodec.encodeSnapshotsBlock(snapshots));
  }

  @Test
  public void aDecodedSummaryReadsAsTheParsersMap() {
    List<Snapshot> snapshots = appends(7);
    List<Snapshot> expected = parsed(snapshots);
    List<Snapshot> decoded = roundTrip(snapshots);
    for (int i = 0; i < snapshots.size(); i++) {
      Map<String, String> want = expected.get(i).summary();
      Map<String, String> got = decoded.get(i).summary();
      assertThat(got).isInstanceOf(SummaryMap.class);
      assertThat(decoded.get(i).operation()).isEqualTo(DataOperations.APPEND);
      assertThat(got).isEqualTo(want);
      assertThat(want).isEqualTo(got);
      assertThat(got.hashCode()).isEqualTo(want.hashCode());
      assertThat(got.toString()).isEqualTo(want.toString());
      assertThat(new ArrayList<>(got.keySet())).isEqualTo(new ArrayList<>(want.keySet()));
      assertThat(new ArrayList<>(got.values())).isEqualTo(new ArrayList<>(want.values()));
      assertThat(new ArrayList<>(got.entrySet())).isEqualTo(new ArrayList<>(want.entrySet()));
      assertThat(got.size()).isEqualTo(want.size());
      assertThat(got.isEmpty()).isFalse();
      for (String key : want.keySet()) {
        assertThat(got.get(key)).isEqualTo(want.get(key));
        assertThat(got.containsKey(key)).isTrue();
        assertThat(got.keySet()).contains(key);
        assertThat(got.containsValue(want.get(key))).isTrue();
      }
      assertThat(got.get("operation")).isNull();
      assertThat(got.get("absent")).isNull();
      assertThat(got.get(null)).isNull();
      assertThat(got.get(7)).isNull();
      assertThat(got.containsKey("operation")).isFalse();
      assertThat(got.getOrDefault("absent", "x")).isEqualTo("x");
      assertThat(SnapshotParser.toJson(decoded.get(i)))
          .isEqualTo(SnapshotParser.toJson(expected.get(i)));
    }
    // other snapshots' summaries of the block differ from it, both ways
    assertThat(decoded.get(1).summary()).isNotEqualTo(decoded.get(2).summary());
    assertThat(decoded.get(1).summary()).isNotEqualTo(expected.get(2).summary());
    assertThat(expected.get(1).summary()).isNotEqualTo(decoded.get(2).summary());
  }

  @Test
  public void aBlocksSummariesShareItsColumnsAndRepeats() {
    List<Snapshot> decoded = roundTrip(appends(5));
    // a string column's repeats are one string
    for (int i = 1; i < decoded.size(); i++) {
      assertThat(decoded.get(i).summary().get("iceberg-version"))
          .isSameAs(decoded.get(0).summary().get("iceberg-version"));
    }
    assertThat(decoded.get(2).summary().get("engine-name"))
        .isSameAs(decoded.get(1).summary().get("engine-name"));
    assertThat(decoded.get(1).operation()).isSameAs(decoded.get(0).operation());
    // the keys are shared by every summary with the same keys, in any block
    List<Snapshot> again = roundTrip(appends(3));
    assertThat(((SummaryMap) again.get(0).summary()).keys())
        .isSameAs(((SummaryMap) decoded.get(0).summary()).keys());
    assertThat(again.get(0).summary().keySet())
        .isSameAs(decoded.get(4).summary().keySet());
  }

  @Test
  public void aDecodedSummaryRefusesEveryChange() {
    Map<String, String> summary = roundTrip(appends(2)).get(1).summary();
    Map<String, String> before = ImmutableMap.copyOf(summary);
    List<Runnable> changes = List.of(
        () -> summary.put("k", "v"),
        () -> summary.put("added-records", "1"),
        () -> summary.remove("added-records"),
        () -> summary.remove("added-records", summary.get("added-records")),
        () -> summary.putAll(Map.of("k", "v")),
        () -> summary.clear(),
        () -> summary.putIfAbsent("k", "v"),
        () -> summary.replace("added-records", "1"),
        () -> summary.replace("added-records", summary.get("added-records"), "1"),
        () -> summary.replaceAll((k, v) -> v + "x"),
        () -> summary.compute("k", (k, v) -> "v"),
        () -> summary.computeIfAbsent("k", k -> "v"),
        () -> summary.computeIfPresent("added-records", (k, v) -> "v"),
        () -> summary.merge("added-records", "1", (a, b) -> a + b),
        () -> summary.keySet().remove("added-records"),
        () -> summary.keySet().clear(),
        () -> summary.keySet().removeAll(List.of("added-records")),
        () -> summary.values().clear(),
        () -> summary.entrySet().clear(),
        () -> summary.entrySet().iterator().next().setValue("x"),
        () -> {
          var it = summary.entrySet().iterator();
          it.next();
          it.remove();
        },
        () -> {
          var it = summary.keySet().iterator();
          it.next();
          it.remove();
        });
    for (Runnable change : changes) {
      assertThatThrownBy(change::run).isInstanceOf(UnsupportedOperationException.class);
    }
    assertThat(summary).isEqualTo(before);
  }

  @Test
  public void aDecodedSummarySerializesAsAnImmutableMap() throws Exception {
    Snapshot snapshot = roundTrip(appends(3)).get(2);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(snapshot);
    }
    Snapshot copy;
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      copy = (Snapshot) in.readObject();
    }
    assertThat(copy.summary()).isInstanceOf(ImmutableMap.class).isEqualTo(snapshot.summary());
    assertThat(new ArrayList<>(copy.summary().entrySet()))
        .isEqualTo(new ArrayList<>(snapshot.summary().entrySet()));
    assertThat(copy.operation()).isEqualTo(snapshot.operation());
  }

  @Test
  public void aDecodedBlockEncodesAsItWasDecoded() {
    List<Snapshot> snapshots = appends(9);
    byte[] block = StructuralInlineMetadataCodec.encodeSnapshotsBlock(snapshots);
    List<Snapshot> decoded = StructuralInlineMetadataCodec.decodeSnapshotsBlock(block);
    assertThat(StructuralInlineMetadataCodec.encodeSnapshotsBlock(decoded)).isEqualTo(block);
    // and a block of some snapshots decoded and some not, in one list
    List<Snapshot> mixed = new ArrayList<>(decoded.subList(0, 4));
    mixed.addAll(snapshots.subList(4, 9));
    assertThat(StructuralInlineMetadataCodec.encodeSnapshotsBlock(mixed)).isEqualTo(block);
  }

  @Test
  public void summariesWithoutOtherEntriesDecodeAsTheParserReadsThem() {
    // an operation alone: an empty summary; neither: no summary or operation, as the parser reads
    // an empty object
    List<Snapshot> operationOnly = List.of(
        snapshot(0, DataOperations.APPEND, Map.of()), snapshot(1, DataOperations.DELETE, Map.of()));
    List<Snapshot> neither = List.of(snapshot(0, null, null), snapshot(1, null, null));
    for (List<Snapshot> snapshots : List.of(operationOnly, neither)) {
      List<Snapshot> expected = parsed(snapshots);
      List<Snapshot> decoded = roundTrip(snapshots);
      for (int i = 0; i < snapshots.size(); i++) {
        assertThat(decoded.get(i).operation()).isEqualTo(expected.get(i).operation());
        assertThat(decoded.get(i).summary()).isEqualTo(expected.get(i).summary());
        assertThat(SnapshotParser.toJson(decoded.get(i)))
            .isEqualTo(SnapshotParser.toJson(expected.get(i)));
      }
      assertThat(StructuralInlineMetadataCodec.encodeSnapshotsBlock(decoded))
          .isEqualTo(StructuralInlineMetadataCodec.encodeSnapshotsBlock(snapshots));
    }
  }

  @Test
  public void summariesWithKeysThatDifferAreSummariesOfTheirOwn() {
    List<Snapshot> snapshots = new ArrayList<>(appends(3));
    snapshots.add(snapshot(3, DataOperations.OVERWRITE, Map.of("deleted-data-files", "2")));
    List<Snapshot> expected = parsed(snapshots);
    List<Snapshot> decoded = roundTrip(snapshots);
    for (int i = 0; i < snapshots.size(); i++) {
      assertThat(decoded.get(i).summary()).isInstanceOf(SummaryMap.class);
      assertThat(new ArrayList<>(decoded.get(i).summary().entrySet()))
          .isEqualTo(new ArrayList<>(expected.get(i).summary().entrySet()));
    }
    assertThat(((SummaryMap) decoded.get(2).summary()).keys())
        .isSameAs(((SummaryMap) decoded.get(0).summary()).keys())
        .isSameAs(((SummaryMap) roundTrip(appends(2)).get(1).summary()).keys());
    assertThat(StructuralInlineMetadataCodec.encodeSnapshotsBlock(decoded))
        .isEqualTo(StructuralInlineMetadataCodec.encodeSnapshotsBlock(snapshots));
  }

  @Test
  public void aBlockWhoseKeyTableRepeatsAKeyDecodesAsBefore() {
    // No writer writes a key twice; a block that does decodes as it always has: the key in its
    // first place, with its last value
    Map<String, String> summary = new LinkedHashMap<>();
    summary.put("a", "1");
    summary.put("b", "x");
    summary.put("c", "3");
    List<Snapshot> snapshots = List.of(snapshot(0, DataOperations.APPEND, summary));
    byte[] block = StructuralInlineMetadataCodec.encodeSnapshotsBlock(snapshots);
    // the key table's "c" (length 1, then the key, then its type) renamed "a"
    byte[] key = {1, 'c', 0};
    int at = indexOf(block, key);
    assertThat(at).isPositive();
    assertThat(indexOf(block, new byte[] {1, 'a', 0})).isLessThan(at);
    block[at + 1] = 'a';
    Snapshot decoded = StructuralInlineMetadataCodec.decodeSnapshotsBlock(block).get(0);
    assertThat(new ArrayList<>(decoded.summary().entrySet()))
        .containsExactly(Map.entry("a", "3"), Map.entry("b", "x"));
  }

  /** A summary as a writer's map has it: the operation, counts and other entries, in order. */
  private static Map<String, String> written() {
    Map<String, String> summary = new LinkedHashMap<>();
    summary.put("added-data-files", "3");
    summary.put("operation", DataOperations.OVERWRITE);
    summary.put("total-records", "9223372036854775807");
    summary.put("deleted-records", "-9223372036854775808");
    summary.put("iceberg-version", VERSION);
    summary.put("padded", "007");
    summary.put("negative-zero", "-0");
    summary.put("past-a-long", "9223372036854775808");
    summary.put("empty", "");
    summary.put("plus", "+1");
    summary.put("zero", "0");
    summary.put("negative", "-12");
    return summary;
  }

  @Test
  public void aSummaryOfItsOwnReadsAsTheMapItWasMadeOf() throws Exception {
    Map<String, String> written = written();
    Map<String, String> want = new LinkedHashMap<>(written);
    want.remove("operation");
    want = ImmutableMap.copyOf(want);
    Map<String, String> got = SummaryMap.of(written, "operation");
    assertThat(got).isInstanceOf(SummaryMap.class).isEqualTo(want);
    assertThat(want).isEqualTo(got);
    assertThat(got.hashCode()).isEqualTo(want.hashCode());
    assertThat(got.toString()).isEqualTo(want.toString());
    assertThat(new ArrayList<>(got.entrySet())).isEqualTo(new ArrayList<>(want.entrySet()));
    for (String key : want.keySet()) {
      assertThat(got.get(key)).isEqualTo(want.get(key));
    }
    assertThat(got.get("operation")).isNull();
    // integers as the structural codec types them are longs, the rest their text
    SummaryMap map = (SummaryMap) got;
    List<String> longs = new ArrayList<>();
    for (int k = 0; k < map.size(); k++) {
      if (map.isLong(k)) {
        longs.add(map.keys().names[k]);
        assertThat(Long.toString(map.longValue(k))).isEqualTo(map.value(k));
      }
    }
    assertThat(longs).containsExactly(
        "added-data-files", "total-records", "deleted-records", "zero", "negative");
    assertThat(got.get("iceberg-version")).isSameAs(written.get("iceberg-version"));
    // a snapshot a record adds holds one
    Snapshot snapshot = InlineDeltaSnapshots.create(
        1L, 7L, null, 1_700_000_000_000L, written, 0, "mem:///w/snap-7.avro", null, null, null);
    assertThat(snapshot.operation()).isEqualTo(DataOperations.OVERWRITE);
    assertThat(snapshot.summary()).isInstanceOf(SummaryMap.class).isEqualTo(want);
    // and serializes as an ImmutableMap
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(snapshot);
    }
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      Snapshot copy = (Snapshot) in.readObject();
      assertThat(copy.summary()).isInstanceOf(ImmutableMap.class);
      assertThat(new ArrayList<>(copy.summary().entrySet()))
          .isEqualTo(new ArrayList<>(want.entrySet()));
    }
  }

  @Test
  public void aSummaryOfItsOwnRefusesEveryChange() {
    Map<String, String> summary = SummaryMap.of(written(), "operation");
    for (Runnable change : List.<Runnable>of(
        () -> summary.put("k", "v"),
        () -> summary.remove("zero"),
        () -> summary.clear(),
        () -> summary.putAll(Map.of("k", "v")),
        () -> summary.merge("zero", "1", (a, b) -> a + b),
        () -> summary.entrySet().iterator().next().setValue("x"),
        () -> summary.keySet().remove("zero"))) {
      assertThatThrownBy(change::run).isInstanceOf(UnsupportedOperationException.class);
    }
  }

  @Test
  public void summariesOfOneKeyListShareItAndCompareByValue() {
    Map<String, String> first = SummaryMap.of(written(), "operation");
    Map<String, String> second = SummaryMap.of(written(), "operation");
    assertThat(((SummaryMap) second).keys()).isSameAs(((SummaryMap) first).keys());
    assertThat(second).isEqualTo(first).isNotSameAs(first);
    Map<String, String> changed = written();
    changed.put("total-records", "5");
    assertThat(SummaryMap.of(changed, "operation")).isNotEqualTo(first);
    changed = written();
    changed.put("zero", "zero"); // a string where the other holds a long
    assertThat(SummaryMap.of(changed, "operation")).isNotEqualTo(first);
    assertThat(first).isNotEqualTo(SummaryMap.of(changed, "operation"));
    // another order is another key list, and the same map
    Map<String, String> reordered = new LinkedHashMap<>();
    List<String> keys = new ArrayList<>(written().keySet());
    java.util.Collections.reverse(keys);
    keys.forEach(key -> reordered.put(key, written().get(key)));
    Map<String, String> other = SummaryMap.of(reordered, "operation");
    assertThat(((SummaryMap) other).keys()).isNotSameAs(((SummaryMap) first).keys());
    assertThat(other).isEqualTo(first);
    assertThat(other.hashCode()).isEqualTo(first.hashCode());
    // a row of a block and a summary of its own, with the same entries in the same order
    List<Snapshot> decoded = roundTrip(appends(2));
    Map<String, String> row = decoded.get(1).summary();
    Map<String, String> own = SummaryMap.of(row, null);
    assertThat(((SummaryMap) own).keys()).isSameAs(((SummaryMap) row).keys());
    assertThat(own).isEqualTo(row);
    assertThat(row).isEqualTo(own);
    assertThat(row).isNotEqualTo(SummaryMap.of(decoded.get(0).summary(), null));
  }

  @Test
  public void keysAreSharedAfterManyOthers() {
    // more lists than the keys hold: a list met again after them is shared again
    for (int i = 0; i < SummaryMap.Keys.INTERNED * 2 + 3; i++) {
      SummaryMap.Keys.of(new String[] {"many-" + i, "other"});
    }
    SummaryMap first = (SummaryMap) SummaryMap.of(written(), "operation");
    for (int i = 0; i < SummaryMap.Keys.INTERNED + 1; i++) {
      SummaryMap.Keys.of(new String[] {"again-" + i});
    }
    SummaryMap second = (SummaryMap) SummaryMap.of(written(), "operation");
    SummaryMap third = (SummaryMap) SummaryMap.of(written(), "operation");
    assertThat(third.keys()).isSameAs(second.keys());
    assertThat(first).isEqualTo(second).isEqualTo(third);
    assertThat(first.keySet()).containsExactlyElementsOf(second.keySet());
  }

  @Test
  public void summariesOfNoOtherEntryOrManyAreImmutableMaps() {
    assertThat(SummaryMap.of(Map.of(), "operation")).isSameAs(ImmutableMap.of());
    assertThat(SummaryMap.of(Map.of("operation", "append"), "operation"))
        .isSameAs(ImmutableMap.of());
    Map<String, String> many = new LinkedHashMap<>();
    for (int i = 0; i <= SummaryMap.MAX_PACKED; i++) {
      many.put("k" + i, String.valueOf(i));
    }
    Map<String, String> got = SummaryMap.of(many, "operation");
    assertThat(got).isInstanceOf(ImmutableMap.class);
    assertThat(new ArrayList<>(got.entrySet())).isEqualTo(new ArrayList<>(many.entrySet()));
    many.remove("k0");
    assertThat(SummaryMap.of(many, null)).isInstanceOf(SummaryMap.class).isEqualTo(many);
  }

  @Test
  public void aSummaryWithANullFailsAsAnImmutableMapDoes() {
    Map<String, String> summary = new LinkedHashMap<>();
    summary.put("a", null);
    assertThatThrownBy(() -> SummaryMap.of(summary, "operation"))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> ImmutableMap.copyOf(summary))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  public void integersAreTheTextLongToStringGivesBack() {
    for (String text : List.of("0", "1", "-1", "42", "9223372036854775807",
        "-9223372036854775808", "1000000000000000000")) {
      assertThat(SummaryMap.integral(text)).as(text).isTrue();
      assertThat(Long.toString(Long.parseLong(text))).isEqualTo(text);
    }
    for (String text : List.of("", "-", "+1", "-0", "007", "00", "1e3", "1.0", " 1", "1 ",
        "9223372036854775808", "-9223372036854775809", "12345678901234567890",
        "-12345678901234567890", "123456789012345678901", "\u0661")) {
      assertThat(SummaryMap.integral(text)).as(text).isFalse();
    }
  }

  @Test
  public void integersAreWhatParsesAndReadsBack() {
    java.util.Random random = new java.util.Random(42);
    String alphabet = "0123456789-+ e.\u0661";
    for (int t = 0; t < 200_000; t++) {
      StringBuilder text = new StringBuilder();
      int length = random.nextInt(22);
      for (int i = 0; i < length; i++) {
        text.append(i > 0 && random.nextInt(4) > 0
            ? (char) ('0' + random.nextInt(10))
            : alphabet.charAt(random.nextInt(alphabet.length())));
      }
      String value = t % 7 == 0 ? Long.toString(random.nextLong() >> random.nextInt(64))
          : text.toString();
      boolean parsesBack;
      try {
        parsesBack = Long.toString(Long.parseLong(value)).equals(value);
      } catch (NumberFormatException e) {
        parsesBack = false;
      }
      assertThat(SummaryMap.integral(value)).as(value).isEqualTo(parsesBack);
    }
  }

  private static byte[] encode(List<Snapshot> snapshots) {
    return StructuralInlineMetadataCodec.encodeSnapshotsBlock(snapshots);
  }

  /** {@code snapshots} with each summary a SummaryMap of its own where {@code held}, else a map. */
  private static List<Snapshot> withSummaries(
      List<Snapshot> snapshots, java.util.function.IntFunction<Boolean> held) {
    List<Snapshot> out = new ArrayList<>();
    for (int i = 0; i < snapshots.size(); i++) {
      Snapshot s = snapshots.get(i);
      Map<String, String> summary = held.apply(i)
          ? SummaryMap.of(s.summary(), null) : ImmutableMap.copyOf(s.summary());
      out.add(InlineDeltaSnapshots.parsed(s.sequenceNumber(), s.snapshotId(), s.parentId(),
          s.timestampMillis(), s.operation(), summary, s.schemaId(), s.manifestListLocation(),
          s.firstRowId(), s.addedRows(), s.keyId()));
    }
    return out;
  }

  @Test
  public void aBlockOfHeldSummariesEncodesAsOfTheirMaps() {
    // a column whose values are integers in some summaries and text in others ("007") is text
    List<Snapshot> snapshots = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      Map<String, String> summary = new LinkedHashMap<>();
      summary.put("added-records", String.valueOf(10 * i));
      summary.put("mixed", i == 3 ? "007" : String.valueOf(-i));
      summary.put("iceberg-version", VERSION);
      snapshots.add(snapshot(i, DataOperations.APPEND, summary));
    }
    snapshots.addAll(appends(4).subList(1, 4)); // keys that differ: the fallback
    for (List<Snapshot> block : List.of(snapshots.subList(0, 6), snapshots)) {
      byte[] maps = encode(withSummaries(block, i -> false));
      assertThat(encode(withSummaries(block, i -> true))).isEqualTo(maps);
      assertThat(encode(withSummaries(block, i -> i % 2 == 0))).isEqualTo(maps);
      assertThat(encode(roundTrip(block))).isEqualTo(maps);
    }
  }

  private static int indexOf(byte[] bytes, byte[] part) {
    outer:
    for (int i = 0; i + part.length <= bytes.length; i++) {
      for (int j = 0; j < part.length; j++) {
        if (bytes[i + j] != part[j]) {
          continue outer;
        }
      }
      return i;
    }
    return -1;
  }
}
