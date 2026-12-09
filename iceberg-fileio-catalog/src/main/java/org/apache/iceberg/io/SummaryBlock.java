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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;

/**
 * The summaries of a snapshot block (StructuralInlineMetadataCodec, format 3): each
 * snapshot's operation, under the key {@code operation}, and its summary's entries, in that order,
 * as the block's keys, its shapes and a column per key. Everything is the block's own, so a
 * sealed page decodes alone.
 *
 * <pre>{@code
 *   varint  K                     the keys of every summary, in order of first appearance
 *   K x (string key, byte form)   form: bit 0 the values' type (0 integer, 1 text), bits 1-2
 *                                 how the column holds them (0 raw, 1 delta, 2 dictionary):
 *                                 0 INT_RAW, 1 TEXT_RAW, 2 INT_DELTA, 4 INT_DICT, 5 TEXT_DICT
 *   varint  S                     the shapes: each distinct list of keys a summary has, in order
 *                                 of first appearance (1 when every summary has the same keys)
 *   S x (varint m, m x varint k)  a shape's keys, as indices into the keys, in its order; none
 *                                 when S is 1, whose shape is every key in order
 *   packed  N x bits(S - 1)       each snapshot's shape (nothing when S is 1)
 *   K x column                    the values of the key, of the snapshots whose shape holds it, in
 *                                 the block's order (n of them):
 *     INT_RAW    n x signed varint
 *     TEXT_RAW   n x string
 *     INT_DELTA  n x signed varint, each value less the one before it (the first less 0)
 *     *_DICT     varint D, D x value (signed varint or string) in order of first appearance,
 *                then packed n x bits(D - 1), each value's index
 * }</pre>
 *
 * <p>{@code packed} is a run of indices of {@code w} bits each, least significant bit first, in
 * ceil(n * w / 8) bytes whose unused high bits are zero; {@code bits(x)} is the bits x needs (0 for
 * 0). A column holds integers if every value is one as {@link SummaryMap#integral} types it, and
 * takes the form of the fewest bytes, raw before delta before dictionary on a tie, so the bytes are
 * a function of the snapshots and their order (I11). A read refuses what no writer writes ({@link
 * ProtoCodec.UndefinedValueException}): a form or an index out of range; a key or a dictionary
 * value twice; a shape twice, or one with the operation after another key; keys, shapes or
 * dictionary values out of their order of first appearance or not all used; set padding bits; a
 * text column whose values are all integers; and a column in any form but its form of fewest bytes
 * ({@code IntForm}, {@code TextForm}, the rule the writer follows).
 */
final class SummaryBlock {
  static final int INT_RAW = 0;
  static final int TEXT_RAW = 1;
  static final int INT_DELTA = 2;
  static final int INT_DICT = 4;
  static final int TEXT_DICT = 5;

  /** The key the operation is written under. */
  static final String OPERATION = "operation";

  /** Each shape's keys, values and view: the snapshots of the block with that shape. */
  private final Shape[] shapes;
  /** Each snapshot's shape, and its row among the snapshots with that shape. */
  private final int[] shapeOf;
  private final int[] rowOf;

  private SummaryBlock(Shape[] shapes, int[] shapeOf, int[] rowOf) {
    this.shapes = shapes;
    this.shapeOf = shapeOf;
    this.rowOf = rowOf;
  }

  // ---------------------------------------------------------------------------------------------
  // Write
  // ---------------------------------------------------------------------------------------------

  /** Writes the summaries of {@code snaps}, in their order. */
  static void write(ByteArrayOutputStream out, List<Snapshot> snaps) {
    if (snaps.size() == 1) {
      writeOne(out, snaps.get(0)); // a sealed block's leaf
    } else {
      writeBlock(out, snaps);
    }
  }

  /**
   * Writes one snapshot's summary as {@link #writeBlock} does: one shape, each column of one value
   * raw (a delta ties it, a dictionary is a byte more).
   */
  static void writeOne(ByteArrayOutputStream out, Snapshot snapshot) {
    Map<String, String> summary = snapshot.summary();
    String operation = snapshot.operation();
    int size = (operation != null ? 1 : 0) + (summary != null ? summary.size() : 0);
    String[] names = new String[size];
    String[] texts = new String[size];
    long[] ints = new long[size];
    int k = 0;
    if (operation != null) {
      names[k] = OPERATION;
      texts[k++] = operation;
    }
    if (summary instanceof SummaryMap) {
      SummaryMap held = (SummaryMap) summary;
      String[] keys = held.keys().names;
      for (int j = 0; j < keys.length; j++) {
        if (!OPERATION.equals(keys[j])) {
          names[k] = keys[j];
          if (held.isLong(j)) {
            ints[k++] = held.longValue(j);
          } else {
            texts[k++] = held.value(j);
          }
        }
      }
    } else if (summary != null) {
      for (Map.Entry<String, String> entry : summary.entrySet()) {
        if (!OPERATION.equals(entry.getKey())) {
          names[k] = entry.getKey();
          texts[k++] = entry.getValue() == null ? "" : entry.getValue();
        }
      }
    }
    for (int i = 0; i < k; i++) {
      if (texts[i] != null && SummaryMap.integral(texts[i])) {
        ints[i] = Long.parseLong(texts[i]);
        texts[i] = null;
      }
    }
    StructuralInlineMetadataCodec.writeVarint(out, k);
    for (int i = 0; i < k; i++) {
      StructuralInlineMetadataCodec.writeString(out, names[i]);
      out.write(texts[i] == null ? INT_RAW : TEXT_RAW);
    }
    StructuralInlineMetadataCodec.writeVarint(out, 1); // one shape, and its index no bits
    for (int i = 0; i < k; i++) {
      if (texts[i] == null) {
        StructuralInlineMetadataCodec.writeSignedVarint(out, ints[i]);
      } else {
        StructuralInlineMetadataCodec.writeString(out, texts[i]);
      }
    }
  }

  /** Writes the summaries of {@code snaps}, in their order, choosing each column's form. */
  static void writeBlock(ByteArrayOutputStream out, List<Snapshot> snaps) {
    int n = snaps.size();
    Map<String, Integer> keys = new LinkedHashMap<>();
    Map<List<Integer>, Integer> shapeIds = new LinkedHashMap<>();
    List<int[]> shapes = new ArrayList<>();
    int[] shapeOf = new int[n];
    for (int i = 0; i < n; i++) {
      Snapshot s = snaps.get(i);
      if (i > 0 && sameKeys(s, snaps.get(i - 1))) {
        shapeOf[i] = shapeOf[i - 1]; // as a writer's run of appends has
        continue;
      }
      List<Integer> shape = new ArrayList<>();
      if (s.operation() != null) {
        shape.add(keys.computeIfAbsent(OPERATION, k -> keys.size()));
      }
      if (s.summary() != null) {
        for (String key : s.summary().keySet()) {
          if (!OPERATION.equals(key)) {
            shape.add(keys.computeIfAbsent(key, k -> keys.size()));
          }
        }
      }
      Integer id = shapeIds.get(shape);
      if (id == null) {
        id = shapes.size();
        shapeIds.put(shape, id);
        shapes.add(shape.stream().mapToInt(Integer::intValue).toArray());
      }
      shapeOf[i] = id;
    }
    String[] names = keys.keySet().toArray(new String[0]);
    int[] shapeSize = new int[shapes.size()];
    for (int i = 0; i < n; i++) {
      shapeSize[shapeOf[i]]++;
    }
    boolean[][] holds = new boolean[shapes.size()][names.length];
    int[] columnSize = new int[names.length];
    for (int s = 0; s < shapes.size(); s++) {
      for (int k : shapes.get(s)) {
        holds[s][k] = true;
        columnSize[k] += shapeSize[s];
      }
    }
    byte[][] columns = new byte[names.length][];
    int[] forms = new int[names.length];
    for (int k = 0; k < names.length; k++) {
      Column column = new Column(names[k], columnSize[k]);
      for (int i = 0; i < n; i++) {
        if (holds[shapeOf[i]][k]) {
          column.add(snaps.get(i));
        }
      }
      ByteArrayOutputStream body = new BytesOut(column.size * 4 + 16);
      forms[k] = column.write(body);
      columns[k] = body.toByteArray();
    }
    StructuralInlineMetadataCodec.writeVarint(out, names.length);
    for (int k = 0; k < names.length; k++) {
      StructuralInlineMetadataCodec.writeString(out, names[k]);
      out.write(forms[k]);
    }
    StructuralInlineMetadataCodec.writeVarint(out, shapes.size());
    if (shapes.size() > 1) {
      for (int[] shape : shapes) {
        StructuralInlineMetadataCodec.writeVarint(out, shape.length);
        for (int k : shape) {
          StructuralInlineMetadataCodec.writeVarint(out, k);
        }
      }
    }
    writePacked(out, shapeOf, bits(shapes.size() - 1));
    for (byte[] column : columns) {
      out.write(column, 0, column.length);
    }
  }

  /**
   * Whether {@code snapshot}'s operation and summary keys are {@code before}'s: a replica's
   * summaries with the same keys share them, and summaries with the same keys object have them.
   */
  private static boolean sameKeys(Snapshot snapshot, Snapshot before) {
    Map<String, String> summary = snapshot.summary();
    Map<String, String> beforeSummary = before.summary();
    return (snapshot.operation() == null) == (before.operation() == null)
        && summary instanceof SummaryMap && beforeSummary instanceof SummaryMap
        && ((SummaryMap) summary).keys() == ((SummaryMap) beforeSummary).keys();
  }

  /** A key's values, of the snapshots that have it, as a column is written. */
  private static final class Column {
    private final String key;
    private final boolean operation;
    private final long[] ints;
    private final String[] texts;
    private int size = 0;
    private boolean integral = true;
    // the key's index in the last held summary's keys, which the next one likely shares
    private SummaryMap.Keys heldKeys = null;
    private int heldAt = -1;

    Column(String key, int capacity) {
      this.key = key;
      this.operation = OPERATION.equals(key);
      this.ints = new long[capacity];
      this.texts = new String[capacity];
    }

    void add(Snapshot snapshot) {
      Map<String, String> summary = snapshot.summary();
      if (!operation && summary instanceof SummaryMap) {
        // a summary a replica holds has its integers as longs
        SummaryMap held = (SummaryMap) summary;
        if (held.keys() != heldKeys) {
          heldKeys = held.keys();
          heldAt = heldKeys.indexOf(key);
        }
        if (heldAt >= 0 && held.isLong(heldAt)) {
          ints[size] = held.longValue(heldAt);
          texts[size++] = null;
          return;
        }
      }
      String value = operation ? snapshot.operation() : summary.get(key);
      value = value == null ? "" : value;
      texts[size] = value;
      if (integral && SummaryMap.integral(value)) {
        ints[size] = Long.parseLong(value);
      } else {
        integral = false;
      }
      size++;
    }

    /** Writes the column in its form of fewest bytes, which it returns. */
    int write(ByteArrayOutputStream out) {
      return integral ? writeInts(out) : writeTexts(out);
    }

    private int writeInts(ByteArrayOutputStream out) {
      IntForm plan = new IntForm(ints, size);
      int form = plan.form;
      if (form == INT_DICT) {
        StructuralInlineMetadataCodec.writeVarint(out, plan.index.size());
        for (int d = 0; d < plan.index.size(); d++) {
          StructuralInlineMetadataCodec.writeSignedVarint(out, plan.index.value(d));
        }
        writePacked(out, plan.indices, bits(plan.index.size() - 1));
      } else if (form == INT_RAW) {
        for (int i = 0; i < size; i++) {
          StructuralInlineMetadataCodec.writeSignedVarint(out, ints[i]);
        }
      } else {
        long previous = 0;
        for (int i = 0; i < size; i++) {
          StructuralInlineMetadataCodec.writeSignedVarint(out, ints[i] - previous);
          previous = ints[i];
        }
      }
      return form;
    }

    private int writeTexts(ByteArrayOutputStream out) {
      String[] values = new String[size];
      for (int i = 0; i < size; i++) {
        values[i] = texts[i] != null ? texts[i] : Long.toString(ints[i]);
      }
      TextForm plan = new TextForm(values, size);
      int form = plan.form;
      if (form == TEXT_RAW) {
        for (int i = 0; i < size; i++) {
          StructuralInlineMetadataCodec.writeString(out, values[i]);
        }
      } else {
        StructuralInlineMetadataCodec.writeVarint(out, plan.distinct.size());
        for (String value : plan.distinct) {
          StructuralInlineMetadataCodec.writeString(out, value);
        }
        writePacked(out, plan.indices, bits(plan.distinct.size() - 1));
      }
      return form;
    }
  }

  /**
   * The form of fewest bytes of a column of integers, which a writer writes and a read requires:
   * raw, delta or dictionary by their exact sizes, raw then delta on a tie. A column of one value
   * is raw (a delta ties it, a dictionary is a byte more).
   */
  private static final class IntForm {
    private final int form;
    private final LongIndex index; // the dictionary's values, for INT_DICT
    private final int[] indices; // each value's in the dictionary, for INT_DICT

    IntForm(long[] values, int size) {
      if (size == 1) {
        this.form = INT_RAW;
        this.index = null;
        this.indices = null;
        return;
      }
      long raw = 0;
      long delta = 0;
      long previous = 0;
      for (int i = 0; i < size; i++) {
        raw += signedVarintSize(values[i]);
        delta += signedVarintSize(values[i] - previous);
        previous = values[i];
      }
      // the dictionary, in order of first appearance, while it may yet be the fewest bytes
      long best = Math.min(raw, delta);
      LongIndex distinct = new LongIndex(size);
      int[] at = new int[size];
      long entries = 0;
      boolean dictionary = true;
      for (int i = 0; i < size && dictionary; i++) {
        int d = distinct.indexOf(values[i]);
        if (d < 0) {
          d = distinct.add(values[i]);
          entries += signedVarintSize(values[i]);
          dictionary = entries + packedSize(size, distinct.size()) < best;
        }
        at[i] = d;
      }
      if (dictionary
          && varintSize(distinct.size()) + entries + packedSize(size, distinct.size()) < best) {
        this.form = INT_DICT;
      } else {
        this.form = raw <= delta ? INT_RAW : INT_DELTA;
      }
      this.index = distinct;
      this.indices = at;
    }
  }

  /**
   * The form of fewest bytes of a column of text, which a writer writes and a read requires: raw
   * or dictionary by their exact sizes, raw on a tie.
   */
  private static final class TextForm {
    private final int form;
    private final List<String> distinct; // in order of first appearance
    private final int[] indices; // each value's in distinct

    TextForm(String[] values, int size) {
      Map<String, Integer> index = new HashMap<>();
      this.distinct = new ArrayList<>();
      this.indices = new int[size];
      long raw = 0;
      long entries = 0;
      for (int i = 0; i < size; i++) {
        long bytes = stringSize(values[i]);
        Integer at = index.putIfAbsent(values[i], distinct.size());
        if (at == null) {
          at = distinct.size();
          distinct.add(values[i]);
          entries += bytes;
        }
        raw += bytes;
        indices[i] = at;
      }
      long dict = varintSize(distinct.size()) + entries + packedSize(size, distinct.size());
      this.form = raw <= dict ? TEXT_RAW : TEXT_DICT;
    }
  }

  /** The bytes {@code value} takes as a string: its UTF-8 length and its UTF-8. */
  private static long stringSize(String value) {
    int length = value.length();
    for (int i = 0; i < length; i++) {
      if (value.charAt(i) >= 0x80) {
        length = value.getBytes(StandardCharsets.UTF_8).length;
        break;
      }
    }
    return varintSize(length) + length;
  }

  /** Distinct longs in order of first appearance, by open addressing. */
  private static final class LongIndex {
    private final long[] keys;
    private final int[] slots; // an index plus one, 0 for none
    private final long[] values;
    private int size = 0;

    LongIndex(int capacity) {
      int slotCount = Integer.highestOneBit(Math.max(4, capacity) * 2 - 1) << 1;
      this.keys = new long[slotCount];
      this.slots = new int[slotCount];
      this.values = new long[capacity];
    }

    int indexOf(long value) {
      int mask = slots.length - 1;
      for (int at = hash(value) & mask; ; at = (at + 1) & mask) {
        if (slots[at] == 0) {
          return -1;
        } else if (keys[at] == value) {
          return slots[at] - 1;
        }
      }
    }

    int add(long value) {
      int mask = slots.length - 1;
      int at = hash(value) & mask;
      while (slots[at] != 0) {
        at = (at + 1) & mask;
      }
      keys[at] = value;
      values[size] = value;
      slots[at] = ++size;
      return size - 1;
    }

    int size() {
      return size;
    }

    long value(int index) {
      return values[index];
    }

    private static int hash(long value) {
      long h = value * 0x9E3779B97F4A7C15L;
      return (int) (h ^ (h >>> 32));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Read
  // ---------------------------------------------------------------------------------------------

  /** Reads the summaries of {@code n} snapshots at the cursor ({@link #write}). */
  static SummaryBlock read(StructuralInlineMetadataCodec.Cursor c, int n) {
    int keyCount = c.readVarint32();
    check(keyCount >= 0 && keyCount <= c.remaining(), "a key count of %s", keyCount);
    String[] names = new String[keyCount];
    int[] forms = new int[keyCount];
    Set<String> distinctNames = new HashSet<>();
    for (int k = 0; k < keyCount; k++) {
      names[k] = c.readString();
      check(distinctNames.add(names[k]), "key %s twice", names[k]);
      forms[k] = c.readByte();
      check(forms[k] == INT_RAW || forms[k] == TEXT_RAW || forms[k] == INT_DELTA
          || forms[k] == INT_DICT || forms[k] == TEXT_DICT, "a column form of %s", forms[k]);
    }
    int shapeCount = c.readVarint32();
    check(n == 0 ? shapeCount == 0 : shapeCount >= 1 && shapeCount <= n,
        "%s shapes for %s snapshots", shapeCount, n);
    int[][] shapeKeys = new int[shapeCount][];
    Set<List<Integer>> seen = new HashSet<>();
    int nextKey = 0;
    if (shapeCount == 1) {
      // every key, in order
      shapeKeys[0] = new int[keyCount];
      for (int k = 0; k < keyCount; k++) {
        check(k == 0 || !OPERATION.equals(names[k]), "the operation after key %s", names[0]);
        shapeKeys[0][k] = k;
      }
      nextKey = keyCount;
    }
    for (int s = 0; shapeCount > 1 && s < shapeCount; s++) {
      int m = c.readVarint32();
      check(m >= 0 && m <= keyCount, "a shape of %s keys of %s", m, keyCount);
      shapeKeys[s] = new int[m];
      boolean[] inShape = new boolean[keyCount];
      List<Integer> shape = new ArrayList<>(m);
      for (int j = 0; j < m; j++) {
        int k = c.readVarint32();
        check(k >= 0 && k < keyCount && !inShape[k], "a shape's key %s", k);
        check(k <= nextKey, "key %s before key %s", k, nextKey);
        check(j == 0 || !OPERATION.equals(names[k]), "a shape's operation after its key %s",
            shapeKeys[s][0]);
        nextKey = Math.max(nextKey, k + 1);
        inShape[k] = true;
        shapeKeys[s][j] = k;
        shape.add(k);
      }
      check(seen.add(shape), "shape %s twice", s);
    }
    check(nextKey == keyCount, "%s keys, of which shapes hold %s", keyCount, nextKey);
    int[] shapeOf = readPacked(c, n, shapeCount);
    int[] rowOf = new int[n];
    int[] shapeSize = new int[shapeCount];
    for (int i = 0; i < n; i++) {
      rowOf[i] = shapeSize[shapeOf[i]]++;
    }
    int[] columnSize = new int[keyCount];
    for (int s = 0; s < shapeCount; s++) {
      for (int k : shapeKeys[s]) {
        columnSize[k] += shapeSize[s];
      }
    }
    long[][] ints = new long[keyCount][];
    String[][] texts = new String[keyCount][];
    for (int k = 0; k < keyCount; k++) {
      // a column is in the form a writer writes it: integers if every value is one, and the
      // form of fewest bytes
      if ((forms[k] & 1) == 0) {
        ints[k] = readInts(c, columnSize[k], forms[k]);
        check(new IntForm(ints[k], columnSize[k]).form == forms[k],
            "key %s's integers in form %s, not their form of fewest bytes", names[k], forms[k]);
      } else {
        texts[k] = readTexts(c, columnSize[k], forms[k]);
        check(!allIntegral(texts[k]), "key %s's integers as text", names[k]);
        check(new TextForm(texts[k], columnSize[k]).form == forms[k],
            "key %s's text in form %s, not its form of fewest bytes", names[k], forms[k]);
      }
    }
    Shape[] shapes = new Shape[shapeCount];
    if (shapeCount == 1) {
      shapes[0] = new Shape(names, shapeKeys[0], ints, texts); // every column is the shape's
    } else {
      // each shape's columns: its keys' values of its snapshots, in the block's order
      long[][][] shapeInts = new long[shapeCount][][];
      String[][][] shapeTexts = new String[shapeCount][][];
      for (int s = 0; s < shapeCount; s++) {
        shapeInts[s] = new long[shapeKeys[s].length][];
        shapeTexts[s] = new String[shapeKeys[s].length][];
        for (int j = 0; j < shapeKeys[s].length; j++) {
          int k = shapeKeys[s][j];
          if (ints[k] != null) {
            shapeInts[s][j] = new long[shapeSize[s]];
          } else {
            shapeTexts[s][j] = new String[shapeSize[s]];
          }
        }
      }
      int[] next = new int[keyCount];
      for (int i = 0; i < n; i++) {
        int s = shapeOf[i];
        for (int j = 0; j < shapeKeys[s].length; j++) {
          int k = shapeKeys[s][j];
          if (ints[k] != null) {
            shapeInts[s][j][rowOf[i]] = ints[k][next[k]++];
          } else {
            shapeTexts[s][j][rowOf[i]] = texts[k][next[k]++];
          }
        }
      }
      for (int s = 0; s < shapeCount; s++) {
        String[] shapeNames = new String[shapeKeys[s].length];
        for (int j = 0; j < shapeNames.length; j++) {
          shapeNames[j] = names[shapeKeys[s][j]];
        }
        int[] order = new int[shapeNames.length];
        for (int j = 0; j < order.length; j++) {
          order[j] = j;
        }
        shapes[s] = new Shape(shapeNames, order, shapeInts[s], shapeTexts[s]);
      }
    }
    return new SummaryBlock(shapes, shapeOf, rowOf);
  }

  private static long[] readInts(StructuralInlineMetadataCodec.Cursor c, int size, int form) {
    long[] values = new long[size];
    if (form == INT_RAW) {
      for (int i = 0; i < size; i++) {
        values[i] = c.readSignedVarint();
      }
    } else if (form == INT_DELTA) {
      long previous = 0;
      for (int i = 0; i < size; i++) {
        previous += c.readSignedVarint();
        values[i] = previous;
      }
    } else {
      int count = dictionarySize(c, size);
      long[] dictionary = new long[count];
      Set<Long> distinct = new HashSet<>();
      for (int d = 0; d < count; d++) {
        dictionary[d] = c.readSignedVarint();
        check(distinct.add(dictionary[d]), "dictionary value %s twice", dictionary[d]);
      }
      int[] indices = readPacked(c, size, count);
      for (int i = 0; i < size; i++) {
        values[i] = dictionary[indices[i]];
      }
    }
    return values;
  }

  private static String[] readTexts(StructuralInlineMetadataCodec.Cursor c, int size, int form) {
    if (form == TEXT_RAW) {
      return c.readStrings(size);
    }
    int count = dictionarySize(c, size);
    String[] dictionary = new String[count];
    Set<String> distinct = new HashSet<>();
    for (int d = 0; d < count; d++) {
      dictionary[d] = c.readString();
      check(distinct.add(dictionary[d]), "dictionary value %s twice", dictionary[d]);
    }
    int[] indices = readPacked(c, size, count);
    String[] values = new String[size];
    for (int i = 0; i < size; i++) {
      values[i] = dictionary[indices[i]];
    }
    return values;
  }

  private static int dictionarySize(StructuralInlineMetadataCodec.Cursor c, int size) {
    int count = c.readVarint32();
    check(count >= 1 && count <= size, "a dictionary of %s for %s values", count, size);
    return count;
  }

  // ---------------------------------------------------------------------------------------------
  // The decoded summaries
  // ---------------------------------------------------------------------------------------------

  /** The snapshots of one shape: its keys, and its columns, one value per snapshot. */
  private static final class Shape {
    private final String[] keys;
    private final long[][] ints;
    private final String[][] texts;
    // the operation's column, the last so named (-1: none), and the rest's view
    private final int operation;
    private final SummaryMap.Columns columns;

    /** The shape of {@code keys} at {@code order}, whose columns are at the same indices. */
    Shape(String[] names, int[] order, long[][] allInts, String[][] allTexts) {
      this.keys = new String[order.length];
      this.ints = new long[order.length][];
      this.texts = new String[order.length][];
      int op = -1;
      int rest = 0;
      for (int j = 0; j < order.length; j++) {
        keys[j] = names[order[j]];
        ints[j] = allInts[order[j]];
        texts[j] = allTexts[order[j]];
        if (OPERATION.equals(keys[j])) {
          op = j;
        } else {
          rest++;
        }
      }
      this.operation = op;
      String[] restKeys = new String[rest];
      long[][] restInts = new long[rest][];
      String[][] restTexts = new String[rest][];
      for (int j = 0, r = 0; j < order.length; j++) {
        if (j != op) {
          restKeys[r] = keys[j];
          restInts[r] = ints[j];
          restTexts[r++] = texts[j];
        }
      }
      this.columns = SummaryMap.Columns.of(restKeys, restInts, restTexts);
    }

    String value(int j, int row) {
      return ints[j] != null ? Long.toString(ints[j][row]) : texts[j][row];
    }
  }

  /** The operation of the {@code i}th snapshot, or null if it has none. */
  String operation(int i) {
    Shape shape = shapes[shapeOf[i]];
    return shape.operation >= 0 ? shape.value(shape.operation, rowOf[i]) : null;
  }

  /** Whether the {@code i}th snapshot's summary has no entry and it has no operation. */
  boolean isEmpty(int i) {
    return shapes[shapeOf[i]].keys.length == 0;
  }

  /**
   * The {@code i}th snapshot's summary without its operation, as a replica keeps it: a row of its
   * shape's columns ({@link SummaryMap}), or an empty map.
   */
  Map<String, String> summary(int i) {
    Shape shape = shapes[shapeOf[i]];
    return shape.columns.isEmpty() ? ImmutableMap.of() : shape.columns.row(rowOf[i]);
  }

  /** The {@code i}th snapshot's operation and summary entries, in order, as the block holds them. */
  Map<String, String> entries(int i) {
    Shape shape = shapes[shapeOf[i]];
    Map<String, String> entries = new LinkedHashMap<>();
    for (int j = 0; j < shape.keys.length; j++) {
      entries.put(shape.keys[j], shape.value(j, rowOf[i]));
    }
    return entries;
  }

  // ---------------------------------------------------------------------------------------------
  // Packed indices and sizes
  // ---------------------------------------------------------------------------------------------

  /** The bits an index below {@code count} takes. */
  static int bits(int count) {
    return count <= 0 ? 0 : 32 - Integer.numberOfLeadingZeros(count);
  }

  private static long packedSize(int size, int count) {
    return ((long) size * bits(count - 1) + 7) / 8;
  }

  static void writePacked(ByteArrayOutputStream out, int[] indices, int width) {
    long bits = 0;
    int filled = 0;
    for (int index : indices) {
      bits |= ((long) index) << filled;
      filled += width;
      while (filled >= 8) {
        out.write((int) (bits & 0xFF));
        bits >>>= 8;
        filled -= 8;
      }
    }
    if (filled > 0) {
      out.write((int) bits);
    }
  }

  /**
   * {@code size} indices below {@code count}, packed: each first appears in order (0, then 1, ...)
   * and all appear, and the unused bits are zero.
   */
  private static int[] readPacked(StructuralInlineMetadataCodec.Cursor c, int size, int count) {
    int width = bits(count - 1);
    int[] indices = new int[size];
    int bytes = (int) packedSize(size, count);
    check(bytes <= c.remaining(), "%s packed bytes of %s", bytes, c.remaining());
    long bits = 0;
    int filled = 0;
    int next = 0;
    long mask = (1L << width) - 1;
    for (int i = 0; i < size; i++) {
      while (filled < width) {
        bits |= ((long) c.readByte()) << filled;
        filled += 8;
      }
      int index = (int) (bits & mask);
      bits >>>= width;
      filled -= width;
      check(index < count && index <= next, "index %s of %s, before %s", index, count, next);
      if (index == next) {
        next++;
      }
      indices[i] = index;
    }
    check(bits == 0, "packed indices' unused bits are set");
    check(size == 0 ? count <= 1 : next == count, "%s of %s indices used", next, count);
    return indices;
  }

  private static int varintSize(long value) {
    return value == 0 ? 1 : (63 - Long.numberOfLeadingZeros(value)) / 7 + 1;
  }

  private static int signedVarintSize(long value) {
    return varintSize((value << 1) ^ (value >> 63));
  }

  /** Whether every value is an integer as a writer types one ({@link SummaryMap#integral}). */
  private static boolean allIntegral(String[] values) {
    for (String value : values) {
      if (!SummaryMap.integral(value)) {
        return false;
      }
    }
    return true;
  }

  /** Fails the read of a value no writer writes. */
  private static void check(boolean condition, String message, Object... args) {
    if (!condition) {
      throw new ProtoCodec.UndefinedValueException(
          "structural snapshot block: summaries: " + String.format(message, args));
    }
  }
}
