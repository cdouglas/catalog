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

import com.fasterxml.jackson.core.JsonEncoding;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.filter.FilteringGeneratorDelegate;
import com.fasterxml.jackson.core.filter.TokenFilter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.InlineDeltaSnapshots;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotRefParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadata.MetadataLogEntry;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.intentlog.ReplayCheckError;

/**
 * "Structural Snapshot Stream" — a purpose-built columnar encoding that
 * exploits Iceberg-specific redundancy gzip alone cannot see:
 *
 * <ul>
 *   <li><b>parent_offset</b> instead of parent_id — for non-branched tables,
 *       parent is always the previous snapshot, encoded in 1 byte.
 *   <li><b>manifest-list template</b> — paths share a long prefix and follow
 *       {@code snap-{id}-{N}-{uuid}.avro}; we store the template once and
 *       per-snapshot only the {N, UUID} pair.
 *   <li><b>summary key table</b> — keys are uniform across snapshots; emitted
 *       once.
 *   <li><b>summary values as varints</b> when numeric, instead of decimal-string
 *       JSON.
 *   <li><b>timestamp/sequence deltas</b> from a base, varint-packed.
 *   <li><b>schema-id RLE</b> — usually one run.
 * </ul>
 *
 * <p>The same idea is applied to the {@code metadata-log} array — entries
 * follow the {@code .../v{N}-{uuid}.metadata.json} pattern, so the path is
 * stored as prefix+suffix template plus per-entry {N, UUID}, and
 * {@code timestamp-ms} as deltas-from-base.
 *
 * <p>Wire format (gzip-wrapped):
 *
 * <pre>{@code
 *   varint  format_version  (currently 2; future-proofs the layout)
 *   varint  json_len
 *   bytes   json (TableMetadata minus "snapshots" and "metadata-log")
 *   varint  snap_block_len
 *   bytes   snap_block
 *   varint  mdlog_block_len
 *   bytes   mdlog_block
 * }</pre>
 *
 * <p>{@code snap_block}:
 *
 * <pre>{@code
 *   varint  N (snapshot count)
 *   byte    path_mode (0 = template, 1 = raw-with-shared-affixes)
 *   string  path_prefix
 *   string  path_suffix
 *   if path_mode = 0: N x (varint N_part, 16 bytes uuid)
 *   if path_mode = 1: N x length-prefixed variable_middle
 *   varint  summary_mode (0 = uniform-keys, 1 = per-snapshot-fallback)
 *   if uniform-keys:
 *     varint summary_key_count
 *     for each key: string key, byte type (0=int, 1=string)
 *     for each key:
 *       if type=0: N x signed varint
 *       if type=1: N x length-prefixed string
 *   if per-snapshot-fallback:
 *     N x length-prefixed JSON of the summary
 *   N x fixed64 snapshot_id
 *   N x varint  parent_offset (0 = null, k = k-th-prior; 1 = common case)
 *   fixed64    timestamp_base
 *   N x signed varint  timestamp_delta
 *   fixed64    sequence_base
 *   N x signed varint  sequence_delta
 *   varint    schema_id_run_count
 *   schema_id_runs: pairs (varint count, signed varint schema_id; <0 = absent)
 *   N x byte   has_optional_bitmap (1 bit each: first_row_id, added_rows, key_id)
 *   per-snapshot optional fields, only emitted if the corresponding bit is set
 *   N x string operation
 * }</pre>
 *
 * <p>{@code mdlog_block}:
 *
 * <pre>{@code
 *   varint  N (entry count; nothing follows if 0)
 *   byte    path_mode (0 = "{version}-{UUID}" template, 1 = raw-with-shared-affixes)
 *   string  path_prefix (in mode 0, never ending in a digit)
 *   string  path_suffix
 *   if path_mode = 0: varint width (versions are zero-padded to it), N x (varint version,
 *                     16 bytes uuid)
 *   if path_mode = 1: N x length-prefixed variable_middle
 *   fixed64 timestamp_base
 *   N x signed varint  timestamp_delta
 * }</pre>
 *
 * <p>A template mode is used only if it rebuilds every path exactly; any other path (an unpadded
 * or differently padded version, a UUID not in lowercase canonical form) takes the raw mode.
 *
 * <p>The leading {@code format_version} varint lets future codec evolutions
 * (added blocks, alternative path templates) ride the same proto enum value
 * — bump the version, gate new branches behind the bumped value, keep old
 * readers honest.
 */
public final class StructuralInlineMetadataCodec implements InlineMetadataCodec {

  /** Current structural-format version. */
  public static final int FORMAT_VERSION = 2;

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** The metadata's top-level fields less the two the blocks hold. */
  private static final TokenFilter WITHOUT_BLOCKS =
      new TokenFilter() {
        @Override
        public TokenFilter includeProperty(String name) {
          return name.equals("snapshots") || name.equals("metadata-log")
              ? null
              : TokenFilter.INCLUDE_ALL;
        }
      };

  /** 16-byte canonical UUID-as-bytes used inside templated path entries. */
  private static final int UUID_BYTES = IcebergPaths.UUID_BYTES;

  /** Sentinel for "absolute parent" in the parent_offset column. */
  private static final long ABSOLUTE_PARENT_SENTINEL = 0xFFFFFFFFL;

  @Override
  public byte tag() {
    return InlineMetadataCodecs.TAG_STRUCTURAL;
  }

  @Override
  public String shortName() {
    return "structural";
  }

  // ---------------------------------------------------------------------------
  // Encode
  // ---------------------------------------------------------------------------

  @Override
  public byte[] encode(TableMetadata meta) {
    byte[] strippedJson = strippedJson(meta);
    if (NativeDelta.CHECK) {
      byte[] reparsed = strippedJsonByTree(meta);
      if (!java.util.Arrays.equals(strippedJson, reparsed)) {
        throw new ReplayCheckError("The metadata's JSON without its blocks differs from the"
            + " re-parsed one:\n  written:  " + new String(strippedJson, StandardCharsets.UTF_8)
            + "\n  reparsed: " + new String(reparsed, StandardCharsets.UTF_8));
      }
    }

    byte[] snapBlock = encodeSnapshotsBlock(meta.snapshots());
    byte[] mdlogBlock = encodeMetadataLogBlock(meta.previousFiles());

    ByteArrayOutputStream wrapper =
        new BytesOut(strippedJson.length + snapBlock.length + mdlogBlock.length + 32);
    writeVarint(wrapper, FORMAT_VERSION);
    writeVarint(wrapper, strippedJson.length);
    writeBytes(wrapper, strippedJson);
    writeVarint(wrapper, snapBlock.length);
    writeBytes(wrapper, snapBlock);
    writeVarint(wrapper, mdlogBlock.length);
    writeBytes(wrapper, mdlogBlock);
    return InlineMetadataIO.gzip(wrapper.toByteArray());
  }

  /**
   * The metadata's JSON without "snapshots" and "metadata-log", which the blocks hold: Iceberg's
   * JSON of it, those two fields left out as it is written.
   */
  static byte[] strippedJson(TableMetadata meta) {
    ByteArrayOutputStream out = new BytesOut(4096);
    try (JsonGenerator generator = MAPPER.getFactory().createGenerator(out, JsonEncoding.UTF8)) {
      TableMetadataParser.toJson(meta, new FilteringGeneratorDelegate(
          generator, WITHOUT_BLOCKS, TokenFilter.Inclusion.INCLUDE_ALL_AND_PATH, true));
    } catch (IOException e) {
      throw new UncheckedIOException("TableMetadata JSON failed", e);
    }
    return out.toByteArray();
  }

  /** {@link #strippedJson} as it was made: the whole JSON, parsed, the two fields removed. */
  private static byte[] strippedJsonByTree(TableMetadata meta) {
    try {
      ObjectNode root = (ObjectNode) MAPPER.readTree(TableMetadataParser.toJson(meta));
      root.remove("snapshots");
      root.remove("metadata-log");
      return MAPPER.writeValueAsBytes(root);
    } catch (IOException e) {
      throw new UncheckedIOException("re-parse of TableMetadata JSON failed", e);
    }
  }

  static byte[] encodeSnapshotsBlock(List<Snapshot> snaps) {
    ByteArrayOutputStream out = new BytesOut(snaps.size() * 64 + 256);
    int n = snaps.size();
    writeVarint(out, n);

    if (n == 0) {
      return out.toByteArray();
    }

    PathPlan plan = planPaths(snaps);
    out.write(plan.mode);
    writeString(out, plan.commonPrefix);
    writeString(out, plan.commonSuffix);
    if (plan.mode == 0) {
      for (int i = 0; i < n; i++) {
        writeVarint(out, plan.nParts[i]);
        writeBytes(out, plan.uuids[i]);
      }
    } else {
      for (int i = 0; i < n; i++) {
        writeString(out, plan.middles[i]);
      }
    }

    SummaryPlan sp = planSummary(snaps);
    if (sp.mode == 0) {
      out.write(0);
      writeVarint(out, sp.keys.size());
      for (int k = 0; k < sp.keys.size(); k++) {
        writeString(out, sp.keys.get(k));
        out.write(sp.intLike[k] ? 0 : 1);
      }
      for (int k = 0; k < sp.keys.size(); k++) {
        if (sp.intLike[k]) {
          for (int i = 0; i < n; i++) {
            writeSignedVarint(out, sp.intValues[k][i]);
          }
        } else {
          for (int i = 0; i < n; i++) {
            writeString(out, sp.stringValues[k][i] == null ? "" : sp.stringValues[k][i]);
          }
        }
      }
    } else {
      out.write(1);
      for (Snapshot s : snaps) {
        Map<String, String> summaryWithOp = new LinkedHashMap<>();
        if (s.operation() != null) {
          summaryWithOp.put("operation", s.operation());
        }
        if (s.summary() != null) {
          summaryWithOp.putAll(s.summary());
        }
        try {
          writeBytesField(out, MAPPER.writeValueAsBytes(summaryWithOp));
        } catch (IOException e) {
          throw new UncheckedIOException("summary fallback serialization failed", e);
        }
      }
    }

    long[] ids = new long[n];
    for (int i = 0; i < n; i++) {
      ids[i] = snaps.get(i).snapshotId();
      writeFixed64(out, ids[i]);
    }

    Map<Long, Integer> idIndex = new HashMap<>(n * 2);
    for (int i = 0; i < n; i++) {
      idIndex.put(ids[i], i);
    }
    for (int i = 0; i < n; i++) {
      Long pid = snaps.get(i).parentId();
      if (pid == null) {
        writeVarint(out, 0);
      } else {
        Integer pidx = idIndex.get(pid);
        if (pidx != null && pidx < i) {
          writeVarint(out, i - pidx);
        } else {
          writeVarint(out, ABSOLUTE_PARENT_SENTINEL);
          writeFixed64(out, pid);
        }
      }
    }

    long tsBase = snaps.get(0).timestampMillis();
    writeFixed64(out, tsBase);
    long prev = tsBase;
    for (int i = 0; i < n; i++) {
      long ts = snaps.get(i).timestampMillis();
      writeSignedVarint(out, ts - prev);
      prev = ts;
    }

    long seqBase = snaps.get(0).sequenceNumber();
    writeFixed64(out, seqBase);
    prev = seqBase;
    for (int i = 0; i < n; i++) {
      long s = snaps.get(i).sequenceNumber();
      writeSignedVarint(out, s - prev);
      prev = s;
    }

    List<int[]> runs = rleSchema(snaps);
    writeVarint(out, runs.size());
    for (int[] run : runs) {
      writeVarint(out, run[0]);
      writeSignedVarint(out, run[1]);
    }

    for (Snapshot s : snaps) {
      int flags = 0;
      if (s.firstRowId() != null) flags |= 1;
      if (s.addedRows() != null) flags |= 2;
      if (s.keyId() != null) flags |= 4;
      out.write(flags);
    }
    for (Snapshot s : snaps) {
      if (s.firstRowId() != null) writeSignedVarint(out, s.firstRowId());
      if (s.addedRows() != null) writeSignedVarint(out, s.addedRows());
      if (s.keyId() != null) writeString(out, s.keyId());
    }

    for (Snapshot s : snaps) {
      writeString(out, s.operation() == null ? "" : s.operation());
    }

    return out.toByteArray();
  }

  static byte[] encodeMetadataLogBlock(List<MetadataLogEntry> entries) {
    ByteArrayOutputStream out = new BytesOut(entries.size() * 32 + 64);
    int n = entries.size();
    writeVarint(out, n);
    if (n == 0) {
      return out.toByteArray();
    }

    String[] paths = new String[n];
    for (int i = 0; i < n; i++) {
      paths[i] = entries.get(i).file();
    }
    // The version's digits stay out of the prefix: Iceberg zero-pads them ("00009", "00010"), and
    // a prefix holding some of the zeros would leave versions that do not rebuild the paths.
    String prefix = stripTrailingDigits(longestCommonPrefix(paths));
    String suffix = longestCommonSuffix(paths, prefix.length());

    long[] versions = new long[n];
    byte[][] uuids = new byte[n][];
    int width = Integer.MAX_VALUE;
    boolean templated = true;
    for (int i = 0; i < n; i++) {
      String mid = paths[i].substring(prefix.length(), paths[i].length() - suffix.length());
      int dash = mid.indexOf('-');
      if (dash <= 0) {
        templated = false;
        break;
      }
      width = Math.min(width, dash);
      try {
        versions[i] = Long.parseLong(mid.substring(0, dash));
      } catch (NumberFormatException e) {
        templated = false;
        break;
      }
      byte[] uuidBytes = IcebergPaths.uuidBytes(mid.substring(dash + 1));
      if (uuidBytes == null) {
        templated = false;
        break;
      }
      uuids[i] = uuidBytes;
    }
    for (int i = 0; templated && i < n; i++) {
      templated = paths[i].equals(mdlogPath(prefix, width, versions[i], uuids[i], suffix));
    }

    out.write(templated ? 0 : 1);
    writeString(out, prefix);
    writeString(out, suffix);
    if (templated) {
      writeVarint(out, width);
      for (int i = 0; i < n; i++) {
        writeVarint(out, versions[i]);
        writeBytes(out, uuids[i]);
      }
    } else {
      for (int i = 0; i < n; i++) {
        String mid = paths[i].substring(prefix.length(), paths[i].length() - suffix.length());
        writeString(out, mid);
      }
    }

    long tsBase = entries.get(0).timestampMillis();
    writeFixed64(out, tsBase);
    long prev = tsBase;
    for (int i = 0; i < n; i++) {
      long ts = entries.get(i).timestampMillis();
      writeSignedVarint(out, ts - prev);
      prev = ts;
    }
    return out.toByteArray();
  }

  // ---------------------------------------------------------------------------
  // Path planning — detect prefix/suffix and "snap-{id}-{N}-{UUID}.avro" template
  // ---------------------------------------------------------------------------

  private static final class PathPlan {
    int mode;             // 0 = template, 1 = raw fallback
    String commonPrefix;
    String commonSuffix;
    long[] nParts;        // mode 0
    byte[][] uuids;       // mode 0
    String[] middles;     // mode 1
  }

  private static PathPlan planPaths(List<Snapshot> snaps) {
    PathPlan p = new PathPlan();
    int n = snaps.size();
    String[] paths = new String[n];
    for (int i = 0; i < n; i++) {
      String mll = snaps.get(i).manifestListLocation();
      if (mll != null) {
        paths[i] = mll;
      } else {
        // InlineSnapshot or any snapshot whose manifest-list lives in the
        // catalog's manifest pool (TM_ML mode): write the inline://<id>
        // sentinel so the on-decode JSON has a `manifest-list` field that
        // wrapInlineManifests can later swap for the pool's ManifestFile
        // entries. Without this, the round-tripped JSON snapshot is missing
        // both `manifest-list` and `manifests`, and SnapshotParser rejects
        // it with "Cannot parse missing list: manifests".
        paths[i] = "inline://" + snaps.get(i).snapshotId();
      }
    }
    p.commonPrefix = longestCommonPrefix(paths);
    p.commonSuffix = longestCommonSuffix(paths, p.commonPrefix.length());

    long[] nParts = new long[n];
    byte[][] uuids = new byte[n][];
    boolean templated = true;
    for (int i = 0; i < n; i++) {
      String mid =
          paths[i].substring(p.commonPrefix.length(), paths[i].length() - p.commonSuffix.length());
      String idStr = Long.toString(snaps.get(i).snapshotId());
      if (!mid.startsWith(idStr + "-")) {
        templated = false;
        break;
      }
      String afterId = mid.substring(idStr.length() + 1);
      int dash = afterId.indexOf('-');
      if (dash < 0) {
        templated = false;
        break;
      }
      String nStr = afterId.substring(0, dash);
      String uuidStr = afterId.substring(dash + 1);
      try {
        nParts[i] = Long.parseLong(nStr);
      } catch (NumberFormatException e) {
        templated = false;
        break;
      }
      byte[] uuidBytes = IcebergPaths.uuidBytes(uuidStr);
      if (uuidBytes == null) {
        templated = false;
        break;
      }
      uuids[i] = uuidBytes;
    }

    // The template holds the paths only if it rebuilds each exactly (no leading zeros or sign in
    // the attempt number, a lowercase canonical UUID).
    for (int i = 0; templated && i < n; i++) {
      templated =
          paths[i].equals(
              p.commonPrefix + snaps.get(i).snapshotId() + "-" + nParts[i] + "-"
                  + IcebergPaths.uuid(uuids[i]) + p.commonSuffix);
    }
    if (templated) {
      p.mode = 0;
      p.nParts = nParts;
      p.uuids = uuids;
    } else {
      p.mode = 1;
      String[] middles = new String[n];
      for (int i = 0; i < n; i++) {
        middles[i] =
            paths[i].substring(
                p.commonPrefix.length(), paths[i].length() - p.commonSuffix.length());
      }
      p.middles = middles;
    }
    return p;
  }

  /** A metadata-log path of the template: the version zero-padded to {@code width} digits. */
  private static String mdlogPath(
      String prefix, int width, long version, byte[] uuid, String suffix) {
    String digits = Long.toString(version);
    StringBuilder path = new StringBuilder(prefix);
    for (int pad = digits.length(); pad < width; pad++) {
      path.append('0');
    }
    return path.append(digits).append('-').append(IcebergPaths.uuid(uuid)).append(suffix)
        .toString();
  }

  private static String stripTrailingDigits(String s) {
    int end = s.length();
    while (end > 0 && Character.isDigit(s.charAt(end - 1))) {
      end--;
    }
    return s.substring(0, end);
  }

  private static String longestCommonPrefix(String[] paths) {
    if (paths.length == 0) return "";
    String first = paths[0];
    int len = first.length();
    for (int i = 1; i < paths.length; i++) {
      String s = paths[i];
      int j = 0;
      int min = Math.min(len, s.length());
      while (j < min && first.charAt(j) == s.charAt(j)) j++;
      len = j;
      if (len == 0) break;
    }
    return first.substring(0, len);
  }

  private static String longestCommonSuffix(String[] paths, int prefixGuard) {
    if (paths.length == 0) return "";
    String first = paths[0];
    int firstLen = first.length();
    int suffixLen = firstLen - prefixGuard;
    for (int i = 1; i < paths.length; i++) {
      String s = paths[i];
      int j = 0;
      int max = Math.min(suffixLen, s.length() - prefixGuard);
      while (j < max && first.charAt(firstLen - 1 - j) == s.charAt(s.length() - 1 - j)) {
        j++;
      }
      suffixLen = j;
      if (suffixLen == 0) break;
    }
    return first.substring(firstLen - suffixLen);
  }

  // ---------------------------------------------------------------------------
  // Summary planning — detect uniform key set + per-key int-vs-string typing
  // ---------------------------------------------------------------------------

  private static final class SummaryPlan {
    int mode; // 0 = uniform-keys, 1 = per-snapshot fallback
    List<String> keys;
    boolean[] intLike;
    long[][] intValues;
    String[][] stringValues;
  }

  private static SummaryPlan planSummary(List<Snapshot> snaps) {
    SummaryPlan p = new SummaryPlan();
    int n = snaps.size();
    if (n == 0) {
      p.mode = 0;
      p.keys = new ArrayList<>();
      return p;
    }
    // Uniform: every summary has the same keys in the same order, which the block then writes
    // once. Order counts: decoding gives each summary the block's key order, and must give back
    // the map encoded, so that a replica that decoded a table and one that built it by replay hold
    // and encode the same (I11).
    Snapshot first = snaps.get(0);
    List<String> firstKeys = summaryKeys(first);
    // Summaries a replica holds share their keys: the same keys object, the same keys
    SummaryMap.Keys held =
        first.summary() instanceof SummaryMap ? ((SummaryMap) first.summary()).keys() : null;

    boolean uniform = true;
    for (Snapshot s : snaps) {
      if (held != null && s.summary() instanceof SummaryMap
          && ((SummaryMap) s.summary()).keys() == held
          && (s.operation() == null) == (first.operation() == null)) {
        continue;
      }
      if (!summaryKeys(s).equals(firstKeys)) {
        uniform = false;
        break;
      }
    }

    if (!uniform) {
      p.mode = 1;
      return p;
    }

    p.mode = 0;
    p.keys = new ArrayList<>(firstKeys);
    int k = p.keys.size();
    p.intLike = new boolean[k];
    p.intValues = new long[k][];
    p.stringValues = new String[k][];
    for (int ki = 0; ki < k; ki++) {
      String key = p.keys.get(ki);
      boolean operation = "operation".equals(key);
      boolean allInt = true;
      long[] ints = new long[n];
      // a value's text, or null where a summary a replica holds has it as a long, in ints
      String[] strs = new String[n];
      for (int i = 0; i < n; i++) {
        Snapshot s = snaps.get(i);
        Map<String, String> summary = s.summary();
        if (!operation && summary instanceof SummaryMap) {
          SummaryMap map = (SummaryMap) summary;
          int at = map.keys().indexOf(key);
          if (at >= 0 && map.isLong(at)) {
            ints[i] = map.longValue(at);
            continue;
          }
        }
        String v = operation ? s.operation() : (summary == null ? null : summary.get(key));
        strs[i] = v == null ? "" : v;
        // A value is an int only if it reads back as the same text ("007" is not).
        if (v == null || !SummaryMap.integral(v)) {
          allInt = false;
        } else if (allInt) {
          ints[i] = Long.parseLong(v);
        }
      }
      p.intLike[ki] = allInt;
      if (allInt) {
        p.intValues[ki] = ints;
      } else {
        for (int i = 0; i < n; i++) {
          if (strs[i] == null) {
            strs[i] = Long.toString(ints[i]);
          }
        }
        p.stringValues[ki] = strs;
      }
    }
    return p;
  }

  /** The keys of {@code snapshot}'s summary as the block writes them: the operation first. */
  private static List<String> summaryKeys(Snapshot snapshot) {
    List<String> keys = new ArrayList<>();
    if (snapshot.operation() != null) {
      keys.add("operation");
    }
    if (snapshot.summary() != null) {
      keys.addAll(snapshot.summary().keySet());
    }
    return keys;
  }

  private static List<int[]> rleSchema(List<Snapshot> snaps) {
    List<int[]> runs = new ArrayList<>();
    int curId = Integer.MIN_VALUE;
    int curCount = 0;
    for (Snapshot s : snaps) {
      int sid = s.schemaId() == null ? -1 : s.schemaId();
      if (sid == curId) {
        curCount++;
      } else {
        if (curCount > 0) runs.add(new int[] {curCount, curId});
        curId = sid;
        curCount = 1;
      }
    }
    if (curCount > 0) runs.add(new int[] {curCount, curId});
    return runs;
  }

  // ---------------------------------------------------------------------------
  // Decode
  // ---------------------------------------------------------------------------

  @Override
  public TableMetadata decodeFull(byte[] encoded, String metadataLocation) {
    Decoded d = decode(encoded, /* lazyOnly */ false);
    ObjectNode root;
    try {
      root = (ObjectNode) MAPPER.readTree(d.strippedJson);
    } catch (IOException e) {
      throw new UncheckedIOException("decodeFull: parse stripped JSON failed", e);
    }
    ArrayNode snapsArr = MAPPER.createArrayNode();
    for (int i = 0; i < d.snapshotCount; i++) {
      snapsArr.add(buildSnapshotJson(d, i));
    }
    root.set("snapshots", snapsArr);

    if (d.mdlogCount > 0) {
      ArrayNode mdArr = MAPPER.createArrayNode();
      for (int i = 0; i < d.mdlogCount; i++) {
        ObjectNode entry = MAPPER.createObjectNode();
        entry.put("timestamp-ms", d.mdlogTimestamps[i]);
        entry.put("metadata-file", reconstructMdlogPath(d, i));
        mdArr.add(entry);
      }
      root.set("metadata-log", mdArr);
    }

    return TableMetadataParser.fromJson(metadataLocation, root);
  }

  /**
   * The table's fields, each snapshot made from its columns when first read: the head is the
   * stripped JSON parsed as {@link #decodeFull} parses it, without refs and with no current
   * snapshot, which are restored as the parser reads them, and each snapshot is what the parser
   * makes of {@link #buildSnapshotJson} ({@link #snapshotOf}). A load or a checkpoint of the table
   * makes every snapshot; replay makes those its records read.
   */
  @Override
  public TableFields decodeFields(byte[] encoded) {
    Decoded d = decode(encoded, /* lazyOnly */ false);
    ObjectNode root;
    try {
      root = (ObjectNode) MAPPER.readTree(d.strippedJson);
    } catch (IOException e) {
      throw new UncheckedIOException("decodeFields: parse stripped JSON failed", e);
    }
    if (d.mdlogCount > 0) {
      ArrayNode mdArr = MAPPER.createArrayNode();
      for (int i = 0; i < d.mdlogCount; i++) {
        ObjectNode entry = MAPPER.createObjectNode();
        entry.put("timestamp-ms", d.mdlogTimestamps[i]);
        entry.put("metadata-file", reconstructMdlogPath(d, i));
        mdArr.add(entry);
      }
      root.set("metadata-log", mdArr);
    }
    // TableMetadataParser: a current snapshot of -1 if none, the refs given, or main at the
    // current snapshot if none are
    JsonNode current = root.get("current-snapshot-id");
    long currentSnapshotId = current == null || current.isNull() ? -1L : current.asLong();
    JsonNode refsNode = root.remove("refs");
    Map<String, SnapshotRef> refs;
    if (refsNode != null) {
      Preconditions.checkArgument(
          refsNode.isObject(), "Cannot parse refs from non-object: %s", refsNode);
      ImmutableMap.Builder<String, SnapshotRef> builder = ImmutableMap.builder();
      Iterator<Map.Entry<String, JsonNode>> fields = refsNode.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> ref = fields.next();
        Preconditions.checkArgument(
            ref.getValue().isObject(), "Cannot parse ref %s from non-object: %s", ref.getKey(),
            refsNode);
        builder.put(ref.getKey(), SnapshotRefParser.fromJson(ref.getValue()));
      }
      refs = builder.build();
    } else if (currentSnapshotId != -1L) {
      refs = ImmutableMap.of(
          SnapshotRef.MAIN_BRANCH, SnapshotRef.branchBuilder(currentSnapshotId).build());
    } else {
      refs = ImmutableMap.of();
    }
    root.put("current-snapshot-id", -1L);
    TableMetadata head = TableMetadataParser.fromJson("inline://decode", root);
    Chain<Snapshot> snapshots =
        Chain.lazy(
            d.snapshotCount > 0 ? java.util.Arrays.copyOf(d.snapshotIds, d.snapshotCount)
                : new long[0],
            i -> snapshotOf(d, i), Snapshot::snapshotId);
    return TableFields.of(head, currentSnapshotId, refs, snapshots);
  }

  /** The snapshot the parser makes of {@link #buildSnapshotJson}, made without the JSON. */
  private static Snapshot snapshotOf(Decoded d, int i) {
    String path = reconstructPath(d, i);
    if (path.isEmpty()) {
      // No manifest list: the parser's other form (an embedded list), as the JSON gives it
      try {
        return SnapshotParser.fromJson(MAPPER.writeValueAsString(buildSnapshotJson(d, i)));
      } catch (IOException e) {
        throw new UncheckedIOException("snapshot JSON failed", e);
      }
    }
    // The summary object as buildSnapshotJson writes it: the operation first, then the rest
    String operation;
    boolean empty;
    Map<String, String> summary = null;
    if (d.summaryColumns != null) {
      // Uniform keys: the rest is the row's view of the block's columns, which every snapshot of
      // the block shares
      operation = d.summaryOperation >= 0 ? summaryValue(d, d.summaryOperation, i) : null;
      if (operation == null && d.operations[i] != null && !d.operations[i].isEmpty()) {
        operation = d.operations[i];
      }
      empty = operation == null && d.summaryKeys.isEmpty();
      if (!empty) {
        summary = d.summaryColumns.isEmpty() ? ImmutableMap.of() : d.summaryColumns.row(i);
      }
    } else {
      Map<String, String> recon = reconstructSummary(d, i);
      operation = recon.get("operation");
      if (operation == null && d.operations[i] != null && !d.operations[i].isEmpty()) {
        operation = d.operations[i];
      }
      empty = operation == null && recon.isEmpty();
      if (!empty) {
        summary = SummaryMap.of(recon, "operation"); // keys that differ: a summary of its own
      }
    }
    if (!empty && operation == null) {
      // the parser's default for a summary without one
      operation = DataOperations.OVERWRITE;
    }
    int sid = d.schemaIds[i];
    return InlineDeltaSnapshots.parsed(
        d.sequenceDeltas[i],
        d.snapshotIds[i],
        resolveParent(d, i),
        d.timestampDeltas[i],
        operation,
        summary,
        sid >= 0 ? sid : null,
        path,
        d.firstRowIds[i],
        d.addedRowsArr[i],
        d.keyIds[i]);
  }

  private static String reconstructMdlogPath(Decoded d, int i) {
    if (d.mdlogPathMode == 0) {
      return mdlogPath(
          d.mdlogPrefix, d.mdlogWidth, d.mdlogVersions[i], d.mdlogUuids[i], d.mdlogSuffix);
    }
    return d.mdlogPrefix + d.mdlogMiddles[i] + d.mdlogSuffix;
  }

  @Override
  public Snapshot decodeCurrentSnapshotOnly(byte[] encoded) {
    Decoded d = decode(encoded, /* lazyOnly */ true);
    Long currentId = d.currentSnapshotId;
    if (currentId == null) return null;
    for (int i = 0; i < d.snapshotCount; i++) {
      if (d.snapshotIds[i] == currentId) {
        return buildSnapshot(d, i);
      }
    }
    return null;
  }

  @Override
  public List<Snapshot> decodeRecentSnapshots(byte[] encoded, int k) {
    Decoded d = decode(encoded, /* lazyOnly */ true);
    Long currentId = d.currentSnapshotId;
    if (currentId == null) return new ArrayList<>();

    int curIdx = -1;
    for (int i = d.snapshotCount - 1; i >= 0; i--) {
      if (d.snapshotIds[i] == currentId) {
        curIdx = i;
        break;
      }
    }
    if (curIdx < 0) return new ArrayList<>();

    List<Snapshot> out = new ArrayList<>(k);
    int idx = curIdx;
    for (int i = 0; i < k && idx >= 0; i++) {
      out.add(buildSnapshot(d, idx));
      long offset = d.parentOffsets[idx];
      if (offset == 0L) break;
      if (offset == ABSOLUTE_PARENT_SENTINEL) break;
      idx -= (int) offset;
    }
    return out;
  }

  private static final class Decoded {
    byte[] strippedJson;
    Long currentSnapshotId;

    int snapshotCount;
    int pathMode;
    String pathPrefix;
    String pathSuffix;
    long[] nParts;
    byte[][] uuids;
    String[] middles;

    int summaryMode;
    List<String> summaryKeys;
    boolean[] summaryIntLike;
    long[][] summaryInts;
    String[][] summaryStrings;
    String[] summaryFallbackJson;
    // With uniform keys: the columns but the operation's, which the snapshots' summaries are rows
    // of (null if a key repeats), and the operation's column (the last so named; -1 if none)
    SummaryMap.Columns summaryColumns;
    int summaryOperation = -1;

    long[] snapshotIds;
    long[] parentOffsets;
    long[] absoluteParents;
    long timestampBase;
    long[] timestampDeltas;
    long sequenceBase;
    long[] sequenceDeltas;
    int[] schemaIds;
    int[] optFlags;
    Long[] firstRowIds;
    Long[] addedRowsArr;
    String[] keyIds;
    String[] operations;

    int mdlogCount;
    int mdlogPathMode;
    String mdlogPrefix;
    String mdlogSuffix;
    int mdlogWidth;
    long[] mdlogVersions;
    byte[][] mdlogUuids;
    String[] mdlogMiddles;
    long[] mdlogTimestamps;
  }

  private Decoded decode(byte[] encoded, boolean lazyOnly) {
    byte[] inner = InlineMetadataIO.gunzip(encoded);
    Cursor c = new Cursor(inner);
    Decoded d = new Decoded();

    int formatVersion = c.readVarint32();
    if (formatVersion != FORMAT_VERSION) {
      throw new IllegalStateException(
          "Unsupported structural inline-TM format_version: " + formatVersion
              + " (this build supports " + FORMAT_VERSION + ")");
    }

    int jsonLen = c.readVarint32();
    d.strippedJson = c.readBytes(jsonLen);
    if (lazyOnly) {
      try {
        JsonNode root = MAPPER.readTree(d.strippedJson);
        JsonNode cur = root.get("current-snapshot-id");
        d.currentSnapshotId = (cur == null || cur.isNull()) ? null : cur.asLong();
      } catch (IOException e) {
        throw new UncheckedIOException("readCurrentSnapshotId failed", e);
      }
    }

    int snapBlockLen = c.readVarint32();
    int blockEnd = c.pos + snapBlockLen;
    readSnapshotsBlock(c, d);
    c.pos = blockEnd;
    readMdlogBlock(c, d, lazyOnly);
    return d;
  }

  /** Reads a snapshot block ({@link #encodeSnapshotsBlock}) at the cursor into {@code d}. */
  private static void readSnapshotsBlock(Cursor c, Decoded d) {
    d.snapshotCount = c.readVarint32();
    if (d.snapshotCount == 0) {
      return;
    }

    d.pathMode = c.buf[c.pos++] & 0xFF;
    d.pathPrefix = c.readString();
    d.pathSuffix = c.readString();
    if (d.pathMode == 0) {
      d.nParts = new long[d.snapshotCount];
      d.uuids = new byte[d.snapshotCount][];
      for (int i = 0; i < d.snapshotCount; i++) {
        d.nParts[i] = c.readVarint64();
        d.uuids[i] = c.readBytes(UUID_BYTES);
      }
    } else {
      d.middles = new String[d.snapshotCount];
      for (int i = 0; i < d.snapshotCount; i++) {
        d.middles[i] = c.readString();
      }
    }

    d.summaryMode = c.buf[c.pos++] & 0xFF;
    if (d.summaryMode == 0) {
      int kn = c.readVarint32();
      d.summaryKeys = new ArrayList<>(kn);
      d.summaryIntLike = new boolean[kn];
      for (int ki = 0; ki < kn; ki++) {
        d.summaryKeys.add(c.readString());
        d.summaryIntLike[ki] = (c.buf[c.pos++] & 0xFF) == 0;
      }
      d.summaryInts = new long[kn][];
      d.summaryStrings = new String[kn][];
      for (int ki = 0; ki < kn; ki++) {
        if (d.summaryIntLike[ki]) {
          long[] vs = new long[d.snapshotCount];
          for (int i = 0; i < d.snapshotCount; i++) {
            vs[i] = c.readSignedVarint();
          }
          d.summaryInts[ki] = vs;
        } else {
          d.summaryStrings[ki] = c.readStrings(d.snapshotCount);
        }
      }
      d.summaryOperation = d.summaryKeys.lastIndexOf("operation");
      d.summaryColumns = summaryColumns(d);
    } else {
      d.summaryFallbackJson = new String[d.snapshotCount];
      for (int i = 0; i < d.snapshotCount; i++) {
        int len = c.readVarint32();
        d.summaryFallbackJson[i] = new String(c.buf, c.pos, len, StandardCharsets.UTF_8);
        c.pos += len;
      }
    }

    d.snapshotIds = new long[d.snapshotCount];
    for (int i = 0; i < d.snapshotCount; i++) {
      d.snapshotIds[i] = c.readFixed64();
    }

    d.parentOffsets = new long[d.snapshotCount];
    d.absoluteParents = new long[d.snapshotCount];
    for (int i = 0; i < d.snapshotCount; i++) {
      long off = c.readVarint64();
      d.parentOffsets[i] = off;
      if (off == ABSOLUTE_PARENT_SENTINEL) {
        d.absoluteParents[i] = c.readFixed64();
      }
    }

    d.timestampBase = c.readFixed64();
    d.timestampDeltas = new long[d.snapshotCount];
    long prev = d.timestampBase;
    for (int i = 0; i < d.snapshotCount; i++) {
      long delta = c.readSignedVarint();
      prev += delta;
      d.timestampDeltas[i] = prev;
    }

    d.sequenceBase = c.readFixed64();
    d.sequenceDeltas = new long[d.snapshotCount];
    prev = d.sequenceBase;
    for (int i = 0; i < d.snapshotCount; i++) {
      long delta = c.readSignedVarint();
      prev += delta;
      d.sequenceDeltas[i] = prev;
    }

    int runCount = c.readVarint32();
    d.schemaIds = new int[d.snapshotCount];
    int idx = 0;
    for (int r = 0; r < runCount; r++) {
      int count = c.readVarint32();
      int sid = (int) c.readSignedVarint();
      for (int j = 0; j < count; j++) {
        d.schemaIds[idx++] = sid;
      }
    }

    d.optFlags = new int[d.snapshotCount];
    for (int i = 0; i < d.snapshotCount; i++) {
      d.optFlags[i] = c.buf[c.pos++] & 0xFF;
    }
    d.firstRowIds = new Long[d.snapshotCount];
    d.addedRowsArr = new Long[d.snapshotCount];
    d.keyIds = new String[d.snapshotCount];
    for (int i = 0; i < d.snapshotCount; i++) {
      int flags = d.optFlags[i];
      if ((flags & 1) != 0) d.firstRowIds[i] = c.readSignedVarint();
      if ((flags & 2) != 0) d.addedRowsArr[i] = c.readSignedVarint();
      if ((flags & 4) != 0) d.keyIds[i] = c.readString();
    }

    d.operations = c.readStrings(d.snapshotCount);
  }

  /**
   * The columns of a uniform-keys block's summaries but the operation's, in the block's order, as a
   * snapshot's summary holds them (the operation apart); null if a key repeats, whose summary is
   * built as a map instead.
   */
  private static SummaryMap.Columns summaryColumns(Decoded d) {
    int count = 0;
    for (String key : d.summaryKeys) {
      count += "operation".equals(key) ? 0 : 1;
    }
    String[] keys = new String[count];
    long[][] ints = new long[count][];
    String[][] strings = new String[count][];
    int at = 0;
    for (int ki = 0; ki < d.summaryKeys.size(); ki++) {
      String key = d.summaryKeys.get(ki);
      if (!"operation".equals(key)) {
        keys[at] = key;
        ints[at] = d.summaryInts[ki];
        strings[at] = d.summaryStrings[ki];
        at++;
      }
    }
    return SummaryMap.Columns.of(keys, ints, strings);
  }

  /** The value of the {@code ki}th summary column of a uniform-keys block for snapshot {@code i}. */
  private static String summaryValue(Decoded d, int ki, int i) {
    return d.summaryIntLike[ki] ? Long.toString(d.summaryInts[ki][i]) : d.summaryStrings[ki][i];
  }

  /**
   * The snapshots of a block {@link #encodeSnapshotsBlock} wrote, in its order, each as the parser
   * makes it: a sealed block's page holds its snapshots so (SnapshotPages).
   */
  static List<Snapshot> decodeSnapshotsBlock(byte[] block) {
    Cursor c = new Cursor(block);
    Decoded d = new Decoded();
    readSnapshotsBlock(c, d);
    List<Snapshot> snapshots = new ArrayList<>(d.snapshotCount);
    for (int i = 0; i < d.snapshotCount; i++) {
      snapshots.add(snapshotOf(d, i));
    }
    return snapshots;
  }

  private static void readMdlogBlock(Cursor c, Decoded d, boolean lazyOnly) {
    int mdlogBlockLen = c.readVarint32();
    int mdlogEnd = c.pos + mdlogBlockLen;
    if (lazyOnly) {
      c.pos = mdlogEnd;
      return;
    }
    d.mdlogCount = c.readVarint32();
    if (d.mdlogCount > 0) {
      d.mdlogPathMode = c.buf[c.pos++] & 0xFF;
      d.mdlogPrefix = c.readString();
      d.mdlogSuffix = c.readString();
      if (d.mdlogPathMode == 0) {
        d.mdlogWidth = c.readVarint32();
        d.mdlogVersions = new long[d.mdlogCount];
        d.mdlogUuids = new byte[d.mdlogCount][];
        for (int i = 0; i < d.mdlogCount; i++) {
          d.mdlogVersions[i] = c.readVarint64();
          d.mdlogUuids[i] = c.readBytes(UUID_BYTES);
        }
      } else {
        d.mdlogMiddles = new String[d.mdlogCount];
        for (int i = 0; i < d.mdlogCount; i++) {
          d.mdlogMiddles[i] = c.readString();
        }
      }
      long base = c.readFixed64();
      d.mdlogTimestamps = new long[d.mdlogCount];
      long mprev = base;
      for (int i = 0; i < d.mdlogCount; i++) {
        long delta = c.readSignedVarint();
        mprev += delta;
        d.mdlogTimestamps[i] = mprev;
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Snapshot reconstruction
  // ---------------------------------------------------------------------------

  private static String reconstructPath(Decoded d, int i) {
    if (d.pathMode == 0) {
      return d.pathPrefix
          + d.snapshotIds[i]
          + "-"
          + d.nParts[i]
          + "-"
          + IcebergPaths.uuid(d.uuids[i])
          + d.pathSuffix;
    }
    return d.pathPrefix + d.middles[i] + d.pathSuffix;
  }

  private static Map<String, String> reconstructSummary(Decoded d, int i) {
    if (d.summaryMode == 1) {
      try {
        Map<String, String> result = new LinkedHashMap<>();
        JsonNode node = MAPPER.readTree(d.summaryFallbackJson[i]);
        node.fields().forEachRemaining(e -> result.put(e.getKey(), e.getValue().asText()));
        return result;
      } catch (IOException e) {
        throw new UncheckedIOException("summary fallback decode failed", e);
      }
    }
    Map<String, String> out = new LinkedHashMap<>();
    for (int ki = 0; ki < d.summaryKeys.size(); ki++) {
      String key = d.summaryKeys.get(ki);
      String value;
      if (d.summaryIntLike[ki]) {
        value = Long.toString(d.summaryInts[ki][i]);
      } else {
        value = d.summaryStrings[ki][i];
      }
      out.put(key, value);
    }
    return out;
  }

  private static Snapshot buildSnapshot(Decoded d, int i) {
    Map<String, String> summary = reconstructSummary(d, i);
    summary.putIfAbsent("operation", d.operations[i]);
    int sid = d.schemaIds[i];
    Integer schemaId = sid < 0 ? null : sid;
    return InlineDeltaSnapshots.create(
        d.sequenceDeltas[i],
        d.snapshotIds[i],
        resolveParent(d, i),
        d.timestampDeltas[i],
        summary,
        schemaId,
        reconstructPath(d, i),
        d.firstRowIds[i],
        d.addedRowsArr[i],
        d.keyIds[i]);
  }

  private static Long resolveParent(Decoded d, int i) {
    long off = d.parentOffsets[i];
    if (off == 0L) return null;
    if (off == ABSOLUTE_PARENT_SENTINEL) return d.absoluteParents[i];
    int target = i - (int) off;
    if (target < 0) return null;
    return d.snapshotIds[target];
  }

  private static ObjectNode buildSnapshotJson(Decoded d, int i) {
    ObjectNode snap = MAPPER.createObjectNode();
    snap.put("snapshot-id", d.snapshotIds[i]);
    snap.put("sequence-number", d.sequenceDeltas[i]);
    Long parent = resolveParent(d, i);
    if (parent != null) snap.put("parent-snapshot-id", parent);
    snap.put("timestamp-ms", d.timestampDeltas[i]);

    ObjectNode summary = MAPPER.createObjectNode();
    Map<String, String> recon = reconstructSummary(d, i);
    if (recon.containsKey("operation")) {
      summary.put("operation", recon.get("operation"));
    } else if (d.operations[i] != null && !d.operations[i].isEmpty()) {
      summary.put("operation", d.operations[i]);
    }
    for (Map.Entry<String, String> e : recon.entrySet()) {
      if (!"operation".equals(e.getKey())) {
        summary.put(e.getKey(), e.getValue());
      }
    }
    snap.set("summary", summary);

    String path = reconstructPath(d, i);
    if (!path.isEmpty()) snap.put("manifest-list", path);

    int sid = d.schemaIds[i];
    if (sid >= 0) snap.put("schema-id", sid);
    if (d.firstRowIds[i] != null) snap.put("first-row-id", d.firstRowIds[i]);
    if (d.addedRowsArr[i] != null) snap.put("added-rows", d.addedRowsArr[i]);
    if (d.keyIds[i] != null) snap.put("key-id", d.keyIds[i]);
    return snap;
  }

  // ---------------------------------------------------------------------------
  // Wire primitives (zigzag-signed varints + standard varints + fixed64)
  // ---------------------------------------------------------------------------

  private static void writeVarint(ByteArrayOutputStream out, long v) {
    while ((v & ~0x7FL) != 0L) {
      out.write((int) ((v & 0x7F) | 0x80));
      v >>>= 7;
    }
    out.write((int) v);
  }

  private static void writeSignedVarint(ByteArrayOutputStream out, long v) {
    writeVarint(out, (v << 1) ^ (v >> 63));
  }

  private static void writeFixed64(ByteArrayOutputStream out, long v) {
    out.write((int) (v & 0xFF));
    out.write((int) ((v >>> 8) & 0xFF));
    out.write((int) ((v >>> 16) & 0xFF));
    out.write((int) ((v >>> 24) & 0xFF));
    out.write((int) ((v >>> 32) & 0xFF));
    out.write((int) ((v >>> 40) & 0xFF));
    out.write((int) ((v >>> 48) & 0xFF));
    out.write((int) ((v >>> 56) & 0xFF));
  }

  private static void writeBytes(ByteArrayOutputStream out, byte[] b) {
    out.write(b, 0, b.length);
  }

  private static void writeString(ByteArrayOutputStream out, String s) {
    byte[] b = s.getBytes(StandardCharsets.UTF_8);
    writeVarint(out, b.length);
    writeBytes(out, b);
  }

  private static void writeBytesField(ByteArrayOutputStream out, byte[] b) {
    writeVarint(out, b.length);
    writeBytes(out, b);
  }

  private static final class Cursor {
    final byte[] buf;
    int pos;

    Cursor(byte[] buf) {
      this.buf = buf;
      this.pos = 0;
    }

    int readVarint32() {
      return (int) readVarint64();
    }

    long readVarint64() {
      long result = 0;
      int shift = 0;
      while (true) {
        byte b = buf[pos++];
        result |= ((long) (b & 0x7F)) << shift;
        if ((b & 0x80) == 0) return result;
        shift += 7;
        if (shift >= 64) throw new IllegalStateException("varint overflow");
      }
    }

    long readSignedVarint() {
      long u = readVarint64();
      return (u >>> 1) ^ -(u & 1L);
    }

    long readFixed64() {
      long v =
          ((long) (buf[pos] & 0xFF))
              | ((long) (buf[pos + 1] & 0xFF)) << 8
              | ((long) (buf[pos + 2] & 0xFF)) << 16
              | ((long) (buf[pos + 3] & 0xFF)) << 24
              | ((long) (buf[pos + 4] & 0xFF)) << 32
              | ((long) (buf[pos + 5] & 0xFF)) << 40
              | ((long) (buf[pos + 6] & 0xFF)) << 48
              | ((long) (buf[pos + 7] & 0xFF)) << 56;
      pos += 8;
      return v;
    }

    byte[] readBytes(int n) {
      byte[] out = new byte[n];
      System.arraycopy(buf, pos, out, 0, n);
      pos += n;
      return out;
    }

    String readString() {
      int len = readVarint32();
      String s = new String(buf, pos, len, StandardCharsets.UTF_8);
      pos += len;
      return s;
    }

    /**
     * The next {@code n} strings, each the same object as the one before it where its bytes are
     * the same: a column of repeats (a summary's version, an operation) holds one string.
     */
    String[] readStrings(int n) {
      String[] strings = new String[n];
      int previous = -1;
      int previousLength = -1;
      for (int i = 0; i < n; i++) {
        int len = readVarint32();
        if (len == previousLength
            && java.util.Arrays.equals(buf, pos, pos + len, buf, previous, previous + len)) {
          strings[i] = strings[i - 1];
        } else {
          strings[i] = new String(buf, pos, len, StandardCharsets.UTF_8);
        }
        previous = pos;
        previousLength = len;
        pos += len;
      }
      return strings;
    }
  }
}
