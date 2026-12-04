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
package org.apache.iceberg.io.contention;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.catalogbench.Classpath;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.LogEnvelope;

/**
 * Checks a log the contention driver captured ({@code capture_log}) before a benchmark replays
 * it: that its run finished, that {@code log.bin} holds the records its manifest counts
 * ({@code summary.captured_records}), that it reached {@code max_records}, and that no intention
 * in it repeats an earlier one's id. A store without faults ({@code none}, as paper u1's captures
 * run on) leaves no write's outcome unknown, so nothing resends a record and every intention is in
 * the log once; ReplayBench's stage benchmarks refuse a window holding a repeat. The copies a
 * capture dropped ({@code summary.captured_copies}: a compaction's copies of the appends that beat
 * it) are not in the log and fail nothing.
 *
 * <pre>{@code
 * java -cp <test classpath> org.apache.iceberg.io.contention.CaptureCheck <capture run directory>
 * }</pre>
 *
 * <p>It prints one JSON object: the log's records by kind, its bytes and their SHA-256, the
 * capture's summary, the capture's code hash and this JVM's ({@code code_hash}, the digest of its
 * class path, as the drivers' manifests name their code), and its {@code problems}; it exits 0
 * when there are none, 1 otherwise, 2 on a usage error.
 */
public final class CaptureCheck {
  // the repeats it names, of however many
  private static final int NAMED = 3;

  private CaptureCheck() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      System.err.println("usage: CaptureCheck <capture run directory>");
      System.exit(2);
    }
    Map<String, Object> result = check(Path.of(args[0]));
    System.out.println(BenchConfig.MAPPER.writeValueAsString(result));
    System.exit(((List<?>) result.get("problems")).isEmpty() ? 0 : 1);
  }

  /** The check of the capture in run directory {@code dir}: its manifest and its log. */
  static Map<String, Object> check(Path dir) throws IOException {
    JsonNode manifest = BenchConfig.MAPPER.readTree(dir.resolve("manifest.json").toFile());
    byte[] log = Files.readAllBytes(dir.resolve("log.bin"));
    Counts counts = count(AtomicFileLog.decode(log).records());
    JsonNode summary = manifest.path("summary");
    JsonNode config = manifest.path("config");

    List<String> problems = new ArrayList<>();
    if (!config.path("capture_log").asBoolean(false)) {
      problems.add("not a capture: its config has no capture_log");
    }
    if (manifest.has("failed") || !manifest.has("finished")) {
      problems.add("the capture did not finish: " + manifest.path("failed").asText("no end"));
    }
    if (!summary.has("captured_records")) {
      problems.add("the manifest counts no captured records");
    } else if (summary.get("captured_records").asLong() != counts.records) {
      problems.add("the log holds " + counts.records + " records, the manifest counts "
          + summary.get("captured_records").asLong());
    }
    if (summary.has("reached_max_records") && !summary.get("reached_max_records").asBoolean()) {
      problems.add("the capture ended before max_records (" + config.path("max_records").asLong()
          + ")");
    }
    if (counts.duplicates > 0) {
      problems.add(counts.duplicates + " intentions repeat an earlier one's id: "
          + String.join(", ", counts.named));
    }

    Map<String, Object> result = new LinkedHashMap<>();
    result.put("capture", dir.toString());
    result.put("label", manifest.path("label").asText(null));
    result.put("config_hash", manifest.path("config_hash").asText(null));
    result.put("tables", config.path("tables").asLong());
    result.put("writers", config.path("writers").asLong());
    result.put("code_hash", Classpath.digest());
    result.put("capture_code_hash",
        manifest.path("labbook").path("code").path("code_hash").asText(null));
    result.put("log_bytes", log.length);
    result.put("log_sha256", sha256(log));
    result.put("records", counts.records);
    result.put("intentions", counts.intentions);
    result.put("other_records", counts.records - counts.intentions);
    result.put("duplicate_ids", counts.duplicates);
    for (String key : List.of("captured_records", "captured_copies", "reached_max_records",
        "stragglers")) {
      result.put(key, summary.has(key) ? BenchConfig.MAPPER.treeToValue(summary.get(key),
          Object.class) : null);
    }
    result.put("problems", problems);
    return result;
  }

  /** A captured log's records: how many, the intentions among them, and repeated ids. */
  static final class Counts {
    private long records = 0;
    private long intentions = 0;
    private long duplicates = 0;
    private final List<String> named = new ArrayList<>();

    long records() {
      return records;
    }

    long intentions() {
      return intentions;
    }

    long duplicates() {
      return duplicates;
    }

    /** The first repeats, each as "record i repeats record j". */
    List<String> named() {
      return named;
    }
  }

  /** Counts {@code records} (a log's, after its checkpoint) by kind, and the ids repeated. */
  static Counts count(List<byte[]> records) {
    Counts counts = new Counts();
    Map<UUID, Long> first = new HashMap<>();
    for (byte[] bytes : records) {
      long at = counts.records++;
      LogEnvelope.Record record = LogEnvelope.decodeRecord(bytes);
      if (!record.isIntention()) {
        continue; // GC records and PageOuts carry no id
      }
      counts.intentions++;
      Long earlier = first.putIfAbsent(record.id(), at);
      if (earlier != null) {
        counts.duplicates++;
        if (counts.named.size() < NAMED) {
          counts.named.add("record " + at + " repeats record " + earlier);
        }
      }
    }
    return counts;
  }

  private static String sha256(byte[] bytes) {
    try {
      StringBuilder hex = new StringBuilder();
      for (byte b : MessageDigest.getInstance("SHA-256").digest(bytes)) {
        hex.append(String.format("%02x", b));
      }
      return hex.toString();
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
