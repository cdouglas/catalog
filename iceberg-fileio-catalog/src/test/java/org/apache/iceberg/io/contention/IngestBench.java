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

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.catalogbench.provenance.LabbookBlock;

/**
 * The ingest benchmark: runs each configuration ({@link IngestRun#DEFAULTS}) of the files it is
 * given. A configuration's {@code capture} is a contention configuration ({@link BenchConfig}); its
 * log is captured once, by the contention driver with no store latency ({@code store} none) and
 * {@code capture_log}, under {@code captures/<label>-<hash>/} of the output directory, and reused
 * by every run that names it. Each run's results go under {@code
 * ingest/<label>-<hash>/<UTC start>-r<repetition>/}: manifest.json (the configuration, the
 * capture's, versions, host and a summary), windows.jsonl and compactions.jsonl.
 *
 * <p>Each manifest carries labbook's block ({@link ContentionBench#labbook}), its own run's: an
 * ingest run's names the ingest (its configuration and file, no store: it replays on one thread
 * with none), whatever the capture's manifest it copies says; a capture's names the capture (its
 * configuration, the file of the run that made it, the simulated store {@code none}); a generated
 * trace's names the generator (no store).
 *
 * <pre>{@code
 * java -Xmx4g -Diceberg.worker.num-threads=256 -cp <test classpath> \
 *   org.apache.iceberg.io.contention.IngestBench [--out DIR] [--dry-run] [--traces-only] \
 *   config.json...
 * }</pre>
 */
public final class IngestBench {
  private IngestBench() {}

  public static void main(String[] args) throws Exception {
    Path out = Path.of("bench", "results");
    List<Path> files = new ArrayList<>();
    boolean dryRun = false;
    boolean tracesOnly = false;
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals("--out")) {
        out = Path.of(args[++i]);
      } else if (args[i].equals("--dry-run")) {
        dryRun = true;
      } else if (args[i].equals("--traces-only")) {
        tracesOnly = true;
      } else {
        files.add(Path.of(args[i]));
      }
    }
    List<BenchConfig> runs = new ArrayList<>();
    List<Path> sources = new ArrayList<>();
    for (Path file : files) {
      for (BenchConfig run : BenchConfig.expand(BenchConfig.MAPPER.readTree(file.toFile()),
          IngestRun.DEFAULTS, ContentionRun.LATER_KEYS)) {
        runs.add(run);
        sources.add(file);
      }
    }
    System.out.printf("%d runs%n", runs.size());
    int n = 0;
    for (BenchConfig config : runs) {
      n++;
      BenchConfig workload = workload(config);
      drawnAsIngested(config, workload);
      String name = config.string("label") + "-" + config.hash();
      if (dryRun) {
        System.out.printf("[%d/%d] %s (capture %s-%s) %s%n", n, runs.size(), name,
            workload.string("label"), workload.hash(), config.canonical());
        continue;
      }
      Path source = sources.get(n - 1);
      Path captured = generated(config)
          ? generate(out, workload, source, args) : capture(out, workload, source, args);
      if (tracesOnly) {
        System.out.printf("[%d/%d] %s: its trace or capture is %s%n", n, runs.size(), name,
            captured);
        continue;
      }
      Instant started = Instant.now();
      Path dir = ContentionBench.newRunDir(
          out.resolve("ingest").resolve(name), ContentionBench.STAMP.format(started), config);
      System.out.printf("[%d/%d] %s -> %s%n", n, runs.size(), name, dir);
      Map<String, Object> manifest = new LinkedHashMap<>();
      manifest.put("label", config.string("label"));
      manifest.put("config_hash", config.hash());
      manifest.put("config", config.asMap());
      manifest.put("capture", Map.of(
          "dir", out.relativize(captured).toString(),
          "config_hash", workload.hash(),
          "manifest", BenchConfig.MAPPER.readValue(
              captured.resolve("manifest.json").toFile(), LinkedHashMap.class)));
      manifest.put("started", started.toString());
      manifest.put("versions", ContentionBench.versions());
      manifest.put("host", ContentionBench.host());
      Map<String, Object> summary;
      try (LabbookBlock labbook = ContentionBench.labbook(config, source, started,
          IngestBench.class, args, dir, out, List.of())) {
        try {
          summary = new IngestRun(config, dir, captured.resolve("log.bin")).run();
        } catch (Exception e) {
          manifest.put("failed", e.toString());
          ContentionBench.end(dir, manifest, labbook, false, Instant.now());
          throw e;
        }
        Instant finished = Instant.now();
        manifest.put("summary", summary);
        manifest.put("finished", finished.toString());
        manifest.put("elapsed_s", (finished.toEpochMilli() - started.toEpochMilli()) / 1000.0);
        ContentionBench.end(dir, manifest, labbook, true, finished);
      }
      System.out.printf("  %s%n", summary);
      System.gc();
    }
  }

  /**
   * The format of the records this build writes ({@code capture_format}): raise it with a change
   * to the records' format, or to what a capture holds, so that a run captures its log anew rather
   * than reading one an earlier build wrote. 6: the snapshot-summary wire format, whose inline
   * tables (structural format 3, summary blocks) a capture's and a trace's checkpoint hold, and
   * whose readers refuse format 2's (2026-12-10); 5: a compaction sent again after it lost to
   * appends, which copies the records that beat it, adds only its own records to the capture
   * (2026-12-02; format 4's captures hold those records twice); 4: committed paging's PageOut
   * records and snapshot paging's (the first record fixes a catalog's paging), since 3
   * (2026-10-28).
   */
  static final int CAPTURE_FORMAT = 6;

  /** Whether the run ingests a generated trace ({@link LogTrace}) rather than a captured log. */
  private static boolean generated(BenchConfig config) {
    return config.node().get("generate").size() > 0;
  }

  /**
   * Refuses a run that would time a trace's ids twice: a generated trace whose ids' times its
   * simulated clock drew ({@code sim_rate}) is ingested with them as drawn ({@code rate} 0), and
   * with no prefill, whose steady state is the ingest rate's. Its committed set's retention and
   * admission window then see the simulated times (snapshot paging seals by count, on no clock).
   */
  static void drawnAsIngested(BenchConfig config, BenchConfig workload) {
    if (generated(config) && workload.number("sim_rate") > 0
        && (config.number("rate") != 0 || config.bool("prefill"))) {
      throw new IllegalArgumentException("The trace's simulated clock drew its ids' times"
          + " (generate.sim_rate): ingest them as drawn, with rate 0 and no prefill");
    }
  }

  /**
   * The run's workload: its capture configuration, with no store latency, capturing its log in
   * this build's format; or its generator's configuration, in this build's format.
   */
  private static BenchConfig workload(BenchConfig config) {
    if (generated(config)) {
      if (config.node().get("capture").size() > 0) {
        throw new IllegalArgumentException("a run captures a log or generates one, not both");
      }
      ObjectNode generate = ((ObjectNode) config.node().get("generate")).deepCopy();
      generate.put("capture_format", CAPTURE_FORMAT);
      return BenchConfig.expand(generate, LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
    }
    ObjectNode capture = ((ObjectNode) config.node().get("capture")).deepCopy();
    capture.put("store", "none");
    capture.put("capture_log", true);
    capture.put("capture_format", CAPTURE_FORMAT);
    return BenchConfig.expand(capture, ContentionRun.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
  }

  /**
   * The directory of the workload's generated trace: generated now, unless an earlier run did, by
   * a run of {@code source}'s. A rewrite ({@code rewrite}: {@link TraceRewrite}) is made from the
   * trace the workload less the key names (its label the same), generated first if need be.
   */
  private static Path generate(Path out, BenchConfig workload, Path source, String[] args)
      throws Exception {
    Path dir = out.resolve("traces").resolve(workload.string("label") + "-" + workload.hash());
    if (Files.exists(dir.resolve("log.bin")) && Files.exists(dir.resolve("manifest.json"))) {
      return dir;
    }
    if (!workload.string("rewrite").isEmpty()) {
      return rewrite(out, workload, dir, source, args);
    }
    System.out.printf("generating %s -> %s%n", workload.canonical(), dir);
    Files.createDirectories(dir);
    Instant started = Instant.now();
    Map<String, Object> manifest = new LinkedHashMap<>();
    manifest.put("label", workload.string("label"));
    manifest.put("config_hash", workload.hash());
    manifest.put("config", workload.asMap());
    manifest.put("started", started.toString());
    manifest.put("versions", ContentionBench.versions());
    manifest.put("host", ContentionBench.host());
    Map<String, Object> summary;
    try (LabbookBlock labbook = ContentionBench.labbook(workload, source, started,
        IngestBench.class, args, dir, out, List.of())) {
      summary = new LogTrace(workload, dir).run();
      Instant finished = Instant.now();
      manifest.put("summary", summary);
      manifest.put("finished", finished.toString());
      manifest.put("elapsed_s", (finished.toEpochMilli() - started.toEpochMilli()) / 1000.0);
      ContentionBench.end(dir, manifest, labbook, true, finished);
    }
    System.out.printf("  generated %s%n", summary);
    return dir;
  }

  /**
   * Writes the rewrite {@code workload} names to {@code dir}, from the trace the workload less its
   * {@code rewrite} key generates (found, or generated now): log.bin, and a manifest with the
   * rewrite's configuration, its source's directory, configuration hash and manifest, and the
   * rewrite's summary (TraceRewrite: what it dropped, and its checks against the source).
   */
  private static Path rewrite(Path out, BenchConfig workload, Path dir, Path source,
      String[] args) throws Exception {
    ObjectNode plain = ((ObjectNode) workload.node()).deepCopy();
    plain.put("rewrite", "");
    BenchConfig original =
        BenchConfig.expand(plain, LogTrace.DEFAULTS, ContentionRun.LATER_KEYS).get(0);
    Path from = generate(out, original, source, args);
    System.out.printf("rewriting %s (%s) -> %s%n", from, workload.string("rewrite"), dir);
    Files.createDirectories(dir);
    Instant started = Instant.now();
    Map<String, Object> manifest = new LinkedHashMap<>();
    manifest.put("label", workload.string("label"));
    manifest.put("config_hash", workload.hash());
    manifest.put("config", workload.asMap());
    manifest.put("rewrite_of", Map.of(
        "dir", out.relativize(from).toString(),
        "config_hash", original.hash(),
        "manifest", BenchConfig.MAPPER.readValue(
            from.resolve("manifest.json").toFile(), LinkedHashMap.class)));
    manifest.put("started", started.toString());
    manifest.put("versions", ContentionBench.versions());
    manifest.put("host", ContentionBench.host());
    Map<String, Object> summary;
    try (LabbookBlock labbook = ContentionBench.labbook(workload, source, started,
        IngestBench.class, args, dir, out, List.of())) {
      summary = TraceRewrite.rewrite(workload.string("rewrite"), from, dir);
      Instant finished = Instant.now();
      manifest.put("summary", summary);
      manifest.put("finished", finished.toString());
      manifest.put("elapsed_s", (finished.toEpochMilli() - started.toEpochMilli()) / 1000.0);
      ContentionBench.end(dir, manifest, labbook, true, finished);
    }
    System.out.printf("  rewrote %s%n", summary);
    return dir;
  }

  /**
   * The directory of the workload's captured log: captured now, unless an earlier run did, by a
   * run of {@code source}'s.
   */
  private static Path capture(Path out, BenchConfig workload, Path source, String[] args)
      throws Exception {
    Path dir = out.resolve("captures").resolve(workload.string("label") + "-" + workload.hash());
    if (Files.exists(dir.resolve("log.bin")) && Files.exists(dir.resolve("manifest.json"))) {
      return dir;
    }
    System.out.printf("capturing %s -> %s%n", workload.canonical(), dir);
    Files.createDirectories(dir);
    Instant started = Instant.now();
    Map<String, Object> manifest = new LinkedHashMap<>();
    manifest.put("label", workload.string("label"));
    manifest.put("config_hash", workload.hash());
    manifest.put("config", workload.asMap());
    manifest.put("started", started.toString());
    manifest.put("versions", ContentionBench.versions());
    manifest.put("host", ContentionBench.host());
    Map<String, Object> summary;
    try (LabbookBlock labbook = ContentionBench.labbook(workload, source, started,
        IngestBench.class, args, dir, out, ContentionBench.storage(workload))) {
      summary = new ContentionRun(workload, dir).run();
      Instant finished = Instant.now();
      manifest.put("summary", summary);
      manifest.put("finished", finished.toString());
      manifest.put("elapsed_s", (finished.toEpochMilli() - started.toEpochMilli()) / 1000.0);
      ContentionBench.end(dir, manifest, labbook, true, finished);
    }
    System.out.printf("  captured %s%n", summary);
    return dir;
  }
}
