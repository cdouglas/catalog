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

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.IcebergBuild;
import org.catalogbench.Classpath;
import org.catalogbench.provenance.LabbookBlock;

/**
 * The multi-writer contention driver: runs each configuration ({@link BenchConfig}) of the files
 * it is given ({@link ContentionRun}) and writes each run's results under the output directory as
 * {@code <label>-<config hash>/<UTC start>-r<repetition>/}: {@code manifest.json} (the
 * configuration, versions, host and a summary), {@code ops.jsonl} (one record per operation) and
 * {@code samples.jsonl} (the catalog object, sampled). labbook reads them (fileio-catalog lab/).
 *
 * <pre>{@code
 * java -Xmx4g -Diceberg.worker.num-threads=256 -cp <test classpath> \
 *   org.apache.iceberg.io.contention.ContentionBench [--out DIR] [--shard I/N] [--dry-run] \
 *   config.json...
 * }</pre>
 *
 * <p>{@code --shard I/N} runs the runs whose index (over every file's runs, in order) is I modulo
 * N, so N processes share a campaign.
 *
 * <p>Environment for the manifest: FILEIO_GIT (commit), FILEIO_DIRTY (true/false), set by
 * bench/run.sh.
 *
 * <p>Each manifest also carries labbook's provenance block, {@code labbook} (catalog-bench's {@link
 * LabbookBlock}), beside these keys ({@link #labbook}): its code hash is the digest of this JVM's
 * class path ({@link Classpath}: bench/run.sh's snapshot of the build and its jars, or the havoc
 * image's copy of them, which digest alike), its repos fileio-catalog's commit and Iceberg's build
 * commit, its configuration the run's file, its storage the simulated store. LAB_ENVPROBE names
 * labbook's probe ({@code envprobe.py}), which describes the machine and samples the host's load
 * into each run's {@code interference.jsonl}; LAB_CAMPAIGN, LAB_OPERATOR, LAB_SESSION, LAB_PACKAGE
 * and LAB_SHARD say who launched it, and in a container LAB_HOST, LAB_IMAGE and LAB_CLOCK_SYNCED
 * what it cannot see.
 */
public final class ContentionBench {
  static final DateTimeFormatter STAMP =
      DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

  private ContentionBench() {}

  public static void main(String[] args) throws Exception {
    Path out = Path.of("bench", "results");
    boolean dryRun = false;
    int shard = 0;
    int shards = 1;
    List<Path> files = new ArrayList<>();
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals("--out")) {
        out = Path.of(args[++i]);
      } else if (args[i].equals("--dry-run")) {
        dryRun = true;
      } else if (args[i].equals("--shard")) {
        String[] parts = args[++i].split("/");
        shard = Integer.parseInt(parts[0]);
        shards = Integer.parseInt(parts[1]);
      } else {
        files.add(Path.of(args[i]));
      }
    }
    List<BenchConfig> all = new ArrayList<>();
    List<Path> sources = new ArrayList<>();
    for (Path file : files) {
      for (BenchConfig run : BenchConfig.expand(BenchConfig.MAPPER.readTree(file.toFile()),
          ContentionRun.DEFAULTS, ContentionRun.LATER_KEYS)) {
        all.add(run);
        sources.add(file);
      }
    }
    // A shard runs every shards-th run, from its index: shards interleave over each file's axes
    List<BenchConfig> runs = new ArrayList<>();
    List<Path> runSources = new ArrayList<>();
    for (int i = shard; i < all.size(); i += shards) {
      runs.add(all.get(i));
      runSources.add(sources.get(i));
    }
    System.out.printf("%d runs%n", runs.size());
    int n = 0;
    for (BenchConfig config : runs) {
      n++;
      String name = config.string("label") + "-" + config.hash();
      if (dryRun) {
        System.out.printf("[%d/%d] %s %s%n", n, runs.size(), name, config.canonical());
        continue;
      }
      Instant started = Instant.now();
      Path dir = newRunDir(out.resolve(name), STAMP.format(started), config);
      System.out.printf("[%d/%d] %s -> %s%n", n, runs.size(), name, dir);
      Map<String, Object> manifest = new LinkedHashMap<>();
      manifest.put("label", config.string("label"));
      manifest.put("config_hash", config.hash());
      manifest.put("config", config.asMap());
      manifest.put("started", started.toString());
      manifest.put("versions", versions());
      manifest.put("host", host());
      try (LabbookBlock labbook = labbook(config, runSources.get(n - 1), started,
          ContentionBench.class, args, dir, out, storage(config))) {
        Map<String, Object> summary;
        try {
          summary = new ContentionRun(config, dir).run();
        } catch (Exception e) {
          manifest.put("failed", e.toString());
          end(dir, manifest, labbook, false, Instant.now());
          throw e;
        }
        Instant finished = Instant.now();
        manifest.put("summary", summary);
        manifest.put("finished", finished.toString());
        manifest.put("elapsed_s", (finished.toEpochMilli() - started.toEpochMilli()) / 1000.0);
        end(dir, manifest, labbook, true, finished);
      }
      System.gc();
    }
  }

  /**
   * A new directory for a run under {@code parent}: its start and repetition, made here so no other
   * run writes into it. Two shards can start the repetitions of one configuration in the same
   * second (they are adjacent runs): in the p5 campaign two such runs shared a directory.
   */
  static Path newRunDir(Path parent, String stamp, BenchConfig config) throws Exception {
    Files.createDirectories(parent);
    String base = stamp + "-r" + config.integer("repetition");
    for (int n = 0; ; n++) {
      Path dir = parent.resolve(n == 0 ? base : base + "-" + n);
      try {
        return Files.createDirectory(dir);
      } catch (java.nio.file.FileAlreadyExistsException e) {
        // a run of this configuration started in this second: take the next name
      }
    }
  }

  /**
   * A run's labbook block, started ({@link LabbookBlock}): the probe has described the machine,
   * and the sampler runs until the block ends ({@link #end}) or closes. {@code source} is the
   * configuration file the run came from (none: no file), {@code out} the results root, whose
   * disk the probe describes. A run has no exit code of its own (the process's is every run's).
   */
  static LabbookBlock labbook(BenchConfig config, Path source, Instant started, Class<?> main,
      String[] args, Path dir, Path out, List<Map<String, Object>> storage) {
    return LabbookBlock.builder(config.string("label"))
        .startedAt(started)
        .command(LabbookBlock.jvmCommand(main, args))
        .code(Classpath.digest(), "classpath-sha256")
        .repo("fileio", System.getenv("FILEIO_GIT"), System.getenv("FILEIO_DIRTY"))
        .repo("iceberg", IcebergBuild.gitCommitId(), null)
        .config(config.hash(), source == null ? List.of() : List.of(source))
        .storage(storage)
        .start(dir, out);
  }

  /** A contention run's store for labbook's block: the simulated profile, its time scaled. */
  static List<Map<String, Object>> storage(BenchConfig config) {
    Map<String, Object> client = new LinkedHashMap<>();
    client.put("time_scale", config.number("time_scale"));
    Map<String, Object> store = new LinkedHashMap<>();
    store.put("provider", "simulated");
    store.put("kind", config.string("store"));
    store.put("client", client);
    return List.of(store);
  }

  /** Ends a run's block (finished if {@code ok}, else failed) at {@code at}, and writes it. */
  static void end(Path dir, Map<String, Object> manifest, LabbookBlock labbook, boolean ok,
      Instant at) throws Exception {
    labbook.finish(ok, null, at);
    manifest.put(LabbookBlock.KEY, labbook.toMap());
    write(dir, manifest);
  }

  static void write(Path dir, Map<String, Object> manifest) throws Exception {
    Files.createDirectories(dir);
    BenchConfig.MAPPER.writerWithDefaultPrettyPrinter()
        .writeValue(dir.resolve("manifest.json").toFile(), manifest);
  }

  static Map<String, Object> versions() {
    Map<String, Object> versions = new LinkedHashMap<>();
    versions.put("fileio_git", System.getenv().getOrDefault("FILEIO_GIT", "unknown"));
    versions.put("fileio_dirty", Boolean.parseBoolean(System.getenv("FILEIO_DIRTY")));
    versions.put("iceberg", IcebergBuild.fullVersion());
    versions.put("java", System.getProperty("java.version"));
    versions.put("jvm_args", ManagementFactory.getRuntimeMXBean().getInputArguments());
    return versions;
  }

  static Map<String, Object> host() throws Exception {
    Map<String, Object> host = new LinkedHashMap<>();
    host.put("name", InetAddress.getLocalHost().getHostName());
    host.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version"));
    host.put("cpus", Runtime.getRuntime().availableProcessors());
    host.put("max_heap_bytes", Runtime.getRuntime().maxMemory());
    return host;
  }
}
