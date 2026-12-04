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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.catalogbench.Classpath;
import org.catalogbench.provenance.LabbookBlock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The contention driver's and the ingest benchmark's manifests carry labbook's block beside their
 * own keys, which stay as they were: the code hash is this JVM's class path digest, the
 * configuration its file's, the store the simulated profile. An ingest run's block is the ingest's
 * own, not the capture's whose manifest it copies. Where labbook is found ({@code -Dlabbook.lab=}
 * a {@code lab} with {@code manifest check}; its probe from {@code -Dlabbook.envprobe=}, {@code
 * LAB_ENVPROBE} or that lab's labbook), its probe describes the machine and {@code lab manifest
 * check} accepts every manifest written.
 */
class TestBenchManifests {
  /** labbook's manifest.SECRET_KEY. */
  private static final Pattern SECRET = Pattern.compile("(?i)(password|passwd|secret|token|"
      + "credential|private[_-]?key|account[_-]?key|access[_-]?key|sas([_-]|$)|signature)");

  private static final String CONTENTION =
      "{\"label\": \"prov\", \"store\": \"none\", \"warmup_s\": 1, \"duration_s\": 1,"
          + " \"drain_s\": 2, \"writers\": 2, \"preload_commits\": 2}";

  private static final String INGEST =
      "{\"label\": \"prov-ingest\", \"capture\": {\"label\": \"prov-cap\", \"writers\": 2,"
          + " \"warmup_s\": 1, \"duration_s\": 2, \"drain_s\": 2, \"preload_commits\": 2,"
          + " \"max_records\": 60}, \"warmup_records\": 10, \"window\": 10, \"rate\": 100,"
          + " \"retention_s\": 60, \"max_ingest_s\": 2}";

  /** The contention driver's manifest keys before the block: labs read them, so none changes. */
  private static final List<String> CONTENTION_KEYS = List.of("label", "config_hash", "config",
      "started", "versions", "host", "summary", "finished", "elapsed_s");

  @Test
  void aContentionRunsManifestCarriesTheBlockBesideItsOwnKeys(@TempDir Path out)
      throws Exception {
    Path file = Files.writeString(out.resolve("prov.json"), CONTENTION);
    withProbe(null, () -> ContentionBench.main(new String[] {"--out", out.toString(),
        file.toString()}));
    JsonNode manifest = read(manifests(out).get(0));
    List<String> keys = new ArrayList<>();
    manifest.fieldNames().forEachRemaining(keys::add);
    List<String> expected = new ArrayList<>(CONTENTION_KEYS);
    expected.add(LabbookBlock.KEY);
    assertThat(keys).containsExactlyInAnyOrderElementsOf(expected);

    JsonNode block = manifest.get(LabbookBlock.KEY);
    assertThat(block.get("schema").asInt()).isEqualTo(1);
    JsonNode run = block.get("run");
    assertThat(run.get("label").asText()).isEqualTo("prov");
    assertThat(run.get("status").asText()).isEqualTo("finished");
    assertThat(run.get("started_at").asText()).isEqualTo(manifest.get("started").asText());
    assertThat(run.get("finished_at").asText()).isEqualTo(manifest.get("finished").asText());
    assertThat(block.get("code").get("code_hash").asText()).isEqualTo(Classpath.digest());
    assertThat(block.get("code").get("code_hash_kind").asText()).isEqualTo("classpath-sha256");
    assertThat(block.get("config").get("hash").asText())
        .isEqualTo(manifest.get("config_hash").asText());
    assertThat(block.get("config").get("files").get(0).get("path").asText())
        .isEqualTo(file.toString());
    assertThat(BenchConfig.MAPPER.convertValue(block.get("storage"), List.class))
        .isEqualTo(List.of(Map.of("provider", "simulated", "kind", "none",
            "client", Map.of("time_scale", 1.0))));
    assertThat(block.get("env").get("probe").get("errors").get(0).asText())
        .startsWith("no probe: ");
    assertThat(block.has("interference")).isFalse();
    assertThat(secretKeys(BenchConfig.MAPPER.convertValue(block, Map.class))).isEmpty();
  }

  @Test
  void anIngestRunsBlockIsItsOwnNotItsCaptures(@TempDir Path out) throws Exception {
    Path file = Files.writeString(out.resolve("ingest.json"), INGEST);
    withProbe(null, () -> IngestBench.main(new String[] {"--out", out.toString(),
        file.toString()}));
    JsonNode ingest = read(manifests(out.resolve("ingest")).get(0));
    JsonNode block = ingest.get(LabbookBlock.KEY);
    assertThat(block.get("run").get("label").asText()).isEqualTo("prov-ingest");
    assertThat(block.get("config").get("hash").asText())
        .isEqualTo(ingest.get("config_hash").asText())
        .isNotEqualTo(ingest.get("capture").get("config_hash").asText());
    assertThat(block.get("config").get("files").get(0).get("path").asText())
        .isEqualTo(file.toString());
    assertThat(block.get("storage")).isEmpty();

    // the capture is a run of its own, its block in its manifest and in the ingest's copy of it
    JsonNode capture = read(manifests(out.resolve("captures")).get(0));
    JsonNode captured = capture.get(LabbookBlock.KEY);
    assertThat(captured.get("run").get("label").asText()).isEqualTo("prov-cap");
    assertThat(captured.get("config").get("hash").asText())
        .isEqualTo(capture.get("config_hash").asText());
    assertThat(captured.get("storage").get(0).get("kind").asText()).isEqualTo("none");
    assertThat(ingest.get("capture").get("manifest").get(LabbookBlock.KEY)).isEqualTo(captured);
  }

  @Test
  void withLabbooksProbeLabbookAcceptsEveryManifest(@TempDir Path out) throws Exception {
    String lab = lab();
    String probe = probe(lab);
    assumeTrue(lab != null && probe != null,
        "no lab with `manifest check` or no probe (-Dlabbook.lab=...)");
    Path contention = Files.writeString(out.resolve("prov.json"), CONTENTION);
    Path ingest = Files.writeString(out.resolve("ingest.json"), INGEST);
    withProbe(probe, () -> {
      ContentionBench.main(new String[] {"--out", out.resolve("c").toString(),
          contention.toString()});
      IngestBench.main(new String[] {"--out", out.resolve("i").toString(), ingest.toString()});
    });
    List<Path> written = manifests(out);
    assertThat(written).hasSize(3);
    for (Path manifest : written) {
      JsonNode block = read(manifest).get(LabbookBlock.KEY);
      assertThat(block.get("env").get("machine").get("cpu_model").isNull()).isFalse();
      assertThat(block.get("env").has("repos")).isFalse();
      assertThat(block.get("interference").get("file").asText()).isEqualTo("interference.jsonl");
      assertThat(manifest.resolveSibling("interference.jsonl")).exists();
      String[] check = run(List.of(lab, "manifest", "check", manifest.toString()));
      assertThat(check[0]).as(check[1]).isEqualTo("0");
    }
  }

  private interface Body {
    void run() throws Exception;
  }

  /** Runs {@code body} with labbook's probe {@code probe} (null: none, whatever the env says). */
  private static void withProbe(String probe, Body body) throws Exception {
    String before = System.getProperty(LabbookBlock.PROBE_PROPERTY);
    System.setProperty(LabbookBlock.PROBE_PROPERTY, probe == null ? "" : probe);
    try {
      body.run();
    } finally {
      if (before == null) {
        System.clearProperty(LabbookBlock.PROBE_PROPERTY);
      } else {
        System.setProperty(LabbookBlock.PROBE_PROPERTY, before);
      }
    }
  }

  private static List<Path> manifests(Path root) throws IOException {
    try (Stream<Path> files = Files.walk(root)) {
      return files.filter(p -> p.getFileName().toString().equals("manifest.json")).sorted()
          .toList();
    }
  }

  private static JsonNode read(Path manifest) throws IOException {
    return BenchConfig.MAPPER.readTree(manifest.toFile());
  }

  private static List<String> secretKeys(Object value) {
    List<String> found = new ArrayList<>();
    if (value instanceof Map<?, ?> map) {
      map.forEach((key, inner) -> {
        if (SECRET.matcher(String.valueOf(key)).find()) {
          found.add(String.valueOf(key));
        }
        found.addAll(secretKeys(inner));
      });
    } else if (value instanceof List<?> list) {
      list.forEach(inner -> found.addAll(secretKeys(inner)));
    }
    return found;
  }

  /** A {@code lab} with {@code manifest check}: {@code labbook.lab}, LAB_BIN or the PATH's. */
  private static String lab() {
    for (String candidate : new String[] {System.getProperty("labbook.lab"),
        System.getenv("LAB_BIN"), "lab"}) {
      if (candidate != null && !candidate.isBlank()
          && run(List.of(candidate, "manifest", "check", "--help"))[0].equals("0")) {
        return candidate;
      }
    }
    return null;
  }

  /** labbook's probe: {@code labbook.envprobe}, LAB_ENVPROBE, or the one of lab's labbook. */
  private static String probe(String lab) {
    for (String candidate : new String[] {System.getProperty("labbook.envprobe"),
        System.getenv("LAB_ENVPROBE")}) {
      if (candidate != null && Files.isRegularFile(Path.of(candidate))) {
        return candidate;
      }
    }
    if (lab == null || !lab.contains("/")) {
      return null;
    }
    String[] found = run(List.of(Path.of(lab).resolveSibling("python").toString(), "-c",
        "import labbook.envprobe as e; print(e.__file__)"));
    String path = found[1].trim();
    return found[0].equals("0") && Files.isRegularFile(Path.of(path)) ? path : null;
  }

  /** A command's exit code (-1: it did not run) and output. */
  private static String[] run(List<String> argv) {
    try {
      Process process = new ProcessBuilder(argv).redirectErrorStream(true).start();
      process.getOutputStream().close();
      byte[] output = process.getInputStream().readAllBytes();
      if (!process.waitFor(120, TimeUnit.SECONDS)) {
        process.destroyForcibly();
        return new String[] {"-1", "timed out"};
      }
      return new String[] {Integer.toString(process.exitValue()),
          new String(output, StandardCharsets.UTF_8)};
    } catch (IOException e) {
      return new String[] {"-1", e.toString()};
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return new String[] {"-1", e.toString()};
    }
  }
}
