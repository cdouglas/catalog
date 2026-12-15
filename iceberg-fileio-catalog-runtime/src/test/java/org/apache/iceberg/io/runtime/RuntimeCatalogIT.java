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
package org.apache.iceberg.io.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The catalog run from the runtime jar on Iceberg's runtime, in a class loader of their own with a
 * store and SLF4J (which an engine provides) and nothing else: no Jackson, no Iceberg modules
 * beside the runtime's, no Azure SDK and no Kafka clients (the jar holds the logs that need them,
 * and a catalog on one object needs neither). The catalog is loaded by name and configured by
 * properties, as an engine does, and {@link RuntimeScenario} drives it through Iceberg's API in
 * every storage mode (docs/ENGINE_INTEGRATION.md, "The runtime jar").
 */
class RuntimeCatalogIT {

  private static final Path TEST_CLASSES = Path.of(System.getProperty("runtime.test.classes"));
  private static final Path STORE_JAR = RuntimeJarIT.CHECK.resolve("intentlog-fileio-tests.jar");

  enum Mode {
    POINTER(false, false),
    INLINE(true, false),
    INLINE_LISTS(true, true);

    final boolean inline;
    final boolean inlineLists;

    Mode(boolean inline, boolean inlineLists) {
      this.inline = inline;
      this.inlineLists = inlineLists;
    }

    Map<String, String> properties() {
      String store = "runtime-" + UUID.randomUUID();
      Map<String, String> properties = new HashMap<>();
      properties.put("catalog-impl", "org.apache.iceberg.io.FileIOCatalog");
      properties.put("io-impl", "org.apache.iceberg.io.NamedInMemoryAtomicFileIO");
      properties.put("in-memory-atomic.store", store);
      properties.put("warehouse", "mem:///" + store);
      properties.put("fileio.catalog.inline", String.valueOf(inline));
      properties.put("fileio.catalog.inline.manifests", String.valueOf(inlineLists));
      // compactions, and snapshots sealed into pages a load reads back
      properties.put("fileio.catalog.max.append.count", "3");
      properties.put("fileio.catalog.snapshot.block", "4");
      properties.put("fileio.catalog.snapshot.window", "8");
      properties.put("fileio.catalog.race.retry.min-wait-ms", "0");
      return properties;
    }
  }

  /** What {@link RuntimeScenario} returns run in a loader of {@code catalogJars} and the runtime. */
  static String run(List<Path> catalogJars, Map<String, String> properties) throws Exception {
    List<URL> urls = new ArrayList<>();
    for (Path path : jars(catalogJars)) {
      urls.add(url(path));
    }
    try (URLClassLoader loader =
        new URLClassLoader(urls.toArray(new URL[0]), ClassLoader.getPlatformClassLoader())) {
      Thread thread = Thread.currentThread();
      ClassLoader previous = thread.getContextClassLoader();
      // as an engine runs a job, its loader is the thread's: Iceberg loads catalog-impl and
      // io-impl from it
      thread.setContextClassLoader(loader);
      try {
        @SuppressWarnings("unchecked")
        Function<Map<String, String>, String> scenario =
            (Function<Map<String, String>, String>)
                loader
                    .loadClass(RuntimeScenario.class.getName())
                    .getConstructor()
                    .newInstance();
        return scenario.apply(properties);
      } finally {
        thread.setContextClassLoader(previous);
      }
    }
  }

  private static List<Path> jars(List<Path> catalogJars) {
    List<Path> jars = new ArrayList<>();
    jars.add(TEST_CLASSES);
    jars.addAll(catalogJars);
    jars.add(RuntimeJarIT.RUNTIME);
    jars.add(RuntimeJarIT.SLF4J);
    jars.add(STORE_JAR);
    return jars;
  }

  private static URL url(Path path) {
    try {
      return path.toUri().toURL();
    } catch (MalformedURLException e) {
      throw new IllegalArgumentException(path.toString(), e);
    }
  }

  private static Map<String, String> found(String summary) {
    Map<String, String> found = new HashMap<>();
    for (String pair : summary.split(" ")) {
      String[] kv = pair.split("=", 2);
      found.put(kv[0], kv[1]);
    }
    return found;
  }

  /**
   * In every mode the table keeps its storage as the properties ask, a second catalog reads it as
   * the first committed it, and the scans, the metadata tables and a shipped copy find the same
   * files: 12 appended, one deleted, one replaced, one added on a branch.
   */
  @ParameterizedTest
  @EnumSource(Mode.class)
  void theCatalogRunsOnTheRuntime(Mode mode) throws Exception {
    Map<String, String> found = found(run(List.of(RuntimeJarIT.JAR), mode.properties()));
    assertThat(found)
        .containsEntry("metadata", mode.inline ? "inline" : "file")
        .containsEntry("lists", mode.inlineLists ? "inline" : "file")
        .containsEntry("same", "true")
        .containsEntry("history", "15")
        .containsEntry("files", "11")
        .containsEntry("deletes", "1")
        .containsEntry("branchFiles", "12")
        .containsEntry("filesRows", "12")
        .containsEntry("refsRows", "3")
        .containsEntry("shippedFiles", "11")
        .containsEntry("shippedFilesRows", "12");
  }

  /**
   * The canary: the catalog's own jars, not relocated, fail on the runtime in every mode, as the
   * catalog initializes (its inline codecs, which initializing reaches whether or not tables are
   * inline, name Jackson's types). Should this run pass, the runtime no longer relocates Jackson,
   * and the runtime jar's relocation is wrong.
   */
  @ParameterizedTest
  @EnumSource(Mode.class)
  void thePlainJarsFailOnTheRuntime(Mode mode) {
    try {
      run(RuntimeJarIT.PLAIN, mode.properties());
      fail("The plain jars ran on the runtime: does it still relocate Jackson?");
    } catch (Throwable t) {
      Throwable cause = t;
      while (cause != null && !(cause instanceof LinkageError)) {
        cause = cause.getCause();
      }
      assertThat(cause).as("a linkage error in %s", t).isNotNull();
      assertThat(cause.getMessage()).containsPattern("com[./]fasterxml[./]jackson");
    }
  }
}
