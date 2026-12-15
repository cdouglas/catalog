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

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeSet;
import java.util.zip.ZipFile;
import org.junit.jupiter.api.Test;

/**
 * The runtime jar as an engine loads it beside {@code iceberg-spark-runtime} (or {@code
 * iceberg-flink-runtime}, which relocates alike): what it holds, and that everything it refers to
 * resolves there (docs/ENGINE_INTEGRATION.md, "The runtime jar").
 */
class RuntimeJarIT {

  static final Path JAR = Path.of(System.getProperty("runtime.jar"));
  static final Path CHECK = Path.of(System.getProperty("runtime.check.dir"));
  static final Path RUNTIME = CHECK.resolve("runtime.jar");
  static final Path FLINK_RUNTIME = CHECK.resolve("flink-runtime.jar");
  static final Path AZURE_BUNDLE = CHECK.resolve("azure-bundle.jar");
  static final Path KAFKA_CLIENTS = CHECK.resolve("kafka-clients.jar");
  static final Path SLF4J = CHECK.resolve("slf4j-api.jar");
  static final List<Path> PLAIN =
      List.of(
          CHECK.resolve("plain/iceberg-fileio-catalog.jar"),
          CHECK.resolve("plain/intentlog-core.jar"),
          CHECK.resolve("plain/intentlog-fileio.jar"),
          CHECK.resolve("plain/intentlog-azure.jar"),
          CHECK.resolve("plain/intentlog-kafka.jar"));

  private static Set<String> classes(Path jar) throws IOException {
    try (ZipFile zip = new ZipFile(jar.toFile())) {
      return new TreeSet<>(LinkCheck.classNames(zip));
    }
  }

  /** Exactly the catalog's and the intention log's classes: nothing the runtime brings. */
  @Test
  void theJarHoldsTheCatalogAndItsLog() throws IOException {
    Set<String> expected = new TreeSet<>();
    for (Path plain : PLAIN) {
      expected.addAll(classes(plain));
    }
    assertThat(classes(JAR)).isEqualTo(expected);
  }

  /** A class in both would shadow the runtime's, or be shadowed by it, by class path order. */
  @Test
  void noClassOfTheJarIsAlsoTheRuntimes() throws IOException {
    Set<String> both = classes(JAR);
    both.retainAll(classes(RUNTIME));
    assertThat(both).isEmpty();
  }

  /** The runtime's parsers take relocated Jackson types, and it holds no other Jackson. */
  @Test
  void theJarRefersToJacksonOnlyAsTheRuntimeRelocatesIt() {
    Set<String> referenced = LinkCheck.referencedClasses(JAR);
    assertThat(referenced).noneMatch(name -> name.startsWith("com/fasterxml/"));
    assertThat(referenced)
        .anyMatch(name -> name.startsWith("org/apache/iceberg/shaded/com/fasterxml/jackson/"));
  }

  /**
   * Every class, field, method and lambda the jar's code refers to resolves in the jar, the
   * runtime, the Azure bundle (for the log on Append Blobs), Kafka's clients (for the log on
   * Kafka), SLF4J (which engines provide) or the JDK.
   */
  @Test
  void everythingTheJarRefersToResolvesOnTheRuntime() throws IOException {
    try (LinkCheck check = new LinkCheck(List.of(RUNTIME, AZURE_BUNDLE, KAFKA_CLIENTS, SLF4J))) {
      assertThat(check.unresolved(JAR)).isEmpty();
    }
  }

  /** The same jar serves Flink: its runtime relocates as Spark's does. */
  @Test
  void everythingTheJarRefersToResolvesOnFlinksRuntime() throws IOException {
    try (LinkCheck check =
        new LinkCheck(List.of(FLINK_RUNTIME, AZURE_BUNDLE, KAFKA_CLIENTS, SLF4J))) {
      assertThat(check.unresolved(JAR)).isEmpty();
    }
  }

  /**
   * The check's control: the catalog's own jar, not relocated, does not link on the runtime, at
   * the calls that pass Jackson's types to Iceberg's parsers. Were these to resolve, the runtime
   * would have stopped relocating Jackson, and the relocation would be wrong.
   */
  @Test
  void thePlainCatalogJarDoesNotLinkOnTheRuntime() throws IOException {
    List<Path> classpath = new ArrayList<>(List.of(RUNTIME, AZURE_BUNDLE, KAFKA_CLIENTS, SLF4J));
    classpath.addAll(PLAIN.subList(1, PLAIN.size()));
    try (LinkCheck check = new LinkCheck(classpath)) {
      SortedMap<String, Set<String>> unresolved = check.unresolved(PLAIN.get(0));
      assertThat(unresolved)
          .containsKey(
              "method org/apache/iceberg/TableMetadataParser.toJson(Lorg/apache/iceberg/TableMetadata;"
                  + "Lcom/fasterxml/jackson/core/JsonGenerator;)V")
          .containsKey(
              "method org/apache/iceberg/SnapshotRefParser.fromJson"
                  + "(Lcom/fasterxml/jackson/databind/JsonNode;)Lorg/apache/iceberg/SnapshotRef;")
          .containsKey("class com/fasterxml/jackson/databind/ObjectMapper");
    }
  }
}
