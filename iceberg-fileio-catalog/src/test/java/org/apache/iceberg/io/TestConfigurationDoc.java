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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * docs/CONFIGURATION.md names every property the catalog reads, and only those: every {@code
 * fileio.catalog.*} name in the modules' main sources is in the page, and every one the page
 * names is in the sources, whole or as a prefix constant and the rest of its name.
 */
class TestConfigurationDoc {

  private static final Path ROOT = Paths.get(System.getProperty("repo.root", ".."));
  private static final Path DOC = ROOT.resolve("docs/CONFIGURATION.md");

  /** A string literal of a property name, or of a prefix of names (ending in a dot). */
  private static final Pattern LITERAL = Pattern.compile("\"(fileio\\.catalog\\.[a-z0-9.-]+)\"");
  /** Any string literal, for the rest of a name built from a prefix constant. */
  private static final Pattern ANY_LITERAL = Pattern.compile("\"([a-z0-9.-]+)\"");
  /** A property name the page names, in code spans. */
  private static final Pattern NAMED = Pattern.compile("`(fileio\\.catalog\\.[a-z0-9.-]*[a-z0-9])`");

  /** The test JVM's switches, system properties the page lists apart, are under this prefix. */
  private static final String TEST_PREFIX = "fileio.catalog.test.";

  private static String sources() {
    try (Stream<Path> modules = Files.list(ROOT)) {
      StringBuilder all = new StringBuilder();
      for (Path main : modules.map(m -> m.resolve("src/main/java")).filter(Files::isDirectory)
          .collect(Collectors.toList())) {
        try (Stream<Path> files = Files.walk(main)) {
          for (Path file : files.filter(f -> f.toString().endsWith(".java"))
              .collect(Collectors.toList())) {
            all.append(Files.readString(file)).append('\n');
          }
        }
      }
      return all.toString();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Set<String> matches(Pattern pattern, String text) {
    Set<String> found = new TreeSet<>();
    Matcher m = pattern.matcher(text);
    while (m.find()) {
      found.add(m.group(1));
    }
    return found;
  }

  @Test
  void everyPropertyTheCodeReadsIsDocumented() throws IOException {
    Set<String> named = matches(NAMED, Files.readString(DOC));
    Set<String> read = matches(LITERAL, sources());
    // not vacuous: the scan found the sources, and the page's names
    assertThat(read).contains(LogCatalogProperties.LOG, LogCatalogProperties.LOG_KAFKA_PREFIX);
    assertThat(named).contains(LogCatalogProperties.LOG);
    Set<String> missing = new TreeSet<>();
    for (String property : read) {
      if (!property.endsWith(".") && !named.contains(property)) {
        missing.add(property);
      }
    }
    assertThat(missing).as("properties docs/CONFIGURATION.md does not list").isEmpty();
  }

  @Test
  void everyDocumentedPropertyIsInTheCode() throws IOException {
    String sources = sources();
    Set<String> literals = matches(LITERAL, sources);
    Set<String> prefixes =
        literals.stream().filter(l -> l.endsWith(".")).collect(Collectors.toSet());
    Set<String> rests = matches(ANY_LITERAL, sources);
    Set<String> unknown = new TreeSet<>();
    for (String property : matches(NAMED, Files.readString(DOC))) {
      boolean whole = literals.contains(property);
      boolean built = prefixes.stream().anyMatch(
          p -> property.startsWith(p) && rests.contains(property.substring(p.length())));
      if (!whole && !built && !property.startsWith(TEST_PREFIX)) {
        unknown.add(property);
      }
    }
    assertThat(unknown).as("properties docs/CONFIGURATION.md names that no code reads").isEmpty();
  }
}
