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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * The format manual ({@code docs/manual}) against the code: its generated blocks are what {@link
 * ManualFixtures} computes now, each code reference names a class and member its source file
 * declares, and each relative link names a file that exists.
 */
class TestManual {

  /**
   * A code reference: {@code [`Outer.Inner#member`](path/Outer.java)}, or {@code
   * [`Outer.Inner#member`][label]} with {@code [label]: path/Outer.java} on a line of its own.
   */
  private static final Pattern CODE_REF =
      Pattern.compile(
          "\\[`([A-Za-z0-9_.]+)(?:#([A-Za-z0-9_]+))?`\\](?:\\(([^)#]+\\.java)\\)|\\[([^\\]]+)\\])");
  private static final Pattern LINK = Pattern.compile("\\]\\(([^)\\s]+)\\)");
  private static final Pattern DEFINITION =
      Pattern.compile("^\\[([^\\]]+)\\]:\\s*(\\S+)\\s*$", Pattern.MULTILINE);

  /** A page's link reference definitions, by label (lower case, as markdown matches them). */
  private static Map<String, String> definitions(String text) {
    Map<String, String> defined = new HashMap<>();
    Matcher m = DEFINITION.matcher(text);
    while (m.find()) {
      defined.put(m.group(1).toLowerCase(Locale.ROOT), m.group(2));
    }
    return defined;
  }

  /**
   * A page's blocks hold what {@link ManualFixtures} computes now, whatever an editor did to their
   * tables' spacing: an editor that formats tables pads cells and delimiter rows otherwise.
   */
  @Test
  void generatedBlocksAreCurrent() throws IOException {
    for (Path page : ManualFixtures.pages()) {
      String text = Files.readString(page);
      assertThat(tablesNormalized(ManualFixtures.fill(page, text)))
          .as("%s is stale: mvn test -Dtest=ManualFixtures -Dmanual.regenerate=true", page)
          .isEqualTo(tablesNormalized(text));
    }
  }

  @Test
  void aReformattedTableIsNotStale() {
    String generated = ManualFixtures.table("rl", List.of("#", "Field"),
        List.of(List.of("1", "`id`"), List.of("12", "`a \\| b`")));
    assertThat(generated).isEqualTo(
        "|   # | Field    |\n| --: | -------- |\n|   1 | `id`     |\n|  12 | `a \\| b` |\n");
    String reformatted = "|#|Field|\n|---:|:---|\n| 1 | `id` |\n|12|`a \\| b`|\n";
    assertThat(tablesNormalized(reformatted)).isEqualTo(tablesNormalized(generated));
    assertThat(tablesNormalized("|#|Field|\n|---:|---|\n| 1 | `ip` |\n"))
        .isNotEqualTo(tablesNormalized(generated));
  }

  private static final Pattern CELL_SEPARATOR = Pattern.compile("(?<!\\\\)\\|");
  private static final Pattern RULE_CELL = Pattern.compile(":?-+:?");

  /**
   * {@code text} with every table row's cells trimmed and each delimiter cell reduced to its
   * alignment ({@code ---}, {@code --:}; a left colon counts as no colon), and trailing spaces
   * gone.
   */
  static String tablesNormalized(String text) {
    StringBuilder out = new StringBuilder();
    for (String line : text.split("\n", -1)) {
      String trimmed = line.strip();
      if (trimmed.length() > 1 && trimmed.startsWith("|") && trimmed.endsWith("|")) {
        String[] cells = CELL_SEPARATOR.split(trimmed.substring(1, trimmed.length() - 1), -1);
        boolean rule = true;
        for (String cell : cells) {
          rule &= RULE_CELL.matcher(cell.strip()).matches();
        }
        StringBuilder row = new StringBuilder("|");
        for (String cell : cells) {
          String c = cell.strip();
          row.append(' ').append(rule ? (c.endsWith(":") ? "--:" : "---") : c).append(" |");
        }
        out.append(row);
      } else {
        out.append(line.stripTrailing());
      }
      out.append('\n');
    }
    return out.toString();
  }

  @Test
  void codeReferencesResolve() throws IOException {
    List<String> broken = new ArrayList<>();
    for (Path page : ManualFixtures.pages()) {
      String text = Files.readString(page);
      Map<String, String> defined = definitions(text);
      Matcher m = CODE_REF.matcher(text);
      while (m.find()) {
        String target = m.group(3) != null ? m.group(3)
            : defined.get(m.group(4).toLowerCase(Locale.ROOT));
        if (target == null) {
          broken.add(page.getFileName() + ": " + m.group(0) + ": no definition");
          continue;
        }
        String problem = problem(page.getParent().resolve(target).normalize(),
            m.group(1), m.group(2));
        if (problem != null) {
          broken.add(page.getFileName() + ": " + m.group(0) + ": " + problem);
        }
      }
    }
    assertThat(broken).isEmpty();
  }

  private static String problem(Path source, String type, String member) throws IOException {
    if (!Files.exists(source)) {
      return "no file";
    }
    String code = Files.readString(source);
    String[] names = type.split("\\.");
    if (!source.getFileName().toString().equals(names[0] + ".java")) {
      return "the file is not " + names[0] + ".java";
    }
    for (int i = 1; i < names.length; i++) {
      if (!Pattern.compile("\\b(class|interface|enum|record)\\s+" + names[i] + "\\b")
          .matcher(code).find()) {
        return "no type " + names[i];
      }
    }
    if (member != null
        && !Pattern.compile("\\b" + member + "\\s*(\\(|=|;)").matcher(code).find()) {
      return "no member " + member;
    }
    return null;
  }

  @Test
  void linksResolve() throws IOException {
    List<String> broken = new ArrayList<>();
    for (Path page : ManualFixtures.pages()) {
      String text = Files.readString(page);
      List<String> targets = new ArrayList<>(definitions(text).values());
      Matcher m = LINK.matcher(text);
      while (m.find()) {
        targets.add(m.group(1));
      }
      for (String target : targets) {
        if (target.startsWith("http") || target.startsWith("#") || target.startsWith("mailto:")) {
          continue;
        }
        String path = target.replaceAll("#.*", "");
        if (!Files.exists(page.getParent().resolve(path).normalize())) {
          broken.add(page.getFileName() + ": " + target);
        }
      }
    }
    assertThat(broken).isEmpty();
  }
}
