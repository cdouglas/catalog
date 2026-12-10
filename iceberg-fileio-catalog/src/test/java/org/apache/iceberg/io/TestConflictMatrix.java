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

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.io.TableScript.Cmd;
import org.apache.iceberg.io.TableScript.Kind;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The same-table conflict matrix of design.md, per conflict encoding: a commit R whose writer read
 * the table just before another commit W landed, under each encoding, against Iceberg's retry
 * ({@link TestRebaseProperties#verify}, which also checks that what an encoding merges is what the
 * retry commits).
 *
 * <p>The table is v2, partitioned by {@code cat} (partitions 1-4), inline TM+ML, with a file in
 * partitions 1 and 2 and a branch {@code b0}. Each row's expected outcomes are one character per
 * encoding, in {@link LocalCatalogMode#ENCODINGS}' order: {@code M} R merged onto W, {@code R} R's
 * record conflicted and Iceberg's retry committed it (a false positive), {@code F} it conflicted
 * and the retry failed (a real conflict), {@code O} it conflicted and is not retried (Iceberg
 * commits it once).
 */
class TestConflictMatrix {

  private static final List<Cmd> PREFIX = List.of(
      cmd(Kind.FAST_APPEND, 0, 0), cmd(Kind.FAST_APPEND, 0, 1), cmd(Kind.CREATE_BRANCH, 0, 1));

  static Stream<Arguments> pairs() {
    return Stream.of(
        row("property change", "append", "RMMMMM",
            cmd(Kind.SET_PROPERTY, 0, 0), cmd(Kind.FAST_APPEND, 0, 2)),
        row("append", "property change", "RRMMMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.SET_PROPERTY, 1, 0)),
        // versioned (the default): a change of properties alone reads them (byKey below)
        row("property change", "property change of another key", "RRRRRR",
            cmd(Kind.SET_PROPERTY, 0, 0), cmd(Kind.SET_PROPERTY, 1, 0)),
        row("property change", "property change of the same key", "RRRRRR",
            cmd(Kind.SET_PROPERTY, 0, 0), cmd(Kind.SET_PROPERTY, 3, 0)),

        row("sort-order change", "append", "RRMMMM",
            cmd(Kind.SORT_ORDER, 0, 0), cmd(Kind.FAST_APPEND, 0, 2)),
        row("statistics", "append", "RRMMMM",
            cmd(Kind.STATISTICS, 0, 0), cmd(Kind.FAST_APPEND, 0, 2)),
        row("append to a branch", "append to main", "RRMMMM",
            cmd(Kind.BRANCH_APPEND, 0, 2), cmd(Kind.FAST_APPEND, 0, 3)),
        row("append", "append, another partition", "RRRMMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.FAST_APPEND, 0, 3)),
        row("append", "append, same partition", "RRRMMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.FAST_APPEND, 0, 2)),
        row("append", "merge append", "RRRMMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.MERGE_APPEND, 0, 3)),
        row("append", "overwrite, another partition", "RRRRMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.OVERWRITE_PARTITION, 0, 0)),
        row("append", "overwrite, same partition", "FFFFFF",
            cmd(Kind.FAST_APPEND, 0, 0), cmd(Kind.OVERWRITE_PARTITION, 0, 0)),
        row("append", "delete by filter, another partition", "RRRRMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.DELETE_PARTITION, 0, 0)),
        // a delete by path of a file its table holds checks nothing ...
        row("append", "delete by path, another partition", "RRRRMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.DELETE_BY_NAME, 0, 0)),
        // ... but one of a file its table lacks deleted nothing for it, where the retry deletes
        // the file W appended (Bug 175 (delete of unseen file merged))
        row("append", "delete by path of the file appended", "RRRRRR",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.DELETE_BY_NAME, 1, 2)),
        // ... and one of a file W deleted removes a manifest W rewrote
        row("delete by path", "delete by path of the same file", "RRRRRR",
            cmd(Kind.DELETE_BY_NAME, 0, 0), cmd(Kind.DELETE_BY_NAME, 0, 0)),
        row("append", "compaction, another partition", "RRRRMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.REWRITE_FILES, 0, 0)),
        row("append", "compaction, same partition", "RRRRMM",
            cmd(Kind.FAST_APPEND, 0, 0), cmd(Kind.REWRITE_FILES, 0, 0)),
        // partition-vector stamps the files of every branch, and judges a validated record by
        // them alone: it misses what concern-vector sees, that main did not move
        row("append to a branch", "overwrite, same partition", "RRMMRM",
            cmd(Kind.BRANCH_APPEND, 0, 0), cmd(Kind.OVERWRITE_PARTITION, 0, 0)),
        row("schema change", "append", "RRRMMM",
            cmd(Kind.ADD_COLUMN, 0, 0), cmd(Kind.FAST_APPEND, 0, 2)),
        row("schema change", "overwrite", "RRRRRR",
            cmd(Kind.ADD_COLUMN, 0, 0), cmd(Kind.OVERWRITE_PARTITION, 0, 0)),
        row("partition-spec change", "append", "RRRRRR",
            cmd(Kind.ADD_PARTITION_FIELD, 1, 0), cmd(Kind.FAST_APPEND, 0, 2)),
        // an expiry that keeps the commit's parent and removes only older snapshots (main's
        // first: b0 is at main's head) changes nothing the commit reads
        row("snapshot expiry", "append", "RRMMMM",
            cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1), cmd(Kind.FAST_APPEND, 0, 2)),
        // an expiry lands after commits that add snapshots, removing what it chose (errata D17)
        row("append", "snapshot expiry", "RRMMMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1)),
        row("property change", "snapshot expiry", "RMMMMM",
            cmd(Kind.SET_PROPERTY, 0, 0), cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1)),
        // ... but not after another removal of snapshots, whose snapshots its writer's cleanup,
        // from the table it read, would take for its own (Bug 117)
        row("snapshot expiry", "snapshot expiry", "RRRRRR",
            cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1), cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1)),
        // ... but not once a ref names a snapshot it chose, where Iceberg's retry keeps it
        row("tag on the snapshot it expires", "snapshot expiry", "RRRRRR",
            cmd(Kind.CREATE_TAG, 0, 0), cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1)),
        row("rollback to the snapshot it expires", "snapshot expiry", "RRRRRR",
            cmd(Kind.ROLLBACK, 0, 0), cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1)),
        // ... nor after a reset of a ref that names none of them: one may have come and gone, and
        // a rejection must stay one on every later version (S2)
        row("branch created on main's head", "snapshot expiry", "RRRRRR",
            cmd(Kind.CREATE_BRANCH, 1, 1), cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1)),
        row("rollback", "append", "RRRRRR",
            cmd(Kind.ROLLBACK, 0, 0), cmd(Kind.FAST_APPEND, 0, 2)),
        row("append", "schema change", "OOOOOO",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.ADD_COLUMN, 0, 0)));
  }

  @ParameterizedTest(name = "{0} then {1}")
  @MethodSource("pairs")
  void outcomes(String w, String r, String expected, Cmd landed, Cmd stale) {
    assertOutcomes(PREFIX, w, r, expected, landed, stale);
  }

  /**
   * R's writer changing properties by key ({@code fileio.catalog.property.merge}; docs/SPEC.md
   * "Property Changes"): a change of properties alone lands on another since, as Iceberg's retry
   * applies it, under every encoding but lamport; what else the pairs above hold is the same.
   */
  static Stream<Arguments> byKeyPairs() {
    return Stream.of(
        row("property change", "property change of another key", "RMMMMM",
            cmd(Kind.SET_PROPERTY, 0, 0), cmd(Kind.SET_PROPERTY, 1, 0)),
        row("property change", "property change of the same key", "RMMMMM",
            cmd(Kind.SET_PROPERTY, 0, 0), cmd(Kind.SET_PROPERTY, 3, 0)),
        row("property change", "append", "RMMMMM",
            cmd(Kind.SET_PROPERTY, 0, 0), cmd(Kind.FAST_APPEND, 0, 2)),
        row("append", "property change", "RRMMMM",
            cmd(Kind.FAST_APPEND, 0, 2), cmd(Kind.SET_PROPERTY, 1, 0)),
        row("property change", "snapshot expiry", "RMMMMM",
            cmd(Kind.SET_PROPERTY, 0, 0), cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1)));
  }

  @ParameterizedTest(name = "{0} then {1}, by key")
  @MethodSource("byKeyPairs")
  void byKeyOutcomes(String w, String r, String expected, Cmd landed, Cmd stale) {
    TestRebaseProperties.withPropertyMerge(true,
        () -> assertOutcomes(PREFIX, w, r, expected, landed, stale));
  }

  /**
   * A commit after an expiry that removed all but each branch's head (b0 keeps the commit's
   * parent, main's head when it read the table), with data commits before it. Where the expiry
   * removed only snapshots older than the commit's parent, the merging encodings merge an append
   * (an expiry is not a change it reads), and a validated commit conflicts: its retry validates
   * the history from a snapshot its record does not name, which may be older than its parent
   * (here it is its parent, so the retry commits). Where the expiry removed a snapshot added since
   * the commit's base (a gap between the parent and main's head), it conflicts: that snapshot may
   * have been its own retry's, and a retry that validates from its parent cannot determine the
   * history there. Where it removed the commit's parent itself (no branch keeps it), it conflicts.
   */
  static Stream<Arguments> expiries() {
    Cmd append = cmd(Kind.FAST_APPEND, 0, 2);
    Cmd overwrite = cmd(Kind.OVERWRITE_PARTITION, 0, 0);
    List<Cmd> older = List.of(cmd(Kind.FAST_APPEND, 0, 3), cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1));
    List<Cmd> gap = List.of(cmd(Kind.FAST_APPEND, 0, 3), cmd(Kind.FAST_APPEND, 1, 3),
        cmd(Kind.EXPIRE_SNAPSHOTS, 0, 1));
    List<Cmd> noBranch = PREFIX.subList(0, 2);
    return Stream.of(
        Arguments.of("an append and an expiry of older snapshots", "append", "RRRMMM", PREFIX,
            older, append),
        Arguments.of("an append and an expiry of older snapshots",
            "overwrite, another partition", "RRRRRR", PREFIX, older, overwrite),
        Arguments.of("two appends and an expiry of the first", "append", "RRRRRR", PREFIX, gap,
            append),
        Arguments.of("two appends and an expiry of the first", "overwrite, another partition",
            "FFFFFF", PREFIX, gap, overwrite),
        Arguments.of("an append and an expiry of its parent", "append", "RRRRRR", noBranch, older,
            append));
  }

  @ParameterizedTest(name = "{0} then {1}")
  @MethodSource("expiries")
  void expiryOutcomes(
      String w, String r, String expected, List<Cmd> prefix, List<Cmd> window, Cmd stale) {
    List<String> actual = new ArrayList<>();
    for (String encoding : LocalCatalogMode.ENCODINGS) {
      String outcome = TestRebaseProperties.verify(
          encoding, 2, true, LocalCatalogMode.APPEND_ML, prefix, window, stale)[0];
      actual.add(code(outcome));
    }
    assertThat(String.join("", actual))
        .as("%s then %s, under %s", w, r, LocalCatalogMode.ENCODINGS)
        .isEqualTo(expected);
  }

  /**
   * A change of properties alone that sets a column's metrics mode, on a table with a column added
   * after the prefix: Iceberg's update checks the key against the schema it applies to, so where a
   * schema change since renamed the column its retry fails, and every encoding reads the schema
   * for it (docs/SPEC.md "Property Changes"), the false positive of another column's included, in
   * either form; versioned, it reads the properties too, by key not.
   */
  static Stream<Arguments> metricsModes() {
    return Stream.of(
        row("added column renamed", "its metrics mode set", "FFFFFF", "FFFFFF",
            cmd(Kind.RENAME_COLUMN, 0, 0), cmd(Kind.SET_PROPERTY, 4, 0)),
        row("added column renamed", "another column's metrics mode set", "RRRRRR", "RRRRRR",
            cmd(Kind.RENAME_COLUMN, 0, 0), cmd(Kind.SET_PROPERTY, 4, 1)),
        row("property change", "a column's metrics mode set", "RRRRRR", "RMMMMM",
            cmd(Kind.SET_PROPERTY, 0, 0), cmd(Kind.SET_PROPERTY, 4, 1)));
  }

  @ParameterizedTest(name = "{0} then {1}")
  @MethodSource("metricsModes")
  void metricsModeOutcomes(
      String w, String r, String versioned, String byKey, Cmd landed, Cmd stale) {
    List<Cmd> prefix = new ArrayList<>(PREFIX);
    prefix.add(cmd(Kind.ADD_COLUMN, 0, 0));
    assertOutcomes(prefix, w, r, versioned, landed, stale);
    TestRebaseProperties.withPropertyMerge(true,
        () -> assertOutcomes(prefix, w, r + ", by key", byKey, landed, stale));
  }

  /**
   * A table's first commits: R read the table before it had a snapshot, and W gave main its first
   * head, so R's snapshot has no parent. Moved onto main, which the table has where it lands, it
   * starts a fresh history there, as a replace's does: a reset, which Iceberg commits once
   * ({@link TableChange}). On a branch the table lacks, Iceberg's retry starts it from main's head
   * (its totals from 0, the branch having none), which is how the merge finalizes it.
   */
  static Stream<Arguments> firstCommits() {
    return Stream.of(
        row("first append", "first append to a new branch", "RRMMMM",
            cmd(Kind.FAST_APPEND, 0, 1), cmd(Kind.BRANCH_APPEND, 0, 2)),
        row("first append", "first append", "RRRRRR",
            cmd(Kind.FAST_APPEND, 0, 1), cmd(Kind.FAST_APPEND, 0, 2)),
        // the table's schema, spec (identity cat) and sort order, with an append
        row("first append", "replace", "RRRRRR",
            cmd(Kind.FAST_APPEND, 0, 1), new Cmd(Kind.REPLACE, 0, 1, 1)));
  }

  @ParameterizedTest(name = "{0} then {1}, on an empty table")
  @MethodSource("firstCommits")
  void firstCommitOutcomes(String w, String r, String expected, Cmd landed, Cmd stale) {
    assertOutcomes(List.of(), w, r, expected, landed, stale);
  }

  private static void assertOutcomes(
      List<Cmd> prefix, String w, String r, String expected, Cmd landed, Cmd stale) {
    List<String> actual = new ArrayList<>();
    for (String encoding : LocalCatalogMode.ENCODINGS) {
      String outcome = TestRebaseProperties.verify(
          encoding, 2, true, LocalCatalogMode.APPEND_ML, prefix, List.of(landed), stale)[0];
      actual.add(code(outcome));
    }
    assertThat(String.join("", actual))
        .as("%s then %s, under %s", w, r, LocalCatalogMode.ENCODINGS)
        .isEqualTo(expected);
  }

  private static String code(String outcome) {
    if (outcome.startsWith("admitted")) {
      return "M";
    } else if (outcome.startsWith("conflict, repaired")) {
      return "R";
    } else if (outcome.startsWith("conflict, confirmed")) {
      return "F";
    } else if (outcome.startsWith("conflict, not retried")) {
      return "O";
    }
    return "?(" + outcome + ")";
  }

  private static Arguments row(String w, String r, String expected, Cmd landed, Cmd stale) {
    return Arguments.of(w, r, expected, landed, stale);
  }

  private static Arguments row(
      String w, String r, String versioned, String byKey, Cmd landed, Cmd stale) {
    return Arguments.of(w, r, versioned, byKey, landed, stale);
  }

  /** A command with operands {@code b} and {@code c} ({@code a} picks transaction sizes only). */
  private static Cmd cmd(Kind kind, int b, int c) {
    return new Cmd(kind, 0, b, c);
  }
}
