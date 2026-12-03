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
package org.apache.iceberg.io.flink;

import static org.apache.iceberg.io.flink.Flinks.assertAlike;
import static org.apache.iceberg.io.flink.Flinks.batch;
import static org.apache.iceberg.io.flink.Flinks.exec;
import static org.apache.iceberg.io.flink.Flinks.exists;
import static org.apache.iceberg.io.flink.Flinks.query;
import static org.apache.iceberg.io.flink.Flinks.readable;
import static org.apache.iceberg.io.flink.Flinks.sorted;
import static org.apache.iceberg.io.flink.Flinks.storeFiles;
import static org.apache.iceberg.io.flink.Flinks.table;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.IntConsumer;
import java.util.function.Supplier;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.maintenance.api.ConvertEqualityDeletes;
import org.apache.iceberg.flink.maintenance.api.DeleteOrphanFiles;
import org.apache.iceberg.flink.maintenance.api.ExpireSnapshots;
import org.apache.iceberg.flink.maintenance.api.MaintenanceTaskBuilder;
import org.apache.iceberg.flink.maintenance.api.RewriteDataFiles;
import org.apache.iceberg.flink.maintenance.api.TableMaintenance;
import org.apache.iceberg.flink.maintenance.operator.FileUriKeySelector;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.flink.Flinks.Kind;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Flink's table maintenance ({@link TableMaintenance}), as a job of its own beside the writers: a
 * monitor source watches the table and triggers each task on the commits or the interval it is
 * scheduled on, with Flink's own coordination for its lock.
 */
@ExtendWith(UnclosedFileIOs.class)
class MaintenanceIT {

  private static void put(Kind kind, String location) {
    try (OutputStream out = Flinks.store(kind).newOutputFile(location).createOrOverwrite()) {
      out.write(new byte[] {1, 2, 3});
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Runs {@code tasks} in a maintenance job on {@code database.name} of {@code kind} and waits
   * until nothing is {@code pending} (which says what is); fails if the job does. Until then, it
   * makes up to three commits ({@code commit} with 0, 1, 2), half a second apart, which a task
   * scheduled on commits sees once the job runs. A check that reads a file the job deletes as it
   * reads (a manifest of a snapshot an expiry removed after the check loaded the table) is still
   * waiting: it read a version the job had superseded, as a reader of any catalog may. A file a
   * version the table keeps still reaches fails every later check, and the job's deadline.
   */
  private static void maintain(
      Kind kind,
      String database,
      String name,
      List<MaintenanceTaskBuilder<?>> tasks,
      IntConsumer commit,
      Supplier<String> pending)
      throws Exception {
    String catalogs = kind.job();
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(Flinks.configuration());
    // as a maintenance job runs: its delete stage deletes at each checkpoint's barrier
    env.enableCheckpointing(200);
    TableMaintenance.Builder maintenance =
        TableMaintenance.forTable(
                env,
                TableLoader.fromCatalog(
                    kind.jobLoader(catalogs), TableIdentifier.of(database, name)))
            .uidSuffix(kind.catalog + "-" + name)
            .rateLimit(Duration.ofMillis(200))
            .lockCheckDelay(Duration.ofMillis(200));
    tasks.forEach(maintenance::add);
    maintenance.append();
    JobClient job = env.executeAsync("maintenance of " + kind.name(database, name));
    try {
      long deadline = System.currentTimeMillis() + 180_000;
      int commits = 0;
      String waiting;
      while (!(waiting = check(pending)).isEmpty()) {
        JobStatus status = job.getJobStatus().get();
        if (status.isTerminalState()) {
          job.getJobExecutionResult().get(); // throws the job's failure
          throw new AssertionError("the maintenance job ended: " + status);
        }
        assertThat(System.currentTimeMillis())
            .as(
                "%s: maintenance done within three minutes (%d commits), waiting for %s",
                kind, commits, waiting)
            .isLessThan(deadline);
        if (commit != null && commits < 3) {
          commit.accept(commits);
          commits += 1;
        }
        Thread.sleep(500);
      }
    } finally {
      // a job that ended has nothing to cancel, and its cluster is gone
      if (!job.getJobStatus().get().isTerminalState()) {
        job.cancel().get();
      }
    }
    CountedAtomicFileIO.assertJobClosedItsCatalogs(kind, catalogs);
  }

  /** What is pending, or that the check read a file the job deleted as it read. */
  private static String check(Supplier<String> pending) {
    try {
      return pending.get();
    } catch (NotFoundException e) {
      return "a check that read a file the job deleted: " + e.getMessage();
    }
  }

  /** Every data and delete file the table's snapshots reach, and its manifests. */
  private static Set<String> reachable(Table table) {
    Set<String> files = new TreeSet<>();
    for (Snapshot snapshot : table.snapshots()) {
      snapshot.allManifests(table.io()).forEach(m -> files.add(m.path()));
      try (CloseableIterable<FileScanTask> tasks =
          table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
        for (FileScanTask task : tasks) {
          files.add(task.file().location());
          task.deletes().stream().map(ContentFile::location).forEach(files::add);
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    return files;
  }

  /** The files under the table's data directory that none of its snapshots reaches. */
  private static Set<String> unreachableData(Kind kind, String database, String name) {
    Table table = table(kind, database, name);
    Set<String> data = new TreeSet<>(storeFiles(kind, table.location() + "/data/"));
    data.removeAll(reachable(table));
    return data;
  }

  /**
   * DeleteOrphanFiles deletes the files under the table's location that none of its snapshots or
   * metadata reaches, listing by prefix through the table's FileIO (its default), and nothing else.
   * Its list of the table's metadata files skips a snapshot with no manifest list location, as an
   * inline list has none, without a warning (docs/ICEBERG_ISSUES.md C37: on 1.12.0 its key selector
   * warned, with a stack trace, of each such snapshot on each run).
   */
  @Test
  void deleteOrphanFilesDeletesExactlyTheOrphans() throws Exception {
    for (Kind kind : Flinks.FILEIO) {
      TableEnvironment env = batch();
      String t = kind.name("orphans", "stock");
      exec(env, "CREATE DATABASE %s.orphans", kind.catalog);
      exec(
          env,
          "CREATE TABLE %s (id INT, region STRING) PARTITIONED BY (region) "
              + "WITH ('format-version'='2')",
          t);
      for (int i = 0; i < 4; i++) {
        exec(env, "INSERT INTO %s VALUES (%d, 'eu'), (%d, 'us')", t, 2 * i, 2 * i + 1);
      }
      String location = table(kind, "orphans", "stock").location();
      Set<String> orphans =
          new TreeSet<>(
              List.of(
                  location + "/data/region=eu/orphan-data.parquet",
                  location + "/metadata/orphan-manifest.avro",
                  location + "/metadata/snap-orphan-list.avro",
                  location + "/metadata/00099-orphan.metadata.json"));
      orphans.forEach(orphan -> put(kind, orphan));
      Set<String> before = storeFiles(kind, location + "/");

      // The store records no creation times, so every file is older than any minimum age, and a
      // file a commit wrote and has not yet committed is an orphan to a listing: the job runs on
      // an interval, and nothing commits as it runs.
      try (Warnings warnings = Warnings.of(FileUriKeySelector.class)) {
        maintain(
            kind,
            "orphans",
            "stock",
            List.of(
                DeleteOrphanFiles.builder()
                    .minAge(Duration.ZERO)
                    .scheduleOnInterval(Duration.ofMillis(200))),
            null,
            () ->
                String.join(
                    ", ", orphans.stream().filter(orphan -> exists(kind, orphan)).toList()));
        assertThat(warnings.events())
            .as("Iceberg issue C37 is back: see docs/ICEBERG_ISSUES.md (%s)", kind)
            .isEmpty();
      }

      Set<String> kept = new HashSet<>(before);
      kept.removeAll(orphans);
      assertThat(storeFiles(kind, location + "/"))
          .as("%s: what was there and is left", kind)
          .containsAll(kept);
      Table maintained = table(kind, "orphans", "stock");
      assertThat(reachable(maintained))
          .as("%s: every file the table reaches", kind)
          .allMatch(file -> readable(kind, maintained, file));
      assertThat(sorted(query(env, "SELECT id FROM %s", t)))
          .as("%s: the table", kind)
          .containsExactly("[0]", "[1]", "[2]", "[3]", "[4]", "[5]", "[6]", "[7]");
    }
  }

  /** What a table still lacks of {@code expected}, as text: nothing when it has it all. */
  private static String lacking(Kind kind, String t, List<String> checks) {
    List<String> waiting = new ArrayList<>();
    for (int i = 0; i < checks.size(); i += 2) {
      List<String> actual = query(batch(), checks.get(i), t);
      if (!actual.toString().equals(checks.get(i + 1))) {
        waiting.add(checks.get(i) + " = " + checks.get(i + 1) + ": " + actual);
      }
    }
    return String.join("; ", waiting);
  }

  /**
   * RewriteDataFiles, then ExpireSnapshots, each in a job of its own on every commit. Flink's
   * monitor does not count a compaction's commit (a replace) as one, so each job ends where the
   * table's last commit leaves it: the compaction with the table in one data file, the expiry with
   * its last two snapshots, its cleanup having deleted the small files the compaction replaced, so
   * every data file left is one a snapshot reaches.
   */
  @Test
  void compactionThenExpiry() {
    assertAlike(
        kind -> {
          TableEnvironment env = batch();
          String t = kind.name("compaction", "readings");
          String files = kind.name("compaction", "`readings$files`");
          exec(env, "CREATE DATABASE %s.compaction", kind.catalog);
          exec(env, "CREATE TABLE %s (id INT, data STRING) WITH ('format-version'='2')", t);
          for (int i = 0; i < 8; i++) {
            exec(env, "INSERT INTO %s VALUES (%d, 'r%d')", t, i, i);
          }
          try {
            maintain(
                kind,
                "compaction",
                "readings",
                List.of(RewriteDataFiles.builder().scheduleOnCommitCount(1).rewriteAll(true)),
                i -> exec(env, "INSERT INTO %s VALUES (%d, 'late')", t, 100 + i),
                () -> {
                  Snapshot current = table(kind, "compaction", "readings").currentSnapshot();
                  String last =
                      current != null && "replace".equals(current.operation())
                          ? ""
                          : "a compaction last; ";
                  return (last
                          + lacking(
                              kind,
                              t,
                              List.of(
                                  "SELECT count(*) FROM %s",
                                  "[[11]]", "SELECT count(*) FROM " + files, "[[1]]")))
                      .replaceAll("; $", "");
                });
            maintain(
                kind,
                "compaction",
                "readings",
                List.of(
                    ExpireSnapshots.builder()
                        .scheduleOnCommitCount(1)
                        .maxSnapshotAge(Duration.ZERO)
                        .retainLast(2)),
                i -> exec(env, "INSERT INTO %s VALUES (%d, 'later')", t, 200 + i),
                () -> {
                  List<String> waiting = new ArrayList<>();
                  int snapshots = Iterables.size(table(kind, "compaction", "readings").snapshots());
                  if (snapshots != 2) {
                    waiting.add("two snapshots: " + snapshots);
                  }
                  String rows =
                      lacking(
                          kind,
                          t,
                          List.of(
                              "SELECT count(*) FROM %s",
                              "[[14]]", "SELECT count(*) FROM " + files, "[[4]]"));
                  if (!rows.isEmpty()) {
                    waiting.add(rows);
                  }
                  Set<String> unreachable = unreachableData(kind, "compaction", "readings");
                  if (!unreachable.isEmpty()) {
                    waiting.add("no unreachable data: " + unreachable);
                  }
                  return String.join("; ", waiting);
                });
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
          List<String> lines = new ArrayList<>();
          lines.add("rows " + sorted(query(env, "SELECT * FROM %s", t)));
          lines.add("unreachable " + unreachableData(kind, "compaction", "readings"));
          Table maintained = table(kind, "compaction", "readings");
          assertThat(reachable(maintained))
              .as("%s: every file the table reaches", kind)
              .allMatch(file -> readable(kind, maintained, file));
          return lines;
        });
  }

  /**
   * ConvertEqualityDeletes on a v3 table: upserts to a staging branch write equality deletes, and
   * the conversion commits their rows to main with deletion vectors, so main holds none.
   */
  @Test
  void equalityDeletesConvertToDeletionVectors() {
    assertAlike(
        kind -> {
          TableEnvironment env = batch();
          String t = kind.name("conversion", "accounts");
          exec(env, "CREATE DATABASE %s.conversion", kind.catalog);
          exec(
              env,
              "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY (id) NOT ENFORCED) "
                  + "WITH ('format-version'='3')",
              t);
          exec(env, "INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", t);
          table(kind, "conversion", "accounts").manageSnapshots().createBranch("staging").commit();
          exec(
              env,
              "INSERT INTO %s /*+ OPTIONS('branch'='staging', 'upsert-enabled'='true') */ "
                  + "VALUES (1, 'a2'), (4, 'd')",
              t);
          exec(
              env,
              "INSERT INTO %s /*+ OPTIONS('branch'='staging', 'upsert-enabled'='true') */ "
                  + "VALUES (2, 'b2')",
              t);
          List<String> expected = List.of("[1,a2]", "[2,b2]", "[3,c]", "[4,d]");
          try {
            maintain(
                kind,
                "conversion",
                "accounts",
                List.of(
                    ConvertEqualityDeletes.builder()
                        .scheduleOnInterval(Duration.ofMillis(200))
                        .stagingBranch("staging")
                        .targetBranch(SnapshotRef.MAIN_BRANCH)
                        .equalityFieldColumns(List.of("id"))),
                null,
                () -> {
                  List<String> rows = sorted(query(env, "SELECT * FROM %s", t));
                  return rows.equals(expected) ? "" : "main's rows " + expected + ": " + rows;
                });
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
          String deletes = kind.name("conversion", "`accounts$delete_files`");
          List<String> lines = new ArrayList<>();
          lines.add("rows " + sorted(query(env, "SELECT * FROM %s", t)));
          lines.add(
              "deletes on main "
                  + sorted(query(env, "SELECT content, file_format FROM %s", deletes)));
          return lines;
        });
  }
}
