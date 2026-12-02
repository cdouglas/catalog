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

import static org.apache.iceberg.io.flink.Flinks.batch;
import static org.apache.iceberg.io.flink.Flinks.exec;
import static org.apache.iceberg.io.flink.Flinks.exists;
import static org.apache.iceberg.io.flink.Flinks.query;
import static org.apache.iceberg.io.flink.Flinks.sorted;
import static org.apache.iceberg.io.flink.Flinks.storeFiles;
import static org.apache.iceberg.io.flink.Flinks.table;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.maintenance.api.DeleteOrphanFiles;
import org.apache.iceberg.flink.maintenance.api.MaintenanceTaskBuilder;
import org.apache.iceberg.flink.maintenance.api.TableMaintenance;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.NamedInMemoryAtomicFileIO;
import org.apache.iceberg.io.flink.Flinks.Kind;
import org.junit.jupiter.api.Test;

/**
 * Flink's table maintenance ({@link TableMaintenance}), as a job of its own beside the writers: a
 * monitor source watches the table and triggers each task after the commits it is scheduled on,
 * with Flink's own coordination for its lock. Only FileIOCatalog runs it: the reference's
 * InMemoryFileIO cannot list, which orphan detection needs, so the modes are held to exact sets.
 */
class MaintenanceIT {

  private static void put(Kind kind, String location) {
    try (OutputStream out =
        NamedInMemoryAtomicFileIO.store(kind.store).newOutputFile(location).createOrOverwrite()) {
      out.write(new byte[] {1, 2, 3});
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Runs {@code task} in a maintenance job on {@code database.name} of {@code kind}, makes one
   * commit to trigger it, and waits until {@code done}; fails if the job does.
   */
  private static void maintain(
      Kind kind, String database, String name, MaintenanceTaskBuilder<?> task, BooleanSupplier done)
      throws Exception {
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(Flinks.configuration());
    TableMaintenance.forTable(env, kind.tableLoader(database, name))
        .uidSuffix(kind.catalog + "-" + name)
        .rateLimit(Duration.ofMillis(200))
        .lockCheckDelay(Duration.ofMillis(200))
        .add(task)
        .append();
    JobClient job = env.executeAsync("maintenance of " + kind.name(database, name));
    try {
      long deadline = System.currentTimeMillis() + 120_000;
      int commits = 0;
      while (!done.getAsBoolean()) {
        JobStatus status = job.getJobStatus().get();
        if (status.isTerminalState()) {
          job.getJobExecutionResult().get(); // throws the job's failure
          throw new AssertionError("the maintenance job ended: " + status);
        }
        assertThat(System.currentTimeMillis())
            .as("%s: maintenance done within two minutes (%d commits)", kind, commits)
            .isLessThan(deadline);
        if (commits < 3) {
          // a commit the monitor sees, after it started
          exec(batch(), "INSERT INTO %s VALUES (%d, 'us')", kind.name(database, name), 100 + commits);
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
  }

  /** Every data and delete file the table's snapshots reach, and its manifests. */
  private static Set<String> reachable(Table table) throws IOException {
    Set<String> files = new TreeSet<>();
    for (org.apache.iceberg.Snapshot snapshot : table.snapshots()) {
      snapshot.allManifests(table.io()).forEach(m -> files.add(m.path()));
      try (CloseableIterable<FileScanTask> tasks =
          table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
        for (FileScanTask task : tasks) {
          files.add(task.file().location());
          task.deletes().stream().map(ContentFile::location).forEach(files::add);
        }
      }
    }
    return files;
  }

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

      // the store records no creation times, so every file is older than any minimum age
      maintain(
          kind,
          "orphans",
          "stock",
          DeleteOrphanFiles.builder().minAge(Duration.ZERO).scheduleOnCommitCount(1),
          () -> orphans.stream().noneMatch(orphan -> exists(kind, orphan)));

      Set<String> kept = new HashSet<>(before);
      kept.removeAll(orphans);
      assertThat(storeFiles(kind, location + "/")).as("%s: what was there and is left", kind)
          .containsAll(kept);
      Table table = table(kind, "orphans", "stock");
      assertThat(reachable(table)).as("%s: every file the table reaches", kind)
          .allMatch(file -> exists(kind, file));
      assertThat(sorted(query(env, "SELECT id FROM %s WHERE id < 100", t)))
          .as("%s: the table", kind)
          .containsExactly("[0]", "[1]", "[2]", "[3]", "[4]", "[5]", "[6]", "[7]");
    }
  }
}
