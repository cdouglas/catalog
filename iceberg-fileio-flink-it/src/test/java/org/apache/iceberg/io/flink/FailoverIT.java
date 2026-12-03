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

import static org.apache.iceberg.io.flink.Flinks.DIR;
import static org.apache.iceberg.io.flink.Flinks.assertAlike;
import static org.apache.iceberg.io.flink.Flinks.assertSealed;
import static org.apache.iceberg.io.flink.Flinks.batch;
import static org.apache.iceberg.io.flink.Flinks.exec;
import static org.apache.iceberg.io.flink.Flinks.query;
import static org.apache.iceberg.io.flink.Flinks.table;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.io.flink.Flinks.Kind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Exactly once across a restart: a DataStream job appending through Iceberg's {@link FlinkSink},
 * cancelled after some of its checkpoints committed, restarts from its last retained checkpoint
 * after other writers committed a dozen snapshots, which push its commits behind FileIOCatalog's
 * sealing line. As it restores, the sink's committer walks the table's history back to the last
 * checkpoint its job committed ({@code SinkUtil.getMaxCommittedCheckpointId}, through {@code
 * table.snapshot(parentId)}), so that it commits a restored checkpoint once: through the sealed
 * snapshots, which a load of an inline table reads from their pages.
 */
@ExtendWith(UnclosedFileIOs.class)
class FailoverIT {

  private static final long ROWS = 2000;
  private static final int OTHERS = 12;

  /** A pause per row, so that the job spans many checkpoints. */
  private static final class Slow implements MapFunction<Long, RowData> {
    @Override
    public RowData map(Long value) throws Exception {
      Thread.sleep(3);
      return GenericRowData.of(value);
    }
  }

  private static JobClient start(Kind kind, String checkpoints, String restoreFrom)
      throws Exception {
    Configuration conf = Flinks.configuration();
    conf.setString("execution.checkpointing.dir", "file://" + checkpoints);
    conf.setString(
        "execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION");
    if (restoreFrom != null) {
      conf.setString("execution.state-recovery.path", restoreFrom);
    }
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
    env.enableCheckpointing(200);
    DataStream<RowData> rows =
        env.fromSequence(0, ROWS - 1)
            .uid("numbers")
            .map(new Slow())
            .uid("slow")
            .returns(InternalTypeInfo.of(RowType.of(new BigIntType())));
    FlinkSink.forRowData(rows)
        .tableLoader(kind.tableLoader("failover", "numbers"))
        .uidPrefix("sink")
        .append();
    return env.executeAsync("numbers into " + kind.name("failover", "numbers"));
  }

  private static long jobCommits(Kind kind) {
    long commits = 0;
    for (Snapshot snapshot : table(kind, "failover", "numbers").snapshots()) {
      if (snapshot.summary().containsKey("flink.job-id")) {
        commits += 1;
      }
    }
    return commits;
  }

  /** The newest checkpoint retained under {@code checkpoints}. */
  private static String latestCheckpoint(String checkpoints) {
    try (Stream<Path> files = Files.walk(Paths.get(checkpoints))) {
      return files
          .filter(path -> path.getFileName().toString().equals("_metadata"))
          .map(Path::getParent)
          .filter(dir -> dir.getFileName().toString().startsWith("chk-"))
          .max(
              Comparator.comparingInt(
                  dir -> Integer.parseInt(dir.getFileName().toString().substring(4))))
          .map(Path::toString)
          .orElseThrow(() -> new AssertionError("no retained checkpoint under " + checkpoints));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Test
  void aRestartedJobCommitsEachRowOnce() {
    assertAlike(
        kind -> {
          TableEnvironment env = batch();
          exec(env, "CREATE DATABASE %s.failover", kind.catalog);
          exec(
              env,
              "CREATE TABLE %s (id BIGINT) WITH ('format-version'='2')",
              kind.name("failover", "numbers"));
          String checkpoints = DIR + "/checkpoints-" + kind.store;
          try {
            JobClient first = start(kind, checkpoints, null);
            long deadline = System.currentTimeMillis() + 120_000;
            while (jobCommits(kind) < 2) {
              assertThat(first.getJobStatus().get().isTerminalState())
                  .as("%s: the first job still runs", kind)
                  .isFalse();
              assertThat(System.currentTimeMillis())
                  .as("%s: two commits", kind)
                  .isLessThan(deadline);
              Thread.sleep(100);
            }
            first.cancel().get();
            long committedBefore = jobCommits(kind);

            for (int i = 0; i < OTHERS; i++) {
              exec(env, "INSERT INTO %s VALUES (%d)", kind.name("failover", "numbers"), -1 - i);
            }

            assertSealed(kind);
            JobClient second = start(kind, checkpoints, latestCheckpoint(checkpoints));
            second.getJobExecutionResult().get();
            List<String> rows =
                query(
                    env,
                    "SELECT count(*), count(DISTINCT id), min(id), max(id) FROM %s WHERE id >= 0",
                    kind.name("failover", "numbers"));
            List<String> others =
                query(
                    env, "SELECT count(*) FROM %s WHERE id < 0", kind.name("failover", "numbers"));
            // in every catalog alike, a job that started afresh would append its rows again
            assertThat(rows)
                .as("%s: each row once", kind)
                .containsExactly(String.format("[%d,%d,0,%d]", ROWS, ROWS, ROWS - 1));
            assertThat(others)
                .as("%s: the other writers' rows", kind)
                .containsExactly("[" + OTHERS + "]");
            List<String> lines = new ArrayList<>();
            lines.add("rows " + rows);
            lines.add("others " + others);
            assertThat(jobCommits(kind))
                .as("%s: the second job committed", kind)
                .isGreaterThan(committedBefore);
            return lines;
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }
}
