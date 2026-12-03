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
import static org.apache.iceberg.io.flink.Flinks.assertStorage;
import static org.apache.iceberg.io.flink.Flinks.batch;
import static org.apache.iceberg.io.flink.Flinks.exec;
import static org.apache.iceberg.io.flink.Flinks.query;
import static org.apache.iceberg.io.flink.Flinks.sorted;
import static org.apache.iceberg.io.flink.Flinks.table;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.util.Collector;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.sink.dynamic.DynamicIcebergSink;
import org.apache.iceberg.flink.sink.dynamic.DynamicRecord;
import org.apache.iceberg.flink.sink.dynamic.DynamicRecordGenerator;
import org.apache.iceberg.io.flink.Flinks.Kind;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Flink's dynamic sink ({@link DynamicIcebergSink}): records route themselves to tables, which the
 * sink creates when they are missing and whose schemas it evolves when a record brings a new
 * column, from each parallel generator as its records come, so two generators create a table or add
 * its column at once and one of them loses (an {@code AlreadyExistsException}, a {@code
 * CommitFailedException}) and reloads.
 */
@ExtendWith(UnclosedFileIOs.class)
class DynamicSinkIT {

  private static final long ROWS = 600;
  private static final int TABLES = 3;

  private static final Schema NARROW =
      new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()));
  private static final Schema WIDE =
      new Schema(
          Types.NestedField.optional(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "label", Types.StringType.get()));

  /** Number {@code n} to table {@code t<n % 3>}, with a label from the second half on. */
  private static final class Route implements DynamicRecordGenerator<Long> {
    @Override
    public void generate(Long n, Collector<DynamicRecord> out) {
      boolean wide = n >= ROWS / 2;
      out.collect(
          new DynamicRecord(
              TableIdentifier.of("routed", "t" + (n % TABLES)),
              "main",
              wide ? WIDE : NARROW,
              wide ? GenericRowData.of(n, StringData.fromString("l" + n)) : GenericRowData.of(n),
              PartitionSpec.unpartitioned(),
              DistributionMode.NONE,
              2));
    }
  }

  @Test
  void routedRecordsCreateAndEvolveTheirTables() {
    assertAlike(
        kind -> {
          TableEnvironment env = batch();
          exec(env, "CREATE DATABASE %s.routed", kind.catalog);
          try {
            run(kind);
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
          List<String> lines = new ArrayList<>();
          lines.add("tables " + sorted(query(env, "SHOW TABLES IN %s.routed", kind.catalog)));
          for (int i = 0; i < TABLES; i++) {
            String name = "t" + i;
            String t = kind.name("routed", name);
            lines.add(name + " schema " + table(kind, "routed", name).schema().asStruct());
            lines.add(
                name
                    + " "
                    + query(
                        env,
                        "SELECT count(*), count(DISTINCT id), count(label), min(id), max(id) "
                            + "FROM %s",
                        t));
            assertStorage(kind, "routed", name);
          }
          return lines;
        });
  }

  private static void run(Kind kind) throws Exception {
    String job = kind.job();
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(Flinks.configuration());
    env.enableCheckpointing(200);
    env.setParallelism(2);
    DynamicIcebergSink.forInput(env.fromSequence(0, ROWS - 1))
        .generator(new Route())
        .catalogLoader(kind.jobLoader(job))
        .writeParallelism(2)
        .immediateTableUpdate(true)
        .append();
    env.execute("routed into " + kind.catalog + ".routed");
    CountedAtomicFileIO.assertJobClosedItsCatalogs(kind, job);
  }
}
