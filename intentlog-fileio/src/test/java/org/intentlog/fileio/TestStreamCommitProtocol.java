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
package org.intentlog.fileio;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.statistics.Statistics;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.intentlog.memory.InMemoryRecordStreams;
import org.intentlog.testkit.CommitProtocol;

/**
 * The commit-protocol fuzzer on the stream log (docs/KAFKA_LOG.md): one to three instances, each
 * with its own stale catalog object and its own trim lag, over a stream in memory that fails,
 * loses replies, delays appends, lags and skips, and a catalog object and pages that fail as the
 * one-object log's do.
 */
class TestStreamCommitProtocol {

  @Property(tries = 2000)
  void commitsAreHonestAndCopiesNeverApply(
      @ForAll("instances") int instances,
      @ForAll("lags") List<Long> lags,
      @ForAll long seed,
      @ForAll("settings") CommitProtocol.Settings settings,
      @ForAll("schedules") List<CommitProtocol.Cmd> schedule) {
    run(instances, lags, seed, settings, schedule);
  }

  static void run(int instances, List<Long> lags, long seed, CommitProtocol.Settings settings,
      List<CommitProtocol.Cmd> schedule) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    SplittableRandom random = new SplittableRandom(seed);
    InMemoryRecordStreams streams = new InMemoryRecordStreams(1L << 20, random.nextLong());
    StreamLogHarness.Clock clock = new StreamLogHarness.Clock();
    List<StreamLog> logs = new ArrayList<>();
    // the writers' instances, then the oracle's
    for (int i = 0; i <= instances; i++) {
      long lag = lags.get(i % lags.size());
      if (i < instances) {
        Statistics.label("trim lag").collect(lag == StreamLog.NEVER ? "never" : String.valueOf(lag));
      }
      AtomicFileLog catalog =
          AtomicFileLog.streamed(io, "mem:///log", random.split()::nextLong, false);
      logs.add(new StreamLog(catalog, streams,
          StreamLog.Options.defaults().withTrimLagMs(lag).withClock(clock)));
    }
    StreamLog oracle = logs.remove(instances);
    StreamLogHarness harness = new StreamLogHarness(io, streams, "mem:///log", logs, oracle, clock,
        random.nextLong(), CommitProtocol.MACHINE);
    CommitProtocol.run(harness, settings, schedule);
    // docs/KAFKA_LOG.md "Catching up": readers far behind a checkpoint read from it
    long[] catchUps = harness.catchUps();
    Statistics.label("catch-ups").collect(catchUps[1] > 0 ? "read from a newer checkpoint"
        : catchUps[0] > 0 ? "looked, found none past the reader" : "none");
  }

  /** One to three instances sharing the log. */
  @Provide
  Arbitrary<Integer> instances() {
    return Arbitraries.of(1, 2, 3);
  }

  /**
   * Each instance's trim lag T: never (the default: it deletes nothing), none (-1: the trim follows
   * the checkpoint), or a few or many of the schedule's steps (each advances its clock by 1 ms or
   * more).
   */
  @Provide
  Arbitrary<List<Long>> lags() {
    return Arbitraries.of(StreamLog.NEVER, -1L, 0L, 20L, 200L).list().ofSize(3);
  }

  @Provide
  Arbitrary<CommitProtocol.Settings> settings() {
    return CommitProtocol.settings();
  }

  @Provide
  Arbitrary<List<CommitProtocol.Cmd>> schedules() {
    return CommitProtocol.schedules();
  }
}
