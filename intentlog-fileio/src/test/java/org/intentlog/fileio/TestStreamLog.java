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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.intentlog.LogConflictException;
import org.intentlog.LogGapException;
import org.intentlog.LogTail;
import org.intentlog.LogView;
import org.intentlog.memory.InMemoryRecordStreams;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.UuidV7;
import org.junit.jupiter.api.Test;

/** The stream log's own rules (docs/KAFKA_LOG.md), beyond the SPI's contract. */
class TestStreamLog {

  private static final String LOCATION = "mem:///warehouse/catalog";

  private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
  private final InMemoryRecordStreams streams = new InMemoryRecordStreams(1L << 20, 11L);
  private final AtomicLong now = new AtomicLong(1_000_000L);

  private StreamLog log(StreamLog.Options options) {
    return new StreamLog(AtomicFileLog.streamed(io, LOCATION, () -> 42L, false), streams,
        options.withClock(now::get));
  }

  private StreamLog log() {
    return log(StreamLog.Options.defaults());
  }

  private static byte[] checkpoint(UUID logId, String state, LogTail at) {
    return LogEnvelope.encodeCheckpoint(logId, new byte[0],
        state.getBytes(StandardCharsets.UTF_8), at.position());
  }

  private static byte[] record() {
    return LogEnvelope.encodeRecord(UuidV7.newUuidV7(), new byte[] {1});
  }

  private static void create(StreamLog log, UUID logId) {
    LogTail absent = log.probe();
    log.putCheckpoint(absent, checkpoint(logId, "first", absent));
  }

  /** K1: a log's stream is named after its id, and holds its records from offset 0. */
  @Test
  void aLogsStreamIsNamedAfterItsId() {
    StreamLog log = log();
    UUID id = UuidV7.newUuidV7();
    create(log, id);
    assertThat(log.stream().name()).isEqualTo("batavia-" + id);
    log.append(record(), null);
    assertThat(streams.landed()).singleElement()
        .satisfies(l -> assertThat(l.offset()).isZero());
  }

  /**
   * A creator that loses the catalog object to another log, after it created its stream, deletes
   * the stream, which no catalog object names; the winner's stream stays.
   */
  @Test
  void aCreatorThatLosesDeletesItsStream() {
    StreamLog winner = log();
    StreamLog loser = log();
    LogTail absent = loser.probe();
    UUID other = UuidV7.newUuidV7();
    boolean[] raced = {false};
    // the winner creates the log as the loser creates its stream, before its catalog object
    streams.intercept((op, name) -> {
      if (op == InMemoryRecordStreams.Op.CREATE && name.equals("batavia-" + other) && !raced[0]) {
        raced[0] = true;
        create(winner, UuidV7.newUuidV7());
      }
      return InMemoryRecordStreams.Fault.NONE;
    });
    assertThatThrownBy(() -> loser.putCheckpoint(absent, checkpoint(other, "other", absent)))
        .isInstanceOf(LogConflictException.class);
    streams.intercept(null);
    assertThat(raced[0]).isTrue();
    assertThat(streams.names()).containsExactly(winner.stream().name());
  }

  /**
   * A read through a write that finds the stream short of its record, a fetch from a broker that
   * lags, fetches again until it has it (P3), rather than return without it.
   */
  @Test
  void aReadThroughAWriteWaitsForItsRecord() {
    StreamLog log = log();
    create(log, UuidV7.newUuidV7());
    LogTail since = log.read().tail();
    org.intentlog.Receipt receipt = log.append(record(), null);
    int[] fetches = {0};
    streams.intercept((op, name) -> op == InMemoryRecordStreams.Op.FETCH && fetches[0]++ == 0
        ? InMemoryRecordStreams.Fault.LAGGING : InMemoryRecordStreams.Fault.NONE);
    assertThat(log.readThrough(receipt, since, Duration.ofSeconds(1)).records()).hasSize(1);
    assertThat(fetches[0]).isEqualTo(2);
  }

  /** A log is created only in a stream no one has written to. */
  @Test
  void aLogIsCreatedOnlyInAStreamNoOneWroteTo() {
    streams.create("given");
    streams.append("given", record());
    StreamLog log = log(StreamLog.Options.defaults().withStream("given"));
    assertThatThrownBy(() -> create(log, UuidV7.newUuidV7()))
        .isInstanceOf(IllegalStateException.class).hasMessageContaining("has records");
    assertThat(io.bytes(LOCATION)).isNull();
  }

  /**
   * K10: a stream deleted and created again under the log's name fails a read: a fresh log finds
   * its id changed, and one that checked the id before finds the stream ending before a position
   * it read.
   */
  @Test
  void aStreamCreatedAgainFailsTheRead() {
    StreamLog log = log();
    create(log, UuidV7.newUuidV7());
    log.append(record(), null);
    log.append(record(), null);
    LogView read = log.read();
    String name = log.stream().name();
    streams.delete(name);
    streams.create(name);
    assertThatThrownBy(() -> log().read()).isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("created again");
    assertThatThrownBy(() -> log.readAfter(read.tail())).isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("created again");
  }

  /** K4: a fetch whose offsets skip one fails the read; no replica is short of a record. */
  @Test
  void aFetchThatSkipsAnOffsetFailsTheRead() {
    StreamLog log = log();
    create(log, UuidV7.newUuidV7());
    log.append(record(), null);
    log.append(record(), null);
    streams.intercept((op, name) -> op == InMemoryRecordStreams.Op.FETCH
        ? InMemoryRecordStreams.Fault.GAP : InMemoryRecordStreams.Fault.NONE);
    assertThatThrownBy(log::read).isInstanceOf(LogGapException.class);
  }

  /**
   * K7: a trim deletes the records before the checkpoint's position that the stream appended at
   * least T ago, and none after the checkpoint (P5).
   */
  @Test
  void aTrimLagsByT() {
    StreamLog log = log(StreamLog.Options.defaults().withTrimLagMs(1_000L));
    streams.clock(now::get);
    create(log, UuidV7.newUuidV7());
    log.append(record(), null);
    log.append(record(), null);
    now.addAndGet(5_000L);
    log.append(record(), null); // at offset 2, younger than T
    log.append(record(), null);
    LogView read = log.read();
    log.putCheckpoint(read.tail(), log.read().checkpoint().orElseThrow());
    log.trim(read.tail());
    assertThat(streams.startOffset(log.stream().name())).isEqualTo(2L);
    now.addAndGet(5_000L);
    log.trim(read.tail());
    assertThat(streams.startOffset(log.stream().name())).isEqualTo(4L);
    log.append(record(), null);
    assertThat(log.read().records()).hasSize(1);
  }

  /** K7: by default a trim deletes nothing, however old the records its checkpoint covers. */
  @Test
  void byDefaultATrimDeletesNothing() {
    StreamLog log = log();
    streams.clock(now::get);
    create(log, UuidV7.newUuidV7());
    log.append(record(), null);
    LogView read = log.read();
    log.putCheckpoint(read.tail(), log.read().checkpoint().orElseThrow());
    now.addAndGet(365L * 24 * 3600 * 1000);
    log.trim(read.tail());
    assertThat(streams.startOffset(log.stream().name())).isZero();
  }

  /** P5: a trim no checkpoint covers is refused, whatever the lag. */
  @Test
  void aTrimPastTheCheckpointIsRefused() {
    StreamLog log = log(StreamLog.Options.defaults().withTrimLagMs(-1L));
    create(log, UuidV7.newUuidV7());
    log.append(record(), null);
    LogTail tail = log.read().tail();
    assertThatThrownBy(() -> log.trim(tail)).isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("P5");
    assertThat(streams.startOffset(log.stream().name())).isZero();
    assertThat(log.readThrough(log.append(record(), null), Duration.ZERO).records()).hasSize(2);
  }
}
