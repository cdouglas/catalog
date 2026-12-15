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
  /**
   * K8: a log's records are bounded by its stream's limit, as the stream describes it, where that
   * is lower than the one this client creates streams with: another client created it with a
   * setting of its own, or it was altered since. A larger record is then refused before it is sent,
   * as too large, not sent and refused by the store.
   */
  @Test
  void aLogBoundsItsRecordsByItsStreamsLimit() {
    StreamLog creator = log();
    create(creator, UuidV7.newUuidV7());
    assertThat(creator.capabilities().maxRecordBytes()).isEqualTo(streams.maxRecordBytes());
    streams.limit(creator.stream().name(), 1L << 10);
    StreamLog log = log();
    log.read();
    assertThat(log.capabilities().maxRecordBytes()).isEqualTo(1L << 10);
    // a stream that takes larger records than this client sends: still the client's limit
    streams.limit(creator.stream().name(), 1L << 30);
    StreamLog another = log();
    another.read();
    assertThat(another.capabilities().maxRecordBytes()).isEqualTo(streams.maxRecordBytes());
  }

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

  /** Requests a test counts: the catalog object's (lookups and GETs) and the stream's fetches. */
  private final int[] objectReads = {0};
  private final int[] fetches = {0};

  /**
   * Counts them, on a store whose reads report the version they read (S3, ADLS: a read of the
   * catalog object is one GET; on GCS a lookup first).
   */
  private void countRequests() {
    io.setReadsRecordVersion(true);
    io.injectReadFaults(location -> {
      if (location.equals(LOCATION)) {
        objectReads[0]++;
      }
      return InMemoryAtomicFileIO.ReadFault.NONE;
    });
    streams.intercept((op, name) -> {
      if (op == InMemoryRecordStreams.Op.FETCH) {
        fetches[0]++;
      }
      return InMemoryRecordStreams.Fault.NONE;
    });
  }

  private void resetRequests() {
    objectReads[0] = 0;
    fetches[0] = 0;
  }

  private static void append(StreamLog log, int records) {
    for (int i = 0; i < records; i++) {
      log.append(record(), null);
    }
  }

  /** A checkpoint at the log's tail now. */
  private static LogTail checkpointNow(StreamLog log, UUID logId) {
    LogTail at = log.read().tail();
    log.putCheckpoint(at, checkpoint(logId, "at " + java.util.Arrays.toString(at.position()), at));
    return at;
  }

  /**
   * docs/KAFKA_LOG.md "Catching up": a reader further behind the stream's end than its hint, with
   * a checkpoint past its position, reads the catalog object and replays that checkpoint and the
   * records after it, not every record since its position; it learns how far behind it is from
   * the fetch it sends anyway, which then takes no record.
   */
  @Test
  void aReaderFarBehindReadsFromANewerCheckpoint() {
    StreamLog writer = log();
    UUID id = UuidV7.newUuidV7();
    create(writer, id);
    StreamLog reader = log();
    LogTail since = reader.read().tail();
    append(writer, 25);
    LogTail checkpointed = checkpointNow(writer, id);
    append(writer, 5);
    countRequests();

    LogView folded = reader.readAfter(since);
    assertThat(folded.checkpoint()).as("no hint: the records since").isEmpty();
    assertThat(folded.records()).hasSize(30);
    assertThat(objectReads[0]).isZero();
    assertThat(fetches[0]).isEqualTo(1);

    resetRequests();
    LogView caughtUp = reader.readAfter(since, 10L);
    assertThat(caughtUp.checkpoint()).hasValueSatisfying(
        c -> assertThat(c).isEqualTo(checkpoint(id, "at " + java.util.Arrays.toString(
            checkpointed.position()), checkpointed)));
    assertThat(caughtUp.start()).isEqualTo(checkpointed.position());
    assertThat(caughtUp.records()).hasSize(5).isEqualTo(folded.records().subList(25, 30));
    assertThat(caughtUp.tail().continues(since)).isTrue();
    assertThat(caughtUp.tail().position()).isEqualTo(folded.tail().position());
    assertThat(objectReads[0]).as("the catalog object, read once").isEqualTo(1);
    assertThat(fetches[0]).as("the fetch that found it behind, then from the checkpoint")
        .isEqualTo(2);
    assertThat(reader.catchUpLooks()).isEqualTo(1L);
    assertThat(reader.catchUps()).isEqualTo(1L);
  }

  /**
   * A reader within its hint of the stream's end folds the records since its position, and sends
   * no request more than a read without one: it never reads the catalog object.
   */
  @Test
  void aReaderWithinItsHintSendsNoRequestMore() {
    StreamLog writer = log();
    UUID id = UuidV7.newUuidV7();
    create(writer, id);
    StreamLog reader = log();
    LogTail since = reader.read().tail();
    append(writer, 10);
    checkpointNow(writer, id);
    countRequests();
    LogView after = reader.readAfter(since, 10L);
    assertThat(after.checkpoint()).isEmpty();
    assertThat(after.records()).hasSize(10);
    assertThat(objectReads[0]).isZero();
    assertThat(fetches[0]).isEqualTo(1);
    LogTail at = after.tail();
    resetRequests();
    assertThat(reader.readAfter(at, 10L).records()).as("at the end").isEmpty();
    assertThat(objectReads[0]).isZero();
    assertThat(fetches[0]).isEqualTo(1);
    assertThat(reader.catchUpLooks()).isZero();
  }

  /**
   * A reader far behind that finds no checkpoint past its position (compactions lag, or failed)
   * fetches the records since, as without a hint; and reads the catalog object again only once
   * the stream has grown by another hint's records past where it looked, not on every read.
   */
  @Test
  void aReaderFarBehindWithNoNewerCheckpointLooksAgainOnlyAfterAnotherHint() {
    StreamLog writer = log();
    create(writer, UuidV7.newUuidV7());
    StreamLog reader = log();
    LogTail since = reader.read().tail();
    append(writer, 30);
    countRequests();
    LogView after = reader.readAfter(since, 10L);
    assertThat(after.checkpoint()).isEmpty();
    assertThat(after.records()).hasSize(30);
    assertThat(objectReads[0]).isEqualTo(1);
    assertThat(fetches[0]).isEqualTo(2);
    assertThat(reader.catchUpLooks()).isEqualTo(1L);

    resetRequests();
    assertThat(reader.readAfter(since, 10L).records()).hasSize(30);
    append(writer, 9);
    assertThat(reader.readAfter(since, 10L).records()).hasSize(39);
    assertThat(objectReads[0]).as("the stream has not grown by 10 records since").isZero();
    assertThat(fetches[0]).as("a fetch each").isEqualTo(2);
    assertThat(reader.catchUpLooks()).isEqualTo(1L);

    append(writer, 1);
    assertThat(reader.readAfter(since, 10L).records()).hasSize(40);
    assertThat(objectReads[0]).isEqualTo(1);
    assertThat(reader.catchUpLooks()).isEqualTo(2L);
    assertThat(reader.catchUps()).isZero();
  }

  /**
   * A commit's read through its own write, far behind, reads from a checkpoint past its position
   * and not past its record, and has the record (P3); its record's offset says how far behind it
   * is before it fetches. A checkpoint past its record cannot say whether it applied: the read
   * takes the records since its position, and the next read looks again.
   */
  @Test
  void aReadThroughAWriteFarBehindReadsFromACheckpointBeforeItsRecord() {
    StreamLog writer = log();
    UUID id = UuidV7.newUuidV7();
    create(writer, id);
    StreamLog reader = log();
    LogTail since = reader.read().tail();
    append(writer, 25);
    LogTail checkpointed = checkpointNow(writer, id);
    append(writer, 5);
    byte[] mine = record();
    org.intentlog.Receipt receipt = reader.append(mine, null);
    countRequests();
    LogView through = reader.readThrough(receipt, since, 10L, Duration.ofSeconds(1));
    assertThat(through.checkpoint()).isPresent();
    assertThat(through.start()).isEqualTo(checkpointed.position());
    assertThat(through.records()).hasSize(6).last().isEqualTo(mine);
    assertThat(objectReads[0]).isEqualTo(1);
    assertThat(fetches[0]).as("no fetch from its position: its record's offset says").isEqualTo(1);
    assertThat(reader.catchUps()).isEqualTo(1L);

    // a checkpoint past the record
    LogTail at = through.tail();
    org.intentlog.Receipt next = reader.append(mine, null);
    append(writer, 20);
    checkpointNow(writer, id);
    resetRequests();
    LogView pastIt = reader.readThrough(next, at, 10L, Duration.ofSeconds(1));
    assertThat(pastIt.checkpoint()).isEmpty();
    assertThat(pastIt.start()).isEqualTo(at.position());
    assertThat(pastIt.records()).hasSize(21).first().isEqualTo(mine);
    assertThat(objectReads[0]).isEqualTo(1);
    assertThat(reader.catchUpLooks()).isEqualTo(2L);
    assertThat(reader.catchUps()).isEqualTo(1L);
    assertThat(reader.readAfter(at, 10L).checkpoint()).as("the next read looks again")
        .isPresent();
    assertThat(reader.catchUps()).isEqualTo(2L);
  }

  /**
   * A checkpoint over one another writer stored reads the catalog object whole: one GET where the
   * store's reads report their version (S3, ADLS). A tail read after the object it held would read
   * the held object's last 20 bytes, find another incarnation there, and read the object whole
   * after: two. A whole read of the log reads after the object held: one GET of 20 bytes where it
   * is unchanged.
   */
  @Test
  void aCheckpointOverAnotherWritersReadsTheCatalogObjectOnce() {
    String check = System.clearProperty(AtomicFileLog.CHECK_TAIL_READS);
    try {
      io.setReadsRecordVersion(true);
      StreamLog first = log();
      UUID id = UuidV7.newUuidV7();
      create(first, id);
      StreamLog second = log();
      LogTail created = second.read().tail();
      append(first, 3);
      checkpointNow(first, id); // replaces the object the second holds
      append(second, 3);
      LogTail end = second.readAfter(created).tail();
      countRequests();
      second.putCheckpoint(end, checkpoint(id, "second", end));
      assertThat(objectReads[0]).as("the object, read whole").isEqualTo(1);
      assertThat(LogEnvelope.checkpointThrough(log().read().checkpoint().orElseThrow()))
          .isEqualTo(end.position());

      resetRequests();
      assertThat(second.read().checkpoint()).isPresent();
      assertThat(objectReads[0]).as("unchanged: its last 20 bytes").isEqualTo(1);
    } finally {
      if (check != null) {
        System.setProperty(AtomicFileLog.CHECK_TAIL_READS, check);
      }
    }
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
