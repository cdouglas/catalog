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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.apache.iceberg.io.AtomicOutputFile;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.intentlog.CommitTrace;
import org.intentlog.CompactionPolicy;
import org.intentlog.LogConflictException;
import org.intentlog.LogNotSentException;
import org.intentlog.LogTail;
import org.intentlog.LogView;
import org.intentlog.Receipt;
import org.intentlog.Replica;
import org.intentlog.RuntimeConfig;
import org.intentlog.TrimmedException;
import org.intentlog.azure.AppendBlobSegments;
import org.intentlog.azure.InMemoryAppendBlobStore;
import org.intentlog.testkit.EntityVersionsMachine;
import org.intentlog.memory.InMemorySegmentStore;
import org.intentlog.segments.SegmentFrames;
import org.intentlog.segments.SegmentPosition;
import org.intentlog.segments.SegmentStore;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.RetiredSegment;
import org.intentlog.wire.UuidV7;
import org.junit.jupiter.api.Test;

/** {@link SegmentedLog}'s regressions: the cases docs/LOG_SEGMENTS.md names, one each. */
class TestSegmentedLog {

  private static final String LOCATION = "mem:///warehouse/catalog";
  private static final UUID LOG_ID = UuidV7.newUuidV7();

  private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
  private final InMemorySegmentStore store = new InMemorySegmentStore(8, 1 << 16, 1 << 22);
  private int records = 0;

  private SegmentedLog log(long limit) {
    return log(limit, SegmentedLog.Options.defaults());
  }

  private SegmentedLog log(long limit, SegmentedLog.Options options) {
    return new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false), store,
        "segs", options.withLimit(limit).withRetireTtlMs(0).withClock(() -> 0L));
  }

  /**
   * K's default is the store's: on Append Blobs 5,000, not the blob's 50,000 blocks, since Azure's
   * reads of a blob slow as it gains blocks under appends (AZURE_LOG.md, Measurements); at most the
   * store's blocks (a store of 8 takes 8); a configured K wins.
   */
  @Test
  void aLogsDefaultRecordLimitIsItsStores() {
    SegmentedLog azure = new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false),
        new AppendBlobSegments(new InMemoryAppendBlobStore(50_000)), "segs",
        SegmentedLog.Options.defaults());
    assertThat(azure.limit()).isEqualTo(AppendBlobSegments.DEFAULT_LIMIT).isEqualTo(5_000);

    SegmentedLog small = new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false),
        new AppendBlobSegments(new InMemoryAppendBlobStore(8)), "segs",
        SegmentedLog.Options.defaults());
    assertThat(small.limit()).isEqualTo(8);

    SegmentedLog configured = new SegmentedLog(
        AtomicFileLog.segmented(io, LOCATION, () -> 7L, false),
        new AppendBlobSegments(new InMemoryAppendBlobStore(50_000)), "segs",
        SegmentedLog.Options.defaults().withLimit(20_000));
    assertThat(configured.limit()).isEqualTo(20_000);

    SegmentedLog generic = new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false),
        store, "segs", SegmentedLog.Options.defaults());
    assertThat(generic.limit()).as("a store that says nothing: its block limit")
        .isEqualTo(store.maxBlocks());
  }

  private static byte[] checkpoint(int n, LogTail through) {
    return checkpoint(LOG_ID, n, through);
  }

  private static byte[] checkpoint(UUID logId, int n, LogTail through) {
    return LogEnvelope.encodeCheckpoint(logId, new byte[0],
        ("state-" + n).getBytes(StandardCharsets.UTF_8), through.position());
  }

  private byte[] record() {
    return LogEnvelope.encodeRecord(UuidV7.newUuidV7(),
        ("r" + records++).getBytes(StandardCharsets.UTF_8));
  }

  private SegmentedLog created(long limit) {
    SegmentedLog log = log(limit);
    LogTail absent = log.probe();
    log.putCheckpoint(absent, checkpoint(0, absent));
    return log;
  }

  private String segment(long ordinal) {
    return segmentIn("segs", ordinal);
  }

  /** A segment's name as an Install holds it: its blob's, without the prefix and the log's id. */
  private static String nameOf(String blob) {
    return blob.substring(blob.lastIndexOf('/') + 1);
  }

  @Test
  void aSegmentEndsAtItsLimitAndTheNextTakesOver() {
    SegmentedLog log = created(2);
    byte[] a = record();
    byte[] b = record();
    byte[] c = record();
    for (byte[] r : List.of(a, b, c)) {
      log.readThrough(log.append(r, null), Duration.ZERO);
    }
    LogView view = log(2).read();
    assertThat(view.records()).containsExactly(a, b, c);
    SegmentPosition end = SegmentPosition.decode(view.tail().position());
    assertThat(end.ordinal()).isEqualTo(1);
    assertThat(end.records()).isEqualTo(1);
    assertThat(view.start()).isEqualTo(SegmentPosition.START.encode());
  }

  /**
   * A catalog object whose store takes no append (an Azure Block Blob, which every change replaces
   * whole): each Install is a replace of the version it extends, writing the bytes an append of the
   * Install would have left, so the log moves on from segment to segment as it does by appends, and
   * a checkpoint replaces it as before.
   */
  @Test
  void aCatalogObjectThatTakesNoAppendInstallsByReplace() {
    InMemoryAtomicFileIO blockBlobs = new InMemoryAtomicFileIO(false);
    SegmentedLog log = new SegmentedLog(AtomicFileLog.segmented(blockBlobs, LOCATION, () -> 7L,
        false), store, "segs", SegmentedLog.Options.defaults().withLimit(2).withRetireTtlMs(0)
            .withClock(() -> 0L));
    LogTail absent = log.probe();
    log.putCheckpoint(absent, checkpoint(0, absent));
    List<byte[]> written = new ArrayList<>();
    for (int i = 0; i < 7; i++) {
      byte[] r = record();
      written.add(r);
      log.readThrough(log.append(r, null), Duration.ZERO);
    }
    List<InMemoryAtomicFileIO.Write> writes = blockBlobs.history().stream()
        .filter(w -> w.location().equals(LOCATION)).toList();
    assertThat(writes).extracting(InMemoryAtomicFileIO.Write::strategy)
        .as("the catalog object's writes: its creation, then an Install a segment")
        .containsOnly(AtomicOutputFile.Strategy.CAS);
    assertThat(writes).hasSizeGreaterThanOrEqualTo(4);
    for (int i = 1; i < writes.size(); i++) {
      byte[] before = writes.get(i).before();
      assertThat(Arrays.copyOf(writes.get(i).after(), before.length))
          .as("an Install extends the version it replaces")
          .isEqualTo(before);
    }
    LogView view = new SegmentedLog(AtomicFileLog.segmented(blockBlobs, LOCATION, () -> 7L, false),
        store, "segs", SegmentedLog.Options.defaults().withLimit(2)).read();
    assertThat(view.records()).containsExactlyElementsOf(written);
    SegmentPosition end = SegmentPosition.decode(view.tail().position());
    assertThat(end.ordinal()).isEqualTo(3);

    log.putCheckpoint(view.tail(), checkpoint(1, view.tail()));
    assertThat(log.read().records()).isEmpty();
  }

  /**
   * A read through an append for a reader at a tail is the records after that tail through it: the
   * record alone, by the reply, with no read, when nothing landed between, and what another writer
   * appended before it too; so a fold onto the reader's replica costs those, not every record since
   * the checkpoint, and the log keeps no records to read them against.
   */
  @Test
  void aReadThroughAnAppendAfterATailIsTheRecordsSince() {
    SegmentedLog log = created(8);
    byte[] a = record();
    byte[] b = record();
    byte[] x = record();
    byte[] c = record();
    LogView first = log.readThrough(log.append(a, null), Duration.ZERO);
    assertThat(first.records()).containsExactly(a);
    List<String> reads = new ArrayList<>();
    store.intercept((op, name) -> {
      if (op == InMemorySegmentStore.Op.READ) {
        reads.add(name);
      }
      return InMemorySegmentStore.Fault.NONE;
    });
    LogView second = log.readThrough(log.append(b, null), first.tail(), Duration.ZERO);
    assertThat(second.checkpoint()).isEmpty();
    assertThat(second.records()).containsExactly(b);
    assertThat(second.start()).isEqualTo(first.tail().position());
    assertThat(second.tail().continues(first.tail())).isTrue();
    assertThat(reads).as("segment reads").isEmpty();

    SegmentedLog other = log(8);
    other.read();
    other.readThrough(other.append(x, null), Duration.ZERO);
    LogView third = log.readThrough(log.append(c, null), second.tail(), Duration.ZERO);
    assertThat(third.checkpoint()).isEmpty();
    assertThat(third.records()).containsExactly(x, c);
    assertThat(third.start()).isEqualTo(second.tail().position());
    store.intercept((op, name) -> InMemorySegmentStore.Fault.NONE);
    assertThat(log(8).read().records()).containsExactly(a, b, x, c);
  }

  @Test
  void anAppendPastTheLimitIsVoidByItsReply() {
    SegmentedLog writer = created(1);
    SegmentedLog stale = log(1);
    stale.read(); // knows segment 0 alone, open
    byte[] a = record();
    writer.readThrough(writer.append(a, null), Duration.ZERO); // segment 0 ends at it
    byte[] b = record();
    stale.readThrough(stale.append(b, null), Duration.ZERO); // void in 0, then in 1
    assertThat(store.appends()).hasSize(3);
    assertThat(log(1).read().records()).containsExactly(a, b);
  }

  /** D1: a frame after a seal frame is void, so no reader that read before the seal loses one. */
  @Test
  void aFrameAfterASealIsVoidAndItsAppendALostRace() {
    SegmentedLog log = created(3);
    byte[] a = record();
    log.readThrough(log.append(a, null), Duration.ZERO);
    LogView before = log(3).read();
    store.append(segment(0), SegmentFrames.seal(0)); // another writer ends segment 0
    byte[] b = record();
    Receipt landed = log.append(b, null); // index 3, within the limit, but after the seal
    assertThatThrownBy(() -> log.readThrough(landed, Duration.ZERO))
        .isInstanceOf(LogConflictException.class);
    assertThat(before.records()).containsExactly(a);
    assertThat(log(3).read().records()).containsExactly(a);
  }

  /** A record in a later segment needs the earlier ones ended: the read through it seals them. */
  @Test
  void aReadThroughARecordInALaterSegmentSealsTheEarlierOne() {
    SegmentedLog log = created(3);
    byte[] a = record();
    log.readThrough(log.append(a, null), Duration.ZERO);
    SegmentedLog ahead = log(3, SegmentedLog.Options.defaults().withAheadMargin(3));
    byte[] b = record();
    ahead.readThrough(ahead.append(b, null), Duration.ZERO); // segment 0; installs 1 ahead
    String one = segment(1);
    byte[] c = record();
    byte[] frame = SegmentFrames.record(c, 1);
    SegmentStore.Appended at = store.append(one, frame);
    Receipt later = new SegmentedLog.SegReceipt(LOG_ID, List.of(new SegmentedLog.Copy(1,
        nameOf(one), at.offset(), at.blocks(), frame.length, SegmentFrames.crcOf(frame))), c);
    assertThat(log(3).read().records()).containsExactly(a, b); // segment 1 waits
    assertThat(log.readThrough(later, Duration.ZERO).records()).containsExactly(a, b, c);
    assertThat(SegmentFrames.parse(store.peek(segment(0)), store.peek(segment(0)).length, 0, 0))
        .extracting(SegmentFrames.Frame::seal).containsExactly(false, false, true);
    assertThat(log(3).read().records()).containsExactly(a, b, c);
  }

  /** A copy in the next segment: the first copy the log holds is the record, once. */
  @Test
  void copiesNearTheEndAreReadThroughAtTheFirst() {
    SegmentedLog log = log(2, SegmentedLog.Options.defaults().withCopies(true));
    LogTail absent = log.probe();
    log.putCheckpoint(absent, checkpoint(0, absent));
    byte[] a = record();
    LogView through = log.readThrough(log.append(a, null), Duration.ZERO);
    assertThat(through.records()).containsExactly(a);
    byte[] b = record();
    log.readThrough(log.append(b, null), Duration.ZERO); // index 2: a copy goes to segment 1
    assertThat(log(2).read().records()).containsExactly(a, b, b); // replay skips the copy by id
  }

  /**
   * Bug 164 (GC record copied, applied twice): an append near its segment's end copies only an
   * intention, which replay applies once by its id. A GC record carries none: its copy in the next
   * segment, read once the first ended, applied again there, dropping the ids at or below its
   * watermark that applied between (SG9; found by the segmented commit-protocol fuzzer, soak
   * p42-s-1).
   */
  @Test
  void aGcRecordNearTheEndSendsNoCopy() {
    SegmentedLog log = log(2, SegmentedLog.Options.defaults().withCopies(true));
    LogTail absent = log.probe();
    log.putCheckpoint(absent, checkpoint(0, absent));
    byte[] a = record();
    log.readThrough(log.append(a, null), Duration.ZERO);
    byte[] gc = LogEnvelope.encodeAdvanceHorizon(5L);
    Receipt atTheEnd = log.append(gc, null); // index 2, where an intention's copy goes on
    log.readThrough(atTheEnd, Duration.ZERO);
    byte[] b = record();
    log.readThrough(log.append(b, null), Duration.ZERO); // segment 1's first
    assertThat(log(2).read().records()).containsExactly(a, gc, b);
  }

  @Test
  void aCheckpointRetiresTheSegmentsBeforeItsOwnAndTheSweepDeletesThem() {
    SegmentedLog log = created(1);
    byte[] a = record();
    Receipt first = log.append(a, null);
    log.readThrough(first, Duration.ZERO);
    byte[] b = record();
    log.readThrough(log.append(b, null), Duration.ZERO);
    byte[] c = record();
    log.readThrough(log.append(c, null), Duration.ZERO);
    LogTail through = log.read().tail(); // in segment 2
    log.putCheckpoint(through, checkpoint(1, through));
    assertThat(store.names()).hasSize(4); // 0-2, and 3 installed ahead
    log.trim(through);
    assertThat(store.names()).hasSize(2);
    assertThat(log(1).read().records()).isEmpty();
    assertThatThrownBy(() -> log(1).readThrough(first, Duration.ZERO))
        .isInstanceOf(TrimmedException.class);
    assertThatThrownBy(() -> log.putCheckpoint(through, checkpoint(2, through)))
        .isInstanceOf(IllegalStateException.class).hasMessageContaining("I11");
  }

  /**
   * A checkpoint retires each segment before its own with the end its records stop at, which
   * voids a late append there. A compactor that has read no segment walks from the first: an end
   * the walk passed counts, though the walk then failed in a later segment.
   */
  @Test
  void aCheckpointRetiresASegmentWithTheEndItsWalkPassed() {
    SegmentedLog writer = created(3);
    SegmentedLog stale = log(3);
    stale.read(); // knows segment 0 alone, open
    writer.readThrough(writer.append(record(), null), Duration.ZERO);
    store.append(segment(0), SegmentFrames.seal(0)); // another writer ends segment 0
    writer.read(); // sees it end
    writer.readThrough(writer.append(record(), null), Duration.ZERO); // in segment 1
    Receipt late = stale.append(record(), null); // in segment 0, after its seal: void
    LogTail through = writer.read().tail(); // in segment 1

    String one = segment(1);
    store.intercept((op, name) -> op == InMemorySegmentStore.Op.READ && name.equals(one)
        ? InMemorySegmentStore.Fault.FAIL_BEFORE : InMemorySegmentStore.Fault.NONE);
    log(3).putCheckpoint(through, checkpoint(1, through));
    store.intercept((op, name) -> InMemorySegmentStore.Fault.NONE);

    assertThat(SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION))).retired())
        .singleElement()
        .satisfies(r -> assertThat(r.end()).hasSize(SegmentPosition.BYTES));
    assertThatThrownBy(() -> log(3).readThrough(late, Duration.ZERO))
        .isInstanceOf(LogConflictException.class);
  }

  /**
   * A checkpoint that cannot read where a segment it retires ended is not sent: a Retired entry
   * without its end could not void a late append there, whose read-through would find it trimmed.
   */
  @Test
  void aCheckpointThatCannotReadWhereASegmentEndedIsNotSent() {
    SegmentedLog writer = created(1);
    writer.readThrough(writer.append(record(), null), Duration.ZERO);
    writer.readThrough(writer.append(record(), null), Duration.ZERO); // in segment 1
    LogTail through = writer.read().tail();
    byte[] before = io.bytes(LOCATION);

    String zero = segment(0);
    store.intercept((op, name) -> op == InMemorySegmentStore.Op.READ && name.equals(zero)
        ? InMemorySegmentStore.Fault.FAIL_BEFORE : InMemorySegmentStore.Fault.NONE);
    assertThatThrownBy(() -> log(1).putCheckpoint(through, checkpoint(1, through)))
        .isInstanceOf(LogNotSentException.class)
        .hasMessageContaining("ended");
    assertThat(io.bytes(LOCATION)).isEqualTo(before);

    store.intercept((op, name) -> InMemorySegmentStore.Fault.NONE);
    log(1).putCheckpoint(through, checkpoint(1, through));
    assertThat(SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION))).retired())
        .singleElement()
        .satisfies(r -> assertThat(r.end()).hasSize(SegmentPosition.BYTES));
  }

  /**
   * A Retired entry's end is a position in its own segment, which no other record of the catalog
   * object restates once it retires the segment: a catalog object whose entry has no end, or one
   * in another segment, fails the read.
   */
  @Test
  void aRetiredEntryWithoutItsEndFailsTheRead() {
    SegmentedLog log = created(1);
    log.readThrough(log.append(record(), null), Duration.ZERO);
    log.readThrough(log.append(record(), null), Duration.ZERO); // in segment 1
    LogTail through = log.read().tail();
    log.putCheckpoint(through, checkpoint(1, through)); // retires 0
    LogView object = AtomicFileLog.decode(io.bytes(LOCATION));
    RetiredSegment zero = SegmentedLog.parse(object).retired().get(0);

    for (byte[] end : List.of(new byte[0], new SegmentPosition(1, 1, 30).encode())) {
      List<byte[]> records = new ArrayList<>();
      for (byte[] r : object.records()) {
        records.add(LogEnvelope.decodeRecord(r).retiredSegment() == null ? r
            : LogEnvelope.encodeRetiredSegment(new RetiredSegment(zero.ordinal(), zero.name(),
                zero.location(), end, zero.retiredAtMs())));
      }
      LogView patched = AtomicFileLog.decode(
          AtomicFileLog.encode(4, 7L, object.checkpoint().orElseThrow(), records));
      assertThatThrownBy(() -> SegmentedLog.parse(patched))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(end.length == 0 ? "carries no end" : "ends in another");
    }
  }

  /**
   * A retired segment is deleted by the name its Retired entry holds, and a checkpoint keeps the
   * entry until its segment is gone: a store that cannot list (a SAS without container scope)
   * still reclaims every segment a checkpoint retires, and a delete that failed is sent again.
   */
  @Test
  void retiredSegmentsAreDeletedByNameWithoutAListing() {
    AtomicLong now = new AtomicLong();
    Set<String> failing = new HashSet<>();
    store.intercept((op, name) -> op == InMemorySegmentStore.Op.LIST
        || op == InMemorySegmentStore.Op.DELETE && failing.contains(name)
        ? InMemorySegmentStore.Fault.FAIL_BEFORE : InMemorySegmentStore.Fault.NONE);
    SegmentedLog log = new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false),
        store, "segs", SegmentedLog.Options.defaults().withLimit(1).withRetireTtlMs(1_000)
            .withClock(now::get));
    LogTail absent = log.probe();
    log.putCheckpoint(absent, checkpoint(0, absent));
    for (int i = 0; i < 3; i++) {
      log.readThrough(log.append(record(), null), Duration.ZERO);
    }
    String zero = segment(0);
    String one = segment(1);
    LogTail first = log.read().tail(); // in segment 2
    log.putCheckpoint(first, checkpoint(1, first)); // retires 0 and 1
    log.trim(first); // within their TTL; the listing fails
    assertThat(store.names()).contains(zero, one);

    now.set(2_000); // past their TTL
    failing.add(zero);
    for (int i = 0; i < 2; i++) {
      log.readThrough(log.append(record(), null), Duration.ZERO);
    }
    LogTail second = log.read().tail(); // in segment 4
    log.putCheckpoint(second, checkpoint(2, second)); // deletes 1; 0's delete fails; retires 2, 3
    assertThat(store.names()).contains(zero).doesNotContain(one);
    assertThat(retired()).containsExactlyInAnyOrder(0L, 2L, 3L);

    failing.clear();
    log.trim(second); // the sweep deletes 0 by its name
    assertThat(store.names()).doesNotContain(zero);

    now.set(4_000);
    log.readThrough(log.append(record(), null), Duration.ZERO);
    LogTail third = log.read().tail(); // in segment 5
    log.putCheckpoint(third, checkpoint(3, third)); // drops 0; deletes 2 and 3; retires 4
    assertThat(retired()).containsExactly(4L);
    SegmentedLog.Cat cat = SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION)));
    List<String> named = new ArrayList<>(
        cat.segs().stream().map(seg -> SegmentedLog.path("segs", LOG_ID, seg.name())).toList());
    named.add(segment(4));
    assertThat(store.names()).containsExactlyInAnyOrderElementsOf(named);
  }

  /** The catalog object's requests: its reads (GETs and lookups) and its conditional writes. */
  private final class ObjectRequests implements AutoCloseable {
    final List<String> all = new ArrayList<>();
    private final String check = System.clearProperty(AtomicFileLog.CHECK_TAIL_READS);

    ObjectRequests() {
      io.injectReadFaults(location -> {
        if (location.equals(LOCATION)) {
          all.add("read");
        }
        return InMemoryAtomicFileIO.ReadFault.NONE;
      });
      io.injectFaults((location, strategy) -> {
        if (location.equals(LOCATION)) {
          all.add(strategy.toString());
        }
        return InMemoryAtomicFileIO.Fault.NONE;
      });
    }

    long reads() {
      return all.stream().filter("read"::equals).count();
    }

    @Override
    public void close() {
      io.injectReadFaults(location -> InMemoryAtomicFileIO.ReadFault.NONE);
      io.injectFaults((location, strategy) -> InMemoryAtomicFileIO.Fault.NONE);
      if (check != null) {
        System.setProperty(AtomicFileLog.CHECK_TAIL_READS, check);
      }
    }
  }

  /**
   * A compaction reads no catalog object: its checkpoint's replace is built from the object the
   * log holds and conditioned on that version, and the trim after it sweeps from the object the
   * replace wrote. It was three reads: the checkpoint's, the trim's and the sweep's.
   */
  @Test
  void aCheckpointAndItsTrimReadNoCatalogObject() {
    SegmentedLog log = created(1);
    for (int i = 0; i < 3; i++) {
      log.readThrough(log.append(record(), null), Duration.ZERO);
    }
    LogTail through = log.read().tail(); // in segment 2
    try (ObjectRequests requests = new ObjectRequests()) {
      log.putCheckpoint(through, checkpoint(1, through));
      log.trim(through);
      assertThat(requests.all).containsExactly("CAS");
    }
    assertThat(store.names()).hasSize(2); // 0 and 1 retired and swept: 2, and 3 installed ahead
    assertThat(retired()).containsExactly(0L, 1L);
    assertThat(log(1).read().records()).isEmpty();
  }

  /**
   * A checkpoint built from a catalog object that an Install changed since the log read it loses
   * its replace (conditioned on the version it was built from), reads the object, and lands with
   * the Install in it: the segment another writer installed stays named.
   */
  @Test
  void aCheckpointFromAnObjectAnInstallChangedReadsAgainAndKeepsTheInstall() {
    SegmentedLog writer = created(2);
    writer.readThrough(writer.append(record(), null), Duration.ZERO);
    writer.readThrough(writer.append(record(), null), Duration.ZERO); // installs 1 ahead
    LogTail through = writer.read().tail(); // the end of segment 0, which has ended
    SegmentedLog other = log(2);
    other.read();
    other.readThrough(other.append(record(), null), Duration.ZERO);
    other.readThrough(other.append(record(), null), Duration.ZERO); // installs 2 ahead
    String two = segment(2);
    List<String> sent;
    try (ObjectRequests requests = new ObjectRequests()) {
      writer.putCheckpoint(through, checkpoint(1, through));
      sent = List.copyOf(requests.all);
    }
    SegmentedLog.Cat cat = SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION)));
    assertThat(cat.segs()).extracting(SegmentedLog.Seg::ordinal).containsExactly(0L, 1L, 2L);
    assertThat(SegmentedLog.path("segs", LOG_ID, cat.seg(2).name())).isEqualTo(two);
    assertThat(log(2).read().records()).hasSize(2); // other's, in segment 1, after the checkpoint
    assertThat(sent).as("a replace that lost, a read, a replace")
        .containsExactly("CAS", "read", "CAS");
  }

  /**
   * A checkpoint whose log read another writer's GC record after the checkpoint of the catalog
   * object it holds reads the object first: that writer's compaction may have replaced it, and a
   * replace built from the one held would lose, its checkpoint uploaded for nothing.
   */
  @Test
  void aCheckpointAfterAnotherWritersCompactionReadsTheCatalogObjectFirst() {
    SegmentedLog writer = created(8);
    SegmentedLog other = log(8);
    writer.readThrough(writer.append(record(), null), Duration.ZERO);
    LogTail mine = writer.read().tail();
    other.read();
    other.readThrough(other.append(LogEnvelope.encodeAdvanceHorizon(1L), null), Duration.ZERO);
    LogTail theirs = other.read().tail();
    other.putCheckpoint(theirs, checkpoint(1, theirs));
    writer.readAfter(mine); // the other's GC record, and no read of the catalog object
    LogView own = writer.readThrough(
        writer.append(LogEnvelope.encodeAdvanceHorizon(2L), null), mine, Duration.ZERO);
    LogTail through = own.tail();
    try (ObjectRequests requests = new ObjectRequests()) {
      writer.putCheckpoint(through, checkpoint(2, through));
      assertThat(requests.all).as("a read, then the replace that lands").endsWith("CAS")
          .containsOnlyOnce("CAS").contains("read");
    }
    assertThat(SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION))).ck().encode())
        .isEqualTo(((LogTail) through).position());
  }

  /**
   * A trim sweeps from the catalog object its log holds where that one's checkpoint covers the
   * trim: one older than the newest deletes no segment the newest names, and no blob of an
   * ordinal past its own newest Install's. A trim past the checkpoint held reads the object.
   */
  @Test
  void aSweepFromAnOlderCatalogObjectDeletesNoSegmentANewerNames() {
    SegmentedLog writer = created(1);
    writer.readThrough(writer.append(record(), null), Duration.ZERO); // installs 1 ahead
    LogTail first = writer.read().tail(); // the end of segment 0
    writer.putCheckpoint(first, checkpoint(1, first)); // installs 0 and 1
    SegmentedLog stale = log(1);
    LogTail old = stale.read().tail(); // at the checkpoint: it holds segments 0 and 1
    for (int i = 0; i < 2; i++) {
      writer.readThrough(writer.append(record(), null), Duration.ZERO); // installs 2 and 3
    }
    String zero = segment(0);
    String one = segment(1);
    String leftover =
        SegmentedLog.path("segs", LOG_ID, "seg-00000000000000000001-ffffffffffffffff");
    String later =
        SegmentedLog.path("segs", LOG_ID, "seg-00000000000000000003-ffffffffffffffff");
    store.create(leftover); // an Install of 1's that lost and failed to delete it
    store.create(later); // an Install of 3's that lost: past the newest the stale log holds
    Set<String> before = new HashSet<>(store.names());
    try (ObjectRequests requests = new ObjectRequests()) {
      stale.trim(old);
      assertThat(requests.reads()).as("the stale log's checkpoint covers the trim").isZero();
    }
    assertThat(store.names()).as("the sweep from the object held")
        .containsExactlyInAnyOrderElementsOf(
            before.stream().filter(name -> !name.equals(leftover)).toList());

    LogTail through = writer.read().tail(); // in segment 2
    writer.putCheckpoint(through, checkpoint(2, through)); // retires 0 and 1
    try (ObjectRequests requests = new ObjectRequests()) {
      stale.trim(through); // past the checkpoint it holds: reads, and sweeps from the newest
      assertThat(requests.reads()).isPositive();
    }
    assertThat(store.names()).doesNotContain(zero, one, later).hasSize(2);
    assertThat(log(1).read().records()).isEmpty();
  }

  /** The ordinals of the catalog object's Retired entries. */
  private List<Long> retired() {
    return SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION))).retired().stream()
        .map(r -> r.ordinal()).toList();
  }

  @Test
  void aSweepKeepsANamedSegmentAndABlobOfAnOrdinalStillToCome() {
    SegmentedLog log = created(4);
    String leftover =
        SegmentedLog.path("segs", LOG_ID, "seg-00000000000000000000-ffffffffffffffff");
    String inFlight =
        SegmentedLog.path("segs", LOG_ID, "seg-00000000000000000001-ffffffffffffffff");
    store.create(leftover); // an Install's that lost and failed to delete it
    store.create(inFlight); // an Install in flight
    log.sweep();
    assertThat(store.names()).containsExactlyInAnyOrder(segment(0), inFlight);
  }

  /**
   * The sweep lists only its own log's segments: another log's unnamed blob of an ordinal at or
   * below this log's newest (an orphan of that log, or its live segment) is that log's to judge,
   * and so is anything at the prefix but this log's segments' names.
   */
  @Test
  void aSweepListsOnlyItsOwnLogsSegments() {
    SegmentedLog log = created(4);
    UUID otherId = UuidV7.newUuidV7();
    String others = SegmentedLog.path("segs", otherId, "seg-00000000000000000000-ffffffffffffffff");
    String flat = "segs/seg-00000000000000000000-ffffffffffffffff"; // a name with no log's id
    String odd = SegmentedLog.path("segs", LOG_ID, "seg-0-ff"); // not a segment's name
    for (String blob : List.of(others, flat, odd)) {
      store.create(blob);
    }
    log.sweep();
    assertThat(store.names()).containsExactlyInAnyOrder(segment(0), others, flat, odd);
    assertThat(SegmentedLog.ordinalAt("segs", LOG_ID, others)).isEqualTo(-1);
    assertThat(SegmentedLog.ordinalAt("segs", otherId, others)).isEqualTo(0);
    assertThat(SegmentedLog.ordinalAt("segs", LOG_ID, flat)).isEqualTo(-1);
    assertThat(SegmentedLog.ordinalAt("segs", LOG_ID, odd)).isEqualTo(-1);
  }

  /**
   * A creation that finds another writer's log deletes its segment 0: no Install can name it, and
   * no sweep lists it, its log's id being in no catalog object.
   */
  @Test
  void aCreationThatLostDeletesItsSegment() {
    SegmentedLog first = log(2);
    SegmentedLog second = log(2);
    LogTail absent = first.probe();
    AtomicLong creates = new AtomicLong();
    store.intercept((op, name) -> {
      if (op == InMemorySegmentStore.Op.CREATE && creates.getAndIncrement() == 0) {
        // the second creation creates its segment 0; the first creates the log meanwhile
        first.putCheckpoint(absent, checkpoint(0, absent));
      }
      return InMemorySegmentStore.Fault.NONE;
    });
    UUID otherId = UuidV7.newUuidV7();
    assertThatThrownBy(() -> second.putCheckpoint(absent, checkpoint(otherId, 0, absent)))
        .isInstanceOf(LogConflictException.class);
    assertThat(creates.get()).isEqualTo(2);
    assertThat(store.names()).containsExactly(segment(0));
    assertThat(log(2).read().checkpoint().orElseThrow()).isEqualTo(checkpoint(0, absent));
  }

  /**
   * Bug 100 (sweep deleted another log's segments): two catalogs configured with one segment
   * location keep two logs whose segments share a prefix of one store. A compaction of one, and
   * its sweep, must leave every segment of the other: its catalog object names them, and its
   * records are in them.
   */
  @Test
  void aSweepLeavesTheSegmentsOfAnotherLogAtItsPrefix() {
    String otherLocation = "mem:///other-warehouse/catalog";
    UUID otherId = UuidV7.newUuidV7();
    SegmentedLog other = new SegmentedLog(AtomicFileLog.segmented(io, otherLocation, () -> 7L,
        false), store, "segs", SegmentedLog.Options.defaults().withLimit(2).withRetireTtlMs(0)
            .withClock(() -> 0L));
    LogTail absent = other.probe();
    other.putCheckpoint(absent, checkpoint(otherId, 0, absent));
    byte[] b1 = record();
    byte[] b2 = record();
    other.readThrough(other.append(b1, null), Duration.ZERO);
    other.readThrough(other.append(b2, null), Duration.ZERO); // ends its 0; installs its 1

    SegmentedLog log = created(2);
    byte[] a1 = record();
    log.readThrough(log.append(a1, null), Duration.ZERO);
    LogTail through = log.read().tail();
    log.putCheckpoint(through, checkpoint(1, through));
    log.trim(through); // the sweep

    SegmentedLog reader = new SegmentedLog(AtomicFileLog.segmented(io, otherLocation, () -> 7L,
        false), store, "segs", SegmentedLog.Options.defaults().withLimit(2));
    assertThat(reader.read().records()).containsExactly(b1, b2);
    byte[] b3 = record();
    other.readThrough(other.append(b3, null), Duration.ZERO);
    assertThat(log(2).read().records()).isEmpty();
    assertThat(new SegmentedLog(AtomicFileLog.segmented(io, otherLocation, () -> 7L, false),
        store, "segs", SegmentedLog.Options.defaults().withLimit(2)).read().records())
        .containsExactly(b1, b2, b3);
  }

  // D13: the segments' prefix is the catalog object's

  /** A log at {@link #LOCATION} given {@code prefix} and {@code defaultPrefix} (each may be null). */
  private SegmentedLog given(String prefix, String defaultPrefix, long limit) {
    return given(LOCATION, prefix, defaultPrefix, limit);
  }

  private SegmentedLog given(String location, String prefix, String defaultPrefix, long limit) {
    return new SegmentedLog(AtomicFileLog.segmented(io, location, () -> 7L, false), store, prefix,
        defaultPrefix, SegmentedLog.Options.defaults().withLimit(limit).withRetireTtlMs(0)
            .withClock(() -> 0L));
  }

  private void create(SegmentedLog log) {
    LogTail absent = log.probe();
    log.putCheckpoint(absent, checkpoint(0, absent));
  }

  /** Every version the catalog object at {@code location} had, as a log without a default reads it. */
  private List<SegmentedLog.Cat> versions(String location) {
    return io.history().stream().filter(w -> w.location().equals(location) && w.after() != null)
        .map(w -> SegmentedLog.parse(AtomicFileLog.decode(w.after()))).toList();
  }

  /**
   * D13: clients given another prefix, or none, keep a log's segments where its catalog object
   * says. They read what its creator wrote, append to its segments, install the next ones under
   * its prefix and compact it, and nothing lands under their own. Each client was configured with
   * the prefix before, and one given another found no segment where it looked: its reads failed.
   */
  @Test
  void clientsGivenAnotherPrefixOrNoneKeepTheSegmentsWhereTheCatalogObjectSays() {
    SegmentedLog first = created(2); // given "segs", and no default: the object records it
    SegmentedLog other = given("elsewhere", null, 2);
    SegmentedLog none = given(null, null, 2);
    List<String> warnings = new ArrayList<>();
    java.util.logging.Logger jul = java.util.logging.Logger.getLogger(SegmentedLog.class.getName());
    java.util.logging.Handler handler = new java.util.logging.Handler() {
      @Override
      public void publish(java.util.logging.LogRecord r) {
        warnings.add(r.getMessage());
      }

      @Override
      public void flush() {}

      @Override
      public void close() {}
    };
    java.util.logging.Level level = jul.getLevel(); // another suite may have quieted it
    jul.setLevel(java.util.logging.Level.WARNING);
    jul.addHandler(handler);
    List<byte[]> sent = new ArrayList<>();
    try {
      for (SegmentedLog log : List.of(first, other, none, other, none, first, none)) {
        byte[] r = record();
        log.readThrough(log.append(r, null), Duration.ZERO); // segments 0-3, Installs by each
        sent.add(r);
      }
    } finally {
      jul.removeHandler(handler);
      jul.setLevel(level);
    }
    // the client given another prefix says, once, that it is ignored
    assertThat(warnings).singleElement().asString().contains("elsewhere", "is ignored");
    for (SegmentedLog log : List.of(first, other, none, given("elsewhere", "segs-default", 2))) {
      assertThat(log.read().records()).containsExactlyElementsOf(sent);
      assertThat(log.segmentPrefix()).isEqualTo("segs");
    }
    LogTail through = none.read().tail();
    none.putCheckpoint(through, checkpoint(1, through)); // restates the creator's prefix
    byte[] after = record();
    other.readThrough(other.append(after, null), Duration.ZERO);
    assertThat(given(null, null, 2).read().records()).containsExactly(after);
    assertThat(versions(LOCATION)).extracting(SegmentedLog.Cat::recorded).containsOnly("segs");
    assertThat(store.names()).isNotEmpty()
        .allSatisfy(n -> assertThat(n).startsWith("segs/" + LOG_ID + "/"));
  }

  /**
   * D13: a log created at its default prefix records none, so its catalog object holds no byte
   * more than before: a creator given the default records none either, and one given another
   * prefix records it in one frame of {@code 23 + n} bytes (its length's varint, the record's tag
   * and length, the prefix's {@code n} bytes, the 20-byte trailer; for {@code n} up to 125).
   * Checkpoints keep it so, whoever writes them.
   */
  @Test
  void aLogCreatedAtItsDefaultRecordsNoPrefix() {
    create(given(null, "segs", 2));
    byte[] atDefault = io.bytes(LOCATION);
    SegmentedLog.Cat cat = SegmentedLog.parse(AtomicFileLog.decode(atDefault), "segs");
    assertThat(cat.recorded()).isNull();
    assertThat(cat.prefix()).isEqualTo("segs");
    assertThat(cat.view().records()).hasSize(2); // the checkpoint's position, Install 0

    create(given("mem:///given-the-default/catalog", "segs", "segs", 2));
    assertThat(io.bytes("mem:///given-the-default/catalog")).hasSize(atDefault.length);
    create(given("mem:///given-another/catalog", "segs", null, 2));
    assertThat(io.bytes("mem:///given-another/catalog")).hasSize(atDefault.length + 23 + 4);

    SegmentedLog writer = given("elsewhere", "segs", 2); // the catalog object's wins
    for (int i = 0; i < 3; i++) {
      writer.readThrough(writer.append(record(), null), Duration.ZERO);
    }
    LogTail through = writer.read().tail();
    writer.putCheckpoint(through, checkpoint(1, through));
    assertThat(versions(LOCATION)).hasSizeGreaterThan(2)
        .allSatisfy(v -> assertThat(v.recorded()).isNull());
    assertThat(store.names()).noneMatch(n -> n.startsWith("elsewhere/"));
  }

  /**
   * D13: a prefix that is not the default is recorded at the log's creation and restated by every
   * checkpoint, whichever client writes it, so a client given none and no default reads the log.
   */
  @Test
  void anExplicitPrefixRoundTripsThroughCheckpoints() {
    SegmentedLog creator = given("segs", "segs-default", 1);
    create(creator);
    List<SegmentedLog> writers = List.of(creator, given(null, "segs-default", 1),
        given("elsewhere", "segs-default", 1));
    for (SegmentedLog writer : writers) {
      for (int i = 0; i < 2; i++) {
        writer.readThrough(writer.append(record(), null), Duration.ZERO);
      }
      LogTail through = writer.read().tail();
      writer.putCheckpoint(through, checkpoint(writers.indexOf(writer) + 1, through));
    }
    byte[] r = record();
    creator.readThrough(creator.append(r, null), Duration.ZERO);
    assertThat(versions(LOCATION)).hasSizeGreaterThan(writers.size())
        .allSatisfy(v -> assertThat(v.recorded()).isEqualTo("segs"));
    SegmentedLog none = given(null, null, 1);
    assertThat(none.read().records()).containsExactly(r);
    assertThat(none.segmentPrefix()).isEqualTo("segs");
    assertThat(store.names()).isNotEmpty().allSatisfy(n -> assertThat(n).startsWith("segs/"));
  }

  /**
   * D13: a client given no prefix and no default opens an existing log from its catalog object,
   * but cannot create one: it fails before it writes anything.
   */
  @Test
  void aClientWithNoPrefixCannotCreateALog() {
    SegmentedLog none = given(null, null, 2);
    LogTail absent = none.probe();
    assertThatThrownBy(() -> none.putCheckpoint(absent, checkpoint(0, absent)))
        .isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot create");
    assertThat(store.names()).isEmpty();
    assertThat(io.bytes(LOCATION)).isNull();
  }

  /**
   * D13: a catalog object that records no prefix keeps its segments at the default alone. A client
   * that derives none fails, rather than look under the prefix it was given.
   */
  @Test
  void aCatalogObjectWithoutAPrefixIsReadAtTheDefaultAlone() {
    SegmentedLog atDefault = given(null, "segs", 2);
    create(atDefault);
    byte[] a = record();
    atDefault.readThrough(atDefault.append(a, null), Duration.ZERO);
    assertThatThrownBy(() -> given("segs", null, 2).read())
        .isInstanceOf(IllegalStateException.class).hasMessageContaining("records no prefix");
    assertThat(given("elsewhere", "segs", 2).read().records()).containsExactly(a);
  }

  /**
   * An installer whose Install lost to another's of the same ordinal deletes the blob it created:
   * no Install can name it, and a sweep that cannot list would leave it.
   */
  @Test
  void anInstallThatLostDeletesItsBlob() {
    SegmentedLog writer = created(1);
    SegmentedLog other = log(1);
    other.read(); // knows segment 0 alone
    // as the writer creates its blob for segment 1, the other's Install of 1 lands
    List<String> created = new ArrayList<>();
    store.intercept((op, name) -> {
      if (op == InMemorySegmentStore.Op.CREATE && created.add(name) && created.size() == 1) {
        other.readThrough(other.append(record(), null), Duration.ZERO); // void in 0; installs 1
      }
      return InMemorySegmentStore.Fault.NONE;
    });
    writer.readThrough(writer.append(record(), null), Duration.ZERO); // ends 0; loses Install 1
    store.intercept(null);
    LogView view = log(1).read();
    SegmentedLog.Cat cat = SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION)));
    List<String> named =
        cat.segs().stream().map(seg -> SegmentedLog.path("segs", LOG_ID, seg.name())).toList();
    assertThat(named).doesNotContain(created.get(0)).hasSize(3); // the other installed 1 and 2
    assertThat(store.names()).containsExactlyInAnyOrderElementsOf(named);
    assertThat(view.records()).hasSize(2);
  }

  /**
   * Should the Install at the margin's first index fail, the append at the margin's midpoint
   * installs the next segment, finding none in its read, so the rotation still doesn't wait for
   * one; the appends between install nothing.
   */
  @Test
  void theMarginsMidpointInstallsTheNextShouldTheFirstFail() {
    SegmentedLog log = log(8, SegmentedLog.Options.defaults().withAheadMargin(4)); // 5 to 8; 7
    LogTail absent = log.probe();
    log.putCheckpoint(absent, checkpoint(0, absent));
    List<String> creates = new ArrayList<>();
    store.intercept((op, name) -> {
      if (op != InMemorySegmentStore.Op.CREATE) {
        return InMemorySegmentStore.Fault.NONE;
      }
      creates.add(name);
      return creates.size() == 1
          ? InMemorySegmentStore.Fault.THROTTLED : InMemorySegmentStore.Fault.NONE;
    });
    for (int index = 1; index <= 8; index++) {
      log.readThrough(log.append(record(), null), Duration.ZERO);
      assertThat(SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION))).last().ordinal())
          .as("segments installed after the append at %s", index).isEqualTo(index < 7 ? 0 : 1);
      assertThat(creates).hasSize(index < 5 ? 0 : index < 7 ? 1 : 2);
    }
    store.intercept(null);
  }

  /**
   * One writer creates each segment. A writer's catalog object names no next segment until it
   * reads one, so when every writer whose append landed in the margin installed the next ahead,
   * each rotation created a blob for nearly every writer, all but one losing the Install
   * (catalog-bench's w1segk on Azure: 40 at 300 commits a second, 97 at 1,000; recorded in errata
   * D43 (segment limit and install margin not derived)). The append at the margin's first index
   * installs it; a writer past the end whose catalog object names no next segment reads it again
   * before it installs one.
   */
  @Test
  void oneWriterCreatesEachSegment() {
    long k = 1_600; // the default margin, a tenth: 160 appends, ten for each writer
    InMemorySegmentStore large = new InMemorySegmentStore(k, 1 << 16, 1 << 26);
    List<SegmentedLog> writers = new ArrayList<>();
    for (int i = 0; i < 16; i++) {
      writers.add(new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false), large,
          "segs", SegmentedLog.Options.defaults().withLimit(k).withRetireTtlMs(0)
              .withClock(() -> 0L)));
    }
    LogTail absent = writers.get(0).probe();
    writers.get(0).putCheckpoint(absent, checkpoint(0, absent));
    List<LogTail> tails = new ArrayList<>();
    for (SegmentedLog w : writers) {
      tails.add(w.read().tail()); // each holds a catalog object naming segment 0 alone
    }
    Map<Long, Integer> creates = new TreeMap<>();
    large.intercept((op, name) -> {
      if (op == InMemorySegmentStore.Op.CREATE) {
        creates.merge(SegmentedLog.ordinalAt("segs", LOG_ID, name), 1, Integer::sum);
      }
      return InMemorySegmentStore.Fault.NONE;
    });
    for (int i = 0; i < 4 * k; i++) {
      int n = i % writers.size();
      SegmentedLog w = writers.get(n);
      tails.set(n, w.readThrough(w.append(record(), null), tails.get(n), Duration.ZERO).tail());
    }
    // segments 0 to 3 full, 4 installed ahead
    assertThat(SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION))).last().ordinal())
        .isEqualTo(4);
    assertThat(creates).as("blobs created, by ordinal")
        .isEqualTo(Map.of(1L, 1, 2L, 1, 3L, 1, 4L, 1));
    assertThat(large.names()).hasSize(5);
    assertThat(writers.get(0).read().records()).hasSize((int) (4 * k));
  }

  /**
   * The default margin is a tenth of the segment: the append at its first index installs the next
   * segment, early enough that an Install lands before writers reach the end at the rates the store
   * takes (errata D43: at 1%, 1,000 commits a second outran it on Azure). Copies stay in the last
   * 1%, so a tenth's margin doesn't send a tenth of the appends twice.
   */
  @Test
  void theNextSegmentIsInstalledATenthBeforeTheEndAndCopiesStayInTheLastHundredth() {
    long k = 1_000;
    InMemorySegmentStore large = new InMemorySegmentStore(k, 1 << 16, 1 << 26);
    SegmentedLog w = new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false), large,
        "segs", SegmentedLog.Options.defaults().withLimit(k).withRetireTtlMs(0)
            .withClock(() -> 0L).withCopies(true));
    LogTail absent = w.probe();
    w.putCheckpoint(absent, checkpoint(0, absent));
    LogTail tail = w.read().tail();
    Map<Long, Integer> appends = new TreeMap<>();
    large.intercept((op, name) -> {
      if (op == InMemorySegmentStore.Op.APPEND) {
        appends.merge(SegmentedLog.ordinalAt("segs", LOG_ID, name), 1, Integer::sum);
      }
      return InMemorySegmentStore.Fault.NONE;
    });
    for (int i = 0; i < 900; i++) {
      tail = w.readThrough(w.append(record(), null), tail, Duration.ZERO).tail();
    }
    assertThat(SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION))).last().ordinal())
        .as("nothing installed before the margin's first index, 901").isEqualTo(0);
    tail = w.readThrough(w.append(record(), null), tail, Duration.ZERO).tail();
    assertThat(SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION))).last().ordinal())
        .as("the append at index 901 installed segment 1").isEqualTo(1);
    for (int i = 901; i < k; i++) {
      tail = w.readThrough(w.append(record(), null), tail, Duration.ZERO).tail();
    }
    assertThat(appends.get(0L)).isEqualTo((int) k);
    assertThat(appends.get(1L)).as("copies of the last 1%'s intentions alone").isEqualTo(10);
    assertThat(w.read().records()).as("the view holds the copies; replay applies each intention "
        + "once, by its id").hasSize((int) k + 10);
  }

  /**
   * A segment whose entry names a location is read, appended to, sealed and deleted there, not
   * under the log's prefix: a log moved to a new prefix keeps the segments its catalog object
   * locates at the old one, installs new ones under the new, and deletes the old ones by the
   * locations their Retired entries keep, which the sweep's listing of the new prefix never sees.
   */
  @Test
  void aSegmentIsWhereItsEntryLocatesIt() {
    SegmentedLog old = log("old", 2, 2); // installs the next ahead at every append
    LogTail absent = old.probe();
    old.putCheckpoint(absent, checkpoint(0, absent));
    byte[] a = record();
    byte[] b = record();
    byte[] c = record();
    for (byte[] r : List.of(a, b, c)) {
      old.readThrough(old.append(r, null), Duration.ZERO); // 0: a, b; 1: c; 2 installed
    }
    // the migration moves the prefix, and locates the segments it leaves at the old one
    relocate("segs", seg -> store.location(SegmentedLog.path("old", seg.logId(), seg.name())));

    SegmentedLog moved = log("segs", 2, 2);
    assertThat(moved.read().records()).containsExactly(a, b, c);
    byte[] d = record();
    moved.readThrough(moved.append(d, null), Duration.ZERO); // ends 1, at old
    byte[] e = record();
    moved.readThrough(moved.append(e, null), Duration.ZERO); // 2, at old; installs 3 at segs
    assertThat(store.names()).filteredOn(n -> n.startsWith("segs/")).hasSize(1);
    String three = segmentIn("segs", 3);
    byte[] f = record();
    byte[] frame = SegmentFrames.record(f, 3);
    SegmentStore.Appended at = store.append(three, frame);
    Receipt later = new SegmentedLog.SegReceipt(LOG_ID, List.of(new SegmentedLog.Copy(3,
        nameOf(three), at.offset(), at.blocks(), frame.length, SegmentFrames.crcOf(frame))), f);
    assertThat(moved.readThrough(later, Duration.ZERO).records())
        .containsExactly(a, b, c, d, e, f); // seals 2, at old
    byte[] two = store.peek(segmentIn("old", 2));
    assertThat(SegmentFrames.parse(two, two.length, 0, 2))
        .extracting(SegmentFrames.Frame::seal).containsExactly(false, true);
    assertThat(log("segs", 2, 0).read().records()).containsExactly(a, b, c, d, e, f);

    LogTail through = moved.read().tail(); // in 3
    moved.putCheckpoint(through, checkpoint(1, through)); // retires 0-2, keeping their locations
    assertThat(SegmentedLog.parse(AtomicFileLog.decode(io.bytes(LOCATION))).retired())
        .extracting(r -> r.location())
        .allSatisfy(location -> assertThat(location).startsWith(store.location("old/")));
    moved.trim(through); // past their TTL (0): deleted where they are
    assertThat(store.names()).noneMatch(n -> n.startsWith("old/"));
    assertThat(log("segs", 2, 0).read().records()).isEmpty();
  }

  /** A location the store cannot reach fails the read: it is never read under the prefix. */
  @Test
  void aSegmentAtALocationTheStoreCannotReachFailsTheRead() {
    SegmentedLog log = created(2);
    log.readThrough(log.append(record(), null), Duration.ZERO);
    relocate("segs", seg -> "https://elsewhere.example/logs/" + seg.name());
    assertThatThrownBy(() -> log(2).read()).hasStackTraceContaining("cannot reach");
  }

  /**
   * Replaces the catalog object's prefix with {@code prefix}, and its Installs with ones naming
   * the locations {@code where} gives.
   */
  private void relocate(String prefix, Function<SegmentedLog.Seg, String> where) {
    AtomicFileLog catalog = AtomicFileLog.segmented(io, LOCATION, () -> 7L, false);
    LogView v = catalog.read();
    SegmentedLog.Cat cat = SegmentedLog.parse(v);
    List<byte[]> records = new ArrayList<>();
    records.add(LogEnvelope.encodeCheckpointThrough(cat.ck().encode()));
    records.add(LogEnvelope.encodeSegmentPrefix(prefix));
    for (SegmentedLog.Seg seg : cat.segs()) {
      records.add(new SegmentedLog.Seg(seg.logId(), prefix, seg.ordinal(), seg.name(),
          where.apply(seg), seg.limit()).install());
    }
    catalog.replace(v.tail(), cat.checkpoint(), records);
  }

  private SegmentedLog log(String prefix, long limit, long aheadMargin) {
    return new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false), store, prefix,
        SegmentedLog.Options.defaults().withLimit(limit).withAheadMargin(aheadMargin)
            .withRetireTtlMs(0).withClock(() -> 0L));
  }

  private String segmentIn(String prefix, long ordinal) {
    return store.names().stream()
        .filter(n -> SegmentedLog.ordinalAt(prefix, LOG_ID, n) == ordinal)
        .findFirst().orElseThrow();
  }

  /**
   * Bug 118 (refused writes reported unknown): a write the segments' store refuses (a client
   * error, sent once) is a refusal, which the commit loop ends at once (REFUSED), not a plain
   * not-sent, which Iceberg retries: an append, the creation of a segment, the log's creation.
   */
  @Test
  void aWriteTheStoreRefusesIsARefusal() {
    SegmentedLog log = created(2);
    store.intercept((op, name) -> op == InMemorySegmentStore.Op.APPEND
        ? InMemorySegmentStore.Fault.REFUSED : InMemorySegmentStore.Fault.NONE);
    assertThatThrownBy(() -> log.append(record(), null)) // blind
        .isInstanceOf(org.intentlog.LogRefusedException.class);
    store.intercept((op, name) -> op == InMemorySegmentStore.Op.CREATE
        ? InMemorySegmentStore.Fault.REFUSED : InMemorySegmentStore.Fault.NONE);
    SegmentedLog fresh = new SegmentedLog(
        AtomicFileLog.segmented(io, "mem:///warehouse/other", () -> 7L, false), store, "segs",
        SegmentedLog.Options.defaults().withLimit(2).withRetireTtlMs(0).withClock(() -> 0L));
    LogTail absent = fresh.probe();
    assertThatThrownBy(() -> fresh.putCheckpoint(absent, checkpoint(0, absent)))
        .isInstanceOf(org.intentlog.LogRefusedException.class);
    store.intercept(null);
  }

  @Test
  void aLimitPastTheStoresBlocksIsRefused() {
    assertThatThrownBy(() -> log(9)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("past the store");
  }

  // Bug 115 (segment that cannot end): segments of 8 blocks and 1,000 bytes, blocks of 1,000

  private static final int SMALL_SEGMENT = 1000;

  private final InMemorySegmentStore small = new InMemorySegmentStore(8, SMALL_SEGMENT,
      SMALL_SEGMENT);

  private SegmentedLog inSmall(long limit) {
    return new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false), small, "segs",
        SegmentedLog.Options.defaults().withLimit(limit).withRetireTtlMs(0).withClock(() -> 0L));
  }

  /** A record whose frame is exactly {@code frameBytes}. */
  private static byte[] recordWithFrame(int frameBytes) {
    for (int payload = frameBytes; payload > 0; payload--) {
      byte[] r = LogEnvelope.encodeRecord(UuidV7.newUuidV7(), new byte[payload]);
      if (SegmentFrames.record(r, 0).length == frameBytes) {
        return r;
      }
    }
    throw new IllegalStateException("no record frames to " + frameBytes);
  }

  /**
   * Bug 115 (segment that cannot end): a segment's limit is its installer's K, but a writer sized
   * its records by its own K. A writer with K = 2 sent two records of 500-byte frames into a
   * segment whose installer set K = 4: the segment's 1,000 bytes held two records and no room for
   * a seal frame, so it never ended, and every record after it was lost to readers (SG8). The bound
   * now follows the store's block limit, which bounds every K, so writers of any K share it, and
   * such a record is refused before it is sent; whatever lands, the log reads on.
   */
  @Test
  void aSmallLimitsRecordsCannotFillALargeLimitsSegment() {
    SegmentedLog large = inSmall(4); // installs segment 0, K = 4
    LogTail absent = large.probe();
    large.putCheckpoint(absent, checkpoint(0, absent));
    SegmentedLog smallK = inSmall(2);
    List<byte[]> sent = new ArrayList<>();
    for (byte[] r : List.of(recordWithFrame(SMALL_SEGMENT / 2), recordWithFrame(SMALL_SEGMENT / 2),
        record(), record())) {
      try {
        smallK.readThrough(smallK.append(r, null), Duration.ZERO);
        sent.add(r);
      } catch (LogNotSentException e) {
        assertThat(r.length).isGreaterThan((int) smallK.capabilities().maxRecordBytes());
      }
    }
    assertThat(sent).hasSizeGreaterThanOrEqualTo(2);
    assertThat(inSmall(4).read().records()).containsExactlyElementsOf(sent);
    assertThat(smallK.capabilities().maxRecordBytes())
        .isEqualTo(large.capabilities().maxRecordBytes())
        .isEqualTo(inSmall(8).capabilities().maxRecordBytes());
  }

  /**
   * The bound's worst case: a segment whose installer set K to the store's block limit, filled by
   * a writer of any K with K - 1 of the largest frames its bound allows. The seal frame still fits:
   * a record that finds the segment full goes to the next, whose read through ends this one with
   * it, and the log reads on (Bug 115).
   */
  @Test
  void theLargestRecordsLeaveRoomForASealAtTheStoresLimit() {
    SegmentedLog full = inSmall(8);
    LogTail absent = full.probe();
    full.putCheckpoint(absent, checkpoint(0, absent));
    SegmentedLog smallK = inSmall(2);
    long bound = smallK.capabilities().maxRecordBytes();
    List<byte[]> sent = new ArrayList<>();
    for (int i = 0; i < 9; i++) {
      byte[] r = null;
      for (int payload = (int) bound; r == null || r.length > bound; payload--) {
        r = LogEnvelope.encodeRecord(UuidV7.newUuidV7(), new byte[payload]);
      }
      assertThat(bound - r.length).isLessThanOrEqualTo(1);
      smallK.readThrough(smallK.append(r, null), Duration.ZERO);
      sent.add(r);
    }
    LogView view = inSmall(8).read();
    assertThat(view.records()).containsExactlyElementsOf(sent);
    assertThat(SegmentPosition.decode(view.tail().position()).ordinal()).isEqualTo(1);
  }

  /**
   * Bug 127 (ended segments spent append sends): an append walks on from the segment the log's
   * newest whole view ends in, and spent one of its sends on each segment past it the log knew had
   * ended, though it sends nothing there. Tail reads learn that segments ended without moving
   * that view, so a log tail-reading behind a writer that ended a segment per record could give
   * up an append with no fault met (no segment found in its sends: NOT_SENT). Found by the
   * commit-protocol fuzzer (calibration set budget, unmutated: K 1, two instances).
   */
  @Test
  void anAppendSpendsNoSendsOnSegmentsTheLogKnowsEnded() {
    SegmentedLog writer = created(1);
    SegmentedLog behind = log(1);
    behind.read(); // a whole view, ending in segment 0, open
    for (int i = 0; i < 2; i++) {
      writer.readThrough(writer.append(record(), null), Duration.ZERO); // segments 0 and 1 end
    }
    LogTail inOne = writer.read().tail();
    assertThat(SegmentPosition.decode(inOne.position()).ordinal()).isEqualTo(1);
    int sends = SegmentedLog.Options.defaults().sendAttempts();
    for (int i = 0; i < sends; i++) {
      writer.readThrough(writer.append(record(), null), Duration.ZERO); // segments 2 to 9 end
    }
    behind.readAfter(inOne); // segments 1 to 9 ended; the whole view still ends in segment 0

    byte[] r = record();
    behind.readThrough(behind.append(r, null), Duration.ZERO);
    List<byte[]> read = log(1).read().records();
    assertThat(read).hasSize(sends + 3);
    assertThat(read.get(sends + 2)).isEqualTo(r);
  }

  /**
   * A commit staged on a tail read, as a catalog's refresh reads, folds the records after the
   * replica it holds through its own (SharedLog#readThrough after a tail): those another writer
   * appended since, and its own, by position, holding none of the records it replayed. It replayed
   * the log whole from its checkpoint instead: the tail read gave the records after its tail alone,
   * the replica folded from them kept no view, and the read through its write was a whole view.
   */
  @Test
  void aCommitStagedOnATailReadFoldsOnlyTheRecordsAfterIt() {
    InMemorySegmentStore segments = new InMemorySegmentStore(1000, 1 << 16, 1 << 22);
    org.intentlog.LogRuntime<EntityVersionsMachine.State, EntityVersionsMachine.Builder,
        EntityVersionsMachine.Txn> mine = runtime(segments);
    org.intentlog.LogRuntime<EntityVersionsMachine.State, EntityVersionsMachine.Builder,
        EntityVersionsMachine.Txn> other = runtime(segments);
    mine.bootstrap(new EntityVersionsMachine.Txn("init", Map.of(), Set.of()));
    Replica<EntityVersionsMachine.State> on = mine.read();
    Replica<EntityVersionsMachine.State> theirs = other.read();
    CommitTrace.open();
    try {
      for (int i = 0; i < 10; i++) {
        on = mine.read(on);
        theirs = other.read(theirs);
        theirs = other.commit(theirs,
            EntityVersionsMachine.Txn.on(theirs.state(), "o" + i, Set.of(), Set.of("e")));
        CommitTrace.drain();
        on = mine.commit(
            on, EntityVersionsMachine.Txn.on(on.state(), "m" + i, Set.of(), Set.of("e")));
        List<CommitTrace.Event> replays = CommitTrace.drain().stream()
            .filter(e -> e.kind() == CommitTrace.Kind.REPLAYED)
            .toList();
        assertThat(replays)
            .as("commit %s folds the other writer's record and its own", i)
            .singleElement()
            .satisfies(e -> {
              assertThat(e.a()).as("folded, not replayed whole").isEqualTo(1);
              assertThat(e.b()).as("records folded").isEqualTo(2);
            });
        assertThat(on.view()).as("the records the replica replayed").isNull();
      }
      assertThat(CommitTrace.drain())
          .noneMatch(e -> e.kind() == CommitTrace.Kind.REPLAYED && e.a() == 0);
    } finally {
      CommitTrace.close();
    }
    assertThat(on.state().history()).hasSize(21);
    assertThat(mine.read().state().history()).isEqualTo(on.state().history());
  }

  /**
   * A compaction that pages the committed set folds the PageOut it reads through onto the replica
   * it checkpoints by position, as a commit folds its record: the one replay of the whole log it
   * checkpoints, and no other.
   */
  @Test
  void aCompactionFoldsItsPageOutByPosition() {
    AtomicLong clock = new AtomicLong(1_800_000_000_000L);
    org.intentlog.LogRuntime<EntityVersionsMachine.State, EntityVersionsMachine.Builder,
        EntityVersionsMachine.Txn> runtime = runtime(
            new InMemorySegmentStore(1000, 1 << 16, 1 << 22),
            new RuntimeConfig(4, 3, 0L, 0L, Long.MAX_VALUE,
                CompactionPolicy.limits(1000, Long.MAX_VALUE), Duration.ZERO, clock::get, 0L, 0L)
                .withRaceByLatency(false));
    runtime.bootstrap(new EntityVersionsMachine.Txn("init", Map.of(), Set.of()));
    Replica<EntityVersionsMachine.State> on = runtime.read();
    for (int i = 0; i < 40; i++) {
      clock.addAndGet(3_600_000L);
      on = runtime.read(on);
      on = runtime.commit(
          on, EntityVersionsMachine.Txn.on(on.state(), "t" + i, Set.of(), Set.of("e")));
    }
    clock.addAndGet(3_600_000L);
    CommitTrace.open();
    try {
      CommitTrace.drain();
      runtime.compact();
      List<CommitTrace.Event> replays = CommitTrace.drain().stream()
          .filter(e -> e.kind() == CommitTrace.Kind.REPLAYED)
          .toList();
      assertThat(replays).as("the log it checkpoints, then its PageOut").hasSize(2);
      assertThat(replays.get(0).a()).as("the log, replayed whole").isEqualTo(0);
      assertThat(replays.get(1).a()).as("its PageOut, folded").isEqualTo(1);
    } finally {
      CommitTrace.close();
    }
    assertThat(runtime.read().state().history()).hasSize(41);
  }

  /** A runtime over a segmented log at {@link #LOCATION} with segments in {@code segments}. */
  private org.intentlog.LogRuntime<EntityVersionsMachine.State, EntityVersionsMachine.Builder,
      EntityVersionsMachine.Txn> runtime(InMemorySegmentStore segments) {
    return runtime(segments, new RuntimeConfig(4, 3, 0L, 0L, Long.MAX_VALUE,
        CompactionPolicy.limits(1000, Long.MAX_VALUE), Duration.ZERO, System::currentTimeMillis,
        RuntimeConfig.DEFAULT_ADMISSION_WINDOW_MS, Long.MAX_VALUE).withRaceByLatency(false));
  }

  /** As {@link #runtime(InMemorySegmentStore)}, with {@code config}. */
  private org.intentlog.LogRuntime<EntityVersionsMachine.State, EntityVersionsMachine.Builder,
      EntityVersionsMachine.Txn> runtime(InMemorySegmentStore segments, RuntimeConfig config) {
    return new org.intentlog.LogRuntime<>(
        new SegmentedLog(AtomicFileLog.segmented(io, LOCATION, () -> 7L, false), segments, "segs",
            SegmentedLog.Options.defaults().withLimit(1000).withRetireTtlMs(0)
                .withClock(() -> 0L)),
        EntityVersionsMachine.INSTANCE, config);
  }

}
