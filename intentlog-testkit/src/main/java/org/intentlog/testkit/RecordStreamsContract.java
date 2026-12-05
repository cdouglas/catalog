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
package org.intentlog.testkit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.intentlog.streams.RecordStreams;
import org.intentlog.streams.RecordStreams.Fetched;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * What every {@link RecordStreams} store must do (docs/KAFKA_LOG.md), through the SPI alone: the
 * in-memory store and Kafka run the same cases, so the stream log's fuzzing in memory holds for
 * Kafka. A store's tests extend it with {@link #newStore}.
 */
public abstract class RecordStreamsContract {

  protected static final Duration PATIENCE = Duration.ofSeconds(10);

  protected RecordStreams store;
  protected String name;

  /** A store; each case creates streams of its own names in it. */
  protected abstract RecordStreams newStore();

  /** Waits until a later append's time is past every earlier one's, by the store's clock. */
  protected abstract void passTime();

  @BeforeEach
  void setUp() {
    store = newStore();
    name = "contract-" + UUID.randomUUID();
  }

  @AfterEach
  void tearDown() throws Exception {
    try {
      store.delete(name);
    } finally {
      store.close();
    }
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private List<String> values(Fetched f) {
    List<String> out = new ArrayList<>();
    f.records().forEach(r -> out.add(new String(r.value(), StandardCharsets.UTF_8)));
    return out;
  }

  /** The records from {@code from} up to the high watermark, however many fetches that takes. */
  protected Fetched fetchAll(long from) {
    List<RecordStreams.Record> all = new ArrayList<>();
    long next = from;
    while (true) {
      Fetched f = store.fetch(name, next, PATIENCE);
      all.addAll(f.records());
      next = f.next();
      if (next >= f.highWatermark()) {
        return new Fetched(all, next, f.highWatermark());
      }
    }
  }

  @Test
  void aStreamIsCreatedOnceEmptyAtOffsetZero() {
    assertThat(store.describe(name)).isNull();
    assertThat(store.create(name)).isTrue();
    assertThat(store.create(name)).isFalse();
    assertThat(store.describe(name)).isNotNull();
    assertThat(store.describe(name).id()).isNotEmpty();
    assertThat(store.describe(name).maxRecordBytes()).isPositive();
    assertThat(store.startOffset(name)).isZero();
    assertThat(store.endOffset(name)).isZero();
    Fetched f = store.fetch(name, 0L, PATIENCE);
    assertThat(f.records()).isEmpty();
    assertThat(f.next()).isZero();
    assertThat(f.highWatermark()).isZero();
  }

  @Test
  void appendsLandAtContiguousOffsetsAndAreFetchedInOrder() {
    store.create(name);
    for (int i = 0; i < 5; i++) {
      assertThat(store.append(name, bytes("r" + i))).isEqualTo(i);
    }
    assertThat(store.endOffset(name)).isEqualTo(5L);
    Fetched all = fetchAll(0L);
    assertThat(values(all)).containsExactly("r0", "r1", "r2", "r3", "r4");
    assertThat(all.records()).extracting(RecordStreams.Record::offset)
        .containsExactly(0L, 1L, 2L, 3L, 4L);
    assertThat(all.next()).isEqualTo(5L);
    assertThat(all.highWatermark()).isEqualTo(5L);
    Fetched later = fetchAll(3L);
    assertThat(values(later)).containsExactly("r3", "r4");
    Fetched none = store.fetch(name, 5L, PATIENCE);
    assertThat(none.records()).isEmpty();
    assertThat(none.next()).isEqualTo(5L);
  }

  @Test
  void aFetchFromADeletedOffsetIsTrimmed() {
    store.create(name);
    for (int i = 0; i < 4; i++) {
      store.append(name, bytes("r" + i));
    }
    store.deleteBefore(name, 2L);
    assertThat(store.startOffset(name)).isEqualTo(2L);
    assertThatThrownBy(() -> store.fetch(name, 1L, PATIENCE))
        .isInstanceOf(RecordStreams.Trimmed.class);
    assertThat(values(fetchAll(2L))).containsExactly("r2", "r3");
    store.deleteBefore(name, 1L); // a start already later stays
    assertThat(store.startOffset(name)).isEqualTo(2L);
  }

  @Test
  void theOffsetAtATimeIsTheFirstAppendedThenOrLater() {
    store.create(name);
    store.append(name, bytes("old"));
    passTime();
    long between = System.currentTimeMillis();
    passTime();
    store.append(name, bytes("new"));
    assertThat(store.offsetAt(name, between)).isEqualTo(1L);
    assertThat(store.offsetAt(name, 0L)).isZero();
    passTime();
    assertThat(store.offsetAt(name, System.currentTimeMillis())).isEqualTo(2L);
  }

  @Test
  void aStreamCreatedAgainHasAnotherIdAndStartsAtZero() {
    store.create(name);
    byte[] first = store.describe(name).id();
    store.append(name, bytes("r0"));
    store.append(name, bytes("r1"));
    store.delete(name);
    assertThat(store.describe(name)).isNull();
    store.create(name);
    assertThat(store.describe(name).id()).isNotEqualTo(first);
    assertThat(store.endOffset(name)).isZero();
    // a reader of the old stream, at offset 2, finds it ends before that
    Fetched f = store.fetch(name, 0L, PATIENCE);
    assertThat(f.highWatermark()).isLessThan(2L);
  }

  /**
   * The record limit a stream describes is safe, the largest record the runtime sends (it rejects
   * a larger one before sending it): a record of the limit lands, and one far past it (twice) is
   * refused, landing nothing. Kafka's own limit is a batch's, a little more than its record's.
   */
  @Test
  void aRecordOfTheLimitLandsAndOneFarPastItIsRefused() {
    store.create(name);
    long limit = store.describe(name).maxRecordBytes();
    assertThat(store.append(name, new byte[(int) limit])).isZero();
    assertThatThrownBy(() -> store.append(name, new byte[(int) Math.min(2 * limit, 64L << 20)]))
        .isInstanceOf(RecordStreams.Refused.class);
    assertThat(store.endOffset(name)).isEqualTo(1L);
  }

  @Test
  void aStreamThatDoesNotExistIsNotFound() {
    assertThatThrownBy(() -> store.append(name, bytes("r")))
        .isInstanceOf(RecordStreams.NotFound.class);
    assertThatThrownBy(() -> store.fetch(name, 0L, PATIENCE))
        .isInstanceOf(RecordStreams.NotFound.class);
  }
}
