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
package org.intentlog.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.intentlog.streams.RecordStreams;
import org.intentlog.testkit.RecordStreamsContract;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

/**
 * The stream contract on a real broker: one KRaft node in Docker (Testcontainers), so that the
 * in-memory store the fuzzers use is held to Kafka's behavior. Skipped without Docker.
 */
class KafkaRecordStreamsIT extends RecordStreamsContract {

  private static KafkaContainer kafka;

  @BeforeAll
  static void startBroker() {
    assumeThat(DockerClientFactory.instance().isDockerAvailable()).as("Docker").isTrue();
    // as MSK's brokers are: no topic is created by a client's request for it
    kafka = new KafkaContainer(System.getProperty("kafka.image", "apache/kafka:3.9.2"))
        .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
    kafka.start();
  }

  @AfterAll
  static void stopBroker() {
    if (kafka != null) {
      kafka.stop();
    }
  }

  /** A store on the broker, whose topics have one replica: there is one broker. */
  static KafkaRecordStreams store(String bootstrap) {
    return new KafkaRecordStreams(Map.of("bootstrap.servers", bootstrap),
        KafkaRecordStreams.Topics.defaults().withReplication((short) 1, 1)
            .withMaxMessageBytes(1L << 20));
  }

  /**
   * The store counts its requests of Kafka on the calling thread, by kind and outcome: what
   * catalog-bench's u2 attributes to a writer. Another thread's requests are its own; a reset
   * clears the thread's.
   */
  @Test
  void requestsAreCountedOnTheCallingThreadByKindAndOutcome() throws Exception {
    KafkaRecordStreams kafka = (KafkaRecordStreams) store;
    kafka.create(name);
    kafka.resetRequests();
    for (int i = 0; i < 3; i++) {
      kafka.append(name, new byte[10]);
    }
    assertThatThrownBy(() -> kafka.append(name, new byte[(int) (2 * kafka.maxRecordBytes())]))
        .isInstanceOf(RecordStreams.Refused.class);
    assertThat(fetchAll(0L).records()).hasSize(3); // through its own appends: one fetch
    kafka.fetch(name, 3L, PATIENCE); // at the end: the end offset alone
    kafka.endOffset(name);
    Thread other = new Thread(() -> kafka.append(name, new byte[7]));
    other.start();
    other.join();

    var requests = kafka.requests();
    KafkaRecordStreams.Count produce = requests.get(KafkaRecordStreams.PRODUCE);
    assertThat(produce.n()).isEqualTo(4L);
    assertThat(produce.errors()).isEqualTo(1L); // the refused one
    assertThat(produce.timeouts()).isZero();
    assertThat(produce.bytesOut()).isEqualTo(30L + 2 * kafka.maxRecordBytes());
    assertThat(produce.nanos()).isPositive();
    KafkaRecordStreams.Count fetch = requests.get(KafkaRecordStreams.FETCH);
    assertThat(fetch.bytesIn()).isEqualTo(30L);
    assertThat(fetch.n()).isEqualTo(1L);
    assertThat(fetch.empty()).isZero();
    assertThat(requests.get(KafkaRecordStreams.LIST_OFFSETS).n()).isEqualTo(2L);
    assertThat(requests).doesNotContainKey(KafkaRecordStreams.CREATE_TOPIC);

    kafka.resetRequests();
    assertThat(kafka.requests()).isEmpty();
    kafka.delete(name);
    assertThat(kafka.requests().get(KafkaRecordStreams.DELETE_TOPIC).n()).isEqualTo(1L);
    kafka.create(name); // for the contract's tear-down
  }

  /**
   * Bug 173 (Kafka tail read waits its poll timeout): a read at the end of an idle stream asks the
   * end offset, one request, and returns at once, where it waited out two polls of 100 ms; a read
   * through the store's own append fetches once, and has the append; a read of another client's
   * append asks the end, then fetches once. Each read's requests are exact; the tail reads' median
   * is well under one poll's timeout.
   */
  @Test
  void aReadAtTheEndAsksTheEndOffsetAloneAndReturnsAtOnce() {
    KafkaRecordStreams streams = (KafkaRecordStreams) store;
    streams.create(name);
    try (KafkaRecordStreams other = store(kafka.getBootstrapServers())) {
      long next = 0L;
      long[] tail = new long[20];
      List<Map<String, Long>> atTheEnd = new ArrayList<>();
      List<Map<String, Long>> throughOurs = new ArrayList<>();
      List<Map<String, Long>> ofTheirs = new ArrayList<>();
      for (int i = 0; i < tail.length; i++) {
        streams.resetRequests();
        long start = System.nanoTime();
        RecordStreams.Fetched f = streams.fetch(name, next, PATIENCE);
        tail[i] = System.nanoTime() - start;
        assertThat(f.records()).isEmpty();
        assertThat(f.next()).isEqualTo(next).isEqualTo(f.highWatermark());
        atTheEnd.add(kinds(streams));

        long ours = streams.append(name, ("ours" + i).getBytes(StandardCharsets.UTF_8));
        streams.resetRequests();
        f = streams.fetch(name, next, PATIENCE);
        assertThat(f.records()).extracting(RecordStreams.Record::offset).containsExactly(ours);
        assertThat(f.next()).isEqualTo(ours + 1).isEqualTo(f.highWatermark());
        throughOurs.add(kinds(streams));
        next = f.next();

        long theirs = other.append(name, ("theirs" + i).getBytes(StandardCharsets.UTF_8));
        streams.resetRequests();
        f = streams.fetch(name, next, PATIENCE);
        assertThat(f.records()).extracting(RecordStreams.Record::offset).containsExactly(theirs);
        assertThat(f.next()).isEqualTo(theirs + 1).isEqualTo(f.highWatermark());
        ofTheirs.add(kinds(streams));
        next = f.next();
      }
      Arrays.sort(tail);
      assertThat(tail[tail.length / 2]).as("a tail read's median, ns")
          .isLessThan(Duration.ofMillis(50).toNanos());
      assertThat(atTheEnd).as("a tail read's requests")
          .containsOnly(Map.of(KafkaRecordStreams.LIST_OFFSETS, 1L));
      assertThat(throughOurs).as("a read through the store's own append's requests")
          .containsOnly(Map.of(KafkaRecordStreams.FETCH, 1L));
      assertThat(ofTheirs).as("a read of another client's append's requests")
          .containsOnly(Map.of(KafkaRecordStreams.LIST_OFFSETS, 1L, KafkaRecordStreams.FETCH, 1L));
    }
  }

  /**
   * docs/KAFKA_LOG.md "Catching up": a fetch for a reader that takes at most N records, from
   * further than N behind the end, asks the end alone and returns no record, with the end; within
   * N it fetches as any fetch; and from before the store's own appends, more than N of them, it
   * sends no request at all.
   */
  @Test
  void aFetchFarFromTheEndThatMayStopAsksTheEndAlone() {
    KafkaRecordStreams streams = (KafkaRecordStreams) store;
    streams.create(name);
    try (KafkaRecordStreams other = store(kafka.getBootstrapServers())) {
      for (int i = 0; i < 5; i++) {
        other.append(name, ("theirs" + i).getBytes(StandardCharsets.UTF_8));
      }
      streams.resetRequests();
      RecordStreams.Fetched f = streams.fetch(name, 0L, PATIENCE, 3L);
      assertThat(f.records()).isEmpty();
      assertThat(f.next()).isZero();
      assertThat(f.highWatermark()).isEqualTo(5L);
      assertThat(kinds(streams)).isEqualTo(Map.of(KafkaRecordStreams.LIST_OFFSETS, 1L));

      streams.resetRequests();
      f = streams.fetch(name, 2L, PATIENCE, 3L);
      assertThat(f.records()).extracting(RecordStreams.Record::offset).containsExactly(2L, 3L, 4L);
      assertThat(f.next()).isEqualTo(5L).isEqualTo(f.highWatermark());
      assertThat(kinds(streams))
          .isEqualTo(Map.of(KafkaRecordStreams.LIST_OFFSETS, 1L, KafkaRecordStreams.FETCH, 1L));

      for (int i = 0; i < 5; i++) {
        streams.append(name, ("ours" + i).getBytes(StandardCharsets.UTF_8));
      }
      streams.resetRequests();
      f = streams.fetch(name, 5L, PATIENCE, 3L);
      assertThat(f.records()).isEmpty();
      assertThat(f.next()).isEqualTo(5L);
      assertThat(f.highWatermark()).isEqualTo(10L);
      assertThat(streams.requests()).as("its own appends say so").isEmpty();
    }
  }

  /** The calling thread's requests by kind, each kind's count. */
  private static Map<String, Long> kinds(KafkaRecordStreams streams) {
    Map<String, Long> n = new TreeMap<>();
    streams.requests().forEach((kind, c) -> n.put(kind, c.n()));
    return n;
  }

  @Override
  protected RecordStreams newStore() {
    return store(kafka.getBootstrapServers());
  }

  @Override
  protected void passTime() {
    try {
      Thread.sleep(50L);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
