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

import java.util.Map;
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
    assertThat(fetchAll(0L).records()).hasSize(3);
    kafka.fetch(name, 3L, PATIENCE); // at the end: a fetch that brings nothing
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
    assertThat(fetch.empty()).isPositive();
    assertThat(fetch.n()).isGreaterThan(fetch.empty());
    assertThat(requests.get(KafkaRecordStreams.LIST_OFFSETS).n()).isEqualTo(1L);
    assertThat(requests).doesNotContainKey(KafkaRecordStreams.CREATE_TOPIC);

    kafka.resetRequests();
    assertThat(kafka.requests()).isEmpty();
    kafka.delete(name);
    assertThat(kafka.requests().get(KafkaRecordStreams.DELETE_TOPIC).n()).isEqualTo(1L);
    kafka.create(name); // for the contract's tear-down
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
