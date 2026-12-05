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

import static org.assertj.core.api.Assumptions.assumeThat;

import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.intentlog.SharedLog;
import org.intentlog.kafka.KafkaRecordStreams;
import org.intentlog.testkit.SharedLogContract;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

/**
 * The log contract on the stream log over a real broker (one KRaft node in Docker), its catalog
 * object in memory: the trim lagging by its default, and not at all. Skipped without Docker.
 */
class StreamLogOnKafkaIT {

  private static KafkaContainer kafka;
  private static KafkaRecordStreams streams;

  @BeforeAll
  static void startBroker() {
    assumeThat(DockerClientFactory.instance().isDockerAvailable()).as("Docker").isTrue();
    kafka = new KafkaContainer(System.getProperty("kafka.image", "apache/kafka:3.9.2"))
        .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
    kafka.start();
    streams = new KafkaRecordStreams(Map.of("bootstrap.servers", kafka.getBootstrapServers()),
        KafkaRecordStreams.Topics.defaults().withReplication((short) 1, 1));
  }

  @AfterAll
  static void stopBroker() {
    if (streams != null) {
      streams.close();
    }
    if (kafka != null) {
      kafka.stop();
    }
  }

  /** A log of its own: its catalog object in a store of its own, its topic named after it. */
  static StreamLog log(long trimLagMs) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    AtomicFileLog catalog = AtomicFileLog.streamed(io, "mem:///warehouse/catalog", () -> 42L, false);
    return new StreamLog(catalog, streams, StreamLog.Options.defaults()
        .withStreamPrefix("it-" + UUID.randomUUID() + "-").withTrimLagMs(trimLagMs));
  }

  @Nested
  class TrimLags extends SharedLogContract {
    @Override
    protected SharedLog newLog() {
      return log(300_000L);
    }
  }

  @Nested
  class TrimAtOnce extends SharedLogContract {
    @Override
    protected SharedLog newLog() {
      return log(-1L);
    }
  }
}
