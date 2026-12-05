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
package org.apache.iceberg.io;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.intentlog.kafka.KafkaRecordStreams;
import org.junit.jupiter.api.Test;

/** The Kafka log's settings, as a catalog's properties give them (docs/KAFKA_LOG.md). */
class TestKafkaLogs {

  private static final String P = LogCatalogProperties.LOG_KAFKA_PREFIX;

  @Test
  void clientSettingsAreEveryPropertyUnderThePrefixButTheLogsOwn() {
    Map<String, String> properties = Map.of(
        P + "bootstrap.servers", "b-1:9092",
        P + "security.protocol", "SASL_SSL",
        P + "client.rack", "usw2-az3",
        P + "topic.prefix", "cat-",
        P + "topic.replication.factor", "3",
        P + "trim.lag.ms", "1000",
        "fileio.catalog.inline", "true");
    assertThat(KafkaLogs.clientConfig(properties)).containsOnly(
        Map.entry("bootstrap.servers", "b-1:9092"),
        Map.entry("security.protocol", "SASL_SSL"),
        Map.entry("client.rack", "usw2-az3"));
    KafkaRecordStreams.Topics topics = KafkaLogs.topics(properties);
    assertThat(topics.replicationFactor()).isEqualTo((short) 3);
    assertThat(topics.minInsyncReplicas()).isEqualTo(2);
    assertThat(topics.clientRack()).isEqualTo("usw2-az3");
    assertThat(KafkaLogs.options(properties).streamPrefix()).isEqualTo("cat-");
    assertThat(KafkaLogs.options(properties).trimLagMs()).isEqualTo(1000L);
    assertThat(KafkaLogs.options(Map.of()).stream()).isNull();
  }

  @Test
  void aKafkaLogNeedsItsCluster() {
    assertThatThrownBy(() -> KafkaLogs.clientConfig(Map.of(P + "topic", "t")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("bootstrap.servers");
  }

  @Test
  void kafkaIsALogKind() {
    assertThat(LogCatalogProperties.log(Map.of(LogCatalogProperties.LOG, "kafka")))
        .isEqualTo(LogCatalogProperties.LOG_KAFKA);
  }
}
