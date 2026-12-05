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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.fileio.StreamLog;
import org.intentlog.kafka.KafkaRecordStreams;

/**
 * Opens a catalog's stream log on Kafka ({@code fileio.catalog.log} {@code kafka},
 * docs/KAFKA_LOG.md "Configuration") from its properties: the catalog object at the catalog's
 * location in its FileIO, in format 5, and the records in the topic the catalog object names, on
 * the cluster {@code fileio.catalog.log.kafka.bootstrap.servers} names. The catalog's only use of
 * {@code intentlog-kafka}, which it depends on optionally: a catalog that keeps another log loads
 * none of it.
 */
public final class KafkaLogs {

  /** A log opened, and its store, whose clients the catalog closes with it. */
  public record Opened(StreamLog log, KafkaRecordStreams store) {}

  private KafkaLogs() {}

  /** Whether {@code key}, under the Kafka log's prefix, is the log's own setting, not a client's. */
  private static boolean own(String key) {
    return key.startsWith("topic.") || key.equals("topic") || key.equals("trim.lag.ms");
  }

  /** The Kafka client settings {@code properties} give: every one under the prefix but the log's. */
  public static Map<String, Object> clientConfig(Map<String, String> properties) {
    Map<String, Object> client = new HashMap<>();
    String prefix = LogCatalogProperties.LOG_KAFKA_PREFIX;
    properties.forEach((key, value) -> {
      if (key.startsWith(prefix) && !own(key.substring(prefix.length()))) {
        client.put(key.substring(prefix.length()), value);
      }
    });
    if (!client.containsKey("bootstrap.servers")) {
      throw new IllegalArgumentException("A Kafka log needs " + prefix + "bootstrap.servers");
    }
    return client;
  }

  /** The settings of the topic a log this catalog creates (docs/KAFKA_LOG.md "Settings"). */
  public static KafkaRecordStreams.Topics topics(Map<String, String> properties) {
    KafkaRecordStreams.Topics topics = KafkaRecordStreams.Topics.defaults();
    String replication = properties.get(LogCatalogProperties.LOG_KAFKA_TOPIC_REPLICATION);
    String minInsync = properties.get(LogCatalogProperties.LOG_KAFKA_TOPIC_MIN_INSYNC);
    if (replication != null || minInsync != null) {
      topics = topics.withReplication(
          replication != null ? Short.parseShort(replication) : topics.replicationFactor(),
          minInsync != null ? Integer.parseInt(minInsync) : topics.minInsyncReplicas());
    }
    String max = properties.get(LogCatalogProperties.LOG_KAFKA_TOPIC_MAX_MESSAGE_BYTES);
    if (max != null) {
      topics = topics.withMaxMessageBytes(Long.parseLong(max));
    }
    String rack = properties.get(LogCatalogProperties.LOG_KAFKA_PREFIX + "client.rack");
    return rack != null ? topics.withClientRack(rack) : topics;
  }

  /** The log's own options {@code properties} set: its topic's name or prefix, and T. */
  public static StreamLog.Options options(Map<String, String> properties) {
    StreamLog.Options options = StreamLog.Options.defaults();
    String prefix = properties.get(LogCatalogProperties.LOG_KAFKA_TOPIC_PREFIX);
    if (prefix != null) {
      options = options.withStreamPrefix(prefix);
    }
    String topic = properties.get(LogCatalogProperties.LOG_KAFKA_TOPIC);
    if (topic != null) {
      options = options.withStream(topic);
    }
    String lag = properties.get(LogCatalogProperties.LOG_KAFKA_TRIM_LAG_MS);
    return lag != null ? options.withTrimLagMs(Long.parseLong(lag)) : options;
  }

  /** The stream log whose catalog object is at {@code catalogLocation} in {@code io}. */
  public static Opened open(SupportsAtomicOperations io, String catalogLocation,
      Map<String, String> properties) {
    KafkaRecordStreams store =
        new KafkaRecordStreams(clientConfig(properties), topics(properties));
    AtomicFileLog catalog = AtomicFileLog.streamed(io, catalogLocation,
        () -> ThreadLocalRandom.current().nextLong(), LogCatalogProperties.readLookup(properties));
    return new Opened(new StreamLog(catalog, store, options(properties)), store);
  }
}
