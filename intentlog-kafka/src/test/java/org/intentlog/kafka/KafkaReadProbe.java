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
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.LongSupplier;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import org.intentlog.streams.RecordStreams;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

/**
 * The latency of a stream's requests on a broker, for docs/KAFKA_LOG.md "Reading": an append, a
 * read through a write (the record just appended), a read of another client's record, and a read
 * at the tail of an idle stream, each timed alone, a few hundred times (and the end offset the
 * store's admin client asks, and a few reads of the whole stream), with the store's own
 * request counts ({@link KafkaRecordStreams#requests}) and the requests its clients sent on the
 * wire (their JMX counters: a poll may send fetches it does not count).
 *
 * <p>Not a test: its name matches neither surefire's nor failsafe's patterns, so it runs only when
 * named, {@code mvn verify -pl intentlog-kafka -am -Dtest=KafkaReadProbe} with {@code
 * -Dprobe.n} (records each, default 300), {@code -Dprobe.out} (a directory for {@code
 * latency.json}) and {@code -Dprobe.bootstrap} (a cluster of three brokers or more, topics of
 * three replicas, two in sync; default a broker of its own in Docker, topics of one replica).
 */
class KafkaReadProbe {

  private static final Duration PATIENCE = Duration.ofSeconds(10);
  private static final int RECORD_BYTES = 512;

  /** One kind of operation's samples: latencies, and requests by kind, summed. */
  private static final class Samples {
    final List<Long> nanos = new ArrayList<>();
    final Map<String, Long> storeRequests = new TreeMap<>();
    final Map<String, Double> wire = new TreeMap<>();

    void add(long ns, Map<String, KafkaRecordStreams.Count> requests, Map<String, Double> sent) {
      nanos.add(ns);
      requests.forEach((kind, c) -> storeRequests.merge(kind, c.n(), Long::sum));
      sent.forEach((k, v) -> wire.merge(k, v, Double::sum));
    }

    double quantileMs(double q) {
      long[] sorted = nanos.stream().mapToLong(Long::longValue).sorted().toArray();
      int i = (int) Math.ceil(q * sorted.length) - 1;
      return sorted[Math.max(0, Math.min(sorted.length - 1, i))] / 1e6;
    }

    double meanMs() {
      return nanos.stream().mapToLong(Long::longValue).average().orElse(0) / 1e6;
    }
  }

  @Test
  void probe() throws Exception {
    String bootstrap = System.getProperty("probe.bootstrap");
    int n = Integer.getInteger("probe.n", 300);
    KafkaContainer kafka = null;
    if (bootstrap == null) {
      assumeThat(DockerClientFactory.instance().isDockerAvailable()).as("Docker").isTrue();
      kafka = new KafkaContainer(System.getProperty("kafka.image", "apache/kafka:3.9.2"))
          .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
      kafka.start();
      bootstrap = kafka.getBootstrapServers();
    }
    KafkaRecordStreams.Topics topics = kafka != null
        ? KafkaRecordStreams.Topics.defaults().withReplication((short) 1, 1)
        : KafkaRecordStreams.Topics.defaults();
    String name = "probe-" + UUID.randomUUID();
    try (KafkaRecordStreams store = new KafkaRecordStreams(Map.of("bootstrap.servers", bootstrap),
            topics);
        KafkaRecordStreams other = new KafkaRecordStreams(
            Map.of("bootstrap.servers", bootstrap), topics)) {
      store.create(name);
      byte[] record = new byte[RECORD_BYTES];
      Arrays.fill(record, (byte) 'x');
      Map<String, Samples> samples = new LinkedHashMap<>();
      for (String op : List.of("append", "read_through_write", "read_after_other", "tail_read",
          "end_offset", "read_whole")) {
        samples.put(op, new Samples());
      }
      long[] position = {0L};
      // warm the clients up (connections, metadata) before any sample
      for (int i = 0; i < 20; i++) {
        position[0] = store.append(name, record) + 1;
        store.fetch(name, position[0] - 1, PATIENCE);
        store.fetch(name, position[0], PATIENCE);
        position[0] = other.append(name, record) + 1;
        store.fetch(name, position[0] - 1, PATIENCE);
      }
      for (int i = 0; i < n; i++) {
        time(store, samples.get("append"), () -> {
          position[0] = store.append(name, record) + 1;
          return 0;
        });
        long from = position[0] - 1;
        time(store, samples.get("read_through_write"), () ->
            position[0] = expect(store.fetch(name, from, PATIENCE), from, 1));
        long before = other.append(name, record);
        time(store, samples.get("read_after_other"), () ->
            position[0] = expect(store.fetch(name, before, PATIENCE), before, 1));
        long end = position[0];
        time(store, samples.get("tail_read"), () ->
            expect(store.fetch(name, end, PATIENCE), end, 0));
        time(store, samples.get("end_offset"), () -> store.endOffset(name));
      }
      // the whole stream, a few times: its requests, by the store's count and on the wire
      for (int i = 0; i < 5; i++) {
        long end = position[0];
        time(store, samples.get("read_whole"), () -> {
          List<RecordStreams.Record> all = new ArrayList<>();
          long next = 0L;
          while (next < end) {
            RecordStreams.Fetched f = store.fetch(name, next, PATIENCE);
            all.addAll(f.records());
            next = f.next();
          }
          assertThat(all).hasSize((int) end);
          return next;
        });
      }
      report(samples, bootstrap, n, kafka != null);
      store.delete(name);
    } finally {
      if (kafka != null) {
        kafka.stop();
      }
    }
  }

  /** The fetch took {@code records} records from {@code from}, and reached its end; its next. */
  private static long expect(RecordStreams.Fetched f, long from, int records) {
    assertThat(f.records()).hasSize(records);
    assertThat(f.next()).isEqualTo(from + records);
    assertThat(f.highWatermark()).isEqualTo(f.next());
    return f.next();
  }

  private static void time(KafkaRecordStreams store, Samples into, LongSupplier op) {
    store.resetRequests();
    Map<String, Double> sentBefore = wireRequests();
    long start = System.nanoTime();
    op.getAsLong();
    long ns = System.nanoTime() - start;
    Map<String, Double> sent = wireRequests();
    sent.replaceAll((k, v) -> v - sentBefore.getOrDefault(k, 0.0));
    into.add(ns, store.requests(), sent);
  }

  /**
   * The requests this JVM's Kafka clients sent, by client type, from their JMX counters ({@code
   * request-total}), and the consumers' fetches ({@code fetch-total}).
   */
  static Map<String, Double> wireRequests() {
    MBeanServer server = ManagementFactory.getPlatformMBeanServer();
    Map<String, Double> out = new TreeMap<>();
    sum(server, out, "consumer", "kafka.consumer:type=consumer-metrics,client-id=*",
        "request-total");
    sum(server, out, "consumer_fetch",
        "kafka.consumer:type=consumer-fetch-manager-metrics,client-id=*", "fetch-total");
    sum(server, out, "admin", "kafka.admin.client:type=admin-client-metrics,client-id=*",
        "request-total");
    sum(server, out, "producer", "kafka.producer:type=producer-metrics,client-id=*",
        "request-total");
    return out;
  }

  private static void sum(MBeanServer server, Map<String, Double> out, String key, String pattern,
      String attribute) {
    try {
      double total = 0;
      for (ObjectName name : server.queryNames(new ObjectName(pattern), null)) {
        Object v = server.getAttribute(name, attribute);
        if (v instanceof Number num && !Double.isNaN(num.doubleValue())) {
          total += num.doubleValue();
        }
      }
      out.put(key, total);
    } catch (Exception e) {
      throw new IllegalStateException("JMX: " + pattern, e);
    }
  }

  private static void report(Map<String, Samples> samples, String bootstrap, int n,
      boolean container) throws IOException {
    StringBuilder json = new StringBuilder("{\"n\": " + n + ", \"record_bytes\": " + RECORD_BYTES
        + ", \"broker\": \"" + (container ? "testcontainers apache/kafka, one broker" : bootstrap)
        + "\", \"ops\": {");
    StringBuilder table = new StringBuilder(String.format("%-20s %9s %9s %9s %9s  %s%n", "op",
        "p50 ms", "p99 ms", "mean ms", "max ms", "requests per op: store's | on the wire"));
    String sep = "";
    for (Map.Entry<String, Samples> e : samples.entrySet()) {
      Samples s = e.getValue();
      int count = s.nanos.size();
      Map<String, Double> store = new TreeMap<>();
      s.storeRequests.forEach((k, v) -> store.put(k, v / (double) count));
      Map<String, Double> wire = new TreeMap<>();
      s.wire.forEach((k, v) -> wire.put(k, v / count));
      json.append(sep).append(String.format(
          "\"%s\": {\"p50_ms\": %.3f, \"p99_ms\": %.3f, \"mean_ms\": %.3f, \"max_ms\": %.3f, "
              + "\"store_requests\": %s, \"wire_requests\": %s}",
          e.getKey(), s.quantileMs(0.5), s.quantileMs(0.99), s.meanMs(), s.quantileMs(1.0),
          jsonMap(store), jsonMap(wire)));
      sep = ", ";
      table.append(String.format("%-20s %9.2f %9.2f %9.2f %9.2f  %s | %s%n", e.getKey(),
          s.quantileMs(0.5), s.quantileMs(0.99), s.meanMs(), s.quantileMs(1.0), store, wire));
    }
    json.append("}}\n");
    System.out.print(table);
    String out = System.getProperty("probe.out");
    if (out != null) {
      Path dir = Path.of(out);
      Files.createDirectories(dir);
      Files.writeString(dir.resolve("latency.json"), json, StandardCharsets.UTF_8);
      Files.writeString(dir.resolve("latency.txt"), table, StandardCharsets.UTF_8);
    }
  }

  private static String jsonMap(Map<String, Double> m) {
    StringBuilder b = new StringBuilder("{");
    String sep = "";
    for (Map.Entry<String, Double> e : m.entrySet()) {
      b.append(sep).append('"').append(e.getKey()).append("\": ")
          .append(String.format("%.3f", e.getValue()));
      sep = ", ";
    }
    return b.append('}').toString();
  }
}
