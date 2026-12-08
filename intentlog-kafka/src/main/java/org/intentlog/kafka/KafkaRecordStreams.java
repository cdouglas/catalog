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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.intentlog.streams.RecordStreams;

/**
 * {@link RecordStreams} on Kafka (docs/KAFKA_LOG.md): a stream is partition 0 of a topic of its own
 * name. Appends go through one idempotent producer ({@code acks=all}); fetches through consumers
 * assigned to the partition, with no group, pooled since one is not thread-safe and kept assigned
 * between reads, reading up to the high watermark ({@code read_uncommitted}, {@code
 * auto.offset.reset} {@code none}), which a fetch asks first unless the store's own append lies
 * past where it reads ({@link #fetch}); the start, end and time offsets, deletes and topics through
 * the admin client.
 *
 * <p>The brokers must not create topics on their own ({@code auto.create.topics.enable} false, MSK's
 * default): the 3.9 producer cannot refuse it, and an append to a topic deleted under a log would
 * land in a new one at offset 0, which the log's next read refuses as a stream that went back
 * (docs/KAFKA_LOG.md K10). Its consumers refuse it themselves.
 *
 * <p>It counts its requests of Kafka on each calling thread, by kind ({@link #requests}): what a
 * caller that runs a writer a thread attributes to it (catalog-bench's u2 media benchmark).
 *
 * <p>The settings of the topics it creates are {@link Topics}'; a creator that names its zone
 * ({@link Topics#clientRack}) puts a broker of that zone first among the partition's replicas, its
 * preferred leader (K12). Client settings pass through as given, over this store's defaults.
 */
public final class KafkaRecordStreams implements RecordStreams {

  private static final System.Logger LOG = System.getLogger(KafkaRecordStreams.class.getName());

  /** A record batch's overhead beyond its one record's value, with room to spare. */
  static final long BATCH_OVERHEAD = 512L;

  /** An offset not known yet. */
  private static final long UNKNOWN = -1L;

  /** How long one poll of a fetch waits for a response before the fetch checks its deadline. */
  private static final Duration POLL = Duration.ofMillis(100);

  /** How long a topic just created or deleted takes to appear or go, at most. */
  private static final Duration SETTLE = Duration.ofSeconds(30);

  /**
   * The settings of the topics this store creates (docs/KAFKA_LOG.md "Settings"): replication,
   * {@code min.insync.replicas}, {@code max.message.bytes}, and the creator's zone (null: none).
   */
  public record Topics(short replicationFactor, int minInsyncReplicas, long maxMessageBytes,
      String clientRack) {

    /** Three replicas, two in sync, records of up to 4 MiB, no zone. */
    public static Topics defaults() {
      return new Topics((short) 3, 2, 4L << 20, null);
    }

    public Topics withReplication(short factor, int minInsync) {
      return new Topics(factor, minInsync, maxMessageBytes, clientRack);
    }

    public Topics withMaxMessageBytes(long bytes) {
      return new Topics(replicationFactor, minInsyncReplicas, bytes, clientRack);
    }

    public Topics withClientRack(String rack) {
      return new Topics(replicationFactor, minInsyncReplicas, maxMessageBytes, rack);
    }
  }

  private final Map<String, Object> consumerConfig;
  private final Topics topics;
  private final Admin admin;
  private final KafkaProducer<byte[], byte[]> producer;
  // the offset after this store's newest acknowledged append to each stream
  private final ConcurrentHashMap<String, Long> acked = new ConcurrentHashMap<>();
  // idle consumers by the topic each is assigned to
  private final ConcurrentHashMap<String, ConcurrentLinkedQueue<KafkaConsumer<byte[], byte[]>>>
      idle = new ConcurrentHashMap<>();
  private final ListOffsetsOptions uncommitted =
      new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED);

  /** A produce: one append ({@link #append}). */
  public static final String PRODUCE = "produce";
  /**
   * A fetch: one poll of a consumer, which returns every record of the fetch it waited for ({@link
   * #fetch} polls until it reaches the high watermark). As it returns records the consumer also
   * sends the next fetch, which no read waits for, uncounted (docs/KAFKA_LOG.md "Request counts").
   */
  public static final String FETCH = "fetch";
  /**
   * A lookup of an offset: the start, the end, or the offset at a time; and the end a {@link
   * #fetch} asks first.
   */
  public static final String LIST_OFFSETS = "list_offsets";
  /** A deletion of the records before an offset (the trim). */
  public static final String DELETE_RECORDS = "delete_records";
  /** A topic's creation (an attempt: a topic still being deleted is created again). */
  public static final String CREATE_TOPIC = "create_topic";
  /** A topic's deletion. */
  public static final String DELETE_TOPIC = "delete_topic";
  /** A description: a topic's id and configuration, or the cluster's brokers (K12). */
  public static final String DESCRIBE = "describe";

  /**
   * One kind of request's counts on a thread: the requests ({@code n}), the bytes of records they
   * sent and received, their wall time (the client's own retries included), and how they ended
   * other than in success: {@code errors}, refused or failed with nothing landed (an admin
   * request: any failure); {@code timeouts}, a produce of unknown outcome; {@code empty}, a fetch
   * that brought no record. A produce that succeeded is {@code n - errors - timeouts}.
   */
  public record Count(long n, long bytesOut, long bytesIn, long nanos, long errors,
      long timeouts, long empty) {}

  private static final int N = 0;
  private static final int OUT = 1;
  private static final int IN = 2;
  private static final int NANOS = 3;
  private static final int ERRORS = 4;
  private static final int TIMEOUTS = 5;
  private static final int EMPTY = 6;

  // each thread's counts by kind, since its last reset
  private final ThreadLocal<Map<String, long[]>> counts =
      ThreadLocal.withInitial(LinkedHashMap::new);

  /** The calling thread's requests of Kafka through this store since its last reset, by kind. */
  public Map<String, Count> requests() {
    Map<String, Count> out = new LinkedHashMap<>();
    counts.get().forEach((kind, c) ->
        out.put(kind, new Count(c[N], c[OUT], c[IN], c[NANOS], c[ERRORS], c[TIMEOUTS], c[EMPTY])));
    return out;
  }

  /** Resets the calling thread's counts. */
  public void resetRequests() {
    counts.get().clear();
  }

  /** Counts a request of {@code kind} that began at {@code startNanos}. */
  private void count(String kind, long startNanos, long out, long in, int ended) {
    long[] c = counts.get().computeIfAbsent(kind, k -> new long[7]);
    c[N]++;
    c[OUT] += out;
    c[IN] += in;
    c[NANOS] += System.nanoTime() - startNanos;
    if (ended >= 0) {
      c[ended]++;
    }
  }

  /** An admin request of {@code kind}, counted; a failure counts as an error. */
  private <T> T counted(String kind, java.util.function.Supplier<T> request) {
    long start = System.nanoTime();
    boolean failed = true;
    try {
      T result = request.get();
      failed = false;
      return result;
    } finally {
      count(kind, start, 0L, 0L, failed ? ERRORS : -1);
    }
  }

  /**
   * A store on the cluster {@code client} names ({@code bootstrap.servers} and any client setting,
   * authentication included, over this store's defaults), creating topics as {@code topics} says.
   */
  public KafkaRecordStreams(Map<String, Object> client, Topics topics) {
    this.topics = topics;
    long requestBytes = topics.maxMessageBytes() + BATCH_OVERHEAD;

    Map<String, Object> admin = new HashMap<>(client);
    admin.putIfAbsent(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
    this.admin = Admin.create(admin);

    Map<String, Object> producer = new HashMap<>();
    producer.put(ProducerConfig.ACKS_CONFIG, "all");
    producer.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    producer.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
    producer.put(ProducerConfig.LINGER_MS_CONFIG, 0);
    producer.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
    producer.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
    // how long a send waits for a topic's metadata: a topic that does not exist is not found then
    producer.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
    producer.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, (int) requestBytes);
    producer.putAll(client);
    producer.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    producer.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    this.producer = new KafkaProducer<>(producer);

    Map<String, Object> consumer = new HashMap<>();
    consumer.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    consumer.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    consumer.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
    consumer.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1);
    consumer.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 0);
    consumer.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, (int) requestBytes);
    // a poll returns every record its fetch brought, so that a poll is a fetch
    consumer.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Integer.MAX_VALUE);
    consumer.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
    if (topics.clientRack() != null) {
      consumer.put(ConsumerConfig.CLIENT_RACK_CONFIG, topics.clientRack());
    }
    consumer.putAll(client);
    consumer.remove(ConsumerConfig.GROUP_ID_CONFIG);
    consumer.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    consumer.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    this.consumerConfig = consumer;
  }

  private static TopicPartition partition(String name) {
    return new TopicPartition(name, 0);
  }

  @Override
  public long maxRecordBytes() {
    return topics.maxMessageBytes() - BATCH_OVERHEAD;
  }

  // ============================================================
  // Topics
  // ============================================================

  @Override
  public boolean create(String name) {
    Map<String, String> configs = Map.of(
        "min.insync.replicas", Integer.toString(topics.minInsyncReplicas()),
        "unclean.leader.election.enable", "false",
        "cleanup.policy", "delete",
        "retention.ms", "-1",
        "retention.bytes", "-1",
        "message.timestamp.type", "LogAppendTime",
        "max.message.bytes", Long.toString(topics.maxMessageBytes()));
    long deadline = System.nanoTime() + SETTLE.toNanos();
    while (true) {
      try {
        NewTopic topic = newTopic(name).configs(configs);
        counted(CREATE_TOPIC, () -> get(admin.createTopics(List.of(topic)).all()));
        awaitDescribed(name, deadline);
        return true;
      } catch (TopicExistsException e) {
        if (describe(name) != null) {
          return false;
        }
        // marked for deletion, not yet gone: create it once it is
        if (System.nanoTime() > deadline) {
          throw new UncheckedIOException(new IOException("The topic " + name
              + " is still being deleted after " + SETTLE, e));
        }
        pause(100L);
      }
    }
  }

  /** The partition's topic, its replicas a broker of the creator's zone first if it names one. */
  private NewTopic newTopic(String name) {
    short factor = topics.replicationFactor();
    if (topics.clientRack() == null) {
      return new NewTopic(name, 1, factor);
    }
    List<Node> nodes =
        new ArrayList<>(counted(DESCRIBE, () -> get(admin.describeCluster().nodes())));
    List<Integer> replicas = new ArrayList<>();
    nodes.stream().filter(n -> topics.clientRack().equals(n.rack()))
        .findFirst().ifPresent(n -> replicas.add(n.id()));
    if (replicas.isEmpty()) {
      LOG.log(System.Logger.Level.WARNING, "No broker of zone " + topics.clientRack()
          + ": the topic " + name + "'s leader is Kafka's choice");
      return new NewTopic(name, 1, factor);
    }
    for (Node n : nodes) {
      if (replicas.size() < factor && !replicas.contains(n.id())) {
        replicas.add(n.id());
      }
    }
    return new NewTopic(name, Map.of(0, replicas));
  }

  private void awaitDescribed(String name, long deadline) {
    while (describe(name) == null) {
      if (System.nanoTime() > deadline) {
        throw new UncheckedIOException(new IOException("The topic " + name
            + " was created but is not described after " + SETTLE));
      }
      pause(50L);
    }
  }

  @Override
  public Description describe(String name) {
    try {
      ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
      TopicDescription d = counted(DESCRIBE,
          () -> get(admin.describeTopics(List.of(name)).allTopicNames()).get(name));
      Config config = counted(DESCRIBE,
          () -> get(admin.describeConfigs(List.of(resource)).all()).get(resource));
      ConfigEntry max = config.get("max.message.bytes");
      long limit = max == null ? topics.maxMessageBytes() : Long.parseLong(max.value());
      return new Description(bytes(d.topicId()), limit - BATCH_OVERHEAD);
    } catch (UnknownTopicOrPartitionException e) {
      return null;
    }
  }

  private static byte[] bytes(Uuid id) {
    return ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
        .putLong(id.getLeastSignificantBits()).array();
  }

  @Override
  public void delete(String name) {
    try {
      acked.remove(name);
      counted(DELETE_TOPIC, () -> get(admin.deleteTopics(List.of(name)).all()));
    } catch (UnknownTopicOrPartitionException e) {
      // already gone
    }
  }

  // ============================================================
  // Appends
  // ============================================================

  @Override
  public long append(String name, byte[] record) {
    long start = System.nanoTime();
    RuntimeException failure;
    try {
      long offset = producer.send(new ProducerRecord<>(name, 0, null, record)).get().offset();
      acked.merge(name, offset + 1, Math::max);
      count(PRODUCE, start, record.length, 0L, -1);
      return offset;
    } catch (ExecutionException e) {
      failure = appendFailure(name, e.getCause());
    } catch (KafkaException e) {
      failure = appendFailure(name, e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      failure = new UncheckedIOException(new IOException("Interrupted appending to " + name, e));
    }
    // refused or missing: nothing landed; anything else: of unknown outcome
    boolean landedNothing = failure instanceof Refused || failure instanceof NotFound;
    count(PRODUCE, start, record.length, 0L, landedNothing ? ERRORS : TIMEOUTS);
    throw failure;
  }

  /**
   * What an append's failure says: refused, as the broker or the producer would refuse it again
   * (nothing landed); the topic missing (nothing landed); else of unknown outcome.
   */
  private RuntimeException appendFailure(String name, Throwable cause) {
    if (cause instanceof RecordTooLargeException || cause instanceof RecordBatchTooLargeException
        || cause instanceof InvalidTopicException || cause instanceof AuthorizationException
        || cause instanceof SerializationException || cause instanceof InvalidRecordException) {
      return new Refused("Kafka refused an append to " + name, cause);
    }
    if (cause instanceof org.apache.kafka.common.errors.TimeoutException
        && String.valueOf(cause.getMessage()).contains("not present in metadata")) {
      // the producer waited for the topic and sent nothing
      try {
        if (describe(name) == null) {
          return new NotFound("No topic " + name);
        }
      } catch (RuntimeException e) {
        cause.addSuppressed(e);
      }
    }
    return new UncheckedIOException(new IOException("An append to " + name + " failed", cause));
  }

  // ============================================================
  // Reads
  // ============================================================

  /**
   * The records of {@code name} from {@code from} up to the high watermark (docs/KAFKA_LOG.md
   * "Reading"; Bug 173 (Kafka tail read waits its poll timeout): a consumer's poll returns early
   * only with records, so a fetch that waited for its partition's high watermark at the end waited
   * out its poll timeout, twice). Where this store's own acknowledged append lies past {@code
   * from}, a fetch brings records, and the high watermark with them: it polls until it has read
   * past that append and up to the high watermark the fetch reported. Elsewhere it asks the end
   * offset first (a ListOffsets request): at the end, it returns with no fetch; else it polls until
   * its position reaches that offset, taking the records before it.
   */
  @Override
  public Fetched fetch(String name, long from, Duration patience) {
    return fetch(name, from, patience, Long.MAX_VALUE);
  }

  /**
   * As {@link #fetch(String, long, Duration)}, returning no record where the stream holds more
   * than {@code stopPast} past {@code from} (docs/KAFKA_LOG.md "Catching up"), as it learns that
   * with no request of its own: from its own acknowledged appends, where one lies past {@code
   * from} (it then sends none), or from the end offset it asks first.
   */
  @Override
  public Fetched fetch(String name, long from, Duration patience, long stopPast) {
    TopicPartition tp = partition(name);
    long deadline = System.nanoTime() + patience.toNanos();
    long ours = acked.getOrDefault(name, -1L);
    if (from < ours && ours - from > stopPast) {
      // acknowledged with acks=all, so every in-sync replica holds the stream through ours
      return new Fetched(List.of(), from, ours);
    }
    KafkaConsumer<byte[], byte[]> consumer = borrow(tp);
    boolean reusable = false;
    try {
      long end = UNKNOWN;
      if (from >= ours) {
        end = endOffset(consumer, name, tp, deadline, patience);
        if (end <= from || end - from > stopPast) {
          // at the end; or past the end of a stream created again, whose offsets restarted; or
          // further from the end than the reader takes
          reusable = true;
          return new Fetched(List.of(), from, end);
        }
      }
      consumer.seek(tp, from);
      List<Record> records = new ArrayList<>();
      while (true) {
        ConsumerRecords<byte[], byte[]> polled;
        long polling = System.nanoTime();
        try {
          polled = consumer.poll(POLL);
        } catch (RuntimeException e) {
          count(FETCH, polling, 0L, 0L, ERRORS);
          if (!(e instanceof OffsetOutOfRangeException)) {
            throw e;
          }
          long start = startOffset(name);
          if (from < start) {
            throw new Trimmed("A fetch of " + name + " from " + from + ", which starts at "
                + start, start);
          }
          // past the end: a topic created again, whose offsets restarted
          reusable = true;
          return new Fetched(List.of(), from, endOffset(name));
        }
        long bytes = 0L;
        List<ConsumerRecord<byte[], byte[]>> took = polled.records(tp);
        for (ConsumerRecord<byte[], byte[]> r : took) {
          if (end == UNKNOWN || r.offset() < end) {
            records.add(new Record(r.offset(), r.timestamp(), r.value()));
            bytes += r.value().length;
          }
        }
        count(FETCH, polling, 0L, bytes, took.isEmpty() ? EMPTY : -1);
        long position = consumer.position(tp);
        if (end != UNKNOWN) {
          if (position >= end) {
            // the records up to the end asked, as served: a gap in them fails the caller's read
            reusable = true;
            return new Fetched(List.copyOf(records), end, end);
          }
        } else if (!took.isEmpty()) {
          // a fetch that brought records reported the partition's high watermark with them
          OptionalLong lag = consumer.currentLag(tp);
          if (position >= ours && lag.isPresent() && lag.getAsLong() <= 0L) {
            reusable = true;
            return new Fetched(List.copyOf(records), position, position);
          }
        } else {
          // no record where this store's own append lies ahead (a stream created again): its end
          end = endOffset(consumer, name, tp, deadline, patience);
          if (position >= end) {
            reusable = true;
            return new Fetched(List.copyOf(records), position, end);
          }
        }
        if (System.nanoTime() > deadline) {
          if (describe(name) == null) {
            throw new NotFound("No topic " + name);
          }
          throw new UncheckedIOException(new IOException("A fetch of " + name + " from " + from
              + " did not reach the high watermark in " + patience));
        }
      }
    } finally {
      if (reusable) {
        giveBack(tp, consumer);
      } else {
        consumer.close(Duration.ZERO);
      }
    }
  }

  /**
   * The partition's end offset, the high watermark ({@code read_uncommitted}), as {@code consumer}
   * asks its leader: one ListOffsets request, counted, retried by the client within the deadline.
   */
  private long endOffset(KafkaConsumer<byte[], byte[]> consumer, String name, TopicPartition tp,
      long deadline, Duration patience) {
    long start = System.nanoTime();
    Long end;
    try {
      end = consumer.endOffsets(List.of(tp), Duration.ofNanos(Math.max(0L, deadline - start)))
          .get(tp);
    } catch (org.apache.kafka.common.errors.TimeoutException e) {
      count(LIST_OFFSETS, start, 0L, 0L, ERRORS);
      if (describe(name) == null) {
        throw new NotFound("No topic " + name);
      }
      throw new UncheckedIOException(new IOException("The end offset of " + name
          + " was not found in " + patience, e));
    } catch (RuntimeException e) {
      count(LIST_OFFSETS, start, 0L, 0L, ERRORS);
      throw e;
    }
    count(LIST_OFFSETS, start, 0L, 0L, -1);
    if (end == null) {
      throw new UncheckedIOException(new IOException("No end offset of " + name));
    }
    return end;
  }

  /**
   * A consumer assigned to {@code tp}: an idle one already assigned to it, so that the read asks
   * no metadata, else another idle one or a new one, assigned to it.
   */
  private KafkaConsumer<byte[], byte[]> borrow(TopicPartition tp) {
    ConcurrentLinkedQueue<KafkaConsumer<byte[], byte[]>> own = idle.get(tp.topic());
    KafkaConsumer<byte[], byte[]> c = own == null ? null : own.poll();
    if (c != null) {
      return c;
    }
    for (ConcurrentLinkedQueue<KafkaConsumer<byte[], byte[]>> other : idle.values()) {
      c = other.poll();
      if (c != null) {
        break;
      }
    }
    if (c == null) {
      c = new KafkaConsumer<>(consumerConfig);
    }
    c.assign(List.of(tp));
    return c;
  }

  /** Pools {@code consumer}, still assigned to {@code tp}, for the stream's next read. */
  private void giveBack(TopicPartition tp, KafkaConsumer<byte[], byte[]> consumer) {
    idle.computeIfAbsent(tp.topic(), k -> new ConcurrentLinkedQueue<>()).offer(consumer);
  }

  @Override
  public long startOffset(String name) {
    return listOffset(name, OffsetSpec.earliest());
  }

  @Override
  public long endOffset(String name) {
    return listOffset(name, OffsetSpec.latest());
  }

  @Override
  public long offsetAt(String name, long timestampMs) {
    long offset = listOffset(name, OffsetSpec.forTimestamp(timestampMs));
    return offset >= 0 ? offset : endOffset(name);
  }

  private long listOffset(String name, OffsetSpec spec) {
    TopicPartition tp = partition(name);
    try {
      return counted(LIST_OFFSETS,
          () -> get(admin.listOffsets(Map.of(tp, spec), uncommitted).partitionResult(tp))).offset();
    } catch (UnknownTopicOrPartitionException e) {
      throw new NotFound("No topic " + name);
    }
  }

  @Override
  public void deleteBefore(String name, long offset) {
    TopicPartition tp = partition(name);
    try {
      counted(DELETE_RECORDS,
          () -> get(admin.deleteRecords(Map.of(tp, RecordsToDelete.beforeOffset(offset))).all()));
    } catch (UnknownTopicOrPartitionException e) {
      throw new NotFound("No topic " + name);
    }
  }

  @Override
  public void close() {
    producer.close(Duration.ofSeconds(5));
    for (ConcurrentLinkedQueue<KafkaConsumer<byte[], byte[]>> pooled : idle.values()) {
      KafkaConsumer<byte[], byte[]> c;
      while ((c = pooled.poll()) != null) {
        c.close(Duration.ZERO);
      }
    }
    admin.close(Duration.ofSeconds(5));
  }

  @Override
  public String toString() {
    return "KafkaRecordStreams";
  }

  /**
   * The result of an admin request; its failure's cause as thrown, if unchecked (a {@link
   * KafkaException}), else of unknown outcome.
   */
  private static <T> T get(org.apache.kafka.common.KafkaFuture<T> future) {
    try {
      return future.get();
    } catch (ExecutionException e) {
      if (e.getCause() instanceof RuntimeException r) {
        throw r;
      }
      throw new UncheckedIOException(new IOException(e.getCause()));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new UncheckedIOException(new IOException("Interrupted", e));
    }
  }

  private static void pause(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new UncheckedIOException(new IOException("Interrupted", e));
    }
  }
}
