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
package org.intentlog;

import java.time.Duration;
import java.util.function.LongSupplier;

/**
 * How a {@link LogRuntime} commits.
 *
 * @param maxAttempts the writes a commit tries before it gives up (10)
 * @param maxThrottleAttempts the times a write is sent while storage throttles it (8)
 * @param throttleMinWaitMs the first backoff after a throttled write; later ones double, up to the
 *     larger of 5 s and this, each plus up to 50% jitter
 * @param raceMinWaitMs with {@link #raceByLatency} false, or before the runtime has timed a write,
 *     the bound of the first wait after a lost race (a conditional write that failed its
 *     condition) or a write whose outcome is unknown, before the commit reads or probes the log
 *     again; each later lost race or unknown write of the commit doubles it, up to the larger of 1
 *     s and this. The wait is drawn uniformly below the bound (full jitter), so that writers who
 *     lost to one winner spread out. 0: no wait after a lost race, whatever the basis
 * @param committedRetentionMs how long the committed set keeps an id (R): a compaction's GC record
 *     drops those older ({@code Long.MAX_VALUE}: never). Within it, a writer learns whether its
 *     record applied exactly, from the inline set or a page
 * @param compaction when a commit compacts
 * @param visibilityWait how long a read through a write waits for it to be visible
 * @param clockMs the clock GC watermarks, paging ceilings and record ids are taken from
 * @param admissionWindowMs the admission window A: a compaction pages only blocks whose ids are
 *     all older than this, so a commit slower than it may find its id paged and its record
 *     rejected (a retry, never a wrong answer). Paging needs a retention above it, since a
 *     compactor applies its own GC first (docs/COMMITTED_PAGING.md)
 * @param pageThresholdBytes the threshold T: a compaction pages the oldest blocks while the inline
 *     set is larger ({@code Long.MAX_VALUE}: never page). A log without a {@link PageStore} never
 *     pages
 * @param tailReads whether reads after a replica read only what follows it ({@link #withTailReads})
 * @param compactAfterCommit whether a log that replaces itself is compacted after a commit
 *     ({@link #withCompactionAfterCommit})
 * @param raceByLatency whether the wait after a lost race follows the latency of the commit
 *     loop's writes as this runtime observes them ({@link #withRaceByLatency}), rather than {@code
 *     raceMinWaitMs}
 */
public record RuntimeConfig(
    int maxAttempts,
    int maxThrottleAttempts,
    long throttleMinWaitMs,
    long raceMinWaitMs,
    long committedRetentionMs,
    CompactionPolicy compaction,
    Duration visibilityWait,
    LongSupplier clockMs,
    long admissionWindowMs,
    long pageThresholdBytes,
    boolean tailReads,
    boolean compactAfterCommit,
    boolean raceByLatency) {

  public static final int DEFAULT_MAX_ATTEMPTS = 10;
  public static final int DEFAULT_MAX_THROTTLE_ATTEMPTS = 8;

  /** By latency, the first wait's bound after a lost race, in observed write latencies. */
  public static final int RACE_FIRST_WRITES = 4;

  /** By latency, the largest bound of a wait after a lost race, in observed write latencies. */
  public static final int RACE_MAX_WRITES = 64;

  /** A, 5 minutes: provisional, until the experiments sweep it (COMMITTED_PAGING.md). */
  public static final long DEFAULT_ADMISSION_WINDOW_MS = 5L * 60 * 1000;

  /** T, 1 MiB. */
  public static final long DEFAULT_PAGE_THRESHOLD_BYTES = 1L << 20;

  public RuntimeConfig {
    if (admissionWindowMs < 0 || pageThresholdBytes < 0) {
      throw new IllegalArgumentException(String.format(
          "admissionWindowMs (%d) and pageThresholdBytes (%d) must be >= 0", admissionWindowMs,
          pageThresholdBytes));
    }
  }

  /**
   * The configuration without paging settings, which pages at the defaults ({@link
   * #DEFAULT_ADMISSION_WINDOW_MS}, {@link #DEFAULT_PAGE_THRESHOLD_BYTES}).
   */
  public RuntimeConfig(
      int maxAttempts, int maxThrottleAttempts, long throttleMinWaitMs, long raceMinWaitMs,
      long committedRetentionMs, CompactionPolicy compaction, Duration visibilityWait,
      LongSupplier clockMs) {
    this(maxAttempts, maxThrottleAttempts, throttleMinWaitMs, raceMinWaitMs, committedRetentionMs,
        compaction, visibilityWait, clockMs, DEFAULT_ADMISSION_WINDOW_MS,
        DEFAULT_PAGE_THRESHOLD_BYTES);
  }

  /**
   * The configuration with tail reads ({@link #tailReads}), compaction after the commit ({@link
   * #compactAfterCommit}) and a race backoff by observed latency ({@link #raceByLatency}), the
   * defaults.
   */
  public RuntimeConfig(
      int maxAttempts, int maxThrottleAttempts, long throttleMinWaitMs, long raceMinWaitMs,
      long committedRetentionMs, CompactionPolicy compaction, Duration visibilityWait,
      LongSupplier clockMs, long admissionWindowMs, long pageThresholdBytes) {
    this(maxAttempts, maxThrottleAttempts, throttleMinWaitMs, raceMinWaitMs, committedRetentionMs,
        compaction, visibilityWait, clockMs, admissionWindowMs, pageThresholdBytes, true, true,
        true);
  }

  /** This configuration, paging at admission window {@code admissionMs} and threshold {@code bytes}. */
  public RuntimeConfig withPaging(long admissionMs, long bytes) {
    return new RuntimeConfig(maxAttempts, maxThrottleAttempts, throttleMinWaitMs, raceMinWaitMs,
        committedRetentionMs, compaction, visibilityWait, clockMs, admissionMs, bytes, tailReads,
        compactAfterCommit, raceByLatency);
  }

  /** This configuration, on clock {@code clock}. */
  public RuntimeConfig withClock(LongSupplier clock) {
    return new RuntimeConfig(maxAttempts, maxThrottleAttempts, throttleMinWaitMs, raceMinWaitMs,
        committedRetentionMs, compaction, visibilityWait, clock, admissionWindowMs,
        pageThresholdBytes, tailReads, compactAfterCommit, raceByLatency);
  }

  /**
   * This configuration, reading the log's tail ({@code true}: a read from a replica, and the commit
   * loop's reads after a lost race, an ambiguous write or a conflict, read only what follows the
   * replica's tail, {@link SharedLog#readAfter}) or reading it whole ({@code false}, as before
   * docs/TAIL_READS.md "Tail reads off": the commit loop probes after a lost append race and
   * resends).
   */
  public RuntimeConfig withTailReads(boolean tail) {
    return new RuntimeConfig(maxAttempts, maxThrottleAttempts, throttleMinWaitMs, raceMinWaitMs,
        committedRetentionMs, compaction, visibilityWait, clockMs, admissionWindowMs,
        pageThresholdBytes, tail, compactAfterCommit, raceByLatency);
  }

  /** This configuration, compacting by {@code policy}. */
  public RuntimeConfig withCompaction(CompactionPolicy policy) {
    return new RuntimeConfig(maxAttempts, maxThrottleAttempts, throttleMinWaitMs, raceMinWaitMs,
        committedRetentionMs, policy, visibilityWait, clockMs, admissionWindowMs,
        pageThresholdBytes, tailReads, compactAfterCommit, raceByLatency);
  }

  /**
   * This configuration, compacting a log that replaces itself (one object) after a commit ({@code
   * true}) or with it ({@code false}, as before: for ablation). After: past the {@link #compaction}
   * policy's limits a commit still appends, and once its record has landed its writer may compact
   * the log it landed in, with a replace of that version that holds no record of its own; the
   * commit stands whatever becomes of it. Each writer compacts at a point past the limits it draws
   * (CompactionPolicy#progress), not at the limits, so writers seldom compact at once. With: past
   * the limits the commit replaces the log with a checkpoint and its record. Either way a commit
   * replaces when no append can carry it (the store refused one, it has none, the policy is due on
   * a log with no records, or the record is larger than one append stores). Docs: LOG.md
   * "Compaction".
   */
  public RuntimeConfig withCompactionAfterCommit(boolean after) {
    return new RuntimeConfig(maxAttempts, maxThrottleAttempts, throttleMinWaitMs, raceMinWaitMs,
        committedRetentionMs, compaction, visibilityWait, clockMs, admissionWindowMs,
        pageThresholdBytes, tailReads, after, raceByLatency);
  }

  /**
   * This configuration, waiting after a lost race by the latency of the commit loop's writes
   * ({@code true}, the default) or by {@link #raceMinWaitMs} ({@code false}, as before: for
   * ablation). By latency: the first wait is drawn below {@link #RACE_FIRST_WRITES} times the
   * runtime's moving average of its writes' latency (each send, landed or lost), each later lost
   * race of the commit doubles the bound, up to {@link #RACE_MAX_WRITES} times it; so the writers
   * who lost to one winner spread over a few write slots, then over as many as there are of them,
   * on whatever store and from wherever the writer is (fileio-catalog errata D14). On the store the
   * fixed bound was tuned on (S3 Express, a conditional append ~22 ms), the two agree within a
   * fifth (88 ms against 100 ms first, 1.4 s against 1 s at most).
   */
  public RuntimeConfig withRaceByLatency(boolean byLatency) {
    return new RuntimeConfig(maxAttempts, maxThrottleAttempts, throttleMinWaitMs, raceMinWaitMs,
        committedRetentionMs, compaction, visibilityWait, clockMs, admissionWindowMs,
        pageThresholdBytes, tailReads, compactAfterCommit, byLatency);
  }

  /** The defaults, with the given compaction policy, retention, and throttle and race backoffs. */
  public static RuntimeConfig of(
      CompactionPolicy compaction, long committedRetentionMs, long throttleMinWaitMs,
      long raceMinWaitMs) {
    return new RuntimeConfig(
        DEFAULT_MAX_ATTEMPTS,
        DEFAULT_MAX_THROTTLE_ATTEMPTS,
        throttleMinWaitMs,
        raceMinWaitMs,
        committedRetentionMs,
        compaction,
        Duration.ZERO,
        System::currentTimeMillis);
  }
}
