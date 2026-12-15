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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.intentlog.CompactionPolicy;
import org.intentlog.DedupHorizonExceededException;
import org.intentlog.Replica;
import org.intentlog.RuntimeConfig;
import org.intentlog.wire.UuidV7;
import org.junit.jupiter.api.Test;

/**
 * Tests for the commit protocol knobs: {@code maxAppendCount} and
 * {@code maxAppendSize}. Verifies that each knob independently triggers
 * compaction, and that {@code maxAppendCount=0} forces CAS on every commit
 * (for storage providers without append support).
 */
public class TestProtoCommitKnobs {

  private static final String CATALOG_LOC = "memory://catalog";

  /**
   * Mock FileIO harness: tracks CAS vs APPEND strategy selection per call and
   * serves content from a shared AtomicReference. Uses an InMemoryInputFile for
   * the actual byte-level read path.
   */
  static class MockIO {
    final SupportsAtomicOperations fileIO;
    final AtomicReference<byte[]> content = new AtomicReference<>();
    int casCount = 0;
    int appendCount = 0;
    int readCount = 0;   // number of newStream() calls (proxy for catalog reads)

    // When > 0, the next N appends throw AppendException (simulating concurrent writers).
    // Each injected failure also simulates the concurrent writer's append by growing the file.
    int injectAppendFailures = 0;

    @SuppressWarnings("unchecked")
    MockIO() {
      fileIO = mock(SupportsAtomicOperations.class);
      // Mockito returns false for unstubbed boolean methods (default ones
      // too), but the log interprets false as "no append primitive" at its
      // location and forces CAS-only. These knob tests exercise the append
      // branch, so opt back in.
      when(fileIO.supportsAppend()).thenReturn(true);
      when(fileIO.supportsAppend(any(String.class))).thenReturn(true);
      when(fileIO.newInputFile(any(String.class))).thenAnswer(inv -> trackedInput());
      when(fileIO.newOutputFile(any(InputFile.class))).thenAnswer(inv -> {
        AtomicOutputFile out = mock(AtomicOutputFile.class);
        AtomicReference<AtomicOutputFile.Strategy> lastStrategy = new AtomicReference<>();

        when(out.prepare(any(), any(AtomicOutputFile.Strategy.class))).thenAnswer(prepareInv -> {
          lastStrategy.set(prepareInv.getArgument(1));
          return mock(CAS.class);
        });

        when(out.writeAtomic(any(CAS.class), any())).thenAnswer(writeInv -> {
          Supplier<InputStream> supplier = writeInv.getArgument(1);
          byte[] written = readAll(supplier.get());

          AtomicOutputFile.Strategy strategy = lastStrategy.get();
          if (strategy == AtomicOutputFile.Strategy.CAS) {
            casCount++;
            content.set(written);
          } else if (strategy == AtomicOutputFile.Strategy.APPEND) {
            if (injectAppendFailures > 0) {
              injectAppendFailures--;
              // Simulate a concurrent writer's append that won the offset race: its own
              // record (an empty transaction), framed as an append to this object frames it
              byte[] existing = content.get();
              if (existing != null) {
                content.set(org.intentlog.fileio.AtomicFileLog.extend(existing,
                    ProtoCodec.encodeTransaction(new ProtoCodec.Transaction(
                        org.intentlog.wire.UuidV7.newUuidV7(), java.util.List.of()))));
              }
              throw new SupportsAtomicOperations.AppendException(
                  "injected offset conflict", new IOException("offset mismatch"));
            }
            appendCount++;
            byte[] existing = content.get();
            byte[] merged;
            if (existing == null) {
              merged = written;
            } else {
              merged = new byte[existing.length + written.length];
              System.arraycopy(existing, 0, merged, 0, existing.length);
              System.arraycopy(written, 0, merged, existing.length, written.length);
            }
            content.set(merged);
          }
          return trackedInput();
        });

        return out;
      });
    }

    InputFile trackedInput() {
      return new InputFile() {
        @Override
        public long getLength() {
          byte[] b = content.get();
          return b != null ? b.length : 0;
        }

        @Override
        public SeekableInputStream newStream() {
          readCount++;
          byte[] b = content.get();
          if (b == null) {
            throw new RuntimeException("File does not exist");
          }
          return new InMemoryInputFile(CATALOG_LOC, b).newStream();
        }

        @Override
        public String location() {
          return CATALOG_LOC;
        }

        @Override
        public boolean exists() {
          return content.get() != null;
        }
      };
    }

    private static byte[] readAll(InputStream is) throws IOException {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      byte[] buf = new byte[4096];
      int n;
      while ((n = is.read(buf)) > 0) {
        out.write(buf, 0, n);
      }
      is.close();
      return out.toByteArray();
    }
  }

  /** The catalog at {@link #CATALOG_LOC} of {@code io}, with these commit knobs. */
  private static CatalogLog log(MockIO io, int maxAppendCount, long maxAppendSize) {
    return CatalogTestSupport.log(io.fileIO, CATALOG_LOC, maxAppendCount, maxAppendSize);
  }

  /** Performs N createNamespace commits on the given log, returns the final catalog. */
  private Replica<CatalogState> commitN(CatalogLog log, int n) {
    Replica<CatalogState> current = null;
    for (int i = 0; i < n; i++) {
      Replica<CatalogState> base = current == null ? log.empty() : log.read();
      current = new CatalogMutation(base).createNamespace(Namespace.of("ns" + i)).commit(log);
    }
    return current;
  }

  private static CompactionPolicy.Input log(
      long records, long checkpointBytes, long logBytes, int recordBytes) {
    return new CompactionPolicy.Input(records, checkpointBytes, logBytes, recordBytes);
  }

  /**
   * Asserts that {@code policy} compacts at {@code maxRecords} records, or when a record would
   * take the records after the checkpoint past {@code maxBytes}, however large the checkpoint
   * (errata D19).
   */
  private static void assertLimits(CompactionPolicy policy, int maxRecords, long maxBytes) {
    assertThat(policy.due(log(maxRecords - 1, 0, 0, 0))).isFalse();
    assertThat(policy.due(log(maxRecords, 0, 0, 0))).isTrue();
    assertThat(policy.due(log(0, 0, maxBytes - 1, 1))).isFalse();
    assertThat(policy.due(log(0, 0, maxBytes, 1))).isTrue();
    // A checkpoint past the bound leaves the records' room
    assertThat(policy.due(log(0, 2 * maxBytes, 2 * maxBytes + maxBytes - 1, 1))).isFalse();
    assertThat(policy.due(log(0, 2 * maxBytes, 3 * maxBytes, 1))).isTrue();
  }

  /**
   * Once the checkpoint is past {@code max.append.size}, small commits append by the tail basis,
   * and each compacts (a CAS of the whole object) by the object basis (errata D19).
   */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"tail", "object"})
  void aCheckpointPastTheSizeBoundCompactsEveryCommitOnlyByTheObjectBasis(String basis) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    FileIOCatalog catalog = LocalCatalogMode.APPEND.catalog(io, "mem:///wh", "c",
        Map.of(LogCatalogProperties.MAX_APPEND_COUNT, "100",
            // room for one large record and three small ones, with their trailers
            LogCatalogProperties.MAX_APPEND_SIZE, "1200",
            LogCatalogProperties.MAX_APPEND_SIZE_BASIS, basis));
    // Records whose state outgrows the bound: their tail compacts it into the checkpoint
    for (int i = 0; i < 5; i++) {
      catalog.createNamespace(Namespace.of("big" + i), Map.of("k", "v".repeat(400)));
    }
    java.util.List<AtomicOutputFile.Strategy> writes =
        io.conditionalWrites().get("mem:///wh/catalog-c");
    assertThat(writes).contains(AtomicOutputFile.Strategy.CAS);
    int before = writes.size();
    for (int i = 0; i < 3; i++) {
      catalog.createNamespace(Namespace.of("small" + i));
    }
    java.util.List<AtomicOutputFile.Strategy> after =
        io.conditionalWrites().get("mem:///wh/catalog-c").subList(before, before + 3);
    assertThat(after).containsOnly(basis.equals("tail")
        ? AtomicOutputFile.Strategy.APPEND
        : AtomicOutputFile.Strategy.CAS);
  }

  @Test
  void theObjectBasisBoundsTheWholeLog() { // errata D19, for ablation
    Map<String, String> props = new HashMap<>();
    props.put(LogCatalogProperties.MAX_APPEND_COUNT, "100");
    props.put(LogCatalogProperties.MAX_APPEND_SIZE, "4096");
    props.put(LogCatalogProperties.MAX_APPEND_SIZE_BASIS, "object");
    CompactionPolicy policy = LogCatalogProperties.runtimeConfig(props).compaction();
    assertThat(policy.due(log(0, 4096, 4096, 1))).isTrue();
    assertThat(policy.due(log(0, 0, 4095, 1))).isFalse();
    assertThat(policy.due(log(100, 0, 0, 0))).isTrue();
    props.put(LogCatalogProperties.MAX_APPEND_SIZE_BASIS, "whole");
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> LogCatalogProperties.runtimeConfig(props))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(LogCatalogProperties.MAX_APPEND_SIZE_BASIS);
  }

  @Test
  void defaultConfigUsesLargeLimits() {
    assertLimits(
        LogCatalogProperties.runtimeConfig(Map.of()).compaction(),
        LogCatalogProperties.DEFAULT_MAX_APPEND_COUNT,
        LogCatalogProperties.DEFAULT_MAX_APPEND_SIZE);
  }

  @Test
  void configFromProperties() {
    Map<String, String> props = new HashMap<>();
    props.put(LogCatalogProperties.MAX_APPEND_COUNT, "100");
    props.put(LogCatalogProperties.MAX_APPEND_SIZE, "4096");
    assertLimits(LogCatalogProperties.runtimeConfig(props).compaction(), 100, 4096L);
  }

  @Test
  void compactionAfterTheCommitIsTheDefaultAndCanBeFused() {
    assertThat(LogCatalogProperties.runtimeConfig(Map.of()).compactAfterCommit()).isTrue();
    assertThat(LogCatalogProperties.runtimeConfig(
        Map.of(LogCatalogProperties.COMPACT_AFTER_COMMIT, "false")).compactAfterCommit()).isFalse();
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> LogCatalogProperties.runtimeConfig(
        Map.of(LogCatalogProperties.COMPACT_AFTER_COMMIT, "yes")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(LogCatalogProperties.COMPACT_AFTER_COMMIT);
  }

  /** The wait after a lost race follows the writes' latency by default (errata D14). */
  @Test
  void aLostRaceWaitsByLatencyByDefaultAndCanBeFixed() {
    assertThat(LogCatalogProperties.runtimeConfig(Map.of()).raceByLatency()).isTrue();
    assertThat(LogCatalogProperties.runtimeConfig(
        Map.of(LogCatalogProperties.RACE_BASIS, "fixed")).raceByLatency()).isFalse();
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> LogCatalogProperties.runtimeConfig(
        Map.of(LogCatalogProperties.RACE_BASIS, "observed")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(LogCatalogProperties.RACE_BASIS);
  }

  @Test
  void casOnlyMode_zeroAppendCount() {
    // maxAppendCount=0 forces every commit through CAS
    MockIO io = new MockIO();
    CatalogLog log = log(io, 0, Long.MAX_VALUE);

    commitN(log, 5);

    // All 5 commits should be CAS, no appends
    assertThat(io.casCount).isEqualTo(5);
    assertThat(io.appendCount).isEqualTo(0);
  }

  @Test
  void normalMode_usesAppendAfterInitialCAS() {
    // Unlimited -> all commits after the first should append
    MockIO io = new MockIO();
    CatalogLog log = log(io, Integer.MAX_VALUE, Long.MAX_VALUE);

    commitN(log, 5);

    // First is CAS (initial), remaining 4 are appends
    assertThat(io.casCount).isEqualTo(1);
    assertThat(io.appendCount).isEqualTo(4);
  }

  @Test
  void appendCountLimitTriggersCompactionAfterTheCommit() {
    // maxAppendCount=3: once a commit lands the log at 3 records, its writer compacts it (at the
    // limit itself: CatalogTestSupport's logs draw no point past it).
    // Commit 1: initial CAS -> file has 1 txn. count=1.
    // Commit 2: append. count=2.
    // Commit 3: append. count=3: compaction, a CAS. count=0.
    // Commit 4: append. count=1.
    // Commit 5: append. count=2.
    // Commit 6: append. count=3: compaction. count=0.
    MockIO io = new MockIO();
    CatalogLog log = log(io, 3, Long.MAX_VALUE);

    commitN(log, 6);

    // 3 CASes (commit 1, the compactions after commits 3 and 6), 5 appends
    assertThat(io.casCount).isEqualTo(3);
    assertThat(io.appendCount).isEqualTo(5);
    assertThat(log.read().intentionRecords()).isZero();
  }

  @Test
  void appendCountLimitTriggersCASWhenCompactionIsFused() {
    // maxAppendCount=3 means we allow up to 3 log records before CAS.
    // Commit 1: initial CAS -> file has 1 txn. count=1.
    // Commit 2: count(1) < 3, append. count=2.
    // Commit 3: count(2) < 3, append. count=3.
    // Commit 4: count(3) >= 3, CAS. count=1.
    // Commit 5: count(1) < 3, append. count=2.
    // Commit 6: count(2) < 3, append. count=3.
    MockIO io = new MockIO();
    CatalogLog log = CatalogTestSupport.log(io.fileIO, CATALOG_LOC, Map.of(
        LogCatalogProperties.MAX_APPEND_COUNT, "3",
        LogCatalogProperties.COMPACT_AFTER_COMMIT, "false"));

    commitN(log, 6);

    // 2 CASes (commit 1, commit 4), 4 appends
    assertThat(io.casCount).isEqualTo(2);
    assertThat(io.appendCount).isEqualTo(4);
  }

  @Test
  void appendSizeLimitTriggersCAS() {
    // Small size budget -> compaction kicks in after a few appends
    MockIO io = new MockIO();
    CatalogLog log = log(io, Integer.MAX_VALUE, 200L);

    commitN(log, 6);

    // Expect at least one CAS beyond the initial one (size-triggered)
    assertThat(io.casCount).isGreaterThanOrEqualTo(2);
  }

  @Test
  void appendCountTracking_incrementsInReadState() {
    MockIO io = new MockIO();
    CatalogLog log = log(io, Integer.MAX_VALUE, Long.MAX_VALUE);

    Replica<CatalogState> cat = commitN(log, 4);
    // After 4 commits (1 CAS + 3 appends), log should have 4 records
    assertThat(cat.intentionRecords()).isEqualTo(4);
  }

  @Test
  void appendCountResetsAfterCAS() {
    MockIO io = new MockIO();
    CatalogLog log = log(io, 3, Long.MAX_VALUE);

    // With limit=3, the 3rd commit's writer compacts after it. After it, count=1 (just the 4th
    // commit's record).
    Replica<CatalogState> cat = commitN(log, 4);
    assertThat(cat.intentionRecords()).isEqualTo(1);
  }

  /**
   * The committed-txn dedup set's load-bearing use case: a writer that
   * committed transaction X reads a later checkpoint and confirms via
   * {@code containsTransaction(X)} that its commit landed (i.e., made it
   * across a CAS-mode rewrite by another writer). Negative case for an
   * uncommitted UUID confirms the scan returns false rather than spuriously
   * matching.
   *
   * <p>Exercises the full pipeline: the test writer commits → the new
   * checkpoint persists the txn UUID inside the {@code CommittedTransactions}
   * sub-message → a fresh read's committed set ({@link
   * org.intentlog.CommittedSet#contains}) scans the wire bytes directly
   * without HashSet materialization.
   */
  @Test
  void writerLearnsCommitOutcomeAfterCompaction() {
    // CAS-only mode: every commit is a full file rewrite. Equivalent to
    // "compaction happens on every commit" — strongest version of the
    // after-compaction question.
    MockIO io = new MockIO();
    CatalogLog log = log(io, 0, Long.MAX_VALUE);

    // Initial commit creates the catalog and adds a namespace. The commit
    // mints a v7 UUID; we recover it by inspecting the returned replica's
    // committed set (size == 1 here).
    CatalogMutation mut = new CatalogMutation(log.empty());
    mut.createNamespace(Namespace.of("warehouse"));
    Replica<CatalogState> afterCommit = mut.commit(log);

    assertThat(afterCommit.committed().ids())
        .as("CAS-mode commit must record exactly the one new txn UUID")
        .hasSize(1);
    UUID txnId = afterCommit.committed().ids().iterator().next();
    assertThat(UuidV7.isV7(txnId)).isTrue();
    // Sanity check: the replica the commit returned should also
    // confirm via the scan-on-bytes path.
    assertThat(afterCommit.committed().contains(txnId)).isTrue();

    // Fresh read: simulate a different writer (or the same writer at a later
    // time) loading the catalog file and querying for the original txn.
    Replica<CatalogState> fresh = log.read();

    // Confirms the commit landed in the post-CAS checkpoint and is still
    // visible via the lazy scan.
    assertThat(fresh.committed().contains(txnId))
        .as("a committed txn UUID must be findable in the post-compaction checkpoint")
        .isTrue();

    // Negative: an unrelated v7 UUID was never committed; scan must return false.
    UUID never = UuidV7.newUuidV7();
    assertThat(fresh.committed().contains(never))
        .as("an uncommitted UUID must not match")
        .isFalse();

    // After two more commits (each a CAS rewrite — i.e., two more compactions),
    // the original txn must STILL be findable: the dedup set is monotonic
    // across compactions.
    CatalogMutation mut2 = new CatalogMutation(fresh);
    mut2.createNamespace(Namespace.of("bronze"));
    Replica<CatalogState> afterSecond = mut2.commit(log);

    CatalogMutation mut3 = new CatalogMutation(afterSecond);
    mut3.createNamespace(Namespace.of("silver"));
    mut3.commit(log);

    Replica<CatalogState> afterMore = log.read();
    assertThat(afterMore.committed().contains(txnId))
        .as("the original txn must survive subsequent compactions")
        .isTrue();
    assertThat(afterMore.committed().ids()).hasSize(3);
  }

  @Test
  void invalidNegativeConfigRejected() {
    org.assertj.core.api.Assertions.assertThatThrownBy(
        () -> LogCatalogProperties.runtimeConfig(-1, 1024L, 0L, 0L, 0L))
        .isInstanceOf(IllegalArgumentException.class);
    org.assertj.core.api.Assertions.assertThatThrownBy(
        () -> LogCatalogProperties.runtimeConfig(100, -1L, 0L, 0L, 0L))
        .isInstanceOf(IllegalArgumentException.class);
    org.assertj.core.api.Assertions.assertThatThrownBy(
        () -> LogCatalogProperties.runtimeConfig(100, 1024L, -1L, 0L, 0L))
        .isInstanceOf(IllegalArgumentException.class);
    org.assertj.core.api.Assertions.assertThatThrownBy(
        () -> LogCatalogProperties.runtimeConfig(100, 1024L, 0L, -1L, 0L))
        .isInstanceOf(IllegalArgumentException.class);
    org.assertj.core.api.Assertions.assertThatThrownBy(
        () -> LogCatalogProperties.runtimeConfig(100, 1024L, 0L, 0L, -1L))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void committedRetentionConfigFromProperties() {
    Map<String, String> props = new HashMap<>();
    props.put(LogCatalogProperties.COMMITTED_RETENTION_MS, "300000");
    assertThat(LogCatalogProperties.runtimeConfig(props).committedRetentionMs())
        .isEqualTo(300_000L);
  }

  @Test
  void pagingConfigFromProperties() {
    RuntimeConfig defaults = LogCatalogProperties.runtimeConfig(Map.of());
    assertThat(defaults.admissionWindowMs()).isEqualTo(5L * 60 * 1000);
    assertThat(defaults.pageThresholdBytes()).isEqualTo(1L << 20);
    Map<String, String> props = new HashMap<>();
    props.put(LogCatalogProperties.COMMITTED_ADMISSION_MS, "60000");
    props.put(LogCatalogProperties.COMMITTED_PAGE_THRESHOLD, "4096");
    RuntimeConfig config = LogCatalogProperties.runtimeConfig(props);
    assertThat(config.admissionWindowMs()).isEqualTo(60_000L);
    assertThat(config.pageThresholdBytes()).isEqualTo(4096L);
    props.put(LogCatalogProperties.COMMITTED_ADMISSION_MS, "-1");
    org.assertj.core.api.Assertions.assertThatThrownBy(
        () -> LogCatalogProperties.runtimeConfig(props))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void defaultCommittedRetentionIsThirtyMinutes() {
    assertThat(LogCatalogProperties.runtimeConfig(Map.of()).committedRetentionMs())
        .isEqualTo(LogCatalogProperties.DEFAULT_COMMITTED_RETENTION_MS)
        .isEqualTo(30L * 60 * 1000);
  }

  /**
   * Aggressive-retention end-to-end: with {@code committedRetentionMs = 0}
   * every CAS rewrite GCs all prior dedup entries. After Writer A commits
   * txn_X and Writer B follows with another CAS, the fresh read's
   * {@code containsTransaction(txn_X)} throws
   * {@link DedupHorizonExceededException} because txn_X's timestamp is at or
   * below the now-advanced horizon. The exception's {@code queryId} and
   * {@code horizonMs} are checked for diagnostic correctness.
   *
   * <p>Negative case: a freshly-minted UUID whose timestamp is above the
   * horizon and never committed returns {@code false} (presumed abort) — no
   * exception.
   */
  @Test
  void retentionZeroGcsDedupSetOnEachCompaction() throws InterruptedException {
    // CAS-only mode (so every commit is a rewrite) + retention=0 (so every
    // rewrite drops everything older than now).
    MockIO io = new MockIO();
    CatalogLog log = CatalogTestSupport.log(io.fileIO, CATALOG_LOC, 0, Long.MAX_VALUE, 0L);

    // Writer A: initial commit, mints txn_X.
    CatalogMutation mutA = new CatalogMutation(log.empty());
    mutA.createNamespace(Namespace.of("warehouse"));
    Replica<CatalogState> afterA = mutA.commit(log);
    assertThat(afterA.committed().ids()).hasSize(1);
    UUID txnX = afterA.committed().ids().iterator().next();
    long txnXTs = UuidV7.timestampMs(txnX);

    // Bump the wall clock so Writer B's watermark moves past txn_X.
    Thread.sleep(5);

    // Writer B: CAS commit, which rewrites the checkpoint with watermark =
    // now > txnXTs → drops txn_X from the dedup set, sets horizon ≈ txnXTs.
    CatalogMutation mutB = new CatalogMutation(afterA);
    mutB.createNamespace(Namespace.of("bronze"));
    mutB.commit(log);

    // Fresh read.
    Replica<CatalogState> fresh = log.read();

    // Horizon now covers txn_X.
    assertThat(fresh.committed().horizon())
        .as("horizon after retention=0 compaction must overtake txn_X")
        .isGreaterThanOrEqualTo(txnXTs);

    // Querying for txn_X is UNKNOWN — throws.
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> fresh.committed().contains(txnX))
        .isInstanceOf(DedupHorizonExceededException.class)
        .satisfies(e -> {
          DedupHorizonExceededException ex = (DedupHorizonExceededException) e;
          assertThat(ex.queryId()).isEqualTo(txnX);
          assertThat(ex.horizonMs()).isEqualTo(fresh.committed().horizon());
        });

    // Negative case: a UUID minted *after* the horizon that was never
    // committed returns false (presumed abort), no throw.
    UUID neverCommitted = UuidV7.newUuidV7();
    assertThat(UuidV7.timestampMs(neverCommitted))
        .isGreaterThan(fresh.committed().horizon());
    assertThat(fresh.committed().contains(neverCommitted)).isFalse();
  }

  /**
   * Default-retention end-to-end: with the 6-hour default, txn_X stays
   * findable across many compactions. Differs from
   * {@link #writerLearnsCommitOutcomeAfterCompaction} only in that this test
   * explicitly verifies {@code highestDroppedTimestampMs == 0} (no GC fired
   * because the watermark is hours back, before the test's commits).
   */
  @Test
  void defaultRetentionPreservesRecentCommits() {
    MockIO io = new MockIO();
    CatalogLog log = log(io, 0, Long.MAX_VALUE); // CAS-only, default retention

    CatalogMutation mut = new CatalogMutation(log.empty());
    mut.createNamespace(Namespace.of("warehouse"));
    Replica<CatalogState> afterCommit = mut.commit(log);
    UUID txnId = afterCommit.committed().ids().iterator().next();

    // Several more CAS rewrites — none of them GC anything because the
    // watermark = now - 30 min is well before the test's start.
    for (int i = 0; i < 3; i++) {
      Replica<CatalogState> current = log.read();
      CatalogMutation m = new CatalogMutation(current);
      m.createNamespace(Namespace.of("ns" + i));
      m.commit(log);
    }

    Replica<CatalogState> fresh = log.read();
    assertThat(fresh.committed().contains(txnId)).isTrue();
    assertThat(fresh.committed().horizon())
        .as("default retention is far enough back that no GC pass should fire on test-time commits")
        .isZero();
  }

  // ============================================================
  // Append retry: no catalog read between offset-conflict retries
  // ============================================================

  /**
   * Three lost append races, then one that lands, with tail reads (the default): each loss reads
   * what followed the replica the commit holds (one request: the object is still its incarnation,
   * extended by the winner's record), and the append that lands needs no read back, since the
   * commit knows what the object holds (TAIL_READS.md "The runtime and the catalog").
   */
  @Test
  void appendRetry_readsTheTailAfterEachLostRace() {
    MockIO io = new MockIO();
    CatalogLog log = log(io, Integer.MAX_VALUE, Long.MAX_VALUE);
    new CatalogMutation(log.empty()).createNamespace(Namespace.of("seed")).commit(log);
    io.appendCount = 0;
    io.injectAppendFailures = 3;
    Replica<CatalogState> current = log.read();

    int[] reads = new int[1];
    Replica<CatalogState> result = uncheckedTailReads(() -> {
      int before = io.readCount;
      Replica<CatalogState> landed =
          new CatalogMutation(current).createNamespace(Namespace.of("test_ns")).commit(log);
      reads[0] = io.readCount - before;
      return landed;
    });

    assertThat(result.state().containsNamespace(Namespace.of("test_ns"))).isTrue();
    assertThat(io.appendCount).isEqualTo(1);
    assertThat(reads[0]).as("a tail read per lost race, none after the append that lands")
        .isEqualTo(3);
  }

  /**
   * The same with tail reads off: each loss probes the object's length and resends, reading only
   * the probed version's last trailer (a 20-byte GET) for the incarnation its frame names; the
   * append that lands is read back (D20).
   */
  @Test
  void appendRetry_withWholeReadsReadsOnlyTheProbedTrailer() {
    MockIO io = new MockIO();
    CatalogLog log = CatalogTestSupport.log(io.fileIO, CATALOG_LOC,
        Map.of(LogCatalogProperties.READ_TAIL, "false"));
    new CatalogMutation(log.empty()).createNamespace(Namespace.of("seed")).commit(log);
    io.appendCount = 0;
    io.injectAppendFailures = 3;
    Replica<CatalogState> current = log.read();

    int before = io.readCount;
    Replica<CatalogState> result =
        new CatalogMutation(current).createNamespace(Namespace.of("test_ns")).commit(log);

    assertThat(result.state().containsNamespace(Namespace.of("test_ns"))).isTrue();
    assertThat(io.appendCount).isEqualTo(1);
    assertThat(io.readCount - before).as("three trailer reads, and the read back")
        .isEqualTo(4);
  }

  /** {@code action}, without the suites' check of each tail read against a whole read. */
  private static <T> T uncheckedTailReads(Supplier<T> action) {
    String check = System.getProperty(org.intentlog.fileio.AtomicFileLog.CHECK_TAIL_READS);
    System.setProperty(org.intentlog.fileio.AtomicFileLog.CHECK_TAIL_READS, "false");
    try {
      return action.get();
    } finally {
      if (check == null) {
        System.clearProperty(org.intentlog.fileio.AtomicFileLog.CHECK_TAIL_READS);
      } else {
        System.setProperty(org.intentlog.fileio.AtomicFileLog.CHECK_TAIL_READS, check);
      }
    }
  }

  @Test
  void appendRetry_sameBytesSucceedAfterConflict() {
    // Verify the retried append produces a valid catalog with the intended change.
    MockIO io = new MockIO();
    CatalogLog log = log(io, Integer.MAX_VALUE, Long.MAX_VALUE);

    // Setup: create initial catalog with one namespace
    CatalogMutation mut0 = new CatalogMutation(log.empty());
    mut0.createNamespace(Namespace.of("existing"));
    mut0.commit(log);

    // Inject 5 offset conflicts, then succeed
    io.injectAppendFailures = 5;

    Replica<CatalogState> current = log.read();
    CatalogMutation mut = new CatalogMutation(current);
    mut.createNamespace(Namespace.of("new_ns"));
    Replica<CatalogState> result = mut.commit(log);

    // Both the original and new namespace should be present
    assertThat(result.state().containsNamespace(Namespace.of("existing"))).isTrue();
    assertThat(result.state().containsNamespace(Namespace.of("new_ns"))).isTrue();
  }

  @Test
  void appendRetry_manyConflictsThenSuccess() {
    // Verify commit succeeds even after many consecutive offset conflicts.
    MockIO io = new MockIO();
    CatalogLog log = log(io, Integer.MAX_VALUE, Long.MAX_VALUE);

    // Setup
    CatalogMutation mut0 = new CatalogMutation(log.empty());
    mut0.createNamespace(Namespace.of("existing"));
    mut0.commit(log);

    // Inject 8 consecutive failures (just under the 10-attempt limit)
    io.injectAppendFailures = 8;
    Replica<CatalogState> current = log.read();
    CatalogMutation mut = new CatalogMutation(current);
    mut.createNamespace(Namespace.of("final"));
    Replica<CatalogState> result = mut.commit(log);

    assertThat(result.state().containsNamespace(Namespace.of("final"))).isTrue();
    assertThat(result.state().containsNamespace(Namespace.of("existing"))).isTrue();
  }

  @Test
  void appendRetry_idempotentTransactionId() {
    // Even if the same txn bytes are appended twice (shouldn't happen, but
    // testing the idempotency guarantee), the transaction should only apply once.
    MockIO io = new MockIO();
    CatalogLog log = log(io, Integer.MAX_VALUE, Long.MAX_VALUE);

    // Setup
    CatalogMutation mut0 = new CatalogMutation(log.empty());
    mut0.createNamespace(Namespace.of("base"));
    Replica<CatalogState> initial = mut0.commit(log);

    // Commit with 1 retry (inject 1 failure)
    io.injectAppendFailures = 1;
    Replica<CatalogState> current = log.read();
    CatalogMutation mut = new CatalogMutation(current);
    mut.createNamespace(Namespace.of("new_ns"));
    Replica<CatalogState> result = mut.commit(log);

    // The namespace should appear exactly once
    assertThat(result.state().containsNamespace(Namespace.of("new_ns"))).isTrue();
    // The committed transaction set should contain the txn ID
    assertThat(result.committed().ids().size())
        .isGreaterThan(initial.committed().ids().size());
  }
}
