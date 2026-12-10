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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Tuple;

/**
 * A writer's own settings: properties a catalog takes from its configuration that no record
 * carries, so that the writers of one catalog may differ in them, and which the catalog fuzzers
 * draw for each writer ({@link TestCatalogFaultProperties}, {@link TestCatalogRaceProperties}).
 * Each is at its default most of the time, and first in its draw, so that a shrunk counterexample
 * keeps only the settings it needs:
 *
 * <ul>
 *   <li>{@code maxUpdateSize}: the largest inline table update ({@code
 *       fileio.catalog.inline.max.update.size}), so that writers move tables in and out of inline
 *       storage at different sizes; 0 keeps the run's.
 *   <li>{@code maxAppendSize} and {@code objectBasis}: the records' bytes after the checkpoint at
 *       which a commit compacts ({@code fileio.catalog.max.append.size}), measured over the tail
 *       or the whole object ({@code .basis}); on Append Blobs, also the bytes below which the log
 *       never compacts by its share rule ({@code fileio.catalog.log.checkpoint.min.bytes}), so the
 *       size knobs bind there too; 0 keeps the default, which no run reaches.
 *   <li>{@code readLookup}: a read of the catalog object looks it up first ({@code
 *       fileio.catalog.read.lookup}).
 *   <li>{@code lazyLoad}, {@code memoize}, {@code expiryMerge} and {@code readWitness}: {@code
 *       fileio.catalog.load.lazy}, {@code .checkpoint.memoize}, {@code .expiry.merge} and {@code
 *       .txn.read.witness}; off for ablation, as an operator might run one writer.
 *   <li>{@code paging}: the committed set's admission window A and page threshold T ({@code
 *       fileio.catalog.committed.admission.ms}, {@code .page.threshold}) of a writer the fuzzer
 *       has page: mostly 0 and 0 (every block below its own id but the newest), else a few ms or
 *       tens of them, and a few blocks' bytes, so that writers that page disagree on what to seal.
 *   <li>{@code segmentRecords}, {@code copies} and {@code retireAtOnce}: on Append Blobs, the
 *       record limit K its Installs set ({@code fileio.catalog.log.segment.records}, at most the
 *       segments' block limit; 0 keeps the run's), whether it copies an append near its segment's
 *       end to the next ({@code .copies}), and a retirement TTL of 0 ({@code .retire.ttl.ms}).
 *   <li>{@code contentBudget}: the most manifest content a table's pool holds after its commits
 *       ({@code fileio.catalog.inline.manifest.content.table.bytes}), 64 B (past it with any held
 *       manifest and a new one: a run's manifests hold a few files, about 100 B) or 512 B, so
 *       that a writer that inlines manifests exports its tables' oldest to their files (MD4); 0
 *       keeps the default, which no run reaches.
 *   <li>{@code mismatched}: its properties name another conflict encoding, other buckets and other
 *       snapshot paging than the catalog's first record set: a writer that opens an existing log
 *       judges, buckets and pages by the log's, whatever its properties say.
 *   <li>{@code decodedBudget}: the bytes of its tables' decoded forms it keeps ({@code
 *       fileio.catalog.decoded.budget}, docs/CLIENT_MEMORY.md): no bound, or a few tables'
 *       worth, so that it evicts some; 0 keeps the run's, which the catalog module's test JVM sets to
 *       0 (it evicts every table after each use).
 *   <li>{@code commitRefresh}: when a commit's first attempt refreshes the table it stages on
 *       ({@code fileio.catalog.commit.refresh}, docs/TAIL_READS.md "A commit's first attempt"):
 *       {@code always} (Iceberg's), {@code stale} (by the log's read latency), or {@code auto}
 *       (the default: as {@code never} where the log's appends are blind, else as {@code stale});
 *       empty keeps the run's, which the catalog module's test JVM sets to {@code never} (every
 *       first attempt stages on what its handle holds).
 *   <li>{@code propertyMerge}: its changes of a namespace's, a view's or an inline table's
 *       properties alone go by key, else versioned ({@code fileio.catalog.property.merge}, docs/SPEC.md
 *       "Property Changes"): half the time, each form a setting writers mix in practice.
 * </ul>
 *
 * <p>Not drawn: {@code fileio.catalog.drop.materialize} and {@code .drop.force}, whose ablations
 * leave a table dropped keeping its files with no metadata file to register it from, which the
 * fault fuzzer's oracles require.
 */
record WriterKnobs(
    int maxUpdateSize,
    long maxAppendSize,
    boolean objectBasis,
    boolean readLookup,
    boolean lazyLoad,
    boolean memoize,
    boolean expiryMerge,
    boolean readWitness,
    Paging paging,
    int segmentRecords,
    boolean copies,
    boolean retireAtOnce,
    int contentBudget,
    boolean mismatched,
    long decodedBudget,
    String commitRefresh,
    boolean propertyMerge) {

  /** The committed set's admission window A and page threshold T of a writer that pages. */
  record Paging(long admissionMs, long thresholdBytes) {
    static final Paging EVERY_BLOCK = new Paging(0, 0);

    @Override
    public String toString() {
      return "A " + admissionMs + " ms, T " + thresholdBytes + " B";
    }
  }

  /** Every knob at its default: what a writer was before the fuzzers drew them. */
  static final WriterKnobs DEFAULTS = new WriterKnobs(
      0, 0, false, false, true, true, true, true, Paging.EVERY_BLOCK, 0, false, false, 0, false,
      0, "", false);

  /** These knobs, with properties that name the catalog's own settings: a creating writer's. */
  WriterKnobs matched() {
    return new WriterKnobs(maxUpdateSize, maxAppendSize, objectBasis, readLookup, lazyLoad,
        memoize, expiryMerge, readWitness, paging, segmentRecords, copies, retireAtOnce,
        contentBudget, false, decodedBudget, commitRefresh, propertyMerge);
  }

  /** {@code n} writers', each at {@link #DEFAULTS}. */
  static List<WriterKnobs> defaults(int n) {
    return java.util.Collections.nCopies(n, DEFAULTS);
  }

  /** One writer's knobs, each at its default most of the time. */
  static Arbitrary<WriterKnobs> arbitrary() {
    List<Arbitrary<Object>> knobs = List.of(
        Arbitraries.frequencyOf(
            Tuple.of(6, Arbitraries.just(0)),
            Tuple.of(1, Arbitraries.of(768, 2048, 8192, InlineDeltaCodec.APPEND_LIMIT)))
            .asGeneric(),
        Arbitraries.frequencyOf(
            Tuple.of(5, Arbitraries.just(0L)),
            Tuple.of(1, Arbitraries.of(1024L, 4096L, 16384L)))
            .asGeneric(),
        rarely(true),
        rarely(true),
        rarely(false),
        rarely(false),
        rarely(false),
        rarely(false),
        Arbitraries.frequency(
            Tuple.of(3, Paging.EVERY_BLOCK),
            Tuple.of(1, new Paging(0, 128)),
            Tuple.of(1, new Paging(5, 0)),
            Tuple.of(1, new Paging(50, 512)))
            .asGeneric(),
        Arbitraries.frequency(Tuple.of(3, 0), Tuple.of(1, 1), Tuple.of(1, 2), Tuple.of(1, 7))
            .asGeneric(),
        rarely(true),
        rarely(true),
        Arbitraries.frequency(Tuple.of(2, 0), Tuple.of(1, 64), Tuple.of(1, 512)).asGeneric(),
        rarely(true),
        Arbitraries.frequency(Tuple.of(3, 0L), Tuple.of(1, -1L), Tuple.of(1, 16_384L))
            .asGeneric(),
        Arbitraries.frequencyOf(
            Tuple.of(4, Arbitraries.just("")),
            Tuple.of(1, Arbitraries.of("always", "stale", "auto")))
            .asGeneric(),
        Arbitraries.of(false, true).asGeneric());
    return Combinators.combine(knobs).as(v -> new WriterKnobs(
        (Integer) v.get(0), (Long) v.get(1), (Boolean) v.get(2), (Boolean) v.get(3),
        (Boolean) v.get(4), (Boolean) v.get(5), (Boolean) v.get(6), (Boolean) v.get(7),
        (Paging) v.get(8), (Integer) v.get(9), (Boolean) v.get(10), (Boolean) v.get(11),
        (Integer) v.get(12), (Boolean) v.get(13), (Long) v.get(14), (String) v.get(15),
        (Boolean) v.get(16)));
  }

  /**
   * {@code n} writers' knobs: each its own, or, a quarter of the time, all at the defaults. Without
   * edge cases, which jqwik mixes into most tries otherwise (the defaults and other lists of
   * like writers, so that writers drew the same knobs in 60% of tries, not 24%).
   */
  static Arbitrary<List<WriterKnobs>> arbitrary(int n) {
    return Arbitraries.frequencyOf(
        Tuple.of(1, Arbitraries.just(defaults(n))),
        Tuple.of(3, arbitrary().list().ofSize(n)))
        .withoutEdgeCases();
  }

  /** A flag that is {@code !set} three times in four, first so that it shrinks there. */
  private static Arbitrary<Object> rarely(boolean set) {
    return Arbitraries.frequency(Tuple.of(3, !set), Tuple.of(1, set)).asGeneric();
  }

  /**
   * Puts these knobs into {@code properties}, a writer's, which name the catalog's conflict
   * encoding and snapshot paging as its first record set them (absent: the defaults). {@code
   * pages}: the writer pages the committed set, at {@link #paging}. {@code blockLimit}: the blocks
   * a segment on Append Blobs holds, which K may not pass (0: the log is not on Append Blobs).
   */
  Map<String, String> applyTo(Map<String, String> properties, boolean pages, int blockLimit) {
    if (maxUpdateSize > 0) {
      properties.put(LogCatalog.INLINE_MAX_UPDATE_SIZE, String.valueOf(maxUpdateSize));
    }
    if (maxAppendSize > 0) {
      properties.put(LogCatalogProperties.MAX_APPEND_SIZE, String.valueOf(maxAppendSize));
      properties.put(LogCatalogProperties.LOG_CHECKPOINT_MIN_BYTES, String.valueOf(maxAppendSize / 4));
    }
    if (objectBasis) {
      properties.put(LogCatalogProperties.MAX_APPEND_SIZE_BASIS, "object");
    }
    if (readLookup) {
      properties.put(LogCatalogProperties.READ_LOOKUP, "true");
    }
    if (!lazyLoad) {
      properties.put(LogCatalog.LOAD_LAZY, "false");
    }
    if (!memoize) {
      properties.put(LogCatalogProperties.CHECKPOINT_MEMOIZE, "false");
    }
    if (!expiryMerge) {
      properties.put(LogCatalogProperties.EXPIRY_MERGE, "false");
    }
    if (!readWitness) {
      properties.put(LogCatalogProperties.TXN_READ_WITNESS, "false");
    }
    if (decodedBudget != 0) {
      properties.put(LogCatalogProperties.DECODED_BUDGET, String.valueOf(decodedBudget));
    }
    if (!commitRefresh.isEmpty()) {
      properties.put(LogCatalogProperties.COMMIT_REFRESH, commitRefresh);
    }
    if (propertyMerge) {
      properties.put(LogCatalogProperties.PROPERTY_MERGE, "true");
    }
    if (pages) {
      properties.put(LogCatalogProperties.COMMITTED_ADMISSION_MS,
          String.valueOf(paging.admissionMs()));
      properties.put(LogCatalogProperties.COMMITTED_PAGE_THRESHOLD,
          String.valueOf(paging.thresholdBytes()));
    }
    if (blockLimit > 0) {
      if (segmentRecords > 0) {
        properties.put(LogCatalogProperties.LOG_SEGMENT_RECORDS,
            String.valueOf(Math.min(segmentRecords, blockLimit)));
      }
      if (copies) {
        properties.put(LogCatalogProperties.LOG_COPIES, "true");
      }
      if (retireAtOnce) {
        properties.put(LogCatalogProperties.LOG_RETIRE_TTL_MS, "0");
      }
    }
    if (retireAtOnce) {
      // on a stream log, its trim follows its checkpoints (no lag); other logs ignore it
      properties.put(LogCatalogProperties.LOG_KAFKA_TRIM_LAG_MS, "-1");
    }
    if (contentBudget > 0) {
      properties.put(LogCatalog.INLINE_MANIFEST_CONTENT_TABLE_BYTES, String.valueOf(contentBudget));
    }
    if (mismatched) {
      List<String> encodings = LocalCatalogMode.ENCODINGS;
      String logs = properties.getOrDefault(
          LogCatalogProperties.CONFLICT_ENCODING, LogCatalogProperties.DEFAULT_CONFLICT_ENCODING);
      String other = encodings.get((encodings.indexOf(logs) + 1) % encodings.size());
      properties.put(LogCatalogProperties.CONFLICT_ENCODING, other);
      properties.put(LogCatalogProperties.CONFLICT_REF_BUCKETS, "3");
      properties.put(LogCatalogProperties.CONFLICT_PARTITION_BUCKETS, "5");
      // A catalog that pages its snapshots, met by a writer that would page none; one that pages
      // none, by a writer that would seal blocks of 3 a sequence number behind
      int block =
          LogCatalogProperties.snapshotPaging(LocalCatalogMode.withTestPaging(properties))[0];
      properties.put(LogCatalogProperties.SNAPSHOT_BLOCK, block > 0 ? "0" : "3");
      properties.put(LogCatalogProperties.SNAPSHOT_WINDOW, "1");
    }
    return properties;
  }

  /** The knobs not at their defaults, for traces; "defaults" if none. */
  @Override
  public String toString() {
    List<String> set = new ArrayList<>();
    for (String[] knob : knobs(true, true)) {
      set.add(knob[1]);
    }
    return set.isEmpty() ? "defaults" : String.join(", ", set);
  }

  /**
   * The knobs not at their defaults that take effect for a writer that pages the committed set or
   * not ({@code pages}), on Append Blobs or not ({@code azure}), one label each, for statistics:
   * "defaults" if none.
   */
  List<String> labels(boolean pages, boolean azure) {
    List<String> labels = new ArrayList<>();
    for (String[] knob : knobs(pages, azure)) {
      labels.add(knob[0]);
    }
    return labels.isEmpty() ? List.of("defaults") : labels;
  }

  /** Each knob not at its default that takes effect: its label, and the label with its value. */
  private List<String[]> knobs(boolean pages, boolean azure) {
    List<String[]> knobs = new ArrayList<>();
    if (maxUpdateSize > 0) {
      knobs.add(new String[] {"max update", "max update " + maxUpdateSize + " B"});
    }
    if (maxAppendSize > 0) {
      knobs.add(new String[] {"max append", "max append " + maxAppendSize + " B"});
    }
    if (objectBasis) {
      knobs.add(new String[] {"object basis", "object basis"});
    }
    if (readLookup) {
      knobs.add(new String[] {"lookups", "lookups"});
    }
    if (!lazyLoad) {
      knobs.add(new String[] {"eager loads", "eager loads"});
    }
    if (!memoize) {
      knobs.add(new String[] {"no memo", "no memo"});
    }
    if (!expiryMerge) {
      knobs.add(new String[] {"pinned expiries", "pinned expiries"});
    }
    if (!readWitness) {
      knobs.add(new String[] {"pinned reads", "pinned reads"});
    }
    if (pages && !paging.equals(Paging.EVERY_BLOCK)) {
      knobs.add(new String[] {"paging", "paging at " + paging});
    }
    if (azure && segmentRecords > 0) {
      knobs.add(new String[] {"K", "K " + segmentRecords});
    }
    if (azure && copies) {
      knobs.add(new String[] {"copies", "copies"});
    }
    if (azure && retireAtOnce) {
      knobs.add(new String[] {"retire at once", "retire at once"});
    }
    if (contentBudget > 0) {
      knobs.add(new String[] {"content budget", "content budget " + contentBudget + " B"});
    }
    if (mismatched) {
      knobs.add(new String[] {"mismatched settings", "mismatched settings"});
    }
    if (!commitRefresh.isEmpty()) {
      knobs.add(new String[] {"commit refresh", "commit refresh " + commitRefresh});
    }
    return knobs;
  }
}
