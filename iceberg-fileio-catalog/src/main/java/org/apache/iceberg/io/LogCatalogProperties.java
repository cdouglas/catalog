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

import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.intentlog.CompactionPolicy;
import org.intentlog.RuntimeConfig;

/** How a catalog over a shared log ({@link LogCatalog}) commits: its log's properties. */
public final class LogCatalogProperties {

  private LogCatalogProperties() {}

  /**
   * Number of transaction records after the catalog's checkpoint past which the catalog is
   * compacted: by the writer of a commit that landed past it, at a point it draws ({@link
   * #COMPACT_AFTER_COMMIT}), or by the next commit, which then replaces the catalog instead of
   * appending. Default: 1,000 (docs/TAIL_READS.md, "Compaction after the commit"; provisional,
   * errata D14). It was 100 until 2026-11-10, the best of 0, 100 and 1000 in the contention
   * benchmark on S3 Express before tail reads (docs/design.md, "Choosing append vs CAS"), when
   * every read replayed every record after the checkpoint; a reader that folds only the records
   * after its replica pays for them once. Set to 0 to replace the catalog on every commit, which an
   * S3 general-purpose bucket needs: {@code S3FileIO} reports appends, which only S3 Express
   * directory buckets accept. On a store whose FileIO reports none ({@code GCSFileIO}) every
   * commit replaces the catalog, whatever this says.
   *
   * <p>Provider hard limits: S3 Express ~10000, Azure AppendBlob 50000. An append the store
   * refuses past them makes the commit replace the catalog.
   */
  public static final String MAX_APPEND_COUNT = "fileio.catalog.max.append.count";
  public static final int DEFAULT_MAX_APPEND_COUNT = 1000;

  /**
   * Maximum size in bytes of the records after the catalog's checkpoint (or, with {@link
   * #MAX_APPEND_SIZE_BASIS} {@code object}, of the whole catalog file) before a new commit must
   * CAS (compact) instead of append. This is a performance target: a reader replays the records,
   * and a compaction rewrites them. Default: 16 MB.
   */
  public static final String MAX_APPEND_SIZE = "fileio.catalog.max.append.size";
  public static final long DEFAULT_MAX_APPEND_SIZE = 16L * 1024 * 1024;

  /**
   * What {@link #MAX_APPEND_SIZE} bounds: {@code tail}, the records after the checkpoint, or
   * {@code object}, the whole catalog file, as before errata D19's stopgap, under which a
   * checkpoint past the bound makes every commit compact (docs/CHECKPOINT_PLAN.md R0.1; for
   * ablation). Default: {@code tail}.
   */
  public static final String MAX_APPEND_SIZE_BASIS = "fileio.catalog.max.append.size.basis";
  public static final String DEFAULT_MAX_APPEND_SIZE_BASIS = "tail";

  /**
   * Whether a checkpoint writes an inline table that has not changed since a decode or an
   * earlier encode of this catalog as the bytes it had then, instead of encoding it again
   * (docs/CHECKPOINT_PLAN.md R0.2). {@code false} encodes every table on every checkpoint, as
   * before (for ablation). Default: {@code true}.
   */
  public static final String CHECKPOINT_MEMOIZE = "fileio.catalog.checkpoint.memoize";

  /**
   * Records replay skips unread, by id: a comma-separated list of record ids (UUIDs), none by
   * default. A record this build cannot replay (its bytes do not decode, or judging or applying it
   * throws) fails every read of the log, naming its id ({@code
   * org.intentlog.UnreadableRecordException}): replay never guesses what another engine makes of
   * it. An operator who knows no engine can apply the record may name it here, and replay then
   * rejects it, as {@code log: skipped by the operator}. Every engine that reads the log must skip
   * the same records, or their states may part; once a checkpoint past the record has landed
   * (any compaction by an engine that skips it), readers that start from it no longer meet it.
   */
  public static final String REPLAY_SKIP = "fileio.catalog.replay.skip";

  /**
   * Whether a catalog reads only the log's tail after a replica it holds (docs/TAIL_READS.md):
   * its loads and refreshes, and its commit loop's reads after a lost race, an ambiguous write or
   * a conflict, read the records after the replica's tail when the log still continues it (one
   * object: a ranged GET from the last 20 bytes the replica read, see {@link #READ_LOOKUP}), and
   * the whole log otherwise. {@code false} reads the whole log every time, and the commit loop
   * probes after a lost append race and resends, as before (for ablation). Default: {@code true}.
   */
  public static final String READ_TAIL = "fileio.catalog.read.tail";
  public static final boolean DEFAULT_READ_TAIL = true;

  /**
   * Whether a catalog in one object looks the object up (a HEAD) before each read of it. {@code
   * false}: on a store whose reads record the version they found (S3, ADLS), a read is one GET,
   * whose response reports the version and the object's length, and a page of the log is one GET
   * on any store; on GCS, whose reads record none, a read of the catalog object still looks it up
   * first (docs/TAIL_READS.md step 7). {@code true}: a HEAD and a GET a read, as before (for
   * ablation). Default: {@code false}.
   */
  public static final String READ_LOOKUP = "fileio.catalog.read.lookup";
  public static final boolean DEFAULT_READ_LOOKUP = false;

  /** Whether {@code properties} ask a catalog in one object to look it up before each read. */
  public static boolean readLookup(Map<String, String> properties) {
    return booleanProperty(properties, READ_LOOKUP, DEFAULT_READ_LOOKUP);
  }

  /**
   * What a commit's first attempt through Iceberg's snapshot producers stages on (docs/TAIL_READS.md
   * "A commit's first attempt"): Iceberg refreshes the table before each attempt, as a catalog that
   * commits only on the version it read needs; this catalog judges a record where it lands, so the
   * first attempt may stage on the table as its operations hold it. {@code auto} (default): on a
   * log whose appends are blind (the segmented log, the stream log: {@code LogRuntime.appendsBlind})
   * as {@code never}, since the record lands either way and is judged by its table alone; on a log
   * whose writes are conditioned on the whole catalog object (one object), as {@code stale}, since
   * a commit to any table since the read makes the write lose. {@code stale}: the first attempt
   * refreshes only a table its operations read (by a load, a refresh or their last commit) longer
   * ago than the log's reads take, by their observed latency ({@code LogRuntime.readLatencyNanos}):
   * within it, another read would make the table fresher by at most what it costs. {@code always}:
   * every attempt refreshes, as Iceberg's (for ablation). {@code never}: the first attempt stages
   * on what its operations hold, however old (it lands or fails as any commit staged on an old
   * version does, judged where it lands, but conflicts more). A first attempt that fails as it
   * applies on the table held (a file of it deleted since) is applied again on a refresh. A retry
   * refreshes whatever this says, and so does {@code Table.refresh}.
   */
  public static final String COMMIT_REFRESH = "fileio.catalog.commit.refresh";
  public static final String DEFAULT_COMMIT_REFRESH = "auto";

  /** When a commit's first attempt refreshes the table it stages on ({@link #COMMIT_REFRESH}). */
  enum CommitRefresh {
    /** As {@link #NEVER} on a log whose appends are blind, else as {@link #STALE}. */
    AUTO,
    /** When its operations read it longer ago than the log's observed read latency. */
    STALE,
    /** Always, as Iceberg does. */
    ALWAYS,
    /** Never, unless its operations hold no table. */
    NEVER
  }

  /**
   * When {@code properties} have a commit's first attempt refresh ({@link #COMMIT_REFRESH}): unset,
   * the default, or where a test JVM sets {@code fileio.catalog.test.commit.refresh}, that.
   */
  static CommitRefresh commitRefresh(Map<String, String> properties) {
    String value = properties.get(COMMIT_REFRESH);
    if (value == null) {
      value = System.getProperty("fileio.catalog.test.commit.refresh", DEFAULT_COMMIT_REFRESH);
    }
    try {
      return CommitRefresh.valueOf(value.trim().toUpperCase(java.util.Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "Invalid " + COMMIT_REFRESH + ": " + value + " (auto, stale, always or never)", e);
    }
  }

  /**
   * Whether a serializable catalog transaction's record names what it read of each table: the
   * branches and tags it read and the snapshot each named (a read witness, errata D12). Replay then
   * holds the transaction to those where it sees them, on an inline table, rather than to the
   * table's version, so a change landing as it commits that leaves them alone (a property, an
   * expiry, another branch) doesn't fail it. {@code false} pins each table it read to the version
   * its commit checked (for ablation). Default: {@code true}.
   */
  public static final String TXN_READ_WITNESS = "fileio.catalog.txn.read.witness";
  public static final boolean DEFAULT_TXN_READ_WITNESS = true;

  /** Whether {@code properties} have a serializable transaction's record witness its reads. */
  public static boolean txnReadWitness(Map<String, String> properties) {
    return booleanProperty(properties, TXN_READ_WITNESS, DEFAULT_TXN_READ_WITNESS);
  }

  /**
   * Whether an expiry's record (snapshots removed, and nothing else) may land on a table that
   * changed since its writer read it, where the conflict encoding reads a table's concerns apart
   * (concern-vector, and the encodings built on it): if no ref was reset since (so none came to
   * name a snapshot it removes), no snapshots were removed since (its writer cleans up files from
   * the table it read, and would take another removal's snapshots for its own: Bug 117), and the
   * table, its schemas and its specs are as it read them, it removes the snapshots it chose on the
   * table it read, after what landed first (errata D17 until 2026-11-17). {@code false} pins an expiry to the version its writer read, which Iceberg then
   * retries on a fresh read, as it does any commit that conflicts (for ablation). Default: {@code
   * true}.
   */
  public static final String EXPIRY_MERGE = "fileio.catalog.expiry.merge";
  public static final boolean DEFAULT_EXPIRY_MERGE = true;

  /** Whether {@code properties} let an expiry land on a changed table. */
  public static boolean expiryMerge(Map<String, String> properties) {
    return booleanProperty(properties, EXPIRY_MERGE, DEFAULT_EXPIRY_MERGE);
  }

  /**
   * What a writer's action that binds a name requires of the namespace it binds it in, where its
   * record lands. It covers every name a catalog binds: a table's create (with {@code
   * registerTable} and a create transaction), the new name of a renamed table, and a namespace's
   * create; in a catalog transaction too. Each record says which it sent, so writers may differ.
   *
   * <ul>
   *   <li>{@code name}: the namespace exists, has freed no name since the writer read it (its
   *       removals: each drop or rename out of a name there, and each drop of a child namespace,
   *       adds one), and the name is free. Creates of different names in one namespace do not
   *       conflict, and a create that lost its name never applies, though the name be freed
   *       again (docs/SPEC.md, "Action Verification Rules").
   *   <li>{@code namespace}: the namespace is at the version the writer read, which any change
   *       there moves (a sibling created, dropped or renamed, a property set), so creates in one
   *       namespace land one at a time, as before (for ablation).
   * </ul>
   *
   * <p>Either way a create bumps its namespace's version, so a drop of the namespace, and a
   * create by {@code namespace}, conflict with it. Default: {@code name}.
   */
  public static final String CREATE_CONDITION = "fileio.catalog.create.condition";
  public static final String DEFAULT_CREATE_CONDITION = "name";

  /**
   * The create condition {@code properties} name ({@link #CREATE_CONDITION}).
   *
   * @throws IllegalArgumentException for a value that is neither {@code name} nor {@code
   *     namespace}
   */
  public static CatalogMutation.CreateCondition createCondition(Map<String, String> properties) {
    String val = properties == null ? null : properties.get(CREATE_CONDITION);
    String condition = val != null ? val : DEFAULT_CREATE_CONDITION;
    Preconditions.checkArgument(condition.equals("name") || condition.equals("namespace"),
        "%s must be name or namespace, got %s", CREATE_CONDITION, condition);
    return CatalogMutation.CreateCondition.of(condition);
  }

  /**
   * How a writer's change of a namespace's, a view's or an inline table's properties alone applies
   * where its record lands (docs/SPEC.md "Property Changes"). Each record says which form it was
   * sent in, so writers may differ, and replay judges each by its own.
   *
   * <ul>
   *   <li>{@code false}, versioned: only where the entity's properties are as the writer read them
   *       (a namespace's properties version, a view's version, a table's properties as its
   *       catalog's conflict encoding stamps them), so any property change since rejects it and
   *       Iceberg's retry applies it again on a fresh read.
   *   <li>{@code true}, by key: on the entity as it is, after any change since that leaves the
   *       entity itself alone, its keys applying in log order (last writer wins), as Iceberg's
   *       retry of the update, JDBC's property set and a REST server commit them.
   * </ul>
   *
   * <p>Default: {@code false}.
   */
  public static final String PROPERTY_MERGE = "fileio.catalog.property.merge";
  public static final boolean DEFAULT_PROPERTY_MERGE = false;

  /** Whether {@code properties} have a writer's property changes apply by key. */
  public static boolean propertyMerge(Map<String, String> properties) {
    return booleanProperty(properties, PROPERTY_MERGE, DEFAULT_PROPERTY_MERGE);
  }

  /**
   * Whether a drop of an inline table that does not purge it first writes the table to its
   * metadata directory as a pointer table's is (a metadata file, and a manifest list file for each
   * snapshot whose list the catalog holds inline), so that {@code registerTable} with that file
   * brings it back, as it brings back a table any Iceberg catalog dropped without purging. A drop
   * that loses its race deletes what it wrote, and writes again from its next read; one that
   * cannot write the table fails, and deletes what it wrote, unless {@link #DROP_FORCE}. {@code
   * false} drops the table's metadata with its record: the table's data files stay, with nothing
   * that names them once the log is compacted. Default: {@code true}.
   */
  public static final String DROP_MATERIALIZE = "fileio.catalog.drop.materialize";
  public static final boolean DEFAULT_DROP_MATERIALIZE = true;

  /** Whether {@code properties} have a drop that keeps an inline table's files write them first. */
  public static boolean dropMaterialize(Map<String, String> properties) {
    return booleanProperty(properties, DROP_MATERIALIZE, DEFAULT_DROP_MATERIALIZE);
  }

  /**
   * Whether a drop that keeps an inline table's files drops the table even when it cannot write it
   * to its metadata directory ({@link #DROP_MATERIALIZE}): the table's storage gone, or refusing
   * writes. The drop deletes what it wrote, logs a warning, and goes on, in {@code dropTable} and
   * in a catalog transaction. The table's files then stay with no metadata file to register, for a
   * GC by listing, as a purge whose writer fails after its drop landed leaves them. {@code false}
   * fails such a drop, and the table stays. Default: {@code false}.
   */
  public static final String DROP_FORCE = "fileio.catalog.drop.force";
  public static final boolean DEFAULT_DROP_FORCE = false;

  /** Whether {@code properties} have a drop that cannot write an inline table drop it anyway. */
  public static boolean dropForce(Map<String, String> properties) {
    return booleanProperty(properties, DROP_FORCE, DEFAULT_DROP_FORCE);
  }

  /**
   * Whether a catalog in one object is compacted after a commit: past {@link #MAX_APPEND_COUNT} or
   * {@link #MAX_APPEND_SIZE} a commit still appends, and once its record has landed its writer may
   * replace the catalog with a checkpoint of the version it landed in, at a point past the limits
   * it draws, so that writers seldom compact at once; a compaction that loses its race to an
   * append is dropped, and the commit stands. {@code false} has the commit past the limits replace
   * the catalog with a checkpoint and its record instead of appending, as before (for ablation).
   * Either way a commit replaces the catalog when the store refuses an append (its cap on writes
   * to one object) or has none. Default: {@code true} (docs/TAIL_READS.md, "Compaction after the
   * commit").
   */
  public static final String COMPACT_AFTER_COMMIT = "fileio.catalog.compact.after.commit";
  public static final boolean DEFAULT_COMPACT_AFTER_COMMIT = true;
  public static final boolean DEFAULT_CHECKPOINT_MEMOIZE = true;

  /** Whether {@code properties} ask a catalog to memoize its checkpoints' table encodings. */
  public static boolean checkpointMemoize(Map<String, String> properties) {
    String val = properties == null ? null : properties.get(CHECKPOINT_MEMOIZE);
    if (val == null) {
      return DEFAULT_CHECKPOINT_MEMOIZE;
    }
    Preconditions.checkArgument(val.equals("true") || val.equals("false"),
        "%s must be true or false, got %s", CHECKPOINT_MEMOIZE, val);
    return Boolean.parseBoolean(val);
  }

  /** The record ids {@code properties} have replay skip ({@link #REPLAY_SKIP}). */
  public static java.util.Set<java.util.UUID> skippedRecords(Map<String, String> properties) {
    String val = properties == null ? null : properties.get(REPLAY_SKIP);
    if (val == null || val.isBlank()) {
      return java.util.Set.of();
    }
    java.util.Set<java.util.UUID> ids = new java.util.HashSet<>();
    for (String id : val.split(",")) {
      if (!id.isBlank()) {
        try {
          ids.add(java.util.UUID.fromString(id.trim()));
        } catch (IllegalArgumentException e) {
          throw new IllegalArgumentException(
              String.format("%s must list record ids (UUIDs), got %s", REPLAY_SKIP, id.trim()), e);
        }
      }
    }
    return java.util.Set.copyOf(ids);
  }

  /** The size basis {@code properties} name ({@link #MAX_APPEND_SIZE_BASIS}). */
  static CompactionPolicy.SizeBasis sizeBasis(Map<String, String> properties) {
    String val = properties == null ? null : properties.get(MAX_APPEND_SIZE_BASIS);
    String basis = val != null ? val : DEFAULT_MAX_APPEND_SIZE_BASIS;
    switch (basis) {
      case "tail":
        return CompactionPolicy.SizeBasis.TAIL;
      case "object":
        return CompactionPolicy.SizeBasis.OBJECT;
      default:
        throw new IllegalArgumentException(
            String.format("%s must be tail or object, got %s", MAX_APPEND_SIZE_BASIS, basis));
    }
  }

  /**
   * Retention window for the committed-transaction dedup set, in milliseconds.
   * Every CAS / compaction commit writes a GC record (AdvanceHorizon) after its
   * checkpoint, which drops any UUIDv7 from {@code CommittedTransactions} whose
   * timestamp is at or below {@code now - committedRetentionMs} (and below its
   * own transaction's). The largest dropped timestamp becomes
   * {@code highest_dropped_timestamp_ms}: a
   * query for a UUID at or below it throws {@link org.intentlog.DedupHorizonExceededException},
   * and replay rejects a record whose id is at or below it (Bug 64). Default: 30
   * minutes, far longer than a commit's retries (it was 6 hours until 2026-10-28; errata
   * D16), short enough to bound the set on long-lived catalogs. {@code Long.MAX_VALUE} disables GC. A window
   * shorter than a commit takes is legal but lossy: a writer whose id falls
   * below the horizon while it commits fails, or cannot learn whether it
   * committed (CommitStateUnknownException); {@code 0} drops everything older
   * than the compacting commit. See {@code docs/LOG.md} "The committed set and GC".
   */
  public static final String COMMITTED_RETENTION_MS = "fileio.catalog.committed.retention.ms";
  public static final long DEFAULT_COMMITTED_RETENTION_MS = 30L * 60 * 1000;

  /**
   * The committed set's admission window A, in milliseconds: a compaction pages out (into objects
   * beside the catalog's, {@code <catalog>.committed/}) only the blocks of committed ids older than
   * this, and replay admits no record whose id is at or below the floor that paging raises. A
   * commit slower than A is rejected and retried with a new id ({@code CommitFailedException});
   * a writer still learns exactly whether a commit landed for the whole retention, from the pages.
   * Paging needs a retention above it. Default: 5 minutes (provisional). See {@code
   * docs/COMMITTED_PAGING.md}.
   */
  public static final String COMMITTED_ADMISSION_MS = "fileio.catalog.committed.admission.ms";
  public static final long DEFAULT_COMMITTED_ADMISSION_MS =
      RuntimeConfig.DEFAULT_ADMISSION_WINDOW_MS;

  /**
   * The committed set's page threshold T, in bytes: a compaction pages out the oldest blocks while
   * the ids kept in the checkpoint take more. Default: 1 MiB. {@code Long.MAX_VALUE}: never page.
   */
  public static final String COMMITTED_PAGE_THRESHOLD = "fileio.catalog.committed.page.threshold";
  public static final long DEFAULT_COMMITTED_PAGE_THRESHOLD =
      RuntimeConfig.DEFAULT_PAGE_THRESHOLD_BYTES;

  /**
   * First wait before retrying a write that storage throttled; each later wait doubles, up to 5 s.
   */
  public static final String THROTTLE_MIN_WAIT_MS = "fileio.catalog.throttle.retry.min-wait-ms";
  public static final long DEFAULT_THROTTLE_MIN_WAIT_MS = 200L;

  /**
   * With {@link #RACE_BASIS} {@code fixed}, the bound of the first wait after a commit loses a
   * race for the catalog (another writer's append or replace landed first), before it reads the
   * catalog again and resends; each later lost race of the commit doubles it, up to 1 s, and the
   * wait is drawn below it at random, so that the writers who lost spread out instead of racing
   * again at once. 0: resend at once, whatever the basis.
   */
  public static final String RACE_MIN_WAIT_MS = "fileio.catalog.race.retry.min-wait-ms";
  public static final long DEFAULT_RACE_MIN_WAIT_MS = 100L;

  /**
   * What bounds the wait after a lost race. {@code latency}: the commit loop's writes as the
   * catalog sees them (a moving average of each append or replace it sent, landed or lost); the
   * first wait is drawn below 4 of them, each later lost race of the commit doubles the bound, up
   * to 64 of them, so the writers who lost spread over a few write slots, then over as many as
   * there are of them, on any store and from wherever the writer runs (errata D14). On S3
   * Express as the benchmarks model it (a conditional append ~22 ms) that is ~88 ms first and
   * ~1.4 s at most. {@code fixed}: {@link #RACE_MIN_WAIT_MS}, doubling up to 1 s, as before (for
   * ablation). Default: {@code latency}.
   */
  public static final String RACE_BASIS = "fileio.catalog.race.retry.basis";
  public static final String DEFAULT_RACE_BASIS = "latency";

  /** Whether {@code properties} bound the wait after a lost race by observed write latency. */
  static boolean raceByLatency(Map<String, String> properties) {
    String val = properties == null ? null : properties.get(RACE_BASIS);
    String basis = val != null ? val : DEFAULT_RACE_BASIS;
    Preconditions.checkArgument(basis.equals("latency") || basis.equals("fixed"),
        "%s must be latency or fixed, got %s", RACE_BASIS, basis);
    return basis.equals("latency");
  }

  /**
   * The conflict encoding of a catalog this one creates, by name: how replay decides whether a
   * table update conflicts with what landed since its writer read the table ({@link
   * ConflictEncoding}). The catalog's first record sets it, and every reader judges by it; a
   * catalog that opens an existing log uses that log's, whatever this says. Default: {@code
   * partition-vector}, which judges a record by a fixed set of version stamps (docs/design.md, "The
   * same table, per conflict encoding"); {@code manifest-window} merges more (a range filter's
   * commit, commits racing others on other branches) by walking each record's window, from its
   * branch's head back to its parent, and reading the manifests those snapshots wrote: work in
   * every reader's replay that grows with the window, and a conflict past 1,000 snapshots or a
   * sealed one. {@code lamport} applies an update only on the version of the table it read; {@code
   * lamport-minus-properties} lets an update that does not touch properties apply on a table whose
   * properties alone changed; {@code concern-vector} versions a table by its concerns and refs;
   * {@code blind-append} also lets appends that validate nothing land on one branch concurrently;
   * {@code partition-vector} and {@code manifest-window} also let a commit that says what its
   * retry checks (an overwrite, a row delta, a rewrite, a delete) land on a moved branch where
   * those checks hold, judged by partition buckets or by the manifests written since
   * (docs/SPEC.md, "Conflict Encodings"). Every one commits only what Iceberg's retry would.
   */
  public static final String CONFLICT_ENCODING = "fileio.catalog.conflict.encoding";
  public static final String DEFAULT_CONFLICT_ENCODING = PartitionVectorEncoding.NAME;

  /**
   * The ref buckets of a catalog this one creates, under an encoding that buckets refs (all but
   * {@code lamport} and {@code lamport-minus-properties}): a ref's stamps are its bucket's, the
   * name hashed by {@link #CONFLICT_BUCKET_HASH}, so refs that share a bucket conflict where they
   * would not apart. The catalog's first record names it, as the encoding; 1 to 4,096.
   */
  public static final String CONFLICT_REF_BUCKETS = "fileio.catalog.conflict.ref.buckets";

  public static final int DEFAULT_CONFLICT_REF_BUCKETS = 16;

  /**
   * The partition buckets of a catalog this one creates, under an encoding that buckets partitions
   * ({@code blind-append}, {@code partition-vector}), as {@link #CONFLICT_REF_BUCKETS}.
   */
  public static final String CONFLICT_PARTITION_BUCKETS =
      "fileio.catalog.conflict.partition.buckets";

  public static final int DEFAULT_CONFLICT_PARTITION_BUCKETS = 64;

  /**
   * How a catalog this one creates hashes refs and partitions into buckets: {@code
   * murmur3_x86_32}, Iceberg's bucket hash (the table spec's Appendix B), the only one. The
   * catalog's first record names it, as the encoding.
   */
  public static final String CONFLICT_BUCKET_HASH = "fileio.catalog.conflict.bucket.hash";

  public static final String DEFAULT_CONFLICT_BUCKET_HASH = "murmur3_x86_32";

  /**
   * The conflict encoding {@code properties} name for a catalog to create, with its buckets: 0 and
   * no hash for what it does not bucket.
   *
   * @throws IllegalArgumentException if this build does not know it, or its buckets are not a
   *     configuration of it
   */
  static ConflictEncodings.Config conflictEncoding(Map<String, String> properties) {
    Map<String, String> props = properties == null ? Map.of() : properties;
    String name = props.getOrDefault(CONFLICT_ENCODING, DEFAULT_CONFLICT_ENCODING);
    Preconditions.checkArgument(
        ConflictEncodings.known(name),
        "Unknown %s: %s (known: %s)", CONFLICT_ENCODING, name, ConflictEncodings.names());
    String hashName = props.getOrDefault(CONFLICT_BUCKET_HASH, DEFAULT_CONFLICT_BUCKET_HASH);
    BucketHash hash = null;
    for (BucketHash known : BucketHash.values()) {
      if (known != BucketHash.NONE && known.name().equalsIgnoreCase(hashName)) {
        hash = known;
      }
    }
    Preconditions.checkArgument(
        hash != null, "Unknown %s: %s (known: %s)", CONFLICT_BUCKET_HASH, hashName,
        DEFAULT_CONFLICT_BUCKET_HASH);
    ConflictEncodings.Config config = ConflictEncodings.config(name, hash,
        intProperty(props, CONFLICT_REF_BUCKETS, DEFAULT_CONFLICT_REF_BUCKETS),
        intProperty(props, CONFLICT_PARTITION_BUCKETS, DEFAULT_CONFLICT_PARTITION_BUCKETS));
    String malformed = ConflictEncodings.malformed(config);
    Preconditions.checkArgument(malformed == null, "Invalid %s or %s for %s: %s",
        CONFLICT_REF_BUCKETS, CONFLICT_PARTITION_BUCKETS, name, malformed);
    return config;
  }

  /**
   * The sequence numbers in each block of a table's snapshots, for a catalog to create
   * (docs/SNAPSHOT_PAGING.md, "Blocks"): a block seals {@link #SNAPSHOT_WINDOW} behind the table's
   * last sequence number, and its snapshots go to a page. Fixed by the catalog's first record, as
   * the conflict encoding is: a catalog that opens an existing log uses that log's. 0 pages
   * nothing. Default 256 (since step 5), provisional: what an idle table costs the root
   * grows with the window, not the block (SNAPSHOT_PAGING.md, "Open questions").
   */
  public static final String SNAPSHOT_BLOCK = "fileio.catalog.snapshot.block";
  public static final int DEFAULT_SNAPSHOT_BLOCK = 256;

  /**
   * How many sequence numbers behind a table's last a block seals: the snapshots a stale commit
   * may still build on or merge past. Default 1,024 (manifest-window's merges reach 1,000 commits
   * back), provisional.
   */
  public static final String SNAPSHOT_WINDOW = "fileio.catalog.snapshot.window";
  public static final int DEFAULT_SNAPSHOT_WINDOW = 1024;

  /** The block and window {@code properties} set for a catalog to create. */
  public static int[] snapshotPaging(Map<String, String> properties) {
    long block = longProperty(properties, SNAPSHOT_BLOCK, DEFAULT_SNAPSHOT_BLOCK);
    long window = longProperty(properties, SNAPSHOT_WINDOW, DEFAULT_SNAPSHOT_WINDOW);
    Preconditions.checkArgument(
        block >= 0 && block <= Integer.MAX_VALUE, "Invalid %s: %s", SNAPSHOT_BLOCK, block);
    Preconditions.checkArgument(
        window >= 0 && window <= Integer.MAX_VALUE, "Invalid %s: %s", SNAPSHOT_WINDOW, window);
    return new int[] {(int) block, (int) window};
  }

  /**
   * The bytes a catalog keeps of its inline tables' decoded forms, estimated: the metadata its loads
   * made, their snapshots and lists, the pages its history reads read, the fields of tables it can
   * decode again (docs/CLIENT_MEMORY.md, rule 2). Past it, it drops those of the tables it used
   * least recently (a segmented LRU). Per catalog; default an eighth of the JVM's maximum heap
   * (provisional, errata D14), or {@code fileio.catalog.test.decoded.budget} where a test JVM sets
   * it; 0 keeps nothing past each use; negative, no bound (for ablation).
   */
  public static final String DECODED_BUDGET = "fileio.catalog.decoded.budget";

  /** The budget {@code properties} set ({@link #DECODED_BUDGET}). */
  public static long decodedBudget(Map<String, String> properties) {
    String value = properties.get(DECODED_BUDGET);
    if (value != null) {
      try {
        return Long.parseLong(value.trim());
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("Invalid " + DECODED_BUDGET + ": " + value, e);
      }
    }
    Long test = Long.getLong("fileio.catalog.test.decoded.budget");
    return test != null ? test : Runtime.getRuntime().maxMemory() / 8;
  }

  /**
   * Which log the catalog keeps: {@link #LOG_ATOMIC_FILE}, one object of its FileIO's store (the
   * default, {@code FileIOCatalog}'s); {@link #LOG_AZURE_APPEND}, a segmented log: the catalog
   * object, which holds the checkpoint and installs segments, and segments on Azure Append Blobs
   * that writers append to blind (docs/LOG_SEGMENTS.md, docs/AZURE_LOG.md); or {@link #LOG_KAFKA},
   * a stream log: the catalog object, which holds the checkpoint, and the records in a Kafka topic
   * that writers produce to blind (docs/KAFKA_LOG.md).
   */
  public static final String LOG = "fileio.catalog.log";

  public static final String LOG_ATOMIC_FILE = "atomic-file";
  public static final String LOG_AZURE_APPEND = "azure-append";
  public static final String LOG_KAFKA = "kafka";

  /**
   * The Iceberg fork's ADLS FileIO property choosing the blob type its atomic writes keep an
   * object as: {@code append-blob} (appended with Append Block, replaced by a staged rename, which
   * needs a hierarchical namespace), {@code block-blob} (replaced whole by one conditional Put
   * Blob, on any account; no appends), or {@code auto} (the FileIO's default: block-blob without a
   * hierarchical namespace, else append-blob). A catalog on {@link #LOG_AZURE_APPEND} that loads
   * its FileIO ({@code io-impl}) gives it {@link #ADLS_BLOCK_BLOB} unless its properties name one:
   * the segmented log's catalog object takes a conditional replace for each change, checkpoints
   * and Installs alike, and needs no append (errata D58 (Block Blob catalog object)).
   */
  public static final String ADLS_ATOMIC_BLOB_TYPE = "adls.atomic.blob-type";

  public static final String ADLS_BLOCK_BLOB = "block-blob";

  /**
   * The Kafka log's settings' prefix (docs/KAFKA_LOG.md "Configuration"). Every property under it
   * but the log's own ({@code topic.*}, {@code trim.lag.ms}) is a Kafka client setting, passed to
   * its producer, consumers and admin client over the log's defaults: {@code bootstrap.servers},
   * authentication, {@code client.rack} (the creator's zone, K12).
   */
  public static final String LOG_KAFKA_PREFIX = "fileio.catalog.log.kafka.";

  /** The prefix of the topic a Kafka log this catalog creates is named under (default batavia-). */
  public static final String LOG_KAFKA_TOPIC_PREFIX = LOG_KAFKA_PREFIX + "topic.prefix";

  /** A topic, never written to, to create a Kafka log in instead of one named after it. */
  public static final String LOG_KAFKA_TOPIC = LOG_KAFKA_PREFIX + "topic";

  /** The replication factor of the topic a Kafka log this catalog creates (default 3). */
  public static final String LOG_KAFKA_TOPIC_REPLICATION = LOG_KAFKA_PREFIX + "topic.replication.factor";

  /** {@code min.insync.replicas} of the topic a Kafka log this catalog creates (default 2). */
  public static final String LOG_KAFKA_TOPIC_MIN_INSYNC = LOG_KAFKA_PREFIX + "topic.min.insync.replicas";

  /** {@code max.message.bytes} of the topic a Kafka log this catalog creates (default 4 MiB). */
  public static final String LOG_KAFKA_TOPIC_MAX_MESSAGE_BYTES =
      LOG_KAFKA_PREFIX + "topic.max.message.bytes";

  /**
   * T, how far a Kafka log's trim lags behind its newest checkpoint, in ms (K7; default 5 minutes,
   * provisional).
   */
  public static final String LOG_KAFKA_TRIM_LAG_MS = LOG_KAFKA_PREFIX + "trim.lag.ms";

  /**
   * Where an Azure log this catalog creates keeps its segments: {@code
   * https://<account>.blob.core.windows.net/<container>/<path>}, the path their names' prefix. The
   * catalog object records it (docs/LOG_SEGMENTS.md D13), so every client finds a log's segments
   * there whatever it is given, and one given another is warned that it is ignored. Optional: by
   * default a log of a catalog object on Azure keeps them beside it, at the object's Blob URL with
   * {@code .segments} appended, and records nothing; one of a catalog object elsewhere needs it to
   * be created.
   */
  public static final String LOG_LOCATION = "fileio.catalog.log.location";

  /**
   * K, the record limit each Install sets for its segment (default: the store's, 5,000 on Azure,
   * where reads of an Append Blob slow as it fills under appends; provisional). At most the store's
   * block limit (50,000 on Azure).
   */
  public static final String LOG_SEGMENT_RECORDS = "fileio.catalog.log.segment.records";

  /**
   * Whether an append near its segment's limit also sends a copy to the next segment (default
   * false; docs/LOG_SEGMENTS.md D11).
   */
  public static final String LOG_COPIES = "fileio.catalog.log.copies";

  /**
   * The Azure log compacts once the records after its checkpoint (or after the last GC record,
   * where another writer's compaction began) reach this share of the checkpoint's size (default
   * 1.0: a cold read is at most two checkpoints, and checkpoints cost at most a byte for each byte
   * of records), within {@link #LOG_CHECKPOINT_MIN_BYTES} and {@link #MAX_APPEND_SIZE}, or {@link
   * #LOG_CHECKPOINT_RECORDS} records (CompactionPolicy#share; docs/AZURE_LOG.md "When to
   * compact"). Each writer compacts at a point it draws past that, so that writers seldom compact
   * at once.
   */
  public static final String LOG_CHECKPOINT_SHARE = "fileio.catalog.log.checkpoint.share";

  public static final double DEFAULT_LOG_CHECKPOINT_SHARE = 1.0;

  /** The records' bytes below which the Azure log never compacts by size (default 1 MiB). */
  public static final String LOG_CHECKPOINT_MIN_BYTES = "fileio.catalog.log.checkpoint.min.bytes";

  public static final long DEFAULT_LOG_CHECKPOINT_MIN_BYTES = 1L << 20;

  /**
   * The records after the checkpoint at which the Azure log compacts whatever their bytes
   * (default 10,000, provisional); it takes {@link #MAX_APPEND_COUNT}'s place there, as the
   * one-object log's count was measured for appends that race for the object's end.
   */
  public static final String LOG_CHECKPOINT_RECORDS = "fileio.catalog.log.checkpoint.records";

  public static final int DEFAULT_LOG_CHECKPOINT_RECORDS = 10_000;

  /** How long a retired segment stays before it is deleted (default 60 s). */
  public static final String LOG_RETIRE_TTL_MS = "fileio.catalog.log.retire.ttl.ms";

  /** The log {@code properties} name: {@link #LOG_ATOMIC_FILE} unless they name another. */
  public static String log(Map<String, String> properties) {
    String log = properties == null ? null : properties.get(LOG);
    if (log == null) {
      return LOG_ATOMIC_FILE;
    }
    Preconditions.checkArgument(log.equals(LOG_ATOMIC_FILE) || log.equals(LOG_AZURE_APPEND)
            || log.equals(LOG_KAFKA),
        "%s must be %s, %s or %s, got %s", LOG, LOG_ATOMIC_FILE, LOG_AZURE_APPEND, LOG_KAFKA, log);
    return log;
  }

  /** The runtime configuration {@code properties} set; the defaults for those they do not. */
  public static RuntimeConfig runtimeConfig(Map<String, String> properties) {
    long admissionMs =
        longProperty(properties, COMMITTED_ADMISSION_MS, DEFAULT_COMMITTED_ADMISSION_MS);
    long threshold =
        longProperty(properties, COMMITTED_PAGE_THRESHOLD, DEFAULT_COMMITTED_PAGE_THRESHOLD);
    Preconditions.checkArgument(admissionMs >= 0,
        "%s must be >= 0, got %s", COMMITTED_ADMISSION_MS, admissionMs);
    Preconditions.checkArgument(threshold >= 0,
        "%s must be >= 0, got %s", COMMITTED_PAGE_THRESHOLD, threshold);
    boolean azure = log(properties).equals(LOG_AZURE_APPEND);
    int count = azure
        ? intProperty(properties, LOG_CHECKPOINT_RECORDS, DEFAULT_LOG_CHECKPOINT_RECORDS)
        : intProperty(properties, MAX_APPEND_COUNT, DEFAULT_MAX_APPEND_COUNT);
    RuntimeConfig config = runtimeConfig(
        count,
        longProperty(properties, MAX_APPEND_SIZE, DEFAULT_MAX_APPEND_SIZE),
        sizeBasis(properties),
        longProperty(properties, COMMITTED_RETENTION_MS, DEFAULT_COMMITTED_RETENTION_MS),
        longProperty(properties, THROTTLE_MIN_WAIT_MS, DEFAULT_THROTTLE_MIN_WAIT_MS),
        longProperty(properties, RACE_MIN_WAIT_MS, DEFAULT_RACE_MIN_WAIT_MS))
        .withPaging(admissionMs, threshold)
        .withTailReads(booleanProperty(properties, READ_TAIL, DEFAULT_READ_TAIL))
        .withCompactionAfterCommit(
            booleanProperty(properties, COMPACT_AFTER_COMMIT, DEFAULT_COMPACT_AFTER_COMMIT))
        .withRaceByLatency(raceByLatency(properties));
    if (azure) {
      // the records after its checkpoint bound no store's cap there: compact by a share of the
      // checkpoint's size, within the size and count bounds
      config = config.withCompaction(CompactionPolicy.share(
          doubleProperty(properties, LOG_CHECKPOINT_SHARE, DEFAULT_LOG_CHECKPOINT_SHARE),
          longProperty(properties, LOG_CHECKPOINT_MIN_BYTES, DEFAULT_LOG_CHECKPOINT_MIN_BYTES),
          longProperty(properties, MAX_APPEND_SIZE, DEFAULT_MAX_APPEND_SIZE), count));
    }
    return config;
  }

  /**
   * The runtime configuration of a catalog that compacts at {@code maxAppendCount} records or
   * {@code maxAppendSize} bytes, keeps committed ids for {@code committedRetentionMs}, first
   * waits {@code throttleMinWaitMs} after a throttled write, and up to {@code raceMinWaitMs} after
   * a lost race.
   */
  public static RuntimeConfig runtimeConfig(
      int maxAppendCount, long maxAppendSize, long committedRetentionMs, long throttleMinWaitMs,
      long raceMinWaitMs) {
    return runtimeConfig(maxAppendCount, maxAppendSize, CompactionPolicy.SizeBasis.TAIL,
        committedRetentionMs, throttleMinWaitMs, raceMinWaitMs);
  }

  /**
   * As {@link #runtimeConfig(int, long, long, long, long)}, with {@code maxAppendSize} bounding
   * what {@code sizeBasis} counts.
   */
  public static RuntimeConfig runtimeConfig(
      int maxAppendCount, long maxAppendSize, CompactionPolicy.SizeBasis sizeBasis,
      long committedRetentionMs, long throttleMinWaitMs, long raceMinWaitMs) {
    Preconditions.checkArgument(maxAppendCount >= 0,
        "maxAppendCount must be >= 0, got %s", maxAppendCount);
    Preconditions.checkArgument(maxAppendSize >= 0,
        "maxAppendSize must be >= 0, got %s", maxAppendSize);
    Preconditions.checkArgument(committedRetentionMs >= 0,
        "committedRetentionMs must be >= 0, got %s", committedRetentionMs);
    Preconditions.checkArgument(throttleMinWaitMs >= 0,
        "throttleMinWaitMs must be >= 0, got %s", throttleMinWaitMs);
    Preconditions.checkArgument(raceMinWaitMs >= 0,
        "raceMinWaitMs must be >= 0, got %s", raceMinWaitMs);
    return RuntimeConfig.of(
        CompactionPolicy.limits(maxAppendCount, maxAppendSize, sizeBasis),
        committedRetentionMs,
        throttleMinWaitMs,
        raceMinWaitMs);
  }

  private static int intProperty(Map<String, String> properties, String key, int dflt) {
    String val = properties == null ? null : properties.get(key);
    return val != null ? Integer.parseInt(val) : dflt;
  }

  private static boolean booleanProperty(
      Map<String, String> properties, String key, boolean dflt) {
    String val = properties == null ? null : properties.get(key);
    if (val == null) {
      return dflt;
    }
    Preconditions.checkArgument(val.equals("true") || val.equals("false"),
        "%s must be true or false, got %s", key, val);
    return Boolean.parseBoolean(val);
  }

  private static double doubleProperty(Map<String, String> properties, String key, double dflt) {
    String val = properties == null ? null : properties.get(key);
    return val != null ? Double.parseDouble(val) : dflt;
  }

  private static long longProperty(Map<String, String> properties, String key, long dflt) {
    String val = properties == null ? null : properties.get(key);
    return val != null ? Long.parseLong(val) : dflt;
  }
}
