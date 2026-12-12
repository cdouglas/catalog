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

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.intentlog.CommitOutcomeUnknownException;
import org.intentlog.CommitRejectedException;
import org.intentlog.LogRuntime;
import org.intentlog.Replica;
import org.intentlog.RuntimeConfig;
import org.intentlog.SharedLog;

/**
 * The catalog's state machine ({@link CatalogStateMachine}) replicated through a shared log by a
 * {@link LogRuntime}: reads of the log, and commits of transactions ({@link CatalogMutation}) to
 * it, with the runtime's outcomes mapped onto Iceberg's exceptions.
 */
public final class CatalogLog {

  private final SharedLog log;
  private final CatalogStateMachine machine;
  private final LogRuntime<CatalogState, CatalogState.Builder, ProtoCodec.CatalogIntention> runtime;
  // The newest replica this catalog has read or committed in. A read of a log whose reads lag
  // (a replica behind its appends) serves it instead when the read is behind it, so a reader
  // never sees the catalog go back past a commit or a read of its own: Iceberg refreshes a table
  // from the catalog right after committing to it (Bug 72).
  private final AtomicReference<Replica<CatalogState>> newest = new AtomicReference<>();
  private final CommitCounts counts = new CommitCounts();
  // The times a commit's record is sent again under a new id, once the log's floor or horizon
  // passed the one it had (send): the commit loop's attempts
  private final int maxRenewals;

  public CatalogLog(SharedLog log, RuntimeConfig config) {
    this(log, config, LogCatalogProperties.DEFAULT_CHECKPOINT_MEMOIZE);
  }

  /**
   * A catalog log whose checkpoints write the inline tables that have not changed as the bytes
   * they had, if {@code memoizeCheckpoints} ({@link LogCatalogProperties#CHECKPOINT_MEMOIZE}).
   */
  public CatalogLog(SharedLog log, RuntimeConfig config, boolean memoizeCheckpoints) {
    this(log, config, memoizeCheckpoints, java.util.Set.of());
  }

  /**
   * A catalog log as {@link #CatalogLog(SharedLog, RuntimeConfig, boolean)}, whose replay skips the
   * records {@code skipped} names, unread ({@link LogCatalogProperties#REPLAY_SKIP}).
   */
  public CatalogLog(SharedLog log, RuntimeConfig config, boolean memoizeCheckpoints,
      java.util.Set<java.util.UUID> skipped) {
    this.log = log;
    this.machine = CatalogStateMachine.forCatalog(memoizeCheckpoints, skipped);
    this.runtime = new LogRuntime<>(log, machine, config);
    this.maxRenewals = config.maxAttempts();
    runtime.observeCompactions(new LogRuntime.CompactionObserver() {
      @Override
      public void begun() {
        counts.compactions.increment();
      }

      @Override
      public void ended(boolean landed, long nanos) {
        if (landed) {
          counts.compactionsLanded.increment();
        }
        counts.compactionNanos.add(nanos);
      }
    });
  }

  /**
   * Tells {@code observer} of each compaction a commit of this catalog makes after it landed, on
   * the committing thread ({@link LogRuntime#observeCompactions}): so that a caller that counts
   * the store's requests by thread counts the compaction's apart from the commit's own.
   */
  public void observeCompactions(LogRuntime.CompactionObserver observer) {
    runtime.observeCompactions(observer);
  }

  /**
   * The catalog as a fresh read of its log finds it, or as this catalog last read or committed in
   * it if the read lags behind that. A read failure is thrown as it is.
   */
  public Replica<CatalogState> read() {
    return seen(runtime.read(newest.get()));
  }

  /**
   * The newest replica this catalog has read or committed in, or null before its first: however
   * stale, a replica a {@link #sweep} may act on (a test's); and one at least as new as every read
   * a catalog transaction of this catalog took, which its commit stages on.
   */
  Replica<CatalogState> newest() {
    return newest.get();
  }

  /**
   * The latency of this catalog's reads of its log, as it has seen them ({@link
   * LogRuntime#readLatencyNanos}); 0 before its first.
   */
  long readLatencyNanos() {
    return runtime.readLatencyNanos();
  }

  /**
   * Whether this catalog's log appends blind ({@link LogRuntime#appendsBlind}): a commit's record
   * lands whatever landed since its read, and replay judges it there, table by table.
   */
  boolean appendsBlind() {
    return runtime.appendsBlind();
  }

  /** Records {@code replica}, read or committed in, as the newest this catalog has seen. */
  private Replica<CatalogState> seen(Replica<CatalogState> replica) {
    newest.accumulateAndGet(replica, runtime::newer);
    return replica;
  }

  /**
   * Deletes the log's orphaned pages as {@code read} holds the catalog: the committed set's, and
   * sealed snapshot blocks' pages that are garbage under its state (LogRuntime.sweep), from one
   * listing of its page store. Returns the names of the pages it deleted. The catalog's
   * maintenance call ({@link LogCatalog#deleteOrphanPages}).
   */
  public List<String> sweep(Replica<CatalogState> read) {
    return runtime.sweep(read);
  }

  /** The log's page store, where sealed snapshot blocks' pages are; null if it has none. */
  org.intentlog.PageStore pages() {
    return log.pages();
  }

  /**
   * The catalog before its log exists: a transaction staged on it creates the log, and fails if
   * another writer created it first.
   *
   * @throws IllegalStateException if the log exists
   */
  public Replica<CatalogState> empty() {
    return runtime.empty();
  }

  /**
   * Creates the catalog's log, holding no namespaces or tables and judging table updates by
   * {@code conflictEncoding} ({@link ConflictEncoding}), bucketing by the catalog properties'
   * defaults, unless it exists.
   */
  public void bootstrap(String conflictEncoding) {
    bootstrap(ConflictEncodings.defaults(conflictEncoding), 0, 0);
  }

  /**
   * Creates the catalog's log, unless it exists, judging table updates by {@code conflictEncoding}
   * with its buckets, and paging its inline tables' snapshots in blocks of {@code snapshotBlock}
   * sequence numbers sealed {@code snapshotWindow} behind a table's last (0: none).
   */
  void bootstrap(ConflictEncodings.Config conflictEncoding, int snapshotBlock,
      int snapshotWindow) {
    List<ProtoCodec.Action> actions = new java.util.ArrayList<>();
    actions.add(new ProtoCodec.SetConflictEncodingAction(conflictEncoding));
    if (snapshotBlock > 0) {
      actions.add(new ProtoCodec.SetSnapshotPagingAction(snapshotBlock, snapshotWindow));
    }
    try {
      runtime.bootstrap(new ProtoCodec.CatalogIntention(actions));
    } catch (CommitRejectedException e) {
      if (e.reason() == CommitRejectedException.Reason.REFUSED) {
        throw new CommitRefusedException(
            e, String.format("Cannot create the catalog at %s: %s", log, e.getMessage()));
      }
      throw new CommitFailedException(e, "Cannot create the catalog at %s: %s", log, e.getMessage());
    } catch (CommitOutcomeUnknownException e) {
      throw new CommitStateUnknownException(e.getCause());
    }
  }

  /**
   * Commits {@code mutation} on top of the read it was staged on, and returns the read of the log
   * its record landed in. On a log that bounds its records ({@link #maxRecordBytes}), a record
   * larger than the bound first writes the manifests whose content its inline updates and creates
   * hold to their files, largest first ({@link CatalogMutation#shedLargest}), then sends those
   * updates and creates to metadata files, largest first ({@link CatalogMutation#evictLargest}),
   * until it fits; if the commit then does not take effect, the files the evictions wrote are
   * deleted (the manifests are their producers', which clean them up).
   *
   * @throws CommitFailedException if it did not take effect, and never will; or a subclass, or
   *     {@link org.apache.iceberg.exceptions.AlreadyExistsException} or {@link
   *     org.apache.iceberg.exceptions.NoSuchTableException}, as the state it lost to explains it
   *     ({@link CatalogMutation#explain})
   * @throws RecordTooLargeException if its record is larger than the log stores, on a log that
   *     cannot replace itself, with every inline update it could evict evicted: it did not take
   *     effect, and a retry of it cannot
   * @throws CommitRefusedException if the store refused its write with an error the same write
   *     gets again (a client error, such as denied permissions): it did not take effect, and a
   *     retry of it is refused too
   * @throws CommitStateUnknownException if it may or may not have
   */
  public Replica<CatalogState> commit(CatalogMutation mutation) {
    Preconditions.checkNotNull(mutation.base(), "Cannot commit a transaction staged on no read");
    try {
      fit(mutation);
    } catch (RuntimeException e) {
      mutation.deleteEvicted(); // nothing was sent
      throw e;
    }
    try {
      return send(mutation);
    } catch (CommitFailedException
        | org.apache.iceberg.exceptions.AlreadyExistsException
        | org.apache.iceberg.exceptions.NoSuchTableException
        | RecordTooLargeException
        | CommitRefusedException e) {
      mutation.deleteEvicted(); // the record did not land
      throw e;
    }
  }

  /**
   * The largest record this catalog's commits may send, or 0 if any may (a log that replaces
   * itself writes a record larger than an append stores in a replace): what the commit loop
   * rejects a larger record by ({@link LogRuntime#maxRecordBytes}).
   */
  public long maxRecordBytes() {
    return runtime.maxRecordBytes();
  }

  /** The length of the record a commit of {@code mutation} sends ({@link LogRuntime#recordBytes}). */
  public long recordBytes(CatalogMutation mutation) {
    return runtime.recordBytes(mutation.intention());
  }

  /**
   * Writes the manifests whose content {@code mutation}'s inline updates and creates hold to their
   * files, then evicts those updates and creates, largest first each, while its record is larger
   * than the log stores: on a log with no bound, nothing. A record that still does not fit once
   * none is left is sent as it is, and rejected ({@link RecordTooLargeException}).
   */
  private void fit(CatalogMutation mutation) {
    long bound = runtime.maxRecordBytes();
    if (bound <= 0) {
      return;
    }
    while (runtime.recordBytes(mutation.intention()) > bound) {
      if (mutation.shedLargest()) {
        continue;
      }
      boolean holding = mutation.holdsInlineContent();
      boolean evicted;
      try {
        evicted = mutation.evictLargest();
      } catch (CommitFailedException e) {
        if (holding) {
          counts.evictedHoldingContent.increment();
        }
        throw e;
      }
      if (!evicted) {
        break;
      }
      counts.evicted.increment();
      if (holding) {
        counts.evictedHoldingContent.increment();
      }
    }
  }

  /**
   * Sends {@code mutation}'s record, and maps the commit's outcome. A record whose id the log's
   * floor passed before any copy of it applied, or its horizon with no send of it that may land
   * ({@code BEYOND_FLOOR}, {@code BEYOND_HORIZON}), is sent again as it is, under an id minted
   * after the floor of the read that found it passed (Bug 176 (txn id minted at first read)): no
   * copy of it can apply, so the new id applies it at most once. A commit mints its id after the
   * floor of the read it starts from, on its writer's clock; a catalog transaction's commit starts
   * from the transaction's read, which may be long past (docs/CATALOG_TRANSACTIONS.md "One read"),
   * and another writer's clock may lead its own by more than the admission window, or its GC
   * retention.
   */
  private Replica<CatalogState> send(CatalogMutation mutation) {
    Replica<CatalogState> on = mutation.base();
    for (int renewals = 0; ; renewals++) {
      try {
        Replica<CatalogState> landed = seen(runtime.commit(on, mutation.intention()));
        counts.committed.increment();
        return landed;
      } catch (CommitRejectedException e) {
        if (renewals < maxRenewals && e.state() != null
            && (e.reason() == CommitRejectedException.Reason.BEYOND_FLOOR
                || e.reason() == CommitRejectedException.Reason.BEYOND_HORIZON)) {
          counts.renewed.increment();
          on = seen(e.state());
          continue;
        }
        throw rejected(mutation, e);
      } catch (CommitOutcomeUnknownException e) {
        counts.unknown.increment();
        throw new CommitStateUnknownException(e.getCause());
      }
    }
  }

  /** What a commit of {@code mutation} rejected as {@code e} throws, counted. */
  private RuntimeException rejected(CatalogMutation mutation, CommitRejectedException e) {
    switch (e.reason()) {
      case CONFLICT:
        counts.conflicts.increment();
        counts.conflicted(e.rejection());
        Replica<CatalogState> lostTo = e.state();
        mutation.rejectedOn(lostTo);
        return mutation.explain(lostTo.state(), e.getMessage() + " at " + log);
      case CREATE_LOST:
        counts.rejected.increment();
        return new CommitFailedException(e, "Catalog creation failed: %s exists", log);
      case TOO_LARGE:
        // the same record again is as large: not a CommitFailedException, which Iceberg retries
        counts.rejected.increment();
        return new RecordTooLargeException(e, e.getMessage());
      case REFUSED:
        // the store refuses the same write again: not a CommitFailedException either (Bug 118)
        counts.rejected.increment();
        return new CommitRefusedException(e, e.getMessage() + " at " + log);
      default:
        counts.rejected.increment();
        return new CommitFailedException(e, "%s", e.getMessage());
    }
  }

  /**
   * Waits before an operation whose commit conflicted is staged again on a fresh read, as the
   * commit loop waits after its {@code attempt}-th lost race ({@code
   * fileio.catalog.race.retry.basis}, {@code .min-wait-ms}; none where the latter is 0). Returns
   * false if the thread was interrupted while it waited, with its interrupt kept: the operation
   * then stops.
   */
  boolean waitBeforeRetry(int attempt) {
    return runtime.waitAfterLostRace(attempt);
  }

  /** The memo of this catalog's checkpoint encodings, or null if it keeps none. */
  CheckpointMemo checkpointMemo() {
    return machine.memo();
  }

  /**
   * Counts a conflict found before a record was written: a catalog transaction whose read changed
   * between the transaction's read and the read its commit staged on, which fails it with nothing
   * written ({@link LogCatalog#commitTransaction}).
   */
  void readChanged(String reason) {
    counts.conflicts.increment();
    counts.conflicted(reason);
  }

  /**
   * Counts a catalog transaction's commit staged again on a newer read than the one it staged on
   * first ({@link LogCatalog#commitTransaction}): after a refusal there, or a table there whose
   * metadata file or snapshot page is gone ({@code refused}), or after its record was rejected on
   * its writes that read nothing.
   */
  void restaged(boolean refused) {
    (refused ? counts.restagedOnRefusal : counts.restagedOnRejection).increment();
  }

  /** How this catalog's commits ended, since it opened its log. */
  public CommitCounts counts() {
    return counts;
  }

  /**
   * Counts of a catalog's commits by outcome: each commit of a transaction ends committed, in
   * conflict (its record did not apply where it landed, and Iceberg may retry the operation on a
   * fresh read; or a catalog transaction found a table it read changed on the read its commit
   * staged on, and wrote nothing), rejected otherwise, or unknown; and conflicts by their reason,
   * as replay or the commit loop explained them ({@link CatalogMutation}'s intention's {@code
   * explain}), or as the transaction's read check did ({@code read: ...}, {@link
   * LogCatalog#readChange}). And the compactions its writer made after commits that landed, inside
   * them ({@link #compactions}): each counted on the committing thread, as the commits are.
   */
  public static final class CommitCounts {
    /** The reason of a conflict that has none. */
    static final String UNEXPLAINED = "unexplained";

    private final LongAdder committed = new LongAdder();
    private final LongAdder conflicts = new LongAdder();
    private final Map<String, LongAdder> reasons = new ConcurrentHashMap<>();
    private final LongAdder rejected = new LongAdder();
    private final LongAdder unknown = new LongAdder();
    private final LongAdder evicted = new LongAdder();
    private final LongAdder evictedHoldingContent = new LongAdder();
    private final LongAdder renewed = new LongAdder();
    private final LongAdder restagedOnRefusal = new LongAdder();
    private final LongAdder restagedOnRejection = new LongAdder();
    private final LongAdder compactions = new LongAdder();
    private final LongAdder compactionsLanded = new LongAdder();
    private final LongAdder compactionNanos = new LongAdder();

    public long committed() {
      return committed.sum();
    }

    public long conflicts() {
      return conflicts.sum();
    }

    public long rejected() {
      return rejected.sum();
    }

    public long unknown() {
      return unknown.sum();
    }

    /**
     * The inline updates and creates that went to metadata files for their records to fit in the
     * log ({@link CatalogLog#commit}), whether or not the records landed.
     */
    public long evicted() {
      return evicted.sum();
    }

    /**
     * The evictions of {@link #evicted} (and the transactions failed for one they could not make)
     * while an inline update or create of the record still held manifests' content, which the
     * record writes to files first ({@link CatalogMutation#shedLargest}): none, but for a fault
     * in that, which the fuzzers check (INLINE_MANIFESTS.md MD3).
     */
    public long evictedHoldingContent() {
      return evictedHoldingContent.sum();
    }

    /**
     * The records sent again under a new id because the log's floor or horizon passed the one
     * they had before any copy applied ({@link CatalogLog#send}), whatever then became of them.
     */
    public long renewed() {
      return renewed.sum();
    }

    /**
     * The catalog transactions' commits staged again on a newer read than the one each staged on
     * first, the newest its catalog had ({@link LogCatalog#commitTransaction}), whatever then
     * became of them: {@link #restagedOnRefusal} and {@link #restagedOnRejection}.
     */
    public long restaged() {
      return restagedOnRefusal() + restagedOnRejection();
    }

    /**
     * The commits of {@link #restaged} staged again on a fresh read after a refusal there, or a
     * table there whose metadata file or snapshot page is gone.
     */
    public long restagedOnRefusal() {
      return restagedOnRefusal.sum();
    }

    /**
     * The commits of {@link #restaged} staged again on the read their record was rejected on, on
     * its writes that read nothing alone.
     */
    public long restagedOnRejection() {
      return restagedOnRejection.sum();
    }

    /**
     * The commits that landed after which their writer compacted the log, inside the commit, as
     * the compaction policy says ({@link LogRuntime#commit}): their latency includes the
     * compaction's, {@link #compactionNanos}, and their requests its requests ({@link
     * CatalogLog#observeCompactions} tells them apart).
     */
    public long compactions() {
      return compactions.sum();
    }

    /**
     * The compactions of {@link #compactions} that landed: their checkpoints stored (on one
     * object, the replace landed). The rest failed, or lost their race and were dropped.
     */
    public long compactionsLanded() {
      return compactionsLanded.sum();
    }

    /** The wall time of the compactions of {@link #compactions}, in nanoseconds. */
    public long compactionNanos() {
      return compactionNanos.sum();
    }

    /** Conflicts by their reason, in its order. */
    public Map<String, Long> conflictReasons() {
      Map<String, Long> counts = new TreeMap<>();
      reasons.forEach((reason, count) -> counts.put(reason, count.sum()));
      return counts;
    }

    private void conflicted(String reason) {
      reasons.computeIfAbsent(reason != null ? reason : UNEXPLAINED, r -> new LongAdder())
          .increment();
    }

    @Override
    public String toString() {
      return String.format("committed=%d conflicts=%d rejected=%d unknown=%d",
          committed(), conflicts(), rejected(), unknown());
    }
  }

  /**
   * Compacts a log that keeps its checkpoints apart from its records (a GC record, a checkpoint
   * through it, a trim), as a background compactor would; a writer whose commit lands compacts by
   * the commit knobs anyway. Returns the catalog it checkpointed.
   *
   * @throws UnsupportedOperationException for a log that replaces itself, which compacts as it
   *     commits
   */
  public Replica<CatalogState> compact() {
    return seen(runtime.compact());
  }

  @Override
  public String toString() {
    return log.toString();
  }
}
