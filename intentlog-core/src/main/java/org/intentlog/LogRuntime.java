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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.intentlog.wire.CommittedSetCodec;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.PageRef;
import org.intentlog.wire.UuidV7;

/**
 * Replicates a state machine through a {@link SharedLog}: reads it (a checkpoint and the records
 * after it, replayed), and commits intentions to it.
 *
 * <p>A commit reports one of three outcomes, each of which a caller can rely on: it returns (the
 * intention took effect, once), it throws {@link CommitRejectedException} (it did not and will
 * not), or {@link CommitOutcomeUnknownException} (either). A failure to read the log while none
 * of the commit's writes may have landed is rethrown as it is. A commit is reported rejected only
 * before any write, or after a read of the log that shows its record rejected or absent with no
 * write of it still able to land (I10).
 *
 * <p>A log with a {@link PageStore} pages its committed set (docs/COMMITTED_PAGING.md): a
 * compaction seals the oldest blocks older than the admission window into pages, while the inline
 * set is larger than the threshold ({@link RuntimeConfig#admissionWindowMs}, {@link
 * RuntimeConfig#pageThresholdBytes}). It puts each page before the {@code PageOut} record that
 * names it, deletes the pages its GC record dropped once the record has landed, and sweeps the
 * orphans, pages no PageOut references whose node the floor has passed. A lookup of an id between
 * the horizon and the floor reads its page.
 */
public final class LogRuntime<S, B extends StateMachine.Builder<S>, I extends Intention<B>> {

  /**
   * With {@code -Dintentlog.replay.check=true} (the test suites set it), each replay that folds
   * records onto a replica ({@link #replay(LogView, UUID, UUID, Replica)}) is checked against a
   * replay of the whole view: the same checkpoint of the state, committed set, record count and
   * outcome.
   */
  static final boolean CHECK = Boolean.getBoolean("intentlog.replay.check");

  /** How many times a lookup reads the log again when a page it names is gone. */
  private static final int MAX_PAGE_REREADS = 2;
  /** How many times a compaction after a commit that lost to appends is sent again, at most. */
  static final int MAX_COMPACTION_RESENDS = 4;

  /** The pages a runtime keeps (their verified entries): they never change. */
  private static final int PAGE_CACHE = 4;

  private final SharedLog log;
  private final StateMachine<S, B, I> machine;
  private final RuntimeConfig config;
  // Pages read, by name: their entries, checked against the reference that named them
  private final Map<String, byte[]> pageCache =
      Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, byte[]> eldest) {
          return size() > PAGE_CACHE;
        }
      });
  // The latency of the commit loop's writes as this runtime sees them: a moving average (weight
  // 1/8, as TCP's smoothed round trip) of each send that landed or lost its race, in nanoseconds;
  // 0 before the first. The wait after a lost race follows it (RuntimeConfig#raceByLatency).
  private final AtomicLong writeLatencyNanos = new AtomicLong();
  // The latency of this runtime's reads of the log (read(), read(floor)), from the request to the
  // replica, replay included: the same moving average, in nanoseconds; 0 before the first. A
  // replica younger than it is about as fresh as another read would make it: a reader may stage
  // on it rather than read again (readLatencyNanos).
  private final AtomicLong readLatencyNanos = new AtomicLong();
  // Pages this runtime put. A name's bytes never change, and a name is deleted only once the
  // floor has passed its node, after which no compactor proposes it again: so a put once is put.
  private final Set<String> pagesPut =
      Collections.newSetFromMap(Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
          return size() > 64;
        }
      }));

  // Compaction after a commit, on a log that replaces itself: the policy's progress at which this
  // runtime's writer compacts next (NaN: not drawn yet), the progress it saw last, and how many of
  // its compactions in a row lost their race since the log was last compacted. Guarded by `this`.
  private double compactAt = Double.NaN;
  private double progressSeen = 0.0;
  private int compactionsLost = 0;
  // The size of the checkpoint a compaction put after the GC record of watermark newestGcMs, as
  // the log said or this runtime put it (0: none known): what its writer compacts by once it has
  // replayed that GC record (checkpointBytes). Guarded by `this`.
  private long newestGcMs = 0L;
  private long newestCheckpointBytes = 0L;
  // On a log that replaces itself: the tail of the version this runtime's last compaction after a
  // commit replaced, and the view of the version it left (compactAfter), as it wrote it, with the
  // log's id. The first commit or read from a replica at that tail starts from its replay
  // (afterOwnCompaction). Guarded by `this`.
  private LogTail replacedTail = null;
  private LogView replacement = null;
  private UUID replacementLogId = null;
  // Told of each compaction after a commit, on the committing thread (observeCompactions)
  private final List<CompactionObserver> compactionObservers = new CopyOnWriteArrayList<>();

  /**
   * Told of each compaction a commit's writer makes after its commit landed ({@link #commit}), on
   * the committing thread, inside the commit: as it begins, and as it ends. The compaction is the
   * committing writer's, so its time is in the commit's and its requests among the commit's; a
   * caller that times commits, or counts the store's requests, by thread tells the compaction's
   * apart by these (catalog-bench's op records: {@code compaction}). An observer that throws is
   * logged, and the commit stands.
   */
  public interface CompactionObserver {
    /** A compaction after the commit begins: the policy found the log due at this writer's point. */
    void begun();

    /**
     * The compaction ended, {@code nanos} after it began: {@code landed} if its checkpoint was
     * stored (on a log that replaces itself, its replace landed), whatever became of the rest
     * (a trim, deleting pages); not if it failed, or lost its race and was dropped.
     */
    void ended(boolean landed, long nanos);
  }

  /** Tells {@code observer} of each compaction after a commit through this runtime. */
  public void observeCompactions(CompactionObserver observer) {
    compactionObservers.add(Objects.requireNonNull(observer, "observer"));
  }

  public LogRuntime(SharedLog log, StateMachine<S, B, I> machine, RuntimeConfig config) {
    this.log = log;
    this.machine = machine;
    this.config = config;
  }

  /** A replica of the log as a fresh read finds it. A read failure is thrown as it is. */
  public Replica<S> read() {
    long start = System.nanoTime();
    CommitTrace.event(CommitTrace.Kind.READ, 0, 0);
    Replica<S> read = replay(viewed(log.read()), null).replica();
    CommitTrace.event(CommitTrace.Kind.BUILT);
    observeRead(System.nanoTime() - start);
    return read;
  }

  /**
   * A fresh read, or {@code floor} if the read lags behind it: a replica this reader read or
   * committed in, so a read of the log too (P1 lets a read return any prefix). A reader that
   * passes the newest replica it has seen never sees the log go back, past its own commit
   * included (Bug 72). A null floor is no floor. A read that continues the one {@code floor} was
   * replayed from replays only the records after it. With tail reads ({@link
   * RuntimeConfig#tailReads}) it reads only what follows {@code floor}'s tail ({@link
   * SharedLog#readAfter}), when the log still continues it.
   */
  public Replica<S> read(Replica<S> floor) {
    floor = afterOwnCompaction(floor);
    long start = System.nanoTime();
    boolean after = floor != null && config.tailReads();
    CommitTrace.event(CommitTrace.Kind.READ, after ? 1 : 0, 0);
    Replica<S> read = after
        ? readAfter(floor, null, floor.logId()).replica()
        : replay(viewed(log.read()), null, null, floor, 0).replica();
    CommitTrace.event(CommitTrace.Kind.BUILT);
    observeRead(System.nanoTime() - start);
    return newer(floor, read);
  }

  /**
   * A read of what follows {@code prior}'s tail (docs/TAIL_READS.md): a view that continues
   * prior's, whose new records are folded onto it; a view of records alone, folded onto prior if
   * they follow its tail ({@link LogGapException} if not); or a whole view, replayed. A whole read
   * if the log trimmed the records since, or if a fold could not say what replay did with the
   * record of {@code watch}, which prior's view does not show.
   */
  private Replayed readAfter(Replica<S> prior, UUID watch, UUID logId) {
    LogView view;
    try {
      view = viewed(log.readAfter(prior.tail(), catchUp(prior)));
    } catch (TrimmedException e) {
      return replay(viewed(log.read()), watch, logId, prior, 0);
    }
    return replayAfter(view, prior, watch, logId);
  }

  /**
   * How many records after {@code prior}'s tail its reader folds before it would rather replay a
   * newer checkpoint (the hint of {@link SharedLog#readAfter(LogTail, long)}): as many as the
   * compaction policy lets a log like prior's grow past a checkpoint ({@link
   * CompactionPolicy#recordsPerCheckpoint}), counted as {@link #compactApart} counts them. A
   * reader further behind can expect a checkpoint past its replica (LOG.md "Catching up").
   */
  private long catchUp(Replica<S> prior) {
    return config.compaction().recordsPerCheckpoint(sinceGc(prior, knownCheckpointBytes(prior)));
  }

  /** What a log that keeps its checkpoints apart compacts by: the records since the last GC. */
  private static CompactionPolicy.Input sinceGc(Replica<?> replica, long checkpointBytes) {
    return new CompactionPolicy.Input(replica.recordsSinceGc(), checkpointBytes,
        checkpointBytes + replica.bytesSinceGc(), 0);
  }

  /**
   * The size of the checkpoint the records {@code replica} counts since its last GC record
   * follow, as this runtime knows it: the checkpoint replica read, unless it has since replayed a
   * GC record (another compaction began there, whose checkpoint a reader of the tail never reads),
   * whose checkpoint's size this runtime learned ({@link #checkpointBytes}); else, still the one
   * replica read.
   */
  private synchronized long knownCheckpointBytes(Replica<S> replica) {
    long gcMs = replica.gcAfterCheckpointMs();
    return gcMs != 0L && gcMs == newestGcMs ? newestCheckpointBytes : replica.checkpointBytes();
  }

  /**
   * As {@link #knownCheckpointBytes}; but where replica replayed a GC record whose checkpoint's
   * size this runtime does not know, and the policy finds the log due by the size it does, asks
   * the log the newest checkpoint's ({@link SharedLog#newestCheckpointBytes}: a HEAD), once per
   * GC record. Before (Bug 193), a writer that followed the log by its tail compacted by the size
   * of the checkpoint it read when it started, a small one in a catalog that grew since: on the
   * Azure log, which compacts by a share of the checkpoint, up to max.append.size /
   * log.checkpoint.min.bytes (16) times as often as the policy says.
   */
  private long checkpointBytes(Replica<S> replica, CompactionPolicy policy) {
    long known = knownCheckpointBytes(replica);
    long gcMs = replica.gcAfterCheckpointMs();
    synchronized (this) {
      if (gcMs == 0L || gcMs == newestGcMs || !policy.due(sinceGc(replica, known))) {
        return known;
      }
    }
    OptionalLong said;
    try {
      said = log.newestCheckpointBytes();
    } catch (RuntimeException e) {
      LOG.log(System.Logger.Level.WARNING, "Cannot size the newest checkpoint of " + log, e);
      said = OptionalLong.empty();
    }
    long bytes = said.orElse(known);
    newestCheckpoint(gcMs, bytes);
    return bytes;
  }

  /** Records that a compaction put a checkpoint of {@code bytes} after its GC record at gcMs. */
  private synchronized void newestCheckpoint(long gcMs, long bytes) {
    if (gcMs != 0L) {
      newestGcMs = gcMs;
      newestCheckpointBytes = bytes;
    }
  }

  /**
   * {@code replica}, or, if this runtime's compaction after a commit replaced the version replica
   * is of, the replay of the version it left, which its writer knows as it wrote it ({@link
   * #compactAfter}): its checkpoint decoded, as a read of it decodes it, so the tables it holds
   * are its encodings, not the forms the writer's own state had made of them. The first commit or
   * read from the version replaced takes it; a later one reads the log, as any writer's. Before
   * (Bug 194), the writer's next commit appended at the version replaced, lost its race to its own
   * compaction, waited and read the log whole, and its next read read the log whole.
   */
  private Replica<S> afterOwnCompaction(Replica<S> replica) {
    LogView view;
    UUID logId;
    synchronized (this) {
      if (replica == null || replacement == null || replica.tail() != replacedTail) {
        return replica;
      }
      view = replacement;
      logId = replacementLogId;
      replacedTail = null;
      replacement = null;
      replacementLogId = null;
    }
    return replay(view, null, logId).replica();
  }

  /** {@code view}, a read after {@code prior}'s tail, replayed onto prior (as {@link #readAfter}). */
  private Replayed replayAfter(LogView view, Replica<S> prior, UUID watch, UUID logId) {
    Replayed folded = foldAfter(view, prior, watch, logId, 0);
    return folded != null ? folded : replay(viewed(log.read()), watch, logId, prior, 0);
  }

  /** {@code view}, reported to the thread's trace as it arrives ({@link CommitTrace}). */
  private static LogView viewed(LogView view) {
    CommitTrace.event(CommitTrace.Kind.VIEW, view.checkpoint().isPresent() ? 1 : 0,
        view.records().size());
    return view;
  }

  /**
   * {@code view}, a read after {@code prior}'s tail, replayed onto prior; or null if it is records
   * alone that a fold could not judge {@code watch}'s record in (prior's records may hold one, or
   * its ids and view cannot show whether they do): the caller reads the log whole, as its reads
   * must (a commit's, up to its floor). Records alone fold onto prior by position ({@link
   * #checkFollows}), so the replica keeps no view of them, and its intention ids are theirs,
   * placed after prior's. The first {@code clean} of prior's intention ids hold no record of
   * {@code watch} ({@link #holds}).
   */
  private Replayed foldAfter(
      LogView view, Replica<S> prior, UUID watch, UUID logId, long clean) {
    if (view.checkpoint().isPresent()) {
      return replay(view, watch, logId, prior, clean);
    }
    checkFollows(view, prior.tail());
    if (watch != null && (unknownRecords(prior) || holds(prior, watch, clean))) {
      return null;
    }
    Replay.Result<B> result =
        Replay.replayOnto(machine, machine.toBuilder(prior.state()), prior.committed().toBuilder(),
            prior.logId(), prior.intentionRecords(), prior.recordsSinceGc(), prior.bytesSinceGc(),
            view.records(), watch, null);
    CommitTrace.event(CommitTrace.Kind.REPLAYED, 1, view.records().size());
    return folded(view, prior, result, logId != null ? logId : prior.logId());
  }

  /**
   * The replay of {@code view}, records alone after {@code prior}'s tail, folded onto prior as
   * {@code result}: the replay of no view, its records following prior's checkpoint, and its
   * intention records prior's and theirs (if prior's are known).
   */
  private Replayed folded(LogView view, Replica<S> prior, Replay.Result<B> result, UUID logId) {
    IntentionIds held = prior.intentionIds();
    return new Replayed(null, view.tail(), prior.checkpointBytes(), prior.gcAfterCheckpointMs(),
        result, logId, held != null ? held.plus(result.ids()) : null,
        held != null ? held.size() : 0L);
  }

  /** Whether neither {@code prior}'s ids nor its view say which intention records it holds. */
  private static boolean unknownRecords(Replica<?> prior) {
    return prior.intentionIds() == null && prior.view() == null;
  }

  /** Whether {@code view} holds a record of {@code watch}. */
  private static boolean holds(LogView view, UUID watch) {
    for (byte[] record : view.records()) {
      LogEnvelope.Record decoded = LogEnvelope.decodeRecord(record);
      if (decoded.isIntention() && decoded.id().equals(watch)) {
        return true;
      }
    }
    return false;
  }

  /**
   * {@code later}, unless it lags behind {@code earlier} (a replica read or committed in before
   * it was read): then {@code earlier}. Only a log that cannot replace itself has reads that lag,
   * as the commit loop's floor assumes; on one that replaces itself, a tail that does not continue
   * an earlier one is a replace since, which is newer.
   */
  public Replica<S> newer(Replica<S> earlier, Replica<S> later) {
    if (earlier == null || log.capabilities().fusedReplace()
        || later.tail().continues(earlier.tail())) {
      return later;
    }
    return earlier;
  }

  /**
   * {@code prior} brought up to date: the records appended since folded onto it, if the log reads
   * them apart ({@link SharedLog#readAfter}); else, or if it trimmed them, a fresh read. Either
   * way the same replica, since replay is deterministic and every checkpoint is the replay of the
   * log through it (I11). Never one behind {@code prior}, which a fresh read on a log whose reads
   * lag could be.
   */
  public Replica<S> refresh(Replica<S> prior) {
    prior = afterOwnCompaction(prior);
    LogView view;
    try {
      view = log.readAfter(prior.tail(), catchUp(prior));
    } catch (TrimmedException e) {
      return read(prior);
    }
    if (view.checkpoint().isPresent()) {
      return newer(prior, replay(view, null, prior.logId(), prior, 0).replica());
    }
    // Records alone: fold them only onto the tail they follow
    checkFollows(view, prior.tail());
    Replay.Result<B> result =
        Replay.replayOnto(machine, machine.toBuilder(prior.state()), prior.committed().toBuilder(),
            prior.logId(), prior.intentionRecords(), prior.recordsSinceGc(), prior.bytesSinceGc(),
            view.records(), null, null);
    // The view holds only the records after prior's, so the replica is the replay of no view;
    // they follow prior's checkpoint
    return folded(view, prior, result, prior.logId()).replica();
  }

  /**
   * Compacts a log that keeps its checkpoints apart from its records ({@link
   * Capabilities#separateCheckpoints}): appends a GC record at the clock less the retention (none
   * when GC is off), reads through it; pages the oldest blocks of the committed set there, as the
   * policy says, by putting each page and appending its PageOut, and reads through the last; stores
   * the replay there as a checkpoint, and trims the records it holds. Then it deletes the pages a
   * GC record dropped, and sweeps the orphans. Any compactor may run it at any time, and each step
   * is safe to repeat or to abandon: a GC record that lands twice drops nothing new, a PageOut that
   * lands twice (or after its block changed) changes nothing, a checkpoint is the replay of the log
   * through its position whoever writes it (I11), and the trim follows a durable checkpoint (P5).
   * Returns the replica it checkpointed. With no replica to start from, it reads the log whole
   * through its GC record, and replays the checkpoint and every record after it: a background
   * compactor's.
   */
  public Replica<S> compact() {
    return compact(null);
  }

  /**
   * As {@link #compact()}, from {@code from}, a replica of this log (the one a commit landed in,
   * {@link #compactApart}): it reads through its GC record what follows from's tail (by position,
   * or a whole view that continues from's), and folds only those records onto it, decoding no
   * checkpoint (LOG.md "Compaction"). A log that trimmed them is read whole.
   */
  private Replica<S> compact(Replica<S> from) {
    if (!log.capabilities().separateCheckpoints()) {
      throw new UnsupportedOperationException(
          "A log that replaces itself compacts as it commits: " + log);
    }
    long now = config.clockMs().getAsLong();
    long watermark = watermark(now, Long.MAX_VALUE);
    boolean after = from != null && from.tail().exists();
    LogView view;
    if (watermark > 0L) {
      view = appendThrough(LogEnvelope.encodeAdvanceHorizon(watermark),
          after ? from.tail() : null);
    } else if (after) {
      try {
        view = log.readAfter(from.tail());
      } catch (TrimmedException e) {
        view = log.read();
        after = false;
      }
    } else {
      view = log.read();
    }
    // The pages the GC records this compactor folds drop, its own among them: whether the
    // checkpoint names them or a PageOut after it does, they leave the set there for good
    Set<PageRef> dropped = new LinkedHashSet<>();
    Replayed replayed = after ? foldAfter(view, from, null, from.logId(), 0) : replay(view, null);
    dropped.addAll(replayed.result.committed().droppedPages());
    Replica<S> through = replayed.replica();
    List<CommittedSet.Seal> seals =
        page(through.committed(), pageCeiling(now, Long.MAX_VALUE), through.logId());
    if (!seals.isEmpty()) {
      for (CommittedSet.Seal seal : seals.subList(0, seals.size() - 1)) {
        byte[] pageOut = LogEnvelope.encodePageOut(seal.record());
        sendThrottled(() -> log.append(pageOut, null));
      }
      // folded onto the replica the GC record left: by position, the records after its tail
      view = appendThrough(
          LogEnvelope.encodePageOut(seals.get(seals.size() - 1).record()), through.tail());
      replayed = foldAfter(view, through, null, null, 0);
      dropped.addAll(replayed.result.committed().droppedPages());
      through = replayed.replica();
    }
    byte[] checkpoint = checkpoint(through, view.tail());
    log.putCheckpoint(view.tail(), checkpoint);
    newestCheckpoint(through.gcAfterCheckpointMs(), checkpoint.length);
    log.trim(view.tail());
    tidyPages(new ArrayList<>(dropped), !seals.isEmpty(), through.committed());
    deleteDroppedStatePages(through.state());
    return through;
  }

  /**
   * The GC watermark a compaction writes at {@code now}: the clock less the retention, at most
   * {@code ceiling}; 0 (no GC record) when the retention reaches back past the epoch ({@code
   * Long.MAX_VALUE} disables GC).
   */
  private long watermark(long now, long ceiling) {
    long retention = config.committedRetentionMs();
    long watermark = retention >= now ? 0L : now - retention;
    return Math.max(0L, Math.min(watermark, ceiling));
  }

  /**
   * The newest top a compaction at {@code now} may seal: the clock less the admission window, at
   * most {@code ceiling}; -1 (nothing) when the window reaches back past the epoch.
   */
  private long pageCeiling(long now, long ceiling) {
    long window = config.admissionWindowMs();
    return Math.min(window >= now ? -1L : now - window, ceiling);
  }

  // ============================================================
  // Pages
  // ============================================================

  /**
   * The pages a compaction seals of {@code set}, its view of the committed set after its own GC
   * (so that it pages no id about to be dropped), each put before it is returned: while the inline
   * blocks are larger than the threshold, the oldest block if its top is at or below {@code
   * ceilingMs} and it is not the newest. Each is computed on the set after the ones before it.
   * Stops at a put that fails: its PageOut is not sent, nor any after it. None if the log stores no
   * pages.
   */
  private List<CommittedSet.Seal> page(CommittedSet set, long ceilingMs, UUID logId) {
    PageStore store = log.pages();
    if (store == null || ceilingMs < 0L) {
      return List.of();
    }
    List<CommittedSet.Seal> seals = new ArrayList<>();
    while (set.inlineBytes() > config.pageThresholdBytes()) {
      CommittedSet.Seal seal = set.sealable(ceilingMs);
      if (seal == null) {
        break;
      }
      if (!pagesPut.contains(seal.name())) {
        try {
          store.put(seal.name(), seal.page(logId));
        } catch (RuntimeException e) {
          LOG.log(System.Logger.Level.WARNING,
              "Putting page " + seal.name() + " of " + log + " failed; not paging it", e);
          break;
        }
        pagesPut.add(seal.name());
      }
      seals.add(seal);
      set = set.pagedOut(seal.record());
    }
    return seals;
  }

  /** The pages {@code before} names (oldest first) that {@code after}, a later set, does not. */
  private static List<PageRef> dropped(List<PageRef> before, CommittedSet after) {
    if (before.isEmpty()) {
      return List.of();
    }
    Set<PageRef> kept = new HashSet<>(after.pages());
    List<PageRef> dropped = new ArrayList<>();
    for (PageRef page : before) {
      if (!kept.contains(page)) {
        dropped.add(page);
      }
    }
    return dropped;
  }

  /**
   * After a write landed: deletes {@code dropped}, pages a GC record that landed dropped, and, if
   * the write dropped or sealed any page, sweeps the orphans against {@code landed}, the set it
   * landed in. Best effort: a page left behind costs storage, and a later sweep finds it.
   */
  private void tidyPages(List<PageRef> dropped, boolean sealed, CommittedSet landed) {
    PageStore store = log.pages();
    if (store == null || (dropped.isEmpty() && !sealed)) {
      return;
    }
    try {
      for (PageRef page : dropped) {
        store.delete(page.name());
      }
      sweep(store, landed);
    } catch (RuntimeException e) {
      LOG.log(System.Logger.Level.WARNING, "Deleting dropped or orphaned pages of " + log
          + " failed", e);
    }
  }

  /**
   * Deletes every page {@code set} does not reference whose node ends at or below its floor
   * ({@link #orphans}). A store that cannot list its pages is not swept.
   */
  private static void sweep(PageStore store, CommittedSet set) {
    List<String> names;
    try {
      names = store.list();
    } catch (UnsupportedOperationException e) {
      return;
    }
    for (String name : orphans(names, set)) {
      store.delete(name);
    }
  }

  /**
   * Of {@code names}, the committed set's pages that {@code set} does not reference and whose node
   * ends at or below its floor (docs/COMMITTED_PAGING.md "Orphans"). Such a page can never become
   * referenced, since a PageOut names the oldest block above the floor and the floor only rises; a
   * page whose PageOut may still land is above it.
   */
  private static List<String> orphans(List<String> names, CommittedSet set) {
    Set<String> referenced = new HashSet<>();
    for (PageRef page : set.pages()) {
      referenced.add(page.name());
    }
    List<String> orphans = new ArrayList<>();
    for (String name : names) {
      long top = CommittedSetCodec.pageTop(name);
      if (top >= 0L && top <= set.floor() && !referenced.contains(name)) {
        orphans.add(name);
      }
    }
    return orphans;
  }

  /** A page a reference names that the page store does not hold: GC dropped it since. */
  private static final class MissingPage extends RuntimeException {
    MissingPage(PageRef page) {
      super("Page " + page.name() + " does not exist", null, false, false);
    }
  }

  /**
   * Whether the page {@code ref} names holds {@code id}. Reads the page through the log's page
   * store, once (pages never change), and checks it is the one the reference names: the log's, its
   * node, its digest; a page that is not fails the lookup.
   *
   * @throws MissingPage if the store holds no such page: GC dropped it, and its compactor deleted
   *     it, since the replica that names it was read
   * @throws RuntimeException if the page could not be read: never read as "absent"
   */
  private boolean pageHolds(PageRef ref, UUID logId, UUID id) {
    byte[] packed = pageCache.get(ref.name());
    if (packed == null) {
      PageStore store = log.pages();
      if (store == null) {
        throw new IllegalStateException(
            log + " names page " + ref.name() + " but stores no pages");
      }
      Optional<byte[]> body = store.get(ref.name());
      if (body.isEmpty()) {
        throw new MissingPage(ref);
      }
      LogEnvelope.Page page = LogEnvelope.decodePage(body.get());
      if (logId != null && !logId.equals(page.logId())) {
        throw new IllegalStateException(
            "Page " + ref.name() + " belongs to log " + page.logId() + ", not " + logId);
      }
      if (page.level() != ref.level() || page.index() != ref.index()
          || !ref.hasDigest(page.digest())) {
        throw new IllegalStateException(
            "Page " + ref.name() + " does not hold the block its reference names");
      }
      packed = page.packedEntries();
      pageCache.put(ref.name(), packed);
    }
    return CommittedSetCodec.holds(ref.level(), ref.index(), packed, id);
  }

  /**
   * Whether the record of {@code id} applied, in the log as {@code replica} holds it (docs/LOG.md,
   * the tri-state lookup): from the inline set above the floor; from the page that holds it in
   * (H, F], read through the log's page store (a page GC has dropped since the replica was read
   * sends the lookup to a fresh read, as at most {@link #MAX_PAGE_REREADS} times); false where no
   * page can hold it.
   *
   * @throws DedupHorizonExceededException if the id is at or below the horizon
   * @throws RuntimeException if a page could not be read, or a read failed
   */
  public boolean committed(Replica<S> replica, UUID id) {
    for (int rereads = 0; ; rereads++) {
      try {
        return replica.committed().contains(id);
      } catch (PagedOutException e) {
        try {
          return pageHolds(e.page(), replica.logId(), id);
        } catch (MissingPage missing) {
          if (rereads >= MAX_PAGE_REREADS) {
            throw new IllegalStateException(
                "Page " + e.page().name() + " of " + log + " is gone on every read", missing);
          }
          replica = read(replica);
        }
      }
    }
  }

  /**
   * Deletes the orphaned pages of the log as {@code replica} holds it, from one listing of the
   * log's page store: each page of the committed set that its committed set does not reference and
   * whose node ends at or below its floor (docs/COMMITTED_PAGING.md "Orphans"), and each of the
   * machine's pages that is garbage under its state ({@link StateMachine#garbagePages}). Returns
   * the names of the pages it deleted. Safe from any replica, however stale: a PageOut that lands
   * later seals a block above the floor where it lands, so its page ends above the floor of every
   * replica before it, and a machine's page is garbage only if it is under every state after the
   * replica's too. The runtime sweeps the committed set's orphans after each write that sealed or
   * dropped a page; this is for a maintenance job, or a test. Does nothing if the log stores no
   * pages, or its store cannot list them.
   *
   * @throws RuntimeException if listing or deleting a page failed: the pages deleted before it
   *     stay deleted, and a later sweep finds the rest
   */
  public List<String> sweep(Replica<S> replica) {
    PageStore store = log.pages();
    if (store == null) {
      return List.of();
    }
    List<String> names;
    try {
      names = store.list();
    } catch (UnsupportedOperationException e) {
      return List.of();
    }
    Set<String> garbage = new LinkedHashSet<>(orphans(names, replica.committed()));
    garbage.addAll(new java.util.TreeSet<>(machine.garbagePages(replica.state(), names)));
    List<String> deleted = new ArrayList<>();
    for (String name : garbage) {
      store.delete(name);
      deleted.add(name);
    }
    return deleted;
  }

  /**
   * After a checkpoint of {@code state} landed: deletes the pages its records dropped
   * ({@link StateMachine#droppedPages}), garbage under it and every checkpoint after. Best effort:
   * a page left behind costs storage, and a sweep finds it.
   */
  private void deleteDroppedStatePages(S state) {
    java.util.Collection<String> dropped = machine.droppedPages(state);
    PageStore store = log.pages();
    if (dropped.isEmpty() || store == null) {
      return;
    }
    try {
      for (String name : dropped) {
        store.delete(name);
      }
      machine.pagesDeleted(state, dropped);
    } catch (RuntimeException e) {
      LOG.log(System.Logger.Level.WARNING, "Deleting dropped pages of " + log + " failed", e);
    }
  }

  /**
   * The checkpoint of {@code replica}: exactly its log id, committed set and state. The pages the
   * state names that its records made are put first ({@link StateMachine#pages}): a checkpoint is
   * never written before a page it names. A put that fails fails the checkpoint, before anything
   * is sent.
   */
  private byte[] checkpoint(Replica<S> replica) {
    putStatePages(replica.state());
    byte[] state = machine.encodeCheckpoint(replica.state());
    machine.checkpointed(replica.state());
    return LogEnvelope.encodeCheckpoint(replica.logId(), replica.committed().bytes(), state);
  }

  /**
   * A checkpoint of {@code replica} to store apart from the records, naming the position it covers,
   * {@code through}'s: a read checks that the records after it start there (S4).
   */
  private byte[] checkpoint(Replica<S> replica, LogTail through) {
    putStatePages(replica.state());
    byte[] state = machine.encodeCheckpoint(replica.state());
    machine.checkpointed(replica.state());
    return LogEnvelope.encodeCheckpoint(
        replica.logId(), replica.committed().bytes(), state, through.position());
  }

  /**
   * Fails unless {@code view}'s records start where its checkpoint ends: on a log that stores its
   * checkpoints apart from its records, the position the checkpoint covers, if it names one, is
   * the one the provider says the records follow (P1, S4). A log that writes a checkpoint with its
   * records in one write checks the joint itself (one object: the trailers), whatever position a
   * checkpoint copied from another log names.
   */
  private void checkJoint(LogView view) {
    if (!log.capabilities().separateCheckpoints()) {
      return;
    }
    byte[] checkpoint = view.checkpoint().orElse(null);
    byte[] through = checkpoint == null ? null : LogEnvelope.checkpointThrough(checkpoint);
    if (through == null) {
      return;
    }
    byte[] start = view.start();
    if (start == null) {
      throw new LogGapException("A view of a checkpoint that covers a position says nothing of"
          + " where its records start");
    }
    if (!Arrays.equals(through, start)) {
      throw new LogGapException("A checkpoint covers " + hex(through) + ", and the records after"
          + " it follow " + hex(start));
    }
  }

  /** Fails unless the records of {@code view}, a view of records alone, follow {@code after}. */
  private static void checkFollows(LogView view, LogTail after) {
    byte[] expected = after.position();
    byte[] start = view.start();
    if (expected == null || start == null || !Arrays.equals(expected, start)) {
      throw new LogGapException("Records read after " + after + " follow "
          + (start == null ? "an unknown position" : hex(start)) + ", not "
          + (expected == null ? "an unknown position" : hex(expected)));
    }
  }

  private static String hex(byte[] bytes) {
    StringBuilder s = new StringBuilder(bytes.length * 2);
    for (byte b : bytes) {
      s.append(String.format("%02x", b));
    }
    return s.toString();
  }

  private void putStatePages(S state) {
    Map<String, byte[]> pages = machine.pages(state);
    if (pages.isEmpty()) {
      return;
    }
    PageStore store = log.pages();
    if (store == null) {
      throw new IllegalStateException(
          log + " stores no pages, but its state names " + pages.keySet());
    }
    // The machine offers a page until it is stored, so each is put once
    for (Map.Entry<String, byte[]> page : pages.entrySet()) {
      store.put(page.getKey(), page.getValue());
    }
    machine.pagesPut(state, pages.keySet());
  }

  /** Sends a write again while the log throttles it, with the commit loop's backoff. */
  /**
   * Appends a record of the committed set's (a GC record, a PageOut), blind, and reads through it.
   * A send the read-through finds void (it landed past its segment's end: docs/LOG_SEGMENTS.md D4)
   * is not in the log, and is sent again; either lands at most once in effect, as a GC record or
   * a PageOut applied twice changes nothing.
   */
  private LogView appendThrough(byte[] record) {
    return appendThrough(record, null);
  }

  /**
   * As {@link #appendThrough(byte[])}, read through for a reader at {@code since} (if not null):
   * on a log that reads by position, the records after it through the record ({@link
   * SharedLog#readThrough(Receipt, LogTail, java.time.Duration)}).
   */
  private LogView appendThrough(byte[] record, LogTail since) {
    for (int attempt = 1; ; attempt++) {
      Receipt receipt = sendThrottled(() -> log.append(record, null));
      try {
        return since != null && !keepsViews()
            ? log.readThrough(receipt, since, config.visibilityWait())
            : log.readThrough(receipt, config.visibilityWait());
      } catch (LogVoidException e) {
        if (attempt >= MAX_VOID_SENDS) {
          throw e;
        }
      }
    }
  }

  /** How many times a compaction sends a GC record or PageOut that lands void. */
  static final int MAX_VOID_SENDS = 16;

  private Receipt sendThrottled(Supplier<Receipt> send) {
    long backoffMs = config.throttleMinWaitMs();
    for (int attempt = 1; ; attempt++) {
      try {
        return send.get();
      } catch (LogThrottledException e) {
        if (attempt >= config.maxThrottleAttempts()) {
          throw e;
        }
        sleep(backoffMs + ThreadLocalRandom.current().nextLong(backoffMs / 2 + 1), e);
        backoffMs = Math.min(backoffMs * 2, Math.max(5_000L, config.throttleMinWaitMs()));
      }
    }
  }

  /** Sleeps; an interrupt stops the caller, with {@code cause} (its outcome unknown) thrown. */
  /**
   * The bound, in nanoseconds, of the wait after a commit's {@code lostRaces}-th lost race or
   * ambiguous write (0: no wait). By latency ({@link RuntimeConfig#raceByLatency}): {@link
   * RuntimeConfig#RACE_FIRST_WRITES} times {@code latencyNanos}, the writes' observed latency,
   * doubled for each race the commit lost before, up to {@link RuntimeConfig#RACE_MAX_WRITES} times
   * it. Otherwise, and by latency before the runtime has timed a write ({@code latencyNanos} 0),
   * {@code raceMinWaitMs}, doubled likewise, up to the larger of 1 s and it. {@code raceMinWaitMs} 0
   * waits for neither.
   */
  static long raceBoundNanos(RuntimeConfig config, long latencyNanos, int lostRaces) {
    long base = config.raceMinWaitMs();
    if (base <= 0L) {
      return 0L;
    }
    if (config.raceByLatency() && latencyNanos > 0L) {
      long cap = RuntimeConfig.RACE_MAX_WRITES * latencyNanos;
      long bound = RuntimeConfig.RACE_FIRST_WRITES * latencyNanos;
      for (int lost = 1; lost < lostRaces && bound < cap; lost++) {
        bound <<= 1;
      }
      return Math.min(bound, cap);
    }
    long boundMs = Math.min(base << Math.min(lostRaces - 1, 20), Math.max(1_000L, base));
    return TimeUnit.MILLISECONDS.toNanos(boundMs);
  }

  /**
   * Waits as a commit waits after its {@code lostRaces}-th lost race: a time drawn uniformly below
   * {@link #raceBoundNanos} (full jitter), from the writes' observed latency. For a caller that
   * stages an operation again on a fresh read once a commit of it was rejected, so that the
   * writers who lost to one winner spread out instead of racing again at once. Returns false if
   * the thread was interrupted while it waited, with its interrupt kept and the wait cut short.
   */
  public boolean waitAfterLostRace(int lostRaces) {
    long bound = raceBoundNanos(config, writeLatencyNanos.get(), lostRaces);
    if (bound <= 0L) {
      return true;
    }
    try {
      TimeUnit.NANOSECONDS.sleep(ThreadLocalRandom.current().nextLong(bound + 1));
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /** The latency of the commit loop's writes as this runtime has seen them (0: none yet). */
  long writeLatencyNanos() {
    return writeLatencyNanos.get();
  }

  /** Adds a send's latency, from its request to its answer, to the moving average. */
  private void observeWrite(long nanos) {
    observe(writeLatencyNanos, nanos);
  }

  /**
   * The latency of this runtime's reads of the log as it has seen them ({@link #read()}, {@link
   * #read(Replica)}: the request and the replay), a moving average of weight 1/8 as the writes'
   * is; 0 before the first. What another read of the log costs a reader holding a replica, and
   * about how much fresher it would make it.
   */
  public long readLatencyNanos() {
    return readLatencyNanos.get();
  }

  /**
   * Whether this log's appends are blind: it appends ({@link Capabilities#append}), and an append
   * names no tail it expects ({@link Capabilities#conditionalAppend}), so a commit's record lands
   * whatever landed since the read it was staged on, and replay judges it there. A log whose
   * writes are conditioned on its tail (one object's appends at an offset, its replaces) refuses
   * a write once any record has landed since that read. As the log says now.
   */
  public boolean appendsBlind() {
    Capabilities caps = log.capabilities();
    return caps.append() && !caps.conditionalAppend();
  }

  /** Adds a read's latency, from its request to its replica, to the moving average. */
  private void observeRead(long nanos) {
    observe(readLatencyNanos, nanos);
  }

  private static void observe(AtomicLong average, long nanos) {
    long sample = Math.max(1L, nanos);
    average.accumulateAndGet(sample, (avg, s) -> avg == 0L ? s : avg + (s - avg) / 8);
  }

  private static void sleep(long ms, RuntimeException cause) {
    sleepNanos(TimeUnit.MILLISECONDS.toNanos(ms), cause);
  }

  private static void sleepNanos(long nanos, Throwable cause) {
    if (nanos <= 0L) {
      return;
    }
    try {
      TimeUnit.NANOSECONDS.sleep(nanos);
    } catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
      cause.addSuppressed(ie);
      throw new CommitOutcomeUnknownException(cause);
    }
  }

  /**
   * A replica of the log before it exists: the empty state, with a new log id, at the tail of the
   * log not yet created. A commit on it creates the log, and is rejected ({@link
   * CommitRejectedException.Reason#CREATE_LOST}) if another writer created it first.
   *
   * @throws IllegalStateException if the log exists
   */
  public Replica<S> empty() {
    LogTail tail = log.probe();
    if (tail.exists()) {
      throw new IllegalStateException("The log exists");
    }
    return before(tail);
  }

  /**
   * Creates the log, with a record of {@code initial}, unless it exists. Writers may bootstrap the
   * same log at once: one creates it, and the others find it created. A create that fails or
   * whose outcome is unknown is no failure if the log exists afterwards: another writer created
   * it, or this create landed.
   */
  public void bootstrap(I initial) {
    LogTail tail = log.probe();
    if (tail.exists()) {
      return;
    }
    try {
      commit(before(tail), initial);
    } catch (CommitRejectedException | CommitOutcomeUnknownException e) {
      if (!log.probe().exists()) {
        throw e;
      }
    }
  }

  private Replica<S> before(LogTail absent) {
    return new Replica<>(machine.empty().build(), CommittedSet.EMPTY, absent, 0, UuidV7.newUuidV7());
  }

  /**
   * The largest record a commit to this log may send, or 0 if a record of any size may: a log that
   * cannot replace itself rejects a commit whose record is larger than one append stores ({@link
   * Capabilities#maxRecordBytes}) before sending it ({@link CommitRejectedException.Reason#TOO_LARGE});
   * one that can writes it in a replace. As the log says now: a commit reads its capabilities when
   * it starts.
   */
  public long maxRecordBytes() {
    Capabilities caps = log.capabilities();
    return caps.fusedReplace() ? 0 : caps.maxRecordBytes();
  }

  /**
   * The length of the record a commit of {@code intention} sends, which is what the commit loop
   * compares with {@link #maxRecordBytes}: a commit of it is rejected {@code TOO_LARGE} exactly
   * when this is larger, on a log that bounds its records.
   */
  public long recordBytes(I intention) {
    return LogEnvelope.recordBytes(machine.encodeIntention(intention).length);
  }

  /**
   * Commits {@code intention}, built from {@code base}, and returns the replica of the log its
   * record landed in. Then, as the policy says of that replica, its writer may compact the log
   * ({@link #compact} on a log that keeps its checkpoints apart, {@code compactAfter} on one that
   * replaces itself); the commit stands whatever becomes of that.
   *
   * @throws CommitRejectedException if it did not take effect, and never will
   * @throws CommitOutcomeUnknownException if it may or may not have
   */
  public Replica<S> commit(Replica<S> base, I intention) {
    Replica<S> landed = new Commit(base, intention).run();
    Capabilities caps = log.capabilities();
    if (caps.separateCheckpoints() && !caps.fusedReplace()) {
      compactApart(landed);
    } else if (caps.fusedReplace() && caps.append() && config.compactAfterCommit()) {
      compactAfter(landed);
    }
    return landed;
  }

  /**
   * Compacts a log that keeps its checkpoints apart after a commit landed in it, as {@code
   * landed}: if the policy says the log is due, by the records since its checkpoint or since the
   * last GC record after it ({@link Replica#recordsSinceGc}, {@link Replica#bytesSinceGc}), and
   * the progress past the limits has reached the point this writer drew ({@link #drawn}). Every
   * compaction begins with a GC record that every writer replays, so a writer that sees another's
   * compaction begin counts again from there; and writers draw their points apart, so that the
   * first to reach its point compacts and the rest see its GC record before they reach theirs.
   * Before (2026-11-10), every writer whose commit landed past the limits compacted: a writer
   * reading only what follows its own tail never saw another's checkpoint, and on the Azure log
   * all 16 writers of a scratch run compacted at each threshold. The commit stands whatever
   * becomes of the compaction.
   */
  private void compactApart(Replica<S> landed) {
    CompactionPolicy policy = config.compaction();
    CompactionPolicy.Input input = sinceGc(landed, checkpointBytes(landed, policy));
    double progress = policy.progress(input);
    if (!policy.due(input) || !drawn(progress, policy)) {
      return;
    }
    CommitTrace.event(CommitTrace.Kind.COMPACT, landed.recordsSinceGc(), input.logBytes());
    long begun = compactionBegun();
    boolean compacted = false;
    try {
      compact(landed);
      compacted = true;
    } catch (RuntimeException e) {
      LOG.log(System.Logger.Level.WARNING, "Compaction after a commit failed: " + log, e);
    } finally {
      tried(progress, compacted, policy);
      compactionEnded(compacted, begun);
    }
  }

  /** Tells the observers a compaction after a commit begins; returns when, in nanoseconds. */
  private long compactionBegun() {
    for (CompactionObserver observer : compactionObservers) {
      try {
        observer.begun();
      } catch (RuntimeException e) {
        LOG.log(System.Logger.Level.WARNING, "A compaction observer failed", e);
      }
    }
    return System.nanoTime();
  }

  /** Traces the end of a compaction after a commit that began at {@code begun}, and tells it. */
  private void compactionEnded(boolean landed, long begun) {
    long nanos = System.nanoTime() - begun;
    CommitTrace.event(CommitTrace.Kind.COMPACTED, landed ? 1 : 0,
        TimeUnit.NANOSECONDS.toMicros(nanos));
    for (CompactionObserver observer : compactionObservers) {
      try {
        observer.ended(landed, nanos);
      } catch (RuntimeException e) {
        LOG.log(System.Logger.Level.WARNING, "A compaction observer failed", e);
      }
    }
  }

  /**
   * Compacts a log that replaces itself (one object) after a commit landed in it, as {@code
   * landed}: if the policy says the log is due, and its progress past the limits has reached the
   * point this writer drew ({@link #drawn}), replaces the version the commit landed in with a
   * checkpoint of it, a GC record at the clock less the retention and the PageOuts the policy calls
   * for, and no record. Conditioned on that version, the replace lands only if no write landed
   * since, and then holds the state the log held (I11). One that loses its race to appends may be
   * sent again ({@link CompactionPolicy#resend}, at most {@link #MAX_COMPACTION_RESENDS} times):
   * conditioned on the log as a tail read finds it, with the records that beat it copied in front
   * of its GC record and PageOuts, so that they replay on its checkpoint as they did on the version
   * it checkpointed (a PageOut whose block they changed is refused, and its page swept later). One
   * that loses to a replace, fails or stays throttled is dropped, with what it wrote if it landed
   * after all, since a replace that lands late lands on the version it was conditioned on.
   * Whatever becomes of it, the commit stands. After it lands, it deletes the pages its GC record
   * dropped and sweeps. Docs: LOG.md "Compaction".
   */
  private void compactAfter(Replica<S> landed) {
    CompactionPolicy policy = config.compaction();
    CompactionPolicy.Input input;
    try {
      input = new CompactionPolicy.Input(landed.intentionRecords(), landed.checkpointBytes(),
          landed.tail().bytes(), 0);
    } catch (RuntimeException e) {
      return; // the log's size is unknown: the next commit decides
    }
    double progress = policy.progress(input);
    if (!policy.due(input) || replacesEveryCommit(policy, landed) || !drawn(progress, policy)) {
      return;
    }
    CommitTrace.event(CommitTrace.Kind.COMPACT, landed.intentionRecords(), input.logBytes());
    long begun = compactionBegun();
    boolean lands = false;
    try {
      long since = System.nanoTime();
      Prepared replace = prepare(landed, null, Long.MAX_VALUE);
      CommitTrace.event(CommitTrace.Kind.PREPARED, replace.checkpoint.length, 0);
      // The version the replace is conditioned on, and the records after `landed` it copies
      Replica<S> on = landed;
      List<byte[]> copied = new ArrayList<>();
      for (int resends = 0; ; resends++) {
        Replica<S> target = on;
        List<byte[]> records = copied.isEmpty() ? replace.records : concat(copied, replace.records);
        CommitTrace.event(CommitTrace.Kind.SEND, 2, resends);
        long sent = System.nanoTime();
        Receipt receipt;
        try {
          receipt = sendThrottled(() -> log.replace(target.tail(), replace.checkpoint, records));
        } catch (LogConflictException e) {
          CommitTrace.event(CommitTrace.Kind.LOST, 0, 0);
          if (resends >= MAX_COMPACTION_RESENDS) {
            return;
          }
          long lost = System.nanoTime();
          Grown<S> grown = grown(target);
          if (grown == null || !policy.resend(grown.records.size(), lost - since,
              (lost - sent) + (System.nanoTime() - lost))) {
            return;
          }
          // Only appends beat it: the records after the version it lost on, as they were written
          copied.addAll(grown.records);
          on = grown.replica;
          since = lost;
          continue;
        }
        CommitTrace.event(CommitTrace.Kind.LANDED);
        lands = true;
        // The set the replace landed in: the GC record and PageOuts it wrote, after the records
        // it copied
        Replay.Result<B> after = Replay.replayOnto(machine, machine.toBuilder(target.state()),
            target.committed().toBuilder(), target.logId(), 0, replace.records, null);
        if (copied.isEmpty()) {
          replaced(landed, receipt);
        }
        tidyPages(replace.dropped, replace.sealed, after.committed().build());
        @SuppressWarnings("unchecked")
        S checkpointed = (S) replace.state;
        deleteDroppedStatePages(checkpointed);
        return;
      }
    } catch (CommitOutcomeUnknownException e) {
      // interrupted in a backoff: the commit stands, and the interrupt is kept
      CommitTrace.event(CommitTrace.Kind.AMBIGUOUS);
    } catch (RuntimeException e) {
      CommitTrace.event(CommitTrace.Kind.AMBIGUOUS);
      LOG.log(System.Logger.Level.WARNING, "Compaction after a commit failed: " + log, e);
    } finally {
      tried(progress, lands, policy);
      compactionEnded(lands, begun);
    }
  }

  /**
   * Keeps the view of the version a compaction after a commit wrote in place of {@code landed}'s,
   * with no record copied (landed's checkpoint, its GC record and PageOuts): the one a read through
   * the replace returns, which the log keeps as it was written (one object: no request). A read
   * through it that fails leaves the next commit to find the version, as any writer's.
   */
  private void replaced(Replica<S> landed, Receipt receipt) {
    LogView view;
    try {
      view = log.readThrough(receipt, java.time.Duration.ZERO);
    } catch (RuntimeException e) {
      return;
    }
    synchronized (this) {
      replacedTail = landed.tail();
      replacement = view;
      replacementLogId = landed.logId();
    }
  }

  /** A tail read after a compaction lost to appends: the records, folded onto its version. */
  private static final class Grown<T> {
    final Replica<T> replica;
    final List<byte[]> records;

    Grown(Replica<T> replica, List<byte[]> records) {
      this.replica = replica;
      this.records = records;
    }
  }

  /**
   * The log after a compaction conditioned on {@code lost} lost its race, if appends alone beat
   * it: the records a tail read finds after lost's tail (or a whole read, past lost's view, if it
   * continues that view byte for byte), folded onto it. Null if the log was replaced since
   * (another writer compacted, or a commit replaced it), or trimmed.
   */
  private Grown<S> grown(Replica<S> lost) {
    CommitTrace.event(CommitTrace.Kind.READ, 1, 0);
    LogView view;
    try {
      view = viewed(log.readAfter(lost.tail()));
    } catch (TrimmedException e) {
      return null;
    }
    List<byte[]> records;
    Replica<S> replica;
    if (view.checkpoint().isPresent()) {
      int from = continued(lost, view, null, 0);
      if (from < 0) {
        return null;
      }
      records = view.records().subList(from, view.records().size());
      replica = replay(view, null, lost.logId(), lost, 0).replica();
    } else {
      records = view.records();
      replica = foldAfter(view, lost, null, lost.logId(), 0).replica();
    }
    CommitTrace.event(CommitTrace.Kind.BUILT);
    return records.isEmpty() ? null : new Grown<>(replica, List.copyOf(records));
  }

  private static <T> List<T> concat(List<T> first, List<T> second) {
    List<T> both = new ArrayList<>(first.size() + second.size());
    both.addAll(first);
    both.addAll(second);
    return both;
  }

  /**
   * Whether {@code policy} has every commit to the log at {@code replica} replace it: it is due on
   * the log with no records after its checkpoint and one more of a byte (CAS only, or a size limit
   * of 0). Such a commit wrote a checkpoint, and needs no compaction after it.
   */
  private static boolean replacesEveryCommit(CompactionPolicy policy, Replica<?> replica) {
    return policy.due(new CompactionPolicy.Input(
        0, replica.checkpointBytes(), replica.checkpointBytes(), 1));
  }

  /**
   * Whether this runtime's writer compacts a log at {@code progress} toward compaction (1 or more:
   * due): once it reaches a point this writer drew, in [1, 2) after the log was last compacted
   * (a progress below the last one seen says it was), and after each compaction it tried, as
   * {@link #tried} moved it. Writers draw apart, so that past the limits they seldom compact at
   * once.
   */
  private synchronized boolean drawn(double progress, CompactionPolicy policy) {
    if (Double.isNaN(compactAt) || progress < progressSeen) {
      compactAt = 1.0 + policy.draw();
      compactionsLost = 0;
    }
    progressSeen = progress;
    return progress >= compactAt;
  }

  /**
   * After this runtime's writer tried a compaction at {@code progress}: its next point is the
   * progress then plus a draw in [0, 1), doubled for each compaction in a row that did not land
   * (up to 2^10). A compaction lands only if no append lands while it is encoded and sent, or
   * while it is read and sent again ({@link CompactionPolicy#resend}); one that did not land says
   * the log is busier than that, and its writer waits for the log to grow by twice as much before
   * it tries again, so that writers past the limits of a log they keep busy try ever more seldom
   * (and a store's cap on writes to one object makes the commit that meets it replace the log with
   * its record).
   */
  private synchronized void tried(double progress, boolean landed, CompactionPolicy policy) {
    compactionsLost = landed ? 0 : compactionsLost + 1;
    compactAt = progress + policy.draw() * (1 << Math.min(compactionsLost, 10));
  }

  private static final System.Logger LOG = System.getLogger(LogRuntime.class.getName());

  // ============================================================
  // Replay
  // ============================================================

  /**
   * Whether replicas keep the whole view they were replayed from, for a later view that continues
   * it to fold onto them ({@link #continued}): not with tail reads on a log that reads by position,
   * whose reads after a tail, and through a write after one, are the records after it alone,
   * folded by position, so a replica keeps none of the records it replayed.
   */
  private boolean keepsViews() {
    return !(config.tailReads() && log.capabilities().positionalReads());
  }

  /** A replay of a view: the builder before it is built, so a commit can verify on it. */
  private final class Replayed {
    // The whole view replayed, or null if the records replayed followed a replica's
    private final LogView view;
    private final LogTail tail;
    private final Replay.Result<B> result;
    private final UUID logId;
    // The size of the checkpoint the replayed records follow
    private final long checkpointBytes;
    // The watermark of the last GC record after that checkpoint: in the records replayed, else
    // among those of the replica a fold followed (0: none)
    private final long gcMs;
    // The ids of the intention records this replay read (the view's after its checkpoint, or a
    // fold's, placed after those of the replica it followed), or null if unknown
    private final IntentionIds ids;
    // How many of ids are those of the replica a fold followed (0 for a whole replay): the rest
    // are of the records this replay read, which is all that a watched record's search here
    // covers (Replay.Result#seen)
    private final long held;
    private Replica<S> replica;

    /** The replay of the whole view {@code view}. */
    Replayed(LogView view, Replay.Result<B> result, UUID logId) {
      this(view, result, logId, result.ids(), 0, 0L);
    }

    /**
     * The replay of view {@code view}, whose intention records have ids {@code ids}, the first
     * {@code held} of them those of the replica it was folded onto, after whose checkpoint a GC
     * record of watermark {@code gcMs} was the last (0: none).
     */
    Replayed(LogView view, Replay.Result<B> result, UUID logId, IntentionIds ids, long held,
        long gcMs) {
      this(view, view.tail(), view.checkpoint().map(c -> (long) c.length).orElse(0L), gcMs,
          result, logId, ids, held);
    }

    private Replayed(
        LogView view, LogTail tail, long checkpointBytes, long gcMs, Replay.Result<B> result,
        UUID logId, IntentionIds ids, long held) {
      this.view = view;
      this.tail = tail;
      this.checkpointBytes = checkpointBytes;
      this.gcMs = result.lastGcMs() != 0L ? result.lastGcMs() : gcMs;
      this.result = result;
      this.logId = logId;
      this.ids = ids;
      this.held = held;
    }

    /**
     * How many of the replica's intention ids (a prefix) hold no record of the watched id, given
     * that the first {@code clean} of those of the replica it was folded onto hold none (all of
     * them, when the fold was made: a fold onto a replica that may hold one is not made). Where
     * replay saw no record of it, all; where it saw one, a fold's are those of its replica, and a
     * whole replay's none.
     */
    long clean() {
      return !result.seen() && ids != null ? ids.size() : held;
    }

    B builder() {
      return result.builder();
    }

    /** The log's id, from the replayed checkpoint, else the one given. */
    UUID logId() {
      return result.logId() != null ? result.logId() : logId;
    }

    Replica<S> replica() {
      if (replica == null) {
        replica =
            new Replica<>(
                result.builder().build(),
                result.committed().build(),
                tail,
                result.intentionRecords(),
                result.recordsSinceGc(),
                result.bytesSinceGc(),
                result.logId() != null ? result.logId() : logId,
                checkpointBytes,
                gcMs,
                keepsViews() ? view : null,
                ids);
      }
      return replica;
    }
  }

  private Replayed replay(LogView view, UUID watch) {
    return replay(view, watch, null);
  }

  private Replayed replay(LogView view, UUID watch, UUID logId) {
    Replayed whole = replayWhole(view, watch, logId);
    CommitTrace.event(CommitTrace.Kind.REPLAYED, 0, view.records().size());
    return whole;
  }

  private Replayed replayWhole(LogView view, UUID watch, UUID logId) {
    checkJoint(view);
    return new Replayed(
        view, Replay.replay(machine, view.checkpoint().orElse(null), view.records(), watch), logId);
  }

  /**
   * The replay of the whole view {@code view}: if it continues, byte for byte, the view {@code
   * prior} is the replay of (the same checkpoint, then the same records and more), the records
   * after those folded onto {@code prior}; else replayed from its checkpoint. The same result
   * either way, since replay is a deterministic fold of the bytes; but a read that finds a few
   * records appended to the log it last read replays only those, not the checkpoint and every
   * record after it again. A record of {@code watch} among those {@code prior} replayed would
   * leave the fold unable to say what replay did with it, so then the view is replayed whole. The
   * first {@code clean} of prior's intention ids hold no record of {@code watch} ({@link #holds}).
   */
  private Replayed replay(LogView view, UUID watch, UUID logId, Replica<S> prior, long clean) {
    checkJoint(view);
    int from = prior == null ? -1 : continued(prior, view, watch, clean);
    if (from < 0) {
      return replay(view, watch, logId);
    }
    List<byte[]> records = view.records();
    Replay.Result<B> folded =
        Replay.replayOnto(machine, machine.toBuilder(prior.state()), prior.committed().toBuilder(),
            prior.logId(), prior.intentionRecords(), prior.recordsSinceGc(), prior.bytesSinceGc(),
            records.subList(from, records.size()), watch, null);
    IntentionIds held = prior.intentionIds();
    Replayed result = new Replayed(view, folded, logId,
        held != null ? held.plus(folded.ids()) : null, held != null ? held.size() : 0L,
        prior.gcAfterCheckpointMs());
    CommitTrace.event(CommitTrace.Kind.REPLAYED, 1, records.size() - from);
    if (CHECK) {
      check(result, replayWhole(view, watch, logId));
    }
    return result;
  }

  /**
   * The number of records of {@code view} that {@code prior}'s view holds, if {@code view}
   * continues it byte for byte and none of them is a record of {@code watch}; else -1. Whether one
   * is, from the ids replay decoded where prior has them, past the first {@code clean}, which hold
   * none ({@link #holds}); else by decoding each.
   */
  private static int continued(Replica<?> prior, LogView view, UUID watch, long clean) {
    LogView before = prior.view();
    if (before == null) {
      return -1;
    }
    byte[] checkpoint = before.checkpoint().orElse(null);
    if (!Arrays.equals(checkpoint, view.checkpoint().orElse(null))) {
      return -1;
    }
    List<byte[]> held = before.records();
    List<byte[]> records = view.records();
    if (records.size() < held.size()) {
      return -1;
    }
    // A view a log extended from the held one shares its records: it continues them as made, and
    // comparing them would cost every held record on each fold
    boolean shared = GrowingList.continues(records, held);
    if (!shared || CHECK) {
      for (int i = 0; i < held.size(); i++) {
        if (!Arrays.equals(held.get(i), records.get(i))) {
          if (shared) {
            throw new ReplayCheckError("A view that shares a replica's " + held.size()
                + " records differs from them at record " + i);
          }
          return -1;
        }
      }
    }
    if (watch != null && holds(prior, watch, clean)) {
      return -1;
    }
    return held.size();
  }

  /**
   * Whether {@code prior}'s view holds a record of {@code watch}, a committing writer's own id,
   * given that the first {@code clean} of its intention ids hold none: only those after them are
   * looked at, the newest first. A commit's id is drawn after the read it stages on, and a record
   * of it lands only through the commit's own sends, which all follow that read (docs/LOG.md
   * "Unconditional appends"), so none of that read's ids can be one; and each read the commit
   * adopts since replayed its records watching for the id (Replayed#clean). A commit's search
   * then covers the records it read since it staged, not every record after the checkpoint.
   * Replicas hold the ids of their last read alone ({@link IntentionIds}), which cover those past
   * a commit's clean prefix; a replica whose ids do not (none of a commit's), or without ids, is
   * decoded whole if it keeps its view, else taken to hold one (the view is replayed whole).
   */
  static boolean holds(Replica<?> prior, UUID watch, long clean) {
    IntentionIds ids = prior.intentionIds();
    if (ids == null || !ids.covers(clean)) {
      return prior.view() == null || holds(prior.view(), watch);
    }
    boolean holds = ids.containsFrom(watch, clean);
    if (CHECK) {
      if (clean > ids.start() && holds != ids.containsFrom(watch, ids.start())) {
        throw new ReplayCheckError("A record of " + watch + " is among the first " + clean
            + " intention ids of a replica, which a commit of that id holds to be none of its own");
      }
      if (prior.view() != null && holds != holds(prior.view(), watch)) {
        throw new ReplayCheckError(
            "A replica's intention ids say it holds a record of " + watch + ": " + holds
                + ", its view's records say " + !holds);
      }
    }
    return holds;
  }

  /** Fails unless a fold replayed what the replay of the whole view did. */
  private void check(Replayed folded, Replayed whole) {
    Replica<S> a = folded.replica();
    Replica<S> b = whole.replica();
    List<String> differ = new ArrayList<>();
    if (!Arrays.equals(machine.encodeCheckpoint(a.state()), machine.encodeCheckpoint(b.state()))) {
      differ.add("state");
    }
    if (!Arrays.equals(a.committed().bytes(), b.committed().bytes())) {
      differ.add("committed set");
    }
    if (a.intentionRecords() != b.intentionRecords()) {
      differ.add("records");
    }
    if (a.intentionIds() != null && !a.intentionIds().agrees(b.intentionIds())) {
      differ.add("intention ids");
    }
    if (folded.result.outcome() != whole.result.outcome()
        || folded.result.seen() != whole.result.seen()) {
      differ.add("outcome");
    }
    if (!Objects.equals(a.logId(), b.logId())) {
      differ.add("log id");
    }
    if (!differ.isEmpty()) {
      throw new ReplayCheckError(
          "A fold onto a replica of " + log + " differs from a replay of the whole view: "
              + String.join(", ", differ));
    }
  }

  /** A write whose outcome is unknown: its reply was lost, or reading back what it wrote failed. */
  private static final class AmbiguousWrite extends RuntimeException {
    AmbiguousWrite(Throwable cause) {
      super(cause);
    }
  }

  /** A read of the log that failed; {@link #failure} is what it threw. */
  private static final class UnreadableLog extends RuntimeException {
    UnreadableLog(RuntimeException cause) {
      super(cause);
    }

    RuntimeException failure() {
      return (RuntimeException) getCause();
    }
  }

  /**
   * A replace's payload: the checkpoint and the records after it, the pages its GC record drops,
   * and whether its PageOuts seal any.
   */
  private static final class Prepared {
    final byte[] checkpoint;
    final List<byte[]> records;
    final List<PageRef> dropped;
    final boolean sealed;
    // The state the checkpoint holds: once it lands, the pages its records dropped are garbage
    final Object state;

    Prepared(
        byte[] checkpoint, List<byte[]> records, List<PageRef> dropped, boolean sealed,
        Object state) {
      this.checkpoint = checkpoint;
      this.records = records;
      this.dropped = dropped;
      this.sealed = sealed;
      this.state = state;
    }
  }

  /**
   * What a replace of the log at {@code on} writes: the checkpoint of {@code on}, then a GC record,
   * the PageOuts, and {@code record}, a commit's (none for a compaction after a commit). GC of the
   * committed set is a record, never a filter on the checkpoint, so every checkpoint is a replay of
   * the log before it (I11). The watermark is now less the retention, clamped to 0 (a retention of
   * {@code Long.MAX_VALUE} disables GC, and no record is written), and at most {@code ownMs}, below
   * the commit's own time: the horizon must not reach the record that follows, or replay rejects it
   * (Bug 64). A short retention would otherwise drop the id of a commit this one rebased on, minted
   * after it. The PageOuts seal the oldest blocks of the set after that GC, as the policy says
   * ({@link #page}), with tops at most {@code ownMs} too, so the floor stays below the record; their
   * pages are put here. A compaction, with no record after it, passes {@code Long.MAX_VALUE}.
   */
  private Prepared prepare(Replica<S> on, byte[] record, long ownMs) {
    long now = config.clockMs().getAsLong();
    long watermark = watermark(now, ownMs);
    List<byte[]> records = new ArrayList<>(3);
    CommittedSet set = on.committed();
    if (watermark > 0L) {
      records.add(LogEnvelope.encodeAdvanceHorizon(watermark));
    }
    List<PageRef> dropped = List.of();
    List<CommittedSet.Seal> seals = List.of();
    if (log.pages() != null) {
      if (watermark > 0L) {
        set = set.toBuilder().advanceHorizon(watermark).build();
      }
      dropped = dropped(on.committed().pages(), set);
      seals = page(set, pageCeiling(now, ownMs), on.logId());
      for (CommittedSet.Seal seal : seals) {
        records.add(LogEnvelope.encodePageOut(seal.record()));
      }
    }
    if (record != null) {
      records.add(record);
    }
    return new Prepared(checkpoint(on), records, dropped, !seals.isEmpty(), on.state());
  }

  private final class Commit {
    private final Replica<S> base;
    private final I intention;
    private final UUID id;
    private final byte[] record;
    private final Capabilities caps = log.capabilities();

    // The replica of `tail`, unless stale: after a lost append race, the tail is refreshed
    // without reading the log.
    private Replica<S> current;
    private LogTail tail;
    private boolean stale = false;
    // The last write whose outcome is unknown, if any: its reply was lost, or reading back what
    // it wrote failed. It may still be in flight, so once one has happened, running out of
    // attempts no longer means the commit failed.
    private AmbiguousWrite ambiguous = null;
    // The last write that failed its condition, until a read of the log rules out that it landed
    // (settles). A transport retry of a write that landed fails its condition, so the failure is
    // no proof; but the write landed before the reply, so a read without it settles it, if the read
    // reaches where it would be.
    private RuntimeException unresolved = null;
    // On a log that cannot replace itself, the furthest tail a conditional append of this commit
    // named and lost at, while one is unresolved: had it landed, its record follows that tail. Such
    // a log's reads may lag its appends (P1), so only a view past it settles the loss (Bug 90).
    private LogTail lostAt = null;
    // Whether storage refused an append because the log holds as many writes as it allows (S3
    // Express: 10,000 parts; an Azure Append Blob: 50,000 blocks): only a replace can commit
    // then, whatever the policy says.
    private boolean full = false;
    // The races this commit lost (writes that failed their condition): each doubles the bound of
    // the wait before it reads or probes the log again (raceBackoff).
    private int lostRaces = 0;
    // The writes of this commit whose outcome was unknown (AmbiguousWrite): each doubles the bound
    // of that wait too, which comes before the read that settles the write and the resend.
    private int ambiguousWrites = 0;
    // Whether the record is larger than one append stores (an Azure AppendBlock: 4 MiB before
    // service version 2022-11-02, 100 MiB since): only a replace can commit it. An append of it
    // fails without landing, which the commit took for ambiguous on every attempt (Bug 71).
    private final boolean oversized;
    // A send that the log throttled before the one it acknowledged, if the send was unconditional:
    // it may have landed too, so the record may be in the log twice (on one object, the second
    // send fails its condition instead, P4).
    private Throwable duplicate = null;
    // On a log that cannot replace itself, the tail no read of this commit may fall behind: the
    // read it staged on, a later one it adopted, or one whose page lookup it reads again for. On a
    // read that lags behind it, the intention may not hold yet while its record has applied.
    private LogTail floor;
    // How many of current's intention ids (a prefix) hold no record of this commit's: every one of
    // base's, since the id is drawn after base was read and a record of it lands only through this
    // commit's sends; after a read the commit adopts, as its replay found (Replayed#clean). A fold
    // looks for the record only among the ids after them (LogRuntime#holds).
    private long clean;

    Commit(Replica<S> base, I intention) {
      this.base = base;
      this.intention = intention;
      // The version base is of, or the one this writer's compaction replaced it with
      Replica<S> read = afterOwnCompaction(base);
      // After the floor of the log this writer read, at or below which replay rejects a record
      // (Bug 64), on the runtime's clock (a test sets it to draw stamps).
      this.id = UuidV7.newUuidV7After(read.committed().floor(), config.clockMs().getAsLong());
      this.record = LogEnvelope.encodeRecord(id, machine.encodeIntention(intention));
      this.oversized = caps.maxRecordBytes() > 0 && record.length > caps.maxRecordBytes();
      this.current = read;
      this.tail = read.tail();
      this.floor = !caps.fusedReplace() && tail.exists() ? tail : null;
      this.clean = read.intentionIds() != null ? read.intentionIds().size() : 0L;
    }

    Replica<S> run() {
      CommitTrace.event(CommitTrace.Kind.COMMIT, base.intentionRecords(), record.length);
      try {
        Replica<S> landed = attempts();
        CommitTrace.event(CommitTrace.Kind.END, 0, lostRaces);
        return landed;
      } catch (CommitRejectedException e) {
        CommitTrace.event(CommitTrace.Kind.END,
            e.reason() == CommitRejectedException.Reason.EXHAUSTED ? 3 : 1, lostRaces);
        throw e;
      } catch (CommitOutcomeUnknownException e) {
        CommitTrace.event(CommitTrace.Kind.END, 2, lostRaces);
        throw e;
      } catch (RuntimeException e) {
        CommitTrace.event(CommitTrace.Kind.END, 4, lostRaces);
        throw e;
      }
    }

    private Replica<S> attempts() {
      try {
        return loop();
      } catch (LogNotSentException e) {
        // A write failed before anything was sent, or the store refused it. The commit failed,
        // unless an earlier write of it may have landed. A refusal is not retried: the same write
        // is refused again.
        Throwable earlier = earlier();
        if (earlier != null) {
          earlier.addSuppressed(e);
          throw new CommitOutcomeUnknownException(earlier);
        }
        if (e instanceof LogRefusedException) {
          throw new CommitRejectedException(
              CommitRejectedException.Reason.REFUSED, null,
              "Cannot commit: the store refused a write: " + e.getMessage(), e);
        }
        throw new CommitRejectedException(
            CommitRejectedException.Reason.NOT_SENT, null,
            "Cannot commit: a write failed before it was sent: " + e.getMessage(), e);
      }
    }

    private Replica<S> loop() {
      if (oversized && !caps.fusedReplace()) {
        throw new CommitRejectedException(
            CommitRejectedException.Reason.TOO_LARGE, null,
            String.format("Cannot commit: a record of %d bytes is larger than %s stores (%d)",
                record.length, log, caps.maxRecordBytes()),
            null);
      }

      // Case 0: the log does not exist yet. A log that replaces itself is created by a replace of
      // the absent log; one that keeps checkpoints apart, by its first checkpoint.
      if (!tail.exists() && !caps.fusedReplace()) {
        create();
      } else if (!tail.exists()) {
        Prepared creation = prepare(base);
        try {
          return validate(
              write(() -> log.replace(tail, creation.checkpoint, creation.records), false));
        } catch (AmbiguousWrite | LogConflictException e) {
          // The creation may have landed: its reply was lost, reading it back failed, or it failed
          // its condition, as a transport retry of a creation that landed does.
          Throwable failure = e instanceof AmbiguousWrite ? e.getCause() : e;
          Replayed fresh = resolve(failure);
          if (fresh != null && landed(fresh, failure)) {
            return fresh.replica(); // the creation landed
          }
          if (fresh != null && !(e instanceof AmbiguousWrite)) {
            throw new CommitRejectedException(
                CommitRejectedException.Reason.CREATE_LOST, fresh.replica(),
                "Cannot commit: another writer created the log first", e);
          }
          throw new CommitOutcomeUnknownException(failure);
        }
      }

      for (int attempt = 0; attempt < config.maxAttempts(); attempt++) {
        try {
          // Replace (compact) or append, by what the log can do and what the policy says of its
          // observable state. A log without append replaces on every commit, and a record larger
          // than an append stores goes in a replace. Past the policy's limits a commit replaces
          // only if compaction is fused with it; else it appends, and its writer may compact the
          // log after (compactAfter), unless the policy is due even on a log with no records (CAS
          // only, or a record larger than the size limit).
          boolean mustReplace =
              caps.fusedReplace()
                  && (full
                      || oversized
                      || !caps.append()
                      || config.compaction().due(config.compactAfterCommit()
                          ? new CompactionPolicy.Input(0, current.checkpointBytes(),
                              current.checkpointBytes(), record.length)
                          : new CompactionPolicy.Input(current.intentionRecords(),
                              current.checkpointBytes(), bytes(tail), record.length)));
          CommitTrace.event(CommitTrace.Kind.ATTEMPT, attempt, mustReplace ? 1 : 0);

          if (mustReplace) {
            if (stale) {
              // The replace supersedes the log at its tail, so its checkpoint must hold the state
              // there: a checkpoint of an older read would erase every record committed since.
              // Our record follows the checkpoint and replay verifies it against that state, as it
              // would an append. Read afresh: storage fails a read pinned to a version another
              // writer has since replaced.
              Replayed fresh = read();
              if (landed(fresh, earlier())) {
                return fresh.replica(); // an append reported as a lost race landed
              }
              settle(fresh);
              adopt(fresh);
            }
            full = false;
            // The payload, its pages put: before the write, whose failures leave it ambiguous
            Prepared replace = prepare(current);
            CommitTrace.event(CommitTrace.Kind.PREPARED, replace.checkpoint.length, 0);
            try {
              LogTail at = tail;
              CommitTrace.event(CommitTrace.Kind.SEND, 1, 0);
              Replayed written =
                  write(() -> log.replace(at, replace.checkpoint, replace.records), false);
              tidyPages(replace.dropped, replace.sealed, written.result.committed().build());
              @SuppressWarnings("unchecked")
              S checkpointed = (S) replace.state;
              deleteDroppedStatePages(checkpointed);
              return validate(written);
            } catch (LogConflictException e) {
              CommitTrace.event(CommitTrace.Kind.LOST, 0, 0);
              unresolved = e;
              raceBackoff(e);
            }
            // Replace conflict: another writer changed the log since we read it. Rebase onto the
            // new state. Replay checks this intention's preconditions against the state its
            // record lands on, so if they hold there, retry on top of it -- by append or replace,
            // as that state calls for -- and the commit is accepted exactly when a serial commit
            // would be. If not, fail without writing; the client refreshes and re-applies.
            Replayed fresh = read();
            if (landed(fresh, earlier())) {
              return fresh.replica(); // an earlier attempt landed
            }
            settle(fresh);
            boolean holds = intention.verify(fresh.builder());
            String why = holds ? null : Replay.explain(intention, fresh.builder());
            adopt(fresh);
            if (!holds) {
              throw conflict(fresh, "Cannot commit: the log changed concurrently", why);
            }
          } else {
            LogTail at = tail;
            try {
              boolean conditional = caps.conditionalAppend();
              CommitTrace.event(CommitTrace.Kind.SEND, 0, 0);
              return validate(
                  write(() -> log.append(record, conditional ? at : null), !conditional));
            } catch (LogFullException e) {
              CommitTrace.event(CommitTrace.Kind.LOST, 1, 0);
              // Nothing landed, and no append to this log can: replace it, on a fresh read.
              // Without this the commit took the append for ambiguous, and with a count above the
              // store's limit no writer ever compacted (Bug 66).
              full = true;
              stale = true;
              continue;
            } catch (LogConflictException e) {
              CommitTrace.event(CommitTrace.Kind.LOST, 0, 0);
              if (!(e instanceof LogVoidException)) {
                // a failed condition may follow a write that landed; a void append landed nowhere
                unresolved = e;
                lostAt(at);
              }
              raceBackoff(e);
            }
            // Another writer appended first. With tail reads, on a log that replaces itself (one
            // object), read what followed the replica this commit holds (the records that beat
            // it, or the whole log if it was replaced since), and append again at that tail,
            // knowing what the log holds there: a read through the append needs no read
            // (docs/TAIL_READS.md). Such a read is of the object as it is, so a record of this
            // commit's that landed is in it. A log whose reads may lag its appends could hide
            // one: there the resend's read through it settles it (P3), as below.
            if (config.tailReads() && caps.fusedReplace()) {
              Replayed fresh = read();
              if (landed(fresh, earlier())) {
                return fresh.replica(); // an append reported as a lost race landed
              }
              settle(fresh);
              adopt(fresh);
              continue;
            }
            // Without, the record is the same and replay applies it once, by its id: the
            // committed set holds it, or it is at or below the floor, where replay admits
            // nothing. A replace that made the log longer reads as growth, and it may have taken
            // the id out of the set (GC, or paging: docs/COMMITTED_PAGING.md), so the floor is
            // what rejects such a copy. Append it again at the new tail without reading the log:
            // only the tail is needed.
            CommitTrace.event(CommitTrace.Kind.PROBE);
            LogTail probed = probe();
            boolean continues = probed.continues(tail);
            CommitTrace.event(CommitTrace.Kind.PROBED, continues ? 1 : 0, 0);
            if (!continues) {
              // The log was replaced (compacted). Read it, so that the next decision sees its
              // record count; afresh, as above, since the version may be replaced by now.
              Replayed fresh = read();
              if (landed(fresh, earlier())) {
                return fresh.replica(); // an append reported as a lost race landed
              }
              settle(fresh);
              adopt(fresh);
            } else {
              // The log grew (a concurrent append). Resend the same record at the new tail; the
              // record count is now a lower bound, which is fine for a soft limit. No read is
              // needed unless the next attempt replaces.
              tail = probed;
              stale = true;
            }
          }
        } catch (AmbiguousWrite e) {
          CommitTrace.event(CommitTrace.Kind.AMBIGUOUS);
          // The write may have landed: its reply was lost, or reading back what it wrote failed.
          // Its record carries this intention's id, so a fresh read says which. If it has not
          // landed, retry from the fresh state: a write still in flight carries the same record
          // (and, if conditional, a condition on the tail it saw), so replay applies the intention
          // once. A rejection stays a rejection: replay verifies a record against the state it
          // lands on, and once it fails there it fails at every later point (S2), so a late
          // landing of an intention that does not hold changes nothing. Wait first, as after a
          // lost race: a write that failed for a reason the log does not classify (a 5xx, an
          // error storage answers every append with) would otherwise be read and resent at once,
          // every attempt in a few milliseconds, into a store that may be struggling (Bug 113).
          ambiguous = e;
          ambiguousBackoff(e);
          Replayed fresh = resolve(e.getCause());
          if (fresh == null) {
            throw new CommitOutcomeUnknownException(e.getCause());
          }
          if (landed(fresh, e.getCause())) {
            return fresh.replica(); // the write landed
          }
          settle(fresh);
          boolean holds = intention.verify(fresh.builder());
          String why = holds ? null : Replay.explain(intention, fresh.builder());
          adopt(fresh);
          if (!holds) {
            throw conflict(fresh, "Cannot commit: the log changed concurrently", why);
          }
        } catch (UnreadableLog e) {
          // A read failed. The commit failed too, unless one of its writes may have landed.
          Throwable write = earlier();
          if (write == null) {
            throw e.failure();
          }
          write.addSuppressed(e.failure());
          throw new CommitOutcomeUnknownException(write);
        }
      }

      if (ambiguous != null) {
        throw new CommitOutcomeUnknownException(ambiguous.getCause());
      }
      if (unresolved != null) {
        // The last attempt lost an append race, which its own landing would also report.
        Replayed fresh = resolve(unresolved);
        if (fresh == null) {
          throw new CommitOutcomeUnknownException(unresolved);
        }
        if (landed(fresh, unresolved)) {
          return fresh.replica();
        }
        if (!settles(fresh)) {
          // a read that lags behind where the append would be cannot say it did not land
          throw new CommitOutcomeUnknownException(unresolved);
        }
      }
      throw new CommitRejectedException(
          CommitRejectedException.Reason.EXHAUSTED, null, "Exceeded maximum commit attempts", null);
    }

    /**
     * Waits after a lost race, before the commit reads or probes the log again: a time drawn
     * uniformly below a bound that doubles with each race the commit lost (full jitter), starting
     * from a few of the writes' observed latency ({@link #raceBoundNanos}). The writers who lost to
     * one winner would otherwise all read and resend at once, and on a log that only replaces
     * itself most of them lose again: each loss costs a read of the whole log. An interrupt stops
     * the commit, its outcome unknown (the write that lost may have landed).
     */
    private void raceBackoff(RuntimeException lost) {
      lostRaces += 1;
      backoff(lost);
    }

    /**
     * Waits after a write whose outcome is unknown, before the read that says whether it landed
     * and the resend, as after a lost race ({@link #raceBackoff}); ambiguous writes and lost races
     * double the bound alike. An interrupt stops the commit, its outcome unknown.
     */
    private void ambiguousBackoff(AmbiguousWrite e) {
      ambiguousWrites += 1;
      backoff(e.getCause());
    }

    private void backoff(Throwable cause) {
      long bound = raceBoundNanos(config, writeLatencyNanos.get(), lostRaces + ambiguousWrites);
      if (bound <= 0L) {
        return;
      }
      long wait = ThreadLocalRandom.current().nextLong(bound + 1);
      CommitTrace.event(CommitTrace.Kind.BACKOFF, TimeUnit.NANOSECONDS.toMillis(wait),
          TimeUnit.NANOSECONDS.toMillis(bound));
      sleepNanos(wait, cause);
    }

    private void adopt(Replayed fresh) {
      current = fresh.replica();
      clean = fresh.clean();
      CommitTrace.event(CommitTrace.Kind.ADOPTED);
      tail = current.tail();
      stale = false;
      if (!caps.fusedReplace()) {
        floor = tail;
      }
    }

    /** The last write of this commit, but one acknowledged, that may have landed, or null. */
    private Throwable earlier() {
      return ambiguous != null ? ambiguous.getCause() : unresolved != null ? unresolved : duplicate;
    }

    /**
     * Records that a conditional append at {@code at} lost: on a log that cannot replace itself,
     * its record follows {@code at} if it landed. Only the furthest such tail is kept: a view past
     * it is past every earlier one.
     */
    private void lostAt(LogTail at) {
      if (!caps.fusedReplace() && at != null && (lostAt == null || at.continues(lostAt))) {
        lostAt = at;
      }
    }

    /**
     * Whether {@code fresh}, a read that lacks this commit's record, rules out that the append
     * {@link #unresolved} names landed. A read of one object is of the object as it is, so any
     * does. A log that cannot replace itself may serve a read that lags its appends (P1): only a
     * view past the tail the append named holds what follows that tail, where its record would be
     * (Bug 90: every read of an Azure segment short, the commit was rejected with its record
     * applied).
     */
    private boolean settles(Replayed fresh) {
      return lostAt == null
          || (fresh.tail.continues(lostAt)
              && !Arrays.equals(fresh.tail.position(), lostAt.position()));
    }

    /** Drops {@link #unresolved} if {@code fresh}, which lacks this commit's record, settles it. */
    private void settle(Replayed fresh) {
      if (settles(fresh)) {
        unresolved = null;
        lostAt = null;
      }
    }

    /**
     * Creates a log that keeps its checkpoints apart: stores the base's checkpoint (the empty
     * state, with the new log's id) as the log's first, and adopts a read of the log created.
     * Nothing of the intention has been sent, so a create that another writer beat, or whose
     * outcome no read settles, rejects the commit.
     */
    private void create() {
      RuntimeException failure = null;
      try {
        log.putCheckpoint(tail, checkpoint(base, tail));
      } catch (RuntimeException e) {
        failure = e; // another writer's create, or one of ours that may have landed
      }
      Replayed fresh;
      try {
        fresh = replay(log.read(), id, base.logId());
      } catch (RuntimeException e) {
        if (failure != null) {
          e.addSuppressed(failure);
        }
        throw new CommitRejectedException(CommitRejectedException.Reason.NOT_SENT, null,
            "Cannot commit: creating the log failed, and reading it failed too: " + e, e);
      }
      if (!fresh.replica().logId().equals(base.logId())) {
        throw new CommitRejectedException(CommitRejectedException.Reason.CREATE_LOST,
            fresh.replica(), "Cannot commit: another writer created the log first", failure);
      }
      adopt(fresh);
    }

    /** What a replace of the log at {@code on} with this commit's record writes ({@link #prepare}). */
    private Prepared prepare(Replica<S> on) {
      return LogRuntime.this.prepare(on, record, UuidV7.timestampMs(id) - 1);
    }

    /**
     * Sends a write and reads back what it wrote, again after a backoff while storage applies
     * backpressure ({@link LogThrottledException}). Each retry carries the same condition, so at
     * most one attempt lands. A throttled write may have landed even so: a 5xx can follow a write
     * the service applied, and an SDK's own retries report only the last attempt. A retry of a
     * write that landed fails its condition, which the commit loop resolves by reading the log;
     * running out of retries leaves the outcome unknown in the same way, so it is an {@link
     * AmbiguousWrite}. An interrupt during the backoff stops the commit with its outcome unknown.
     * The protocol's conflict and full signals propagate, and so does a read back that finds the
     * append void ({@link LogVoidException}: a segmented log's append past its segment's end); any
     * other failure of the write, or of reading back what it wrote, is an {@link AmbiguousWrite}.
     */
    private Replayed write(Supplier<Receipt> send, boolean unconditional) {
      long backoffMs = config.throttleMinWaitMs();
      LogThrottledException lastThrottle = null;
      for (int attempt = 0; attempt < config.maxThrottleAttempts(); attempt++) {
        Receipt receipt;
        long sent = System.nanoTime();
        try {
          receipt = send.get();
        } catch (LogThrottledException e) {
          lastThrottle = e;
          sleep(backoffMs + ThreadLocalRandom.current().nextLong(backoffMs / 2 + 1), e);
          backoffMs = Math.min(backoffMs * 2, Math.max(5_000L, config.throttleMinWaitMs()));
          continue;
        } catch (LogNotSentException e) {
          // This attempt failed before writing; an earlier, throttled one may have landed.
          if (lastThrottle == null) {
            throw e;
          }
          e.addSuppressed(lastThrottle);
          throw new AmbiguousWrite(e);
        } catch (LogConflictException e) {
          observeWrite(System.nanoTime() - sent);
          throw e;
        } catch (LogFullException e) {
          throw e;
        } catch (RuntimeException e) {
          throw new AmbiguousWrite(e);
        }
        observeWrite(System.nanoTime() - sent);
        CommitTrace.event(CommitTrace.Kind.LANDED);
        if (unconditional && lastThrottle != null) {
          // The throttled send may have landed beside this one, and a view through this one may
          // start from a checkpoint that holds the other (dup in SharedLogCommit.tla).
          duplicate = lastThrottle;
        }
        Replayed written;
        try {
          written = readThrough(receipt);
        } catch (LogVoidException e) {
          // The append is void: it landed past the end of the segment it went to, so it is not in
          // the log and no later write can put it there (docs/LOG_SEGMENTS.md D4). A lost race,
          // unless a throttled send of it before may have landed where the log holds it.
          if (lastThrottle != null) {
            e.addSuppressed(lastThrottle);
            throw new AmbiguousWrite(e);
          }
          throw e;
        } catch (RuntimeException e) {
          throw new AmbiguousWrite(e);
        }
        if (!written.result.seen()) {
          // Only a view whose records include this one can settle it (P3): a checkpoint that holds
          // it cannot say whether it applied once GC drops its id.
          throw new AmbiguousWrite(new IllegalStateException(
              "A read through a write to " + log + " does not include its record"));
        }
        return written;
      }
      throw new AmbiguousWrite(
          new IOException(
              String.format("Storage throttled %d attempts", config.maxThrottleAttempts()),
              lastThrottle));
    }

    /**
     * The log through this commit's write, {@code receipt}: with tail reads on a log that reads by
     * position ({@link Capabilities#positionalReads}), the records after the replica the commit
     * holds ({@link #current}) through its record, folded onto it; else, or if they cannot be, a
     * view through it, folded onto that replica where it continues its view, or replayed whole.
     */
    private Replayed readThrough(Receipt receipt) {
      if (!keepsViews() && current != null && current.tail().exists()) {
        LogView after =
            log.readThrough(receipt, current.tail(), catchUp(current), config.visibilityWait());
        Replayed folded = foldAfter(after, current, id, base.logId(), clean);
        if (folded != null) {
          return folded;
        }
      }
      return replay(
          log.readThrough(receipt, config.visibilityWait()), id, base.logId(), current, clean);
    }

    /**
     * A fresh read; any failure becomes {@link UnreadableLog}. With tail reads, a read of what
     * follows the replica the commit holds ({@link #current}), which replays only the records
     * after it, or the whole log if it no longer continues it (docs/TAIL_READS.md). On a log that
     * cannot replace itself, a read that lags behind {@link #floor} is read again, waiting up to
     * the visibility wait in all, and then fails ({@link LogLagException}).
     */
    private Replayed read() {
      try {
        boolean after = config.tailReads() && current != null;
        CommitTrace.event(CommitTrace.Kind.READ, after ? 1 : 0, 1);
        LogView view = viewed(upToFloor(after ? this::fetch : log::read));
        if (after) {
          Replayed folded = foldAfter(view, current, id, base.logId(), clean);
          if (folded != null) {
            return folded;
          }
          // records alone it cannot fold: read whole, as below
          view = viewed(upToFloor(log::read));
        }
        return replay(view, id, base.logId(), current, clean);
      } catch (CommitOutcomeUnknownException e) {
        throw new UnreadableLog((RuntimeException) e.getCause()); // interrupted waiting
      } catch (RuntimeException e) {
        throw new UnreadableLog(e);
      }
    }

    /**
     * A view {@code reader} reads, read again while it lags behind {@link #floor} (a log that
     * cannot replace itself), waiting up to the visibility wait in all ({@link LogLagException}
     * after): a read behind the replica the commit staged on could find the intention not holding
     * yet, and reject a commit whose copy has landed ([lagread]).
     */
    private LogView upToFloor(Supplier<LogView> reader) {
      LogView view = reader.get();
      for (int attempt = 1; floor != null && !view.tail().continues(floor); attempt++) {
        if (attempt >= config.maxThrottleAttempts()) {
          throw new LogLagException("A read of " + log + " lags behind one this commit made");
        }
        sleep(config.visibilityWait().toMillis() / config.maxThrottleAttempts(),
            new LogLagException("Interrupted waiting for " + log));
        view = reader.get();
      }
      return view;
    }

    /** A read of the log: of what follows {@link #current}, with tail reads; else whole. */
    private LogView fetch() {
      if (config.tailReads() && current != null) {
        try {
          return log.readAfter(current.tail(), catchUp(current));
        } catch (TrimmedException e) {
          return log.read();
        }
      }
      return log.read();
    }

    /** The log's tail; a failure to probe it becomes {@link UnreadableLog}. */
    private LogTail probe() {
      try {
        return log.probe();
      } catch (RuntimeException e) {
        throw new UnreadableLog(e);
      }
    }

    /** The size of the log at {@code at}; a failure to learn it becomes {@link UnreadableLog}. */
    private long bytes(LogTail at) {
      try {
        return at.bytes();
      } catch (RuntimeException e) {
        throw new UnreadableLog(e);
      }
    }

    /**
     * Reads the log after a write that may have landed, or returns null if that fails too (the
     * read failure is attached to {@code writeFailure}).
     */
    private Replayed resolve(Throwable writeFailure) {
      try {
        return read();
      } catch (UnreadableLog readFailure) {
        writeFailure.addSuppressed(readFailure.failure());
        return null;
      }
    }

    /**
     * Whether {@code fresh} holds this commit's record. Replay's judgment of the record where it
     * landed comes first: on a log with checkpoints apart from its records, another writer's GC
     * record can land between this record and the read, and drop the id of a record that applied.
     * Else the committed set. If the id is at or below its floor, replay rejects the record from
     * now on, so the answer is final: the page that holds the ids there says whether it applied
     * before the floor passed it (COMMITTED, or the commit is rejected, {@code BEYOND_FLOOR}). If
     * it is at or below the horizon, the set cannot say (Bug 64): the commit failed, unless {@code
     * earlier}, a write of it that may have landed, did, before its id aged out.
     *
     * <p>A page that cannot be read is a failed read, never "absent": the outcome is unknown if
     * {@code earlier} may have landed, else this throws {@link UnreadableLog}. A page GC has
     * dropped since {@code fresh} was read sends the lookup to a fresh read.
     */
    private boolean landed(Replayed fresh, Throwable earlier) {
      return landed(fresh, earlier, 0);
    }

    private boolean landed(Replayed fresh, Throwable earlier, int rereads) {
      switch (fresh.result.outcome()) {
        case APPLIED:
          return true;
        case REJECTED:
          return false;
        default:
          break;
      }
      CommittedSet.Builder set = fresh.result.committed();
      try {
        if (set.contains(id)) {
          return true;
        }
      } catch (PagedOutException e) {
        return paged(fresh, e.page(), earlier, rereads);
      } catch (DedupHorizonExceededException e) {
        if (earlier != null) {
          earlier.addSuppressed(e);
          throw new CommitOutcomeUnknownException(earlier);
        }
        throw new CommitRejectedException(
            CommitRejectedException.Reason.BEYOND_HORIZON, fresh.replica(),
            String.format(
                "Cannot commit: transaction %s is at or below the log's committed-set horizon",
                id),
            e);
      }
      if (UuidV7.timestampMs(id) <= set.floor()) {
        // In (H, F] where no page can hold it: nothing applied there, and nothing can
        throw beyondFloor(fresh);
      }
      return false;
    }

    /** {@link #landed} for an id that the page {@code page} holds if its record applied. */
    private boolean paged(Replayed fresh, PageRef page, Throwable earlier, int rereads) {
      boolean holds;
      try {
        holds = pageHolds(page, fresh.logId(), id);
      } catch (MissingPage missing) {
        // GC dropped the page and its compactor deleted it since fresh was read: read again. The
        // id is then at or below the horizon, or where no page can hold it (TLA+: missingfail)
        if (rereads >= MAX_PAGE_REREADS) {
          return unreadablePage(missing, earlier);
        }
        // Not behind fresh, on a log whose reads may lag: on an older view the record may not
        // have landed and the floor not passed its id, and the commit looked unapplied, a
        // conflict, where it was beyond the floor or, sent before, had applied
        if (!caps.fusedReplace()) {
          floor = fresh.replica().tail();
        }
        Replayed again;
        try {
          again = read();
        } catch (UnreadableLog e) {
          if (earlier != null) {
            earlier.addSuppressed(e.failure());
            throw new CommitOutcomeUnknownException(earlier);
          }
          throw e;
        }
        return landed(again, earlier, rereads + 1);
      } catch (RuntimeException e) {
        return unreadablePage(e, earlier);
      }
      if (holds) {
        return true; // applied before its id was paged: this is a copy, or a late lookup
      }
      throw beyondFloor(fresh);
    }

    /** A page that could not be read: unknown if {@code earlier} may have landed, else a failed read. */
    private boolean unreadablePage(RuntimeException failure, Throwable earlier) {
      if (earlier != null) {
        earlier.addSuppressed(failure);
        throw new CommitOutcomeUnknownException(earlier);
      }
      throw new UnreadableLog(failure);
    }

    /** The rejection of a commit whose id the floor of {@code fresh} passed before it applied. */
    private CommitRejectedException beyondFloor(Replayed fresh) {
      return new CommitRejectedException(
          CommitRejectedException.Reason.BEYOND_FLOOR, fresh.replica(),
          String.format("Cannot commit: transaction %s is at or below the log's committed-set"
              + " floor, and its record did not apply before the floor passed it", id),
          null);
    }

    /**
     * The replica of {@code result}, a read through a write of this commit, if it holds this
     * commit's record; else a conflict. A page the lookup needs that cannot be read leaves the
     * write ambiguous.
     */
    private Replica<S> validate(Replayed result) {
      boolean landed;
      try {
        landed = landed(result, earlier());
      } catch (UnreadableLog e) {
        throw new AmbiguousWrite(e.failure());
      }
      if (!landed) {
        // The record landed, but replay rejected it: a concurrent commit changed what it depends on.
        throw conflict(result, "Cannot commit: a concurrent commit invalidated this one",
            result.result.rejection());
      }
      return result.replica();
    }

    private CommitRejectedException conflict(Replayed on, String message, String rejection) {
      return new CommitRejectedException(
          CommitRejectedException.Reason.CONFLICT, on.replica(), message, rejection, null);
    }
  }
}
