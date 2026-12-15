# Paging the committed set

This document describes how the log keeps the committed set's old ids out of
its checkpoints: in immutable pages that replay never reads, while a writer's
lookups stay exact for the whole retention.

## Context

The committed set ([LOG.md](LOG.md) §"The committed set and GC")
holds every id replay applied within the retention, about 11 B an id. At a
retention of 30 minutes that is 2 MB at 100 commits a second and 20 MB at
1,000. Replay builds the set in O(added), but a checkpoint that carried the
whole set would make each compaction write all of it and each fresh read fetch
all of it.

**What the ids are.** A record's id is its commit's id. The runtime mints it
when a commit starts (`LogRuntime.commit`), once the writer has staged its
transaction on a read: after the job's work and Iceberg's `apply`, not when
the job starts. It is a UUIDv7 stamped max(clock, F + 1), F the floor of the
read it stages on (below), so a writer whose clock is behind still mints above
the floor it read. Every send of the commit carries that id. A commit whose
record is rejected ends there, and Iceberg's retry is a new commit with a new
id; a record whose id the floor passed before any copy of it applied is sent
again by the catalog under a new id ([Late ids](#blocks-the-index)). The id is
internal to the log; Iceberg never sees it. An id therefore lands at most one
commit's duration after its stamp, usually seconds.

The set does two jobs with these ids:

- **Exactly once.** Replay applies a record at most once. A record can land
  twice: a throttled unconditional send may have landed before it was sent
  again, and a shared log may deliver a copy late. This holds at any horizon,
  since replay rejects a record at or below it.
- **The outcome.** A writer asks whether its record applied: while it
  commits, and now and then long after (LOG.md, the tri-state lookup). Only
  this job depends on how long the ids are kept.

Most of the set is never consulted. Replay asks about a record's id, which is
almost always a few seconds old. A writer asks about its own id while it
commits. The old ids are kept only for a copy of an old record that arrives
late, and for a writer that asks long after its commit. Paging moves the old
ids out of the checkpoint into immutable objects, called pages, which the
checkpoint names by node and digest. Replay never reads a page, and lookups
stay exact for the whole retention.

## Two horizons

A set with one horizon H (`highest_dropped_timestamp_ms`) would use it for two
jobs:

- **Admission.** Replay applies a record only if its id is above H and the set
  does not hold it (`mayApply`).
- **Knowledge.** `contains(q)` is exact above H and UNKNOWN at or below it.

**How H moves.** Only a GC record moves H (LOG.md). Every replace and every
`compact()` writes `AdvanceHorizon(w)` (unless GC is off), w being its
writer's clock less the retention, capped below the stamp of its own record
where one follows it. Replay drops the ids at or below w and raises H to the
newest stamp it dropped. So H is always a stamp some writer minted, never a
clock reading, but how far it moves follows the compactor's clock:

- A compactor whose clock is ahead by more than the retention drops the ids
  of commits still in flight. They are rejected, or unknown if a write may
  have landed.
- Nothing bounds a stamp from above. A record stamped far ahead stays in the
  set until the clocks reach it, and can carry H along (errata D21 (commit
  stamps unbounded)).

Neither breaks exactly-once; both cost retention and liveness.

Paging splits the two jobs between two marks, with H ≤ F:

| | Range | Where the ids are | Replay (`mayApply`) | Lookup (`contains`) |
|---|---|---|---|---|
| inline | above F, the **floor** | blocks in the checkpoint | applies if the set does not hold the id | exact, in memory |
| paged | (H, F] | pages the checkpoint names | rejects, without looking | exact, by fetching the page |
| dropped | at or below H, the **horizon** | nowhere | rejects | UNKNOWN |

Replay admits only ids above F, so it never needs a page. A record whose id is
at or below F is one of two things:

- a copy of a record that already applied, which rejecting is right for;
- a commit that took longer than the admission window to land.

The rules for a record at or below the horizon cover both, applied to F.

A writer that asks about an id in (H, F] gets an exact answer from the page:
- If its record applied before the floor passed it, the page holds the id: COMMITTED.
- If not, its record can never apply again: ABSENT, which is final.

So a commit loop whose id the floor passed learns COMMITTED or REJECTED
(`BEYOND_FLOOR`); one whose id the horizon passed learns `BEYOND_HORIZON` or
unknown.

Two windows follow:

- **The admission window A = now − F.** It sizes the checkpoint: about rate × A
  ids inline. A commit slower than A has its record rejected and sent again
  with a new id: a spurious resend, never a wrong answer. The commit loop
  bounds a commit's sends: 10 attempts, each with at most 8 throttled sends
  backing off up to 5 s, and a race backoff up to 64 write latencies (~1.4 s
  on S3 Express). A therefore needs to cover realistic commits, not the
  pathological worst case. Default: 5 minutes (provisional; errata D16
  (retention, admission not derived)). Since overrunning it costs only a
  resend, A may also follow the commit durations the runtime observes.
- **The retention R = now − H.** It is how long a writer can learn its outcome
  exactly. Default: 30 minutes (`fileio.catalog.committed.retention.ms`).
  Pages live in storage, not in checkpoints, so R can grow cheaply: at 1,000
  commits a second, 6 hours of pages is 238 MB of objects but only 330-660
  references (13-26 KB) in the checkpoint.

[CONFIGURATION.md](CONFIGURATION.md) lists the three settings (A, T below, and
R); the ingest benchmark measures what they keep
([Measurements](#measurements)).

**Closed or open admission.** The alternative keeps pages open to admission:
replay fetches the page when a record's id falls in it. That keeps an
admission window of R, but it puts storage reads inside replay:
- every replayer of the log fetches the page;
- a read can fail on a page;
- replay's determinism comes to rest on the store.

The records it would serve are copies, which are rejected either way, and
commits slower than A, which only resend. Closed admission costs those slow
commits a resend and keeps replay a pure function of the log.

## Blocks: the index

The inline set is cut into **blocks** at deterministic index points. The same
blocks are the unit of paging.

**The grid.** A timestamp is 48 bits of ms. A node (k, a) is the aligned span
[a·2^k, (a+1)·2^k) at level k, as in a binary trie over the timestamps.

**The rule.** The blocks are the maximal nodes that hold at most N of the
inline ids, among the nodes that hold any; a millisecond (level 0) is a block
however many ids it holds. A block holds only the ids above F, and its node
may reach below F.

The blocks are a function of the inline ids alone, not of the order in which
replay added them or of where its builds fell. That matters: a replica that
builds after every record and one that builds after 64 must write the same
checkpoint (I11). A rule that opened blocks as ids arrived, and never merged
them, would not have that property. A decoder can check a checkpoint's blocks
against the rule. Maintaining it:

- **An add never merges blocks.** A block is maximal, so its parent holds more
  than N ids. A new id outside every block therefore opens the largest node
  that holds it and overlaps no block. Any larger node contains some block's
  parent.
- **A block that passes N ids splits.** It is replaced by the maximal nodes
  inside it that hold at most N.
- **A removal can merge blocks.** GC and paging remove ids only at the old
  end, so a merge can only join the oldest blocks with their newer neighbors,
  once their common ancestor holds N or fewer. The merged block's bytes are the
  newer block's and then the older's, with two gaps re-encoded: the first, from
  the new node's top, and the one where the two join. At a steady rate, two
  blocks of N/2 to N ids rarely fit together. Merges follow the sparse blocks
  a GC leaves.

**The encoding.** Each block lists its entries newest first. Each entry is its
gap in ms from the one before and its 10 random bytes; the first gap is from
the node's top, (a+1)·2^k − 1. A block's bytes therefore depend on nothing but
its node and its ids:
- a change to one block leaves the others' bytes as they were;
- a checkpoint encodes the set by copying each block's cached bytes;
- a page's body is the block's bytes, verbatim.

In memory, a block keeps its entries as runs (`CommittedSet.Run`), so the
newest block takes replay's adds in O(added).

**Why this rule.**

- *Deterministic, with no clock or estimate.* The blocks are a function of the
  inline ids. Any two replicas at a position agree, and so do any two compactors
  that read the same position. They propose the same page, with the same bytes,
  at the same name.
- *Density-adaptive by count.* N bounds a block's ids, so blocks are narrow
  where ids are dense and wide where they are sparse. No rate is estimated, and
  so there is no window for two estimators to disagree over. The rule reacts
  within one block: a burst splits the block it lands in, and a lull leaves a
  wide one. At a steady rate r, a block spans the largest power of two at most
  N/r and holds N/2 to N ids. With N = 2^16:

  | Rate | Block span |
  |---|---|
  | 1,000 a second | 33-65 s |
  | 100 a second | 8.7 min |
  | 1 a second | one block: the 30-minute set is 1,800 ids, under N, so nothing pages |

- *Pivots are grid points, not ids.* A boundary is a multiple of a power of two,
  fixed by the grid, so no id's timestamp is ever a pivot. A late id lands in
  the block whose node holds it. It can split that block, but it moves no
  boundary.
- *Stable in the past.* Adds only split blocks, and removals reach only the
  oldest blocks. So a block wholly in the past changes only when a late id
  lands in it, or when a removal below it merges it.
- *Cheap.*
  - An id finds its block by a search over the blocks' starts.
  - Almost every add goes to the newest block.
  - A split costs O(N) once per N/2 or so adds.
  - A checkpoint copies blocks.

**Late ids, and sealed blocks.** Ids arrive nearly in the order of their
stamps. An id is stamped when its commit starts, so it lands at most one
commit's duration late; a job that runs for hours stamps its commit when it
commits, not when it starts. A late id lands in the block whose node holds it,
above F. A sealed block never gains an id: replay rejects every id at or below
F without looking, so the late commit is rejected (`BEYOND_FLOOR`) and the
catalog sends its record again under a new id, in the newest block
(`TestCatalogRegressions$ARecordWhoseIdTheFloorPassed`; LOG.md "The commit
loop"). A compactor seals a block only once its top is A old
([Compaction](#compaction-when-and-how-to-page)), so only a commit slower than
A meets a sealed block.

**N = 2^16 ids** (about 720 KB) is a constant of the envelope format; changing it
changes the reader version. The test suites set a smaller N
(`intentlog.committed.block.ids`, [Testing](#testing)).
- A block holds between about N/2 and N ids once it splits, so a page is
  360-720 KB. An object-store GET of that size is dominated by latency (tens of
  ms).
- A page's reference costs about 40 B, so references stay near 0.01% of the
  ids they replace.

## Paging out: the log record

A `PageOut` record does two things:

- **It seals.** It raises the floor to the block's top, so no id at or below
  it applies again. A block's bytes are a function of its ids, so every
  compactor at one position proposes the same page, under the same name.
- **It attests that the page exists.** Its writer puts the page before it
  sends the record, as Iceberg writes a metadata file before it swaps a
  table's pointer. A landed PageOut names a page that was written, until a
  GC record drops it.

So no second record confirms a page, and no reader looks for a page or
writes one. The record carries no location: a page's name is its node and
digest, and the provider places it ([Page objects](#compaction-when-and-how-to-page)).

```protobuf
message LogRecord {
  bytes id = 1;
  oneof body {
    bytes          intention       = 2;
    AdvanceHorizon advance_horizon = 3;
    PageOut        page_out        = 4;   // no id, like a GC record
    // 5-9: providers' records (LOG.md "The envelope")
  }
}

// Seals the oldest inline block into its page, written before this record, and
// raises the floor to the block's top. Replay applies it only if the block is
// still what its writer paged; otherwise it changes nothing. Applying it twice
// changes nothing.
message PageOut {
  uint32  level  = 1;   // the block's node
  uint64  index  = 2;
  uint32  count  = 3;   // its ids
  bytes   digest = 4;   // the first 16 bytes of the SHA-256 of its CommittedBlock message
}
```

Replay of `PageOut(k, a, count, digest)` (`CommittedSet.pagedOut`):

```
function pageOut(set, p):
    if len(set.blocks) < 2: return                             # never the newest block
    b = set.oldestBlock()
    if b.node != (p.level, p.index): return                    # paged since, split, or gone
    if b.count != p.count or digest(b.bytes) != p.digest: return   # a late id or a GC since
    set.blocks.remove(b)                                       # then merges, as the rule says
    set.pages.append(Page(node = b.node, count = b.count, maxTs = b.maxTs,
                          digest = p.digest))                  # its floor: b.top
    set.floor = b.top
```

Each check is a function of the set where the record lands, so every replayer
reaches the same set (I11). The checks hold the record to the page its writer
wrote:
- If the block changed between the writer's read and the record's landing
  (a late id landed in it, it split, GC cut it, or another PageOut sealed it),
  the record changes nothing. Its page is an orphan (below).
- The newest block cannot be sealed. Otherwise a writer's fast clock, or a
  bug, could raise the floor past the ids being minted now. Since every other
  block ends below the newest id, F never passes an id the log has seen.

**Ids that land between the page and its record.** A compactor reads the log
at some position p, puts the page of the oldest block as it is at p, and sends
the PageOut, which lands at a later position q. Other records land between p
and q:

- One whose id falls in the paged block (a commit slower than A) applies,
  since the floor has not risen yet. At q the block's count and digest no
  longer match, so the PageOut changes nothing: the id stays inline with the
  rest of the block, and the page is an orphan. No one re-issues it as such.
  The next compaction that takes the block pages it as it then is, under
  another digest and so another name.
- One whose id falls in the block but lands after q is at or below the floor.
  Replay rejects it, and its writer's lookup finds the page without it:
  ABSENT, which is final.
- Ids in newer blocks are not affected.

A copy of a record can also land after its id was paged, on one object too. A
writer whose append lost a race probes the object (with tail reads off), and a
replace that made it longer reads as an append (`AtomicFileLog`: a tail a
probe found continues another if the object did not shrink). The writer then
resends the same record without reading. If that replace paged the record's
id, the copy lands below the floor, where replay rejects it without looking,
and the writer's lookup finds the original in the page. Only the floor keeps
replay from judging the copy: the TLA+ switch `floorgap` (admission above H)
reports such a commit failed although its first copy applied.

So a page holds every id that applied in its range, and none that did not.

The pages tile (H, F] in the order their records landed: page i holds the ids
in (F_{i−1}, F_i]. A page's node may reach below the floor it was sealed at,
into the nodes of the pages before it (after a PageOut the remaining blocks
merge into a parent), so a page holds the ids above the page before it, not
every id of its node.

## GC with pages

`AdvanceHorizon(w)`:
1. drops every page whose top is at or below w, raising H to each one's `maxTs`;
2. drops or cuts the inline blocks at w, then merges as the rule says. This is
   only reached when w ≥ F, for example with a retention below A, as the
   fuzzers' retention-0 writers have;
3. sets F = max(F, H).

A page that straddles w is kept whole, so the ids it holds below w stay known.
Replay never rewrites a page.

H rises to a dropped page's newest id, not to its top. An id stamped above
that id and at or below the top lies in (H, F] but in no page: nothing applied
there, and nothing can (below).

## Lookups and the commit loop

```
contains(q):                         # tri-state
    if q > F:           return inline.holds(q)
    if q > H:
        p = the oldest page whose top is at or above q
        if p is None or q > p.maxTs:
            return false                                  # above a page's newest id
        throw PagedOut(p)                                 # the runtime fetches it
    throw DedupHorizonExceeded
mayApply(q) = q > F and not inline.holds(q)               # replay never fetches
```

An id in (H, F] above every page lies above the newest id of a page GC
dropped, at or below its top. No record with such an id applied, and none can,
so the set answers absent without a page (the TLA+ model's `absentpage`
switch, spec/tla/README.md "Paging the committed set"). The same holds for an
id above the newest id of the page whose range holds it, which the reference
carries (`max_timestamp_ms`): the set answers absent without fetching it. So a
page that is missing when a lookup fetches it was dropped by a GC that raised
H past the id, and reading again finds the id unknown.

- **Minting** is after the floor the writer read (LOG.md): `newUuidV7After(F)`,
  F ≥ H. A writer whose clock is behind still commits.
- **A replace with a record**, whose GC record stays below its own id (LOG.md),
  keeps its PageOuts below its own id the same way: it seals only blocks whose
  top is below its id's stamp.
- **`landed`**, the commit loop's judgment of its record (LOG.md "The commit
  loop"), catches `PagedOutException`, fetches the page through the provider's
  page store, and answers from it. The runtime caches the last pages it read
  by name, since they never change. A get that fails fails the lookup; it is never
  read as "absent". The lookup then falls under the failure rules as any read
  does (LOG.md §"Failures"): unknown if a write may have landed, else
  rethrown. A page that does not exist is another case: GC dropped it and its
  compactor deleted it, so the replica is stale, and the runtime reads again
  (Deletion, below).
- **Callers outside the commit loop** (the tri-state lookup, LOG.md) ask the
  runtime (`LogRuntime.committed(replica, id)`), which resolves pages the same
  way. `CommittedSet.contains` alone throws `PagedOutException`, since the set
  holds references, not pages.
- **Exceeding A.** An id at or below F whose record is not in its page, or
  that no page holds, is REJECTED (`BEYOND_FLOOR`), since replay rejects that
  record from then on; the catalog sends the record again under a new id,
  minted above the floor of the read that rejection carries.
- **P3's caveat goes away within R.** P3 notes that a view whose checkpoint
  already holds the record cannot say whether it applied once GC drops the id.
  Within R, the page says.

**Readers that never look.** A reader that does not look ids up, such as a
query engine loading tables, holds the inline blocks (replay needs them) and
the references, and fetches no page. Paging is the mode that leaves the old
ids out. Only a service wants every id of a long window, and it keeps its own
store outside the log. The REST spec's `Idempotency-Key` is one case: a UUIDv7
reused for one operation's retries over an advertised lifetime
(`idempotency-key-lifetime`, such as 30 minutes or 24 hours). The server must
answer a retry with the operation's final response, a 409 included, which the
committed set does not record. Iceberg's own writers recover from the table
instead: Flink keeps `flink.max-committed-checkpoint-id` and Kafka Connect
`kafka.connect.commit-id` in the summaries of the snapshots they commit.

## Compaction: when and how to page

Paging is a policy of the compactor, not a protocol rule: replay accepts any
PageOut that passes its checks. Before it writes, a compactor:

1. applies its own GC to its view, so it does not page ids about to be dropped.
   It therefore pages only ids above now − R, and pages nothing unless the
   retention exceeds the admission window (R > A);
2. while the inline set exceeds T (1 MiB), takes the oldest block if it is not
   the newest and its top is at or below its ceiling, min(now − A,
   timestamp(own id) − 1) (now − A for a compaction with no record of its own);
3. for each block taken, puts the page (below), then adds the
   `PageOut(node, count, digest)` to its write. A put that fails stops it: that
   block's PageOut is not sent, nor any after it.

The PageOuts go into the write as follows:

- **One object** (`AtomicFileLog`): the write is `[checkpoint][gc][page-outs][record]`,
  or `[checkpoint][gc][page-outs]` for a compaction after the commit.
  - The checkpoint is the replay of the version it replaces, still holding the
    blocks, as I11 and `CheckpointRoundTrip` require.
  - The next compaction's checkpoint omits them, one compaction later (1,000
    records at the default count).
  - On CAS-only stores, every commit is such a write.
- **Checkpoints apart** (`compact()`, LOG.md "Compaction"):
  1. append the GC record and read through it;
  2. replay, and seal on the result: put each page, append its PageOut, and
     read through the last;
  3. `putCheckpoint`, which omits the paged blocks;
  4. `trim`;
  5. delete the pages the GC records of its replays dropped, and sweep.

  Each step is safe to repeat or abandon. A PageOut that lands twice changes
  nothing the second time. On the segmented log the PageOuts are blind
  appends, and one before the last may land void, past its segment's end
  (LOG.md §"Failures"): it seals nothing, and its page is an orphan.

**Page objects.**

- **Name.** A page is named by its node and digest,
  `<level>-<index>-<digest hex>`. The format carries no location: the
  provider's page store places a name, `AtomicFileLog` at
  `<log location>.committed/<name>`, so a log that moves takes its pages along
  under the same names.
  - Every compactor that seals the same block writes the same bytes to the
    same name, whatever position it read, so racing compactors' PUTs agree.
    The body is therefore a function of the log and the block alone: one
    block can be sealed from two floors (a PageOut of the block before it
    raises F to that block's top, a GC that drops the block before it raises F
    only to its newest id), so a body that recorded the floor below it would
    differ under one name (`TestCommittedSetBlocks` checks the bytes).
  - Different contents never share a name, so a page cannot be overwritten
    with bytes its record does not describe.
  - A put is atomic: a reader finds a name's whole bytes or no page, while
    another compactor puts the same name or after one crashed putting it
    (`PageStore.put`). `AtomicFileLog` creates a page only if it is absent,
    in one conditional write (a CREATE, which on Azure is one Put Blob of a
    Block Blob), and a put that finds it there succeeds; it never writes a
    page in place ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md) "Pages").
- **Body.**
  `CommittedPage { min_reader_version, log_id, level, index, packed_entries }`.
  - A reader checks the log id, the node and the digest, and fails the lookup
    on a mismatch.
  - The references give the range of ids it holds: from the top of the page
    before it to its own top.
- **Deletion.**
  - A page may be deleted once a GC record that drops it has landed. A reader
    still holding an older replica then finds the page missing, reads again,
    and finds the id at or below H (UNKNOWN, as it would have been) or above
    every page (absent, as in Lookups). On a log whose reads may lag, that
    read may not fall behind the view the lookup was for: a commit's floor
    moves to it first. An older view could predate the paging and the record
    alike, and the commit would look unapplied: a conflict reported for a
    commit beyond the floor, or one that applied
    (`TestSharedLogPaging#aReadAfterAMissingPageDoesNotLagBehindTheViewItsLookupWasFor`).
    In a correct log only a stale replica names a missing page. Giving up
    instead would report UNKNOWN; that is not wrong, but it is less than
    reading again finds for an id above the page's newest (the TLA+ switch
    `missingfail` breaks only `UnknownExplained`).
  - The compactor whose write drops a page deletes it, best effort, after its
    write lands: every page the GC records it replayed dropped, whether the
    checkpoint named the page or a PageOut after it did
    (`CommittedSet.Builder.droppedPages`;
    `TestSharedLogPaging#aCompactionDeletesAPageItsGcDropsThoughOnlyARecordNamesIt`).
- **Orphans.** These are pages whose PageOut was refused, never sent, landed
  void, or lost in a crash. They are swept by one rule: an unreferenced page
  whose node ends at or below the current floor can never become referenced,
  since a PageOut must name the oldest block above the floor. A sweep lists the
  prefix and deletes those: the runtime's, after each write that sealed or
  dropped a page; `LogRuntime.sweep(replica)`, from any replica however stale;
  and the maintenance call `LogCatalog.deleteOrphanPages`, which also deletes
  the catalog's orphaned snapshot pages ([SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md)
  "Page GC"). A store that cannot list is not swept.
  - It never deletes a page whose record may still land, because such a page
    is above the floor.

**Pages hold commit ids only.** Ids and a table's snapshots differ in lifetime
and in key. Ids live the retention, catalog-wide, ordered by time. Snapshots
live until expiry, or as long as a tag holds them, per table, ordered by
sequence number. A page of both would be held by its longest-lived entry, so
they page into separate objects: snapshots page by
[SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md), under the same rule that replay
never reads a page. Snapshot paging needs no PageOut: a table's blocks seal by
its sequence numbers, which are state, not by a clock, and the root keeps each
sealed block's live ids, so expiry's holes need no rewrite. Ids are not
grouped by table: the log does not know what a record touched, since
intentlog-core holds nothing of Iceberg. The table's history serves that
purpose instead. A data commit's snapshot id found in any table it touched
proves the whole transaction applied (LOG.md, the writer's second oracle), for
as long as the table keeps the snapshot.

**The SPI.** `SharedLog.pages()` is the log's `PageStore`, or null where the
provider stores no pages; the runtime then never pages. `PageStore` has
`put(name, bytes)`, `get(name)`, `delete(name)` and `list()`, by name.
- `AtomicFileLog` implements it on its FileIO, beside its object; listing, for
  the sweep, needs `SupportsPrefixOperations`.
- `SegmentedLog` and `StreamLog` use their catalog object's (`AtomicFileLog`'s).
- `InMemorySharedLog` implements it on a map, with hooks for the fuzzers: a
  page missing, a get that fails, a put that lands but whose reply is lost.

## Why it is safe

- **No record applies twice.** `mayApply` admits only ids above F, where the set
  is exact in memory. F only rises, and it rises only by sealing ids the set
  holds.
- **No commit is misreported.**
  - A lookup answers from memory above F; from a page whose digest replay
    checked against the set it sealed, in (H, F]; or UNKNOWN at or below H.
  - A page that cannot be read is an error, never "absent".
  - An id in (H, F] that its page lacks cannot apply again, so ABSENT is final.
- **Every checkpoint is the replay of the log (I11).** The blocks are a
  function of the inline ids. Those ids, the pages, F and H are functions of the
  records, in order. PageOut's checks read only the set where it lands.
- **Pages are never wrong, only missing.** A page's name and body carry its
  digest, and replay seals only a block whose bytes have that digest.

## Wire format

```protobuf
message CommittedTransactions {
  fixed64 highest_dropped_timestamp_ms = 3;    // H
  fixed64 floor_ms                     = 4;    // F; absent: H
  repeated CommittedPageRef pages      = 5;    // (H, F], oldest first
  repeated CommittedBlock blocks       = 6;    // above F, oldest first
}

message CommittedBlock {
  uint32 level          = 1;
  uint64 index          = 2;
  bytes  packed_entries = 3;   // newest first; the first gap from the node's top
}

message CommittedPageRef {
  uint32  level            = 1;   // the sealed block's node: its top is the floor
  uint64  index            = 2;   //   the page raised, the newest timestamp it holds
  uint32  count            = 3;
  fixed64 max_timestamp_ms = 4;   // its newest id's: the horizon when GC drops it
  bytes   digest           = 5;   // with the node, the page's name
}

message CommittedPage {           // a function of the log and the block alone
  int32   min_reader_version = 1;
  bytes   log_id             = 2;
  uint32  level              = 3;
  uint64  index              = 4;
  bytes   packed_entries     = 5;
}
```

These are the envelope at reader version 2 (`LogEnvelope.SUPPORTED_READER_VERSION`;
log.proto is the schema of record). The format explorer decodes them.

## Sizes

At a retention of 30 minutes and 11 B an id. The paged inline figures are what
the policy keeps: ids within A, up to one block more (≤ 720 KB) where the line
at A falls inside a block, and no paging below T = 1 MiB.

| Commits/s | Set | Checkpoint, unpaged | Inline, A = 5 min | Inline, A = 1 min | Pages |
|---|---|---|---|---|---|
| 1 | 1,800 ids | 20 KB | 20 KB (never pages) | 20 KB | none |
| 10 | 18,000 | 200 KB | 200 KB (never pages) | 200 KB | none |
| 100 | 180,000 | 2 MB | about 1 MB (pages down to T) | about 1 MB | 1-3 |
| 1,000 | 1.8 M | 20 MB | 3.3-4 MB | 0.7-1.4 MB | about 25-50 |
| 10,000 | 18 M | 200 MB | 33 MB | 6.6-7.3 MB | about 250-550 |

At 1,000 a second, about one page is written every 33-65 s. A compaction copies
the inline blocks' cached bytes and the references. A fresh read fetches the
checkpoint without the pages.

## Code

| Where | What |
|---|---|
| `CommittedSet` (intentlog-core) | Blocks on the grid, each of runs with its cached bytes and digest; the page references, F and H. `pagedOut` (replay of a PageOut), `sealable` (the page a compactor would write of the oldest block), `contains` (throws `PagedOutException`), `mayApply` (above F); its builder lists the pages the GC records it applies drop (`droppedPages`) |
| `Replay` | Applies a `PageOut` as it applies an `AdvanceHorizon`: wherever it lands, with no id, not counted as an intention record |
| `org.intentlog.wire` | `LogEnvelope` (the records and the set at reader version 2), `CommittedSetCodec` (the whole set from scratch: the reference the incremental set must match byte for byte; page names and digests), `PageOut`, `PageRef` |
| `LogRuntime` | Mints after F on `RuntimeConfig`'s clock; the paging policy in both compactions (`page`); `landed` and `committed(replica, id)` resolve a `PagedOutException` through `pages()`, keeping the last 4 pages read and the last 64 names put; deletion after GC and the sweep (`sweep(replica)`) |
| `RuntimeConfig` | `admissionWindowMs` (A), `pageThresholdBytes` (T), `committedRetentionMs` (R): the catalog's `fileio.catalog.committed.admission.ms`, `.page.threshold` and `.retention.ms` (`LogCatalogProperties`) |
| `PageStore`, `SharedLog.pages()` | The SPI: `AtomicFileLog`'s on its FileIO, `InMemorySharedLog`'s on a map with fault hooks (`PageFault`) |
| `LogCatalog.deleteOrphanPages` | The maintenance sweep of the catalog's committed-set and snapshot pages |

## Testing

The cases that matter sit at the marks: ids just above and below F and H,
ids inside the block a PageOut is sealing while it is in flight, and pages
that lose a race. Writers minting from a clock reach them only by chance, so
the tests draw stamps against the marks instead.

**Stamps drawn against the marks.** A generator draws each id's stamp from
regions defined by the log it will land in. Each region's expected outcome is
a function of the marks where the record lands, which the reference model
computes:

| Region of the stamp | Replay | The writer's lookup |
|---|---|---|
| above the newest id (the usual case) | applies | COMMITTED |
| in the same ms as another id | applies (the random bits differ) | COMMITTED |
| inside the newest block, below the newest id | applies, may split the block | COMMITTED |
| inside an older inline block, above F | applies | COMMITTED |
| inside the block an in-flight PageOut seals | applies if it lands first, and the PageOut then changes nothing | COMMITTED |
| at F, or in (H, F] | rejected | ABSENT, from the page, final |
| at H, or below it | rejected | REJECTED if no write of it may have landed, else UNKNOWN |
| a copy of an id that applied, in any region | rejected | COMMITTED, the original |
| far ahead of every clock | applies | COMMITTED |

A writer mints from the drawn stamp: the runtime mints from `RuntimeConfig`'s
clock, and the test sets it just before the writer stages. The last row checks
only that a stamp far ahead breaks no oracle; nothing bounds stamps (errata D21
(commit stamps unbounded)).

**The set against a reference.** `TestCommittedSetBlocks` walks adds, builds,
GCs, PageOuts and decodes at block sizes N from 1 to 2^16, against a reference
that encodes the whole set from scratch (`CommittedSetCodec`), with the pages
the walk wrote as its page store. Adds draw their stamps by region, and a
PageOut is computed on an earlier version of the set than the one it is
applied to, so stale PageOuts are the norm. It checks:
- the blocks are the rule's: the maximal nodes holding at most N of the ids
  above F;
- the same bytes from any history: decoded, folded, replayed, or built after
  every record or after batches;
- a PageOut applies exactly when the reference's block is still the one its
  page holds (node, count, digest), and otherwise changes nothing;
- admission and lookups (tri-state, with pages) agree with the reference, and
  every page a set references holds exactly the ids that applied in its range.

Every suite runs with N = 16 (surefire's `intentlog.committed.block.ids`; 4 in
the catalog module, whose catalogs hold a few dozen ids), so blocks split and
merge throughout. `TestReplay`, `TestSharedLogPaging` and
`TestAtomicFileLogPaging` hold the runtime and each provider to the cases
above one at a time: a compaction pages the blocks older than A and keeps its
PageOuts below its own record, a lookup reads its page, a copy of a paged
record is rejected unjudged, a page deleted since the read sends a lookup to a
fresh read, a GC record keeps a page that straddles its watermark, a sweep
deletes only unreferenced pages below the floor. `SharedLogContract` holds
each provider's page store, and the format explorer has a scenario of a write
that pages.

**The commit-protocol fuzzers** (`CommitProtocol`, run by
`TestMemoryCommitProtocol` and `TestAtomicFileCommitProtocol`). Time is the
schedule's: each step advances a clock by an amount drawn, and each commit's
stamp is drawn by region against the marks of the log as it starts (the table
above, and just above the floor). A log may be prefilled with 24 or 48 records
stamped over the recent past, so that its set spans blocks. Runs that page do
so at A of 0 or 100 ms (at 0 no ceiling binds: every block but the newest ends
below the newest id) and T of 0 or 256 bytes, with compactors whose retention
is above A (a compactor at retention 0 pages nothing: its own GC drops what it
would page; GC writers at retention 0 still cut blocks). A compaction may be
split around its PageOuts: `SPLIT` reads at a position p and puts the pages it
would seal, and `LAND` lands its PageOuts at a later position q, or crashes
after some or none of them. Between p and q the schedule runs other steps:
commits with stamps drawn into the paged block, GC records that cut it,
another compactor's PageOut of the same block (the same page, put again), and
copies of records and PageOuts. `SWEEP` runs `LogRuntime.sweep` from a
writer's replica, however stale, or a fresh one; `LOOKUP` runs
`LogRuntime.committed` for any id that landed, through such a replica. A
commit's, compaction's, split's and lookup's page requests meet faults: a put
fails or lands with its reply lost, a get fails or finds no page once or
always, deletes and listings fail (`LogHarness.PageFault`; on one object,
`InMemoryAtomicFileIO`'s plain-request faults on `.committed/`). In runs that
page, a quarter of the commits have their read back preempted by a whole
compaction (on one object, by the next writer's commit), their stamp in the
oldest block and its page reads faulted more often, so that a commit's id is
paged after it applied and before it learns so. In half the runs the writers,
a writer that preempts another and the compactor are processes configured
apart, each with its own retention, A, T, reads and compaction rule, so one
may seal what another's A keeps.

The oracles, beside the protocol's own (no copy applies, and no outcome is
misreported):
1. **A PageOut whose block changed between p and q changes nothing.** The
   state, the set, F and H are equal before and after it, as for a duplicate.
   One whose block is still the oldest and not the newest seals it and changes
   nothing else.
2. **A landed PageOut's page exists**, with its digest, until a GC record
   drops it, whatever sweeps ran before or after it landed, and it holds
   exactly the ids that applied in its range. A sweep cannot break this: a
   PageOut can only apply while its block is above the floor, and the sweep
   deletes nothing above it. After every step the set is the history's: the
   inline ids exactly those applied above F; the pages in order in (H, F], each
   existing and holding the block its reference names; every id applied in
   (H, F] in a page; and the set's bytes those `CommittedSetCodec` encodes of
   its ids, marks and pages.
3. **A sweep finds every orphan it may delete, and only those.** Against the
   view it acted on, it deletes every unreferenced page whose node ends at or
   below the floor, and no other page. An orphan above the floor (a refused
   PageOut's, whose block is still inline) stays until the floor passes it. A
   compaction deletes the pages its GC record dropped.
4. **Orphans are collected.** At the drain, once every delayed append and
   PageOut has landed, a final GC at the newest stamp (retention 0) raises H
   and F past every page, and a sweep leaves the page store empty. Every
   orphan, from a refused PageOut, a split block, a GC cut or a crash after
   the put, is gone.

Beside these: a lookup finds an id only if it applied, misses it only if the
replica had not applied it (nor ever will, at or below its floor), and fails
only after a page fault; a commit nothing raced, on a log that did not fail,
commits (the solo rule); a commit is rejected `BEYOND_FLOOR` only if its stamp
is A older than some clock that compacted, and a floor above the horizon is at
most the latest clock that compacted less its own A; and a whole compaction
with no fault seals exactly what the paging rule, run by the fuzzer on the set
after its GC, seals (a prefix of it on the segmented log, whose blind PageOuts
before the last may land void).

`fuzz/mutants/paging.sh` calibrates the fuzzers: the TLA+ switches below, and
mistakes the Java could make that the model has no switch for (no merge after
a PageOut, GC keeping pages, a paged id read as absent, no deletion after GC,
a ceiling without A, paging past the threshold or once, a compaction that
deletes only the dropped pages its first view's checkpoint named). Every
mutant the fuzzers can reach fails one of them. Two cannot be reached: no
compactor proposes the newest block, so only a forged PageOut reaches that
check (`TestCommittedSetBlocks#theNewestBlockIsNeverSealed` forges one), and
replay admits through the set's builder, whose admission test is the one the
fuzzers reach, not the built set's.

**TLA+.** `SharedLogCommit.tla` and `CatalogCommit.tla` carry the floor:
admission, where the horizon is knowledge. PageOut is an action, and so are
the page's put, which comes first, and the sweep. Paging's properties are
`PagesExist` (oracle 2's first half) and `PagesExact` (every page holds
exactly the ids that applied in its range). Each bug switch breaks a property
(spec/tla/README.md, "Paging the committed set"):
- replay admits ids at or below F (`floorgap`): on a shared log, a late id
  applies below the floor and its page lacks it (`PagesExact`), and a copy of
  a blind append applies twice (`ExactlyOnce`); on one object, a copy is
  judged instead of being found in its page (`HonestFailed`);
- a missing page reads as absent (`absentpage`): a misreport (`HonestFailed`);
- PageOut without the digest check (`nodigest`): a page that lacks an id its
  record sealed (`PagesExact`). On one object it cannot happen, since a CAS
  lands only on the version its PageOuts were computed on;
- the sweep deletes an unreferenced page whose node ends above the floor
  (`sweepabove`): a PageOut in flight then names a missing page (`PagesExist`);
- minting below F (`mintH`): spurious rejections (`SoloCommits`; on one
  object, a CAS whose own record is rejected);
- on one object, a CAS's PageOuts not kept below its own record (`pageown`):
  the CAS rejects its own record (`CasAppliesItsRecord`);
- a lookup that finds its page missing gives up rather than read again
  (`missingfail`): an unknown outcome a fresh read would have settled
  (`UnknownExplained`).

The model's oracle matrix (spec/tla/README.md, "The oracles, with paging")
says which Java check catches each switch:
- `CheckpointRoundTrip` checks on every write that each page the catalog
  references exists, belongs to the log, holds the block its reference names,
  and has its ids in order in (H, F] (`assertPagesExist`, `pagesProblem`).
  Replay never reads a page, so without it the catalog fuzzers would miss a
  sweep that deletes a page in use;
- its rule that a compacting commit's own record applies if it holds also
  covers writes that carry PageOuts, which the catalog fuzzers' other oracles
  miss when the commit was raced;
- the commit-protocol fuzzers' solo rule catches minting below the floor,
  which costs only spurious rejections;
- the race property's schedules page: with one operation per writer, nothing
  would.

**The catalog fuzzers.** `TestCatalogFaultProperties` draws writers that page
(A = 0, T = 0) and writers' clocks off by a few ms or a few hundred either
way, or 100 s ahead (`LogCatalog.clock`), and its read faults reach page
reads. `TestCatalogRaceProperties` draws paging (with GC: the racers page and
A drops their pages) and clock offsets; its setup's clock is a minute behind,
with filler commits, so a racer seals the setup's blocks before A writes. With
`-Dintentlog.test.paging=true`, every `LocalCatalogMode` catalog pages at
A = 0 and T = 0. A catalog pages only when a writer that pages, keeps ids and
compacts commits, so the catalog fuzzers reach fewer of the paging mistakes
than the commit-protocol fuzzers: those that need two writers that page
racing, or a commit's lookup through a page, the commit-protocol fuzzers
catch.

## Measurements

**The set in blocks.** `CommittedSetBench` on the dev box (2026-11-04: sets of
180,000 and 1.8 million ids over 30 minutes; the one-blob set, then the set in
blocks): a lookup of an old id 345 µs and 5.3 ms, then 76 and 7 µs (its block,
not the whole set, is scanned); of an absent id 232 µs and 2.2 ms, then 6 and
62 µs; a GC and the checkpoint after it 1.2 and 12.4 ms, then 0.9 and 4.7 ms;
a fold of 64 ids 6.6 and 6.4 µs, then 7.4 and 9.4 µs; the checkpoint after a
fold 0.28 and 4.3 ms, then 0.30 and 4.7 ms (within the run-to-run error); a
decode 0.3 and 2.3 µs, then 0.6 and 4.5 µs. The folds are with a block's
count bounded by its bytes (every entry takes 11 bytes or more); counting the
newest block by scanning it cost 88-112 µs a fold. `IngestFoldBench` (the i1
capture at 1,000 records a second, the set at its steady state) showed no
difference beyond the dev box's run-to-run spread, which reached 2x between
runs of one build.

**Paging.** The ingest benchmark's `committed` = `page` pages as the runtime
does after each compaction's GC (`admission_s`, `page_threshold_bytes`);
campaign `i11-paging` compares keep, page and discard (no set at all) at
1,000 a second's steady state. Measured 2026-11-05 (the `cap-i1` capture's
139,135 records at 1,000 a second, the set prefilled to its 30-minute steady
state of 1.8 million ids, a compaction every 100 records; one run each on the
dev box, lab `compactions` and `windows`): at A = 5 min and T = 1 MiB, paging
holds the inline set at the ids inside A, 3.4 MB at the median compaction
(keep: 19.8 MB), and the checkpoint at 4.1 MB (keep 20.4 MB; discard 0.65 MB).
A compaction encodes in 16 ms (keep 21.6, discard 14.4; p99 30, 32 and 25) and
its checkpoint decodes in 4.4 ms (6.6, 3.8). The first compaction sealed the
prefill's 35 pages in 80 ms, the run's slowest; then one page every 33,000
records or so (a block at this rate spans 33-65 s), 37 referenced at the end.
Ingest with its compactions ran at 5,331 records a second (keep 4,158,
discard 5,971); folding alone at 44k (keep 49k, discard 50k; one run each,
within the dev box's spread). Every run reached the state of the log as
captured: the floor rejected nothing a 5-minute window admits.

The contention benchmark's `LatencyFileIO` lists at a read's latency (counted
as catalog-bench bench-core's `Requests.lists`), so its catalogs page and
sweep; catalog-bench's `TieredFileIO` counts page requests as their own class
(`page`).

## Alternatives considered

- **Pivots chosen by the sealer** (any timestamp, recorded in the PageOut).
  The record would make them deterministic, but concurrent sealers would then
  propose different pages: refused PageOuts and orphans. The inline set would
  also have no stable blocks for a checkpoint to copy. The grid makes every
  sealer propose the same page.
- **Blocks opened as ids arrive and never merged.** This is simpler to
  maintain, but the blocks then depend on the order of adds and on where
  replay's builds fell, so two replicas at one position could write different
  checkpoints (I11).
- **Spans from an estimated rate** (a block's span set from the last block's
  density). This is history- and window-dependent, and a burst overfills a block
  until its span ends. Splitting by count bounds every block.
- **Seal first, then page.** One record raises the floor and freezes the ids,
  and a later one names the page, so no digest is needed. It costs two writes
  and a read between them for every page. Refusals only happen when a late id
  lands in a block the sealer has just read, which is rare, so one record with
  a digest is cheaper. Sealing first and leaving the page to any reader to
  write later is not an option: the ids would leave the checkpoint before a
  page held them, and a crash in between would lose them, unless they stayed
  inline until a second record confirmed the page, which is this alternative.
- **A tree of references** (pages of references, so the checkpoint holds a
  few). One level suffices. A page holds N/2 to N ids, so at 1,000 a second
  the references number 23-46 for 30 minutes (A = 5 minutes) and 330-660 for
  6 hours (13-26 KB). Pages never overlap, since no id lands at or below F,
  so a page never needs an overlay. (Snapshot pages face holes instead: expiry
  removes snapshots from sealed history and tags keep old ones, which
  SNAPSHOT_PAGING.md answers with the live ids its root keeps.) A level would
  come with a new reader version, when one is needed.
- **A lossy set** (a filter, truncated ids). It could report a record applied
  that was not, and drop it.

## Open questions

- **A's and R's defaults** (5 minutes, provisional, and 30 minutes), which the
  experiments sweep, and whether the runtime should derive A from the commit
  durations it observes (errata D16 (retention, admission not derived)).
- **Pages for logs without an object store.** The one-object, segmented and
  stream logs keep pages beside their catalog object. SQS or a ledger would
  keep them in its archiver's object store (LOG.md §"Providers").
- **The sweep's cadence.** A compactor sweeps after each write that seals or
  drops a page, by listing the pages' prefix, and an operator runs
  `LogCatalog.deleteOrphanPages`. Whether the runtime should track the orphans
  it made, for stores that cannot list, is open.
- **A bound on stamps** (errata D21 (commit stamps unbounded)). The floor
  follows the oldest block, not a clock, but a compactor's ceiling, now − A,
  does: one whose clock is far ahead can seal every block but the newest.
