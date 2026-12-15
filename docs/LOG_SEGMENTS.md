# Catalog log segments

The segmented log, the catalog's log on Azure (`fileio.catalog.log` = `azure-append`): a catalog
object, which holds the checkpoint and installs segments, and segments that writers append to
blind. [AZURE_LOG.md](AZURE_LOG.md) is what is particular to Azure, and
[AZURE_LOG_FORMAT.md](AZURE_LOG_FORMAT.md) specifies the format and protocol.

## Summary

The catalog stays one object at `<warehouse>/catalog`, read and written through
atomicio, in format 3's framing ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md)). Its records
move out to segments. A segment is an append-only object of a segment store (Azure
Append Blobs; `InMemorySegmentStore` in tests), which writers append to blind.
- **Installs.** Records in the catalog object install segments in a total order. Each
  Install sets its segment's record limit K. Installs may run ahead, so several
  segments can be open at once. An Install is never valid in a segment.
- **Ends.** A segment ends at its Kth record, or earlier at a seal frame inside it.
  Both are in the segment's own order:
  [Why a segment's end is in the segment](#why-a-segments-end-is-in-the-segment). A
  segment's records follow the previous segment's, so they count only once it has ended.
- **Appends.** A writer appends a record to any open segment, or copies of it to
  several. The first copy in the log decides its outcome.
- **Compaction.** One CAS replace of the catalog object writes a checkpoint whose
  position says where in the segments replay resumes.

The catalog object says which log a catalog keeps (format 4, which a client without a segment
store refuses) and where its segments are (D13), so a client needs only credentials for them;
every frame, the catalog object's and the segments', is checked; an append tries a bounded
number of segments; and a named segment's TTL counts from its retirement.

To the runtime this is a log of blind appends and separate checkpoints that reads by position
(`Capabilities(true, false, false, true, maxRecordBytes, true)`), so the commit loop,
compaction, GC and paging are the runtime's own. The runtime takes a void append as a lost
race (D4).

## Objects

| Object | Where | Format | Written by |
|---|---|---|---|
| Catalog object | `<warehouse>/catalog` | format 4: format 3's header, checkpoint frame and record frames, with segment records | atomicio: an Install by a conditional append, a checkpoint by a CAS replace |
| Segment | `<prefix>/<log id>/<name>`, under the catalog object's prefix (D13), or the location its Install names | segment frames (below) | blind appends through the segment store |
| Page | `<warehouse>/catalog.committed/` | the one-object log's ([COMMITTED_PAGING.md](COMMITTED_PAGING.md)) | a conditional create |

Where the catalog object's store takes no append at its location, an Install is a replace
conditioned on the version it read, writing that version's bytes and the Install's frame, of
the same incarnation: the object the append would have left, so tail reads continue across it
(ATOMIC_FILE_LOG.md "Operations"). On Azure the catalog object is such an object, a Block Blob
that each change replaces with one conditional Put Blob (AZURE_LOG.md "The design"; errata D58
(Block Blob catalog object)).

`<prefix>` is the catalog object's (D13). The log's creator writes the prefix it was given
(`fileio.catalog.log.location`) after the checkpoint's position, and every checkpoint restates
it, unless it is the default every client derives from the catalog object's own location: on
Azure, the object's Blob URL with `.segments` appended. Then the object records nothing, and a
client reads the segments at the default. A client given another prefix uses the object's, and
warns that its own is ignored; one given none needs no prefix to open a log, only to create one
where no default is derived. An entry that names a location (a URL in the segment store,
`SegmentStore.nameAt`) finds its segment there, not under the prefix: a log never writes one,
but a migration that moves the prefix would write them for the segments it leaves at the old one
(not built: [Later](#later)), so they are read, appended to, sealed and deleted where they are.
A location the store can't reach (an account the client has no credentials for) fails the read
rather than read under the prefix. A segment's name is `seg-<ordinal>-<nonce>`, with a fresh
nonce (D8), and its object is under the log's id, `<prefix>/<log id>/<name>` (D12): every
catalog object of the log holds the id in its checkpoint, so no entry carries it, and logs whose
catalogs were given one prefix keep their segments apart. Only an installer creates a segment,
and only before it sends the Install. A writer that finds a segment missing never creates it. A
catalog object holds segment records only when the log keeps segments. A log without a segment
store writes format 3.

## Records

Four bodies of `LogRecord`'s oneof (log.proto) are the segmented log's provider records:
`SegmentedLog` reads them from the catalog object and leaves them out of every view, and
replay refuses one in a view.

```proto
// Installs segment `ordinal` after the last installed one. Replay of the catalog object takes
// it only if `ordinal` is the last installed one plus 1, or, as the first Install
// after a checkpoint, the ordinal of the checkpoint's position.
message InstallSegment {
  uint64 ordinal = 1;
  string name = 2;      // seg-<ordinal>-<nonce>, under <prefix>/<log id>/ (D12)
  string location = 3;  // optional: a URL in place of prefix + name
  uint64 limit = 4;     // the segment ends at its limit-th record, or earlier at a seal (D2)
}

// A segment a checkpoint covers wholly, kept until its segment is deleted.
message RetiredSegment {
  uint64 ordinal = 1;
  string name = 2;
  string location = 3;  // its Install's: the only reference to it once the Install is gone
  bytes end = 4;              // the position after its last record, in it: required (SG11)
  fixed64 retired_at_ms = 5;  // the compactor's clock when it retired it
}
```

A Retired entry keeps its Install's name and location because a checkpoint drops the
Install: from then on the entry is the only thing that says where the segment is, and the one
reference a deletion can follow without listing, while a listing of the prefix can't find a
segment at another location at all. It keeps the segment's end for the same reason: with the
Install gone a reader no longer knows the segment's K, and the segment itself may be deleted, so
the entry is the only thing that says where the segment ended, which voids a late append there
(SG11).

`LogRecord.body` holds them as `InstallSegment install_segment = 5`, `RetiredSegment
retired_segment = 6`, `bytes checkpoint_through = 7`: the position the catalog object's
checkpoint covers, the frame right after the checkpoint, and `string segment_prefix = 8`: where
the segments are, the frame after that, absent at the default (D13). None carries an id, nor the
log's id, which the checkpoint holds. A checkpoint is opaque to its log (the SharedLog contract
writes them without a `through`), so the catalog object says where its checkpoint is; the
runtime checks the `through` it wrote against it. A catalog object is the header, the checkpoint
frame, `checkpoint_through`, `segment_prefix` unless it is the default, the Installs from the
checkpoint's segment on, then Retired entries. A `segment_prefix` anywhere else is void.

**Segment frames** are records and seal frames:

```abnf
segment = *frame
frame   = record / seal
record  = varint body trailer   ; varint length n > 0, then a LogRecord's n octets
seal    = %x00 trailer          ; ends the segment, taking the rest of its limit
trailer = ordinal crc           ; the segment's ordinal (u64le), CRC32C (u32le) of all before
```

A seal frame is 13 bytes. Every frame after a segment's end is void. Appends carry no
condition: there is no byte bound (D2). Each frame is one block of the store, and
before its end a segment holds fewer than K frames, all records. So a seal frame
always fits if K is at most the store's block limit B (50,000 on Azure), and if K − 1 of
the largest frame and a seal frame fit the store's largest object. A segment's K is its
installer's, and a writer's records land in segments others installed, so the largest
frame must leave room for a seal at any K a writer may set: it is the smaller of the
store's largest block and a (B − 1)th of its largest object less a seal frame, whatever
K the writer sets itself. A log checks K against B when it opens, and installs no
segment past B (SG8). Sized by its own K instead, a writer with a small K would send records
that fill, before its Kth record, a segment a writer with a larger K installed, with no room
left for a seal frame: the segment would never end, and the log would stop there
(`TestSegmentedLog#aSmallLimitsRecordsCannotFillALargeLimitsSegment`, mutant `kbound`).

**Positions** are the end of the last record read, or a checkpoint's position when no
record follows it:

```abnf
position = ordinal records offset ; ordinal u64be, records u64be, then the store's bytes
```

`records` counts the segment's records before this point, which is what the limit counts.
`offset` is the store's encoding: a big-endian u64 byte offset on Azure. Only the provider reads
a position. The runtime compares positions for equality, and the provider orders them by
`(ordinal, records)`. The catalog object's `checkpoint_through` carries the checkpoint's
position, and the runtime's checkpoints name it in `LogCheckpoint.through` too, so
`LogCheckpoint` needs no field of its own for it. A position is never normalized to the start of
the next segment. Two tails at one place therefore have equal bytes, as TAIL_READS.md
"Positions" requires.

## Reading

`read()`:

1. GET the catalog object (AtomicFileLog's tail read, so a refreshed instance reads
   only new bytes). The checkpoint gives position `c` in segment `m0`. The records
   after it give Installs `m0..t`, each with its limit, and the Retired list.
2. Read each segment from `m0` (from `c`'s offset) to `t`. For each one:
   - check every frame's trailer: its ordinal and CRC;
   - stop at the segment's end: its Kth record or its first seal frame;
   - if it has not ended, stop there: no later segment can be ordered yet, though
     later segments may already hold records.
3. Return the checkpoint and the records read, with `start()` = `c` and the tail at the
   last record's position.

A record in a segment whose body is an Install or a Retired entry is a format error (an
Install is never valid in a segment): replay refuses it, and the read fails.

`readAfter(tail)` reads the tail's segment from the tail's offset, and on into the later
segments this instance knows while each one has ended. It reads the catalog object only when it
runs out of segments it knows, to find the next Install. A steady-state refresh is one GET. A
whole read is two where the checkpoint's segment is still open: the catalog object and that
segment. A segment that is gone (swept) is `TrimmedException`, and the runtime reads afresh.

What an operation through Iceberg's API reads, counted by `TestSegmentedCommitRequests` (and on
one object alike): a fast append after a load reads the log once, for the load, since its first
attempt stages on the table the load read, however long ago on this log, whose appends are blind
([TAIL_READS.md](TAIL_READS.md) "A commit's first attempt"), and a second time where its append
reads through records that landed first; a retry after a conflict reads through its first append
and refreshes. A catalog transaction reads the log once, when it first needs the catalog, loads
every table it touches from that read, and stages its commit on it, so a transaction of two
merge appends is one GET, and a second where its append reads through records that landed first
([CATALOG_TRANSACTIONS.md](CATALOG_TRANSACTIONS.md) "One read").

Replay of the catalog object discards any record frame other than an Install or a
Retired entry after the first Install: records in the catalog object while a segment is open
are void. Letting records live in the catalog object again is [Later](#later) (D9).

## Writing

A segment is **open** to a writer when the catalog object it read installs it and the
writer hasn't seen it end. `append(record)` sends the record to the first open segment
this instance knows, blind and with no condition. The frame names that segment's
ordinal, so a copy for another segment is framed again. On success the receipt is the
segment's ordinal and name, the offset from the reply, the frame's length and CRC, and
its index: the reply's block count (Azure's `x-ms-blob-committed-block-count`).

- **Past the end.** An index above K, or a store that refuses the append at its block
  limit, means the copy is void, with no read. The writer sends the record to the
  next open segment. If the catalog object it holds names none, it reads the catalog
  object, which names the one a writer installed ahead, and installs one only if that
  names none either.
- **Copies.** A writer may also send copies of an intention to later open segments,
  for example near the first one's limit, so that a void copy costs no extra round
  trip. The receipt lists every copy. Copies are safe by the log's rules for
  unconditional appends (LOG.md "The commit loop"): replay applies an intention once
  by its id, and one that lost a race never applies later (S2). So only the first
  copy in the log can apply. A GC record or a PageOut is never copied: a GC record
  has no id, and its copy, read once the segment before it ended, would apply again
  there, dropping the ids at or below its watermark that applied between
  (`TestSegmentedLog#aGcRecordNearTheEndSendsNoCopy`). A compaction sends one that is void
  again (D4).
- **NotFound** (the segment was swept) re-reads the catalog object and sends to its
  first open segment.
- The loop is bounded by attempts: sends, not segments, so a segment the writer already
  knows ended costs none (`TestSegmentedLog#anAppendSpendsNoSendsOnSegmentsTheLogKnowsEnded`).
  Past the bound it fails with `LogNotSentException`, since nothing landed.

**Installing.** To install segment `m+1` (with `m` the last installed), a writer creates it
under a fresh name, then appends `InstallSegment(m+1, K)` to the catalog object with format 3's
condition (its version and offset as read; on a store without appends at the object, a replace
of that version that writes the bytes the append would have left). A loser reads again. If an
`m+1` landed, or the object it reads is another log's, it deletes its own blob, which no Install
can name, and goes on with the object it read; one whose delete fails leaves it to its log's
sweep (to none, if the object is another log's). Replay rejects any ordinal but the next, so
each Install adds exactly one segment. A checkpoint or another Install landing in between also
makes an Install retry; that costs one read. Installing several in one write is [Later](#later).

The next segment is installed ahead, so that a rotation doesn't wait for an Install, by the
writer whose append lands at the first index of a margin before K (the last tenth of the
segment's K, at least one index, the same for every writer of it). The Install must land before
writers reach the end, or each that finds no next segment installs one: at 5,000 records and
1,000 commits a second, a margin of 1% is 50 ms, less than an Install takes on Azure (a blob's
create and a conditional write to the catalog object), and campaign w1sk2 created 15 blobs a
rotation with it; a tenth leaves half a second. Installing early costs only an empty segment
that exists sooner. Neither K nor the margin is derived from the store's costs (errata D43
(segment limit not derived)). One append lands at each index, so one writer installs it; the
others learn of it when they next read the catalog object, at the latest past the end. Should
that writer fail (it crashed, its Install was throttled, its append's reply was lost), the
writer whose append lands at the margin's midpoint reads the catalog object and installs the
next segment if no Install of it landed: at most two writers try a rotation's Install, however
many write. Installs needn't be scarce for safety: a segment opened in excess is ended by a seal
frame, below. A store whose replies don't say the index installs nothing ahead; its writers
install on need, past the end. With copies, an append in the segment's last 1% (the margin,
where one is set) copies an intention to the next segment if the catalog object it holds names
one, and reads none for it.

**Ending a segment early.** The limit is an implicit seal at the Kth record. A seal frame closes
a segment earlier, so that the next segment's records can count. It carries no count: it ends
the segment where it lands, taking the rest of the limit. A seal that named a count from an
earlier read could land after more records than that and void them, which is D1's problem inside
the segment. Safety needs only the limit. Progress needs a seal frame whenever traffic leaves a
segment short of K. A writer whose record is in a segment after `m` needs `m` ended to learn its
outcome, so it appends a seal frame to `m` if `m` hasn't ended. That covers a crash after an
Install, segments opened in excess, a limit that traffic hasn't reached, and writers that chose
a later segment, with no owner: any writer that needs `m` ended ends it. A seal frame after the
end is void and harmless. Since a record in a later segment costs the earlier ones their
remaining limits, writers send to the first open segment, and to later ones only as copies or
when it is past its end.

## A commit's outcome

`readThrough(receipt)` takes the receipt's copies in log order (by ordinal). For each
copy, in segment `m`:

1. Read through `m`, ending (with a seal frame) any earlier segment that has not
   ended.
2. Find the copy's frame at its offset, and check its length and CRC.
3. If `m` ended before that offset, the copy is void: it is not in the log, and no
   later write can put it there. Go on to the next copy.
4. Otherwise return the view through this copy. Its records include the record (P3),
   and replay says whether it applied. Later copies change nothing.

If every copy is void, throw `LogVoidException` (a `LogConflictException`). A copy in a retired
segment is void if it lies at or past the Retired entry's `end` (SG11). Otherwise it is
`TrimmedException`.

`readThrough(receipt, since)`, the runtime's read through its own write (LOG.md
"Replay"), reads the same way from the reader's tail `since` rather than from the
checkpoint, if `since` is of this log and no checkpoint covers it, and returns the
records after `since` through the copy, with no checkpoint (`start()` = `since`):
with no read at all when the reply put the copy right after `since`. The runtime folds
them onto the replica at `since`, so a commit costs the records others appended since
its read and its own. The log keeps none of the records it reads, only where its
newest view ends, from which an append looks for the first open segment.

Once a reader has read a record, no later write voids it. A seal frame lands after it
in the store's order, and a limit is fixed before the segment takes any record. That is
the property D1 secures.

## Why a segment's end is in the segment

The catalog object is totally ordered, and so is each segment, but nothing orders one
against the other. A write to the catalog object is conditioned on the catalog object's version
alone, and an append to a segment doesn't change that version. Readers apply an open
segment's records as they find them, since that is what makes a commit one blind
append and a read. So an end that a catalog record sets, after the segment has taken
records, can cut off records that readers have already applied:

| Step | Catalog object | Segment `m` | What happens |
|---|---|---|---|
| 1 | `Install(m)` | r1 r2 r3 | |
| 2 | | | Sealer S reads `m` to r3 and will write `Seal(m, 3)` |
| 3 | | r4 | Writer W appends r4 blind. Nothing stops it: an account with a hierarchical namespace has no Seal Blob, and no limit was set |
| 4 | | | Reader R reads the catalog object (`m` open, no seal), then `m` (r1–r4), and applies r4. W reads through its write and reports its commit |
| 5 | `Seal(m, 3)`, `Install(m+1)` | | S's write lands: the catalog object hasn't changed since S read it |

The log is now r1–r3, then `m+1`. r4 isn't in it. W reported a commit that the log
doesn't hold, and R's replica holds a record that no later reader sees (P1). S can't
avoid this. No read of `m` bounds what other readers have read, and no store makes the
catalog object's write conditional on `m`. A limit set by `Install(m+1)` has the same
trace (D2).

With the end in the segment, step 5's seal is a seal frame appended to `m`, and `m`'s
own order puts it before r4 or after it:
- **r1 r2 r3 seal r4.** Every reader stops at the seal, so R never applies r4. W's
  read-through finds r4 past the end, a lost race, and W sends it again to `m+1`.
- **r1 r2 r3 r4 seal.** r4 is in the log for every reader.

A limit set by `m`'s own Install is safe for the same reason: it is fixed before `m`
takes a record. A limit set later, by a catalog record or by the next Install, is not.
A catalog record of an end already fixed in `m` would be safe, but it would only be a
cache. Readers need `m`'s records, so they read `m` to its end anyway. Opening `m+1`
early is safe for the same reason too: its records wait for `m`'s end, wherever that
falls.

The other way to close the gap is for readers not to apply an open segment's records
until a catalog record ends the segment. Then a catalog seal could set the end, but
every commit would wait for a write to the catalog object. Commits would become group
commits through the very object that segments take appends off. This design doesn't do
that.

## Compaction, retirement and the sweep

The runtime's separate-checkpoint compaction (`LogRuntime.compact`) runs as on any log that
keeps its checkpoints apart: GC record, read through it, PageOuts, `putCheckpoint`, `trim`. When
a writer compacts is the policy in AZURE_LOG.md "When to compact".

- **`putCheckpoint(through, checkpoint)`** takes the catalog object the log holds, with
  no read, where that one is likely current, and reads it otherwise: where the log has
  read another writer's GC record after the held object's checkpoint (that writer's
  compaction, whose replace may have landed), or `through` is within its segment's
  install-ahead margin and the held object names no next segment, or it names no segment
  `through` is in. The replace is conditioned on the version it was built from, so either
  is safe, and a guess that the held object is current costs, when wrong, only a replace
  that loses (its checkpoint's upload) before the read. If the object's checkpoint's
  position is at or after `through`, it is done: every checkpoint at one position is the
  same (I11). Otherwise it CAS-replaces the object with:
  - the header (format 4);
  - the checkpoint frame;
  - the object's `segment_prefix`, if it records one: its creator's, whatever prefix the
    compactor was given (D13);
  - an `InstallSegment` for each segment from `through`'s ordinal on, as the object
    names them, each with its limit (open segments installed ahead among them);
  - a `RetiredSegment` for each segment before `through`'s ordinal that the object
    named: those newly retired, with now's time and their end (as read, or read now: a
    checkpoint that cannot read where one ended is not sent, since the entry's end is
    what voids a late append there), and the older entries but those it deleted. It
    deletes the segment of each older entry whose TTL has passed, where the entry
    locates it, before the replace drops the entry, and keeps the entry of one whose
    delete failed: an entry is its segment's only reference that needs no listing to
    follow.

  A CAS that loses (an Install or another checkpoint landed) reads again and retries. The
  replace never carries records, so appends to segments never race a compaction.
- **`trim(through)`** is the sweep. It acts on the catalog object the log holds where
  that one's checkpoint covers `through`, with no read (the checkpoint the log just stored
  left it so), and on a fresh read otherwise. A sweep from a version older than the newest
  deletes only what one from the newest would: a later version retires every segment an
  older one retires (an entry is dropped only once its segment is deleted), and of the
  ordinals at or below the older one's newest Install names no segment it does not (replay
  takes an Install only of the next ordinal, so those ordinals' segments are decided). It
  deletes each retired segment whose TTL (`fileio.catalog.log.retire.ttl.ms`) has passed since
  `retired_at_ms`, where its
  entry locates it. Then it lists its own log's segments, `<prefix>/<log id>/`, and
  deletes unnamed blobs (those of installers that lost and failed to delete them) whose
  ordinal is at most the newest Install's. No Install of that ordinal can land any more,
  since replay takes only the next ordinal, so no Install in flight names one. The rule
  needs no clock, and so works with the catalog object and the segments on different
  stores. It never lists another log's segments: another log at the prefix has segments
  of the same ordinals that only its own catalog object names (D12).
  Only unnamed blobs need the listing, and they are empty (no writer appends to a
  segment no Install names): a credential that can't list (a SAS without container
  scope) leaks those alone. An unnamed blob at an overridden location is leaked; only a
  migration makes one.
- A reader holding an older catalog object that finds a segment gone reads afresh. A
  writer holding one appends to an ended segment (void) or a gone one (NotFound), and
  goes on from a fresh read. A clock ahead of the compactor's can only make a deletion
  early, which costs a reader a restart, never a record.

The model checks both reads it skips: `SegmentedLog.tla`'s compactor builds its replace from,
and sweeps from, the catalog object it last read or wrote, however stale and whatever its
checkpoint covers; `ckheldlive` and `sweepunlanded` ("Invariants") put back the two ways to
get them wrong.

**Creating the log** creates segment 0, under the id of the log the first checkpoint
begins and the prefix the creator was given (or the default), then puts the catalog object if
absent, with that checkpoint (position `(0, 0, 0)`), the prefix unless it is the default, and
`InstallSegment(0, K)`. A creator given no prefix that derives no default fails before it writes
anything. A creator that loses finds the log exists
(`LogConflictException`) and deletes its segment 0: it is under a log id no catalog
object holds, so no sweep lists it. One whose delete fails, or whose creation failed
with the catalog object still absent (its put may land yet), leaves it
([AZURE_LOG_FORMAT.md](AZURE_LOG_FORMAT.md) OI-10).

**Finding the log.** A client finds the catalog at `<warehouse>/catalog`, as with
format 3, and the segments where its catalog object says (D13). A client opened without a
segment store that finds a format 4 object refuses
it: "this catalog keeps segments". It never appends to it. A client that finds an object
recording no prefix and derives no default from its location (it was opened at another form of
the location than the creator's, one the default rule doesn't know) fails rather than look
anywhere else.

## Decisions

| | Decision | Why |
|---|---|---|
| D1 | A segment's end is fixed in its own order: its Kth record or its first seal frame. There is no `SealSegment` record in the catalog object; a seal frame is the authority, not a hint. | A catalog record of an end written after a read can void a record that a reader has already applied, and a writer may already have reported it as committed: [the example](#why-a-segments-end-is-in-the-segment). The store's order is the only one every reader of a segment sees alike. |
| D2 | Every Install sets its own segment's record limit K, never the next one's. There is no byte bound: appends carry no condition, and K is bounded so that a seal frame always fits (SG8). | For the next Install's limit, the same example, with K = 3 set by `InstallSegment(m+1)`. A byte bound can't end a segment, since a smaller record fits after a refused one (closing a blob by size needs a pad: AZURE_LOG.md "Closing a segment"), and some stores can't enforce one. A record count works on every store. |
| D3 | A segment ends early at one seal frame, which takes the rest of its limit, not at no-op records. | One blind append instead of up to K. No record type is added. |
| D4 | The log presents blind appends and separate checkpoints to the runtime. `putCheckpoint` is the CAS replace; `trim` is the sweep. A void append is a `LogVoidException` (a `LogConflictException`) from `readThrough`, which `LogRuntime.write` lets through as a lost race that leaves nothing to resolve, unless a throttled send of the same write may have landed; a compaction sends a void GC record or PageOut again. | The runtime's separate-checkpoint path is built and fuzzed. Wrapping the read-through's failure as ambiguous would be correct, but costs a read and reports the wrong kind; and a void append recorded as a possibly landed race would leave a commit whose sends all landed void unknown. |
| D5 | Positions are `(ordinal, records, store offset)`, the end of the last record read, carried in the catalog object's `checkpoint_through`. | The record count is what the limit counts, from a reader that starts mid-segment. Never normalizing positions keeps one encoding for one place. |
| D6 | The checkpoint's segment table is records after the checkpoint frame, in the same replace: Installs from the position's segment on, then Retired entries. | The runtime's `LogCheckpoint` needs no field of its own, and replay of the catalog object has one rule for Installs. |
| D7 | The code is a `SharedLog`, `SegmentedLog` (intentlog-fileio), over an `AtomicFileLog` for the catalog object and a `SegmentStore` SPI (intentlog-core). intentlog-azure is a segment store. | The catalog object is format 3's object, so its code is reused, not copied. |
| D8 | Segment names carry a nonce, and only an installer creates a segment, before its Install. | A stale writer can't bring back a swept segment, and a reader of an older catalog object can't read a newer blob under an old name. |
| D9 | Records in the catalog object again (once the tail segment is sealed and no newer one is installed) are a segment too: an Install that names the catalog object. Not built ([Later](#later)). | It keeps ordinals contiguous and positions uniform, and the run ends in the object's own order (the next Install). Positions in it are the record count alone, since a compaction moves its frames. |
| D10 | Format 4 is a catalog object with segment records. A log without segments writes format 3. | A distinct number lets fixtures and tests name their layout, and a client without a segment store refuse the object. |
| D11 | Several segments may be open at once. A writer may send a record to any open segment, or copies of an intention to several; the first copy in the log decides. | Installs can run ahead, so a rotation never waits for one. A copy in the next segment makes a commit at a segment's end one round trip. Copies are safe by the committed set and S2, which judge an intention by its id; a GC record has none, and is not copied. |
| D12 | A segment's object is `<prefix>/<log id>/<name>`, the log's id in its UUID text form. No entry carries the id: every catalog object of the log holds it in its checkpoint, so an entry's name stays `seg-<ordinal>-<nonce>` (41 bytes). The sweep lists only `<prefix>/<log id>/`, and a creator that loses deletes its own segment 0. | Nothing stops the creators of two catalogs from being given one prefix. A sweep of the whole prefix would take another log's live segments for its own unnamed blobs (any ordinal at or below its newest Install's), and that log would lose every record after its checkpoint and could no longer be read (mutant `sweepothers`; `TestSegmentedLog#aSweepLeavesTheSegmentsOfAnotherLogAtItsPrefix`). The object's name is derived from what the catalog object already holds, as a page's is from its reference's node and digest, so it costs a record nothing. |
| D13 | The catalog object records the segments' prefix, `segment_prefix` after `checkpoint_through`, as the log's creator was given it, and every checkpoint restates it; when it equals the default, it is absent. The default is derived from the catalog object's own location: on Azure (`abfs[s]://<container>@<account>.dfs.<suffix>/<path>`, or `wasb[s]://` and `.blob.`) the Blob URL `https://<account>.blob.<suffix>/<container>/<path>.segments`, the same for every form of the location; elsewhere there is none, and the prefix is recorded in full. `fileio.catalog.log.location` is used only to create a log, and ignored, with a warning, when the object records another. A client that reads an object recording no prefix and derives no default fails. | As client configuration, the prefix would have to be repeated by every client, and one given another would find no segment where it looked. Recorded, it needs no client to agree, and a client needs only credentials. The default costs the common case no byte: a catalog object on Azure keeps its segments beside it, `.segments` a sibling of the object as `.committed/` is, never a path under it (on a hierarchical namespace the object is a file), and named so that no table location, `<warehouse>/<namespace>/<table>`, holds `seg-` names under a log's id. Explicit, it is one frame of 23 + n bytes for a prefix of n ≤ 125 bytes: its length, the record's tag and length, the prefix, the 20-byte trailer. A field beside `checkpoint_through` in its record would save the frame's 21 bytes but give `LogRecord` a field outside its oneof for one body. Since the default is derived, the rule is part of the format: a client that derived another from the same object would look elsewhere, so it maps every form of a location to one prefix, and derives none from a form it doesn't know. The model (`SegmentedLog.tla`) names segments by log, ordinal and nonce under one prefix every client shares; D13 makes that the format's guarantee rather than the configuration's. |

## Code

| Module | What it holds |
|---|---|
| intentlog-core | The `SegmentStore` SPI (`org.intentlog.segments`): create a segment under a name if absent; append a frame blind (the offset and the block count); read from an offset (bytes, length, blocks); delete; list; locations (`location`, `nameAt`); the limits (blocks, the largest block, the largest segment) and the default K (`defaultLimit`). `SegmentFrames` (records and seal frames) and `SegmentPosition`. log.proto and `LogEnvelope`'s `InstallSegment`, `RetiredSegment`, `checkpoint_through` and `segment_prefix`. `LogVoidException`, which `LogRuntime.write` lets through as a lost race (D4). |
| intentlog-fileio | `SegmentedLog`: the catalog object as an `AtomicFileLog` writing format 4 (`AtomicFileLog.segmented`), the merged view, positions and tails, appends and rotation, `readThrough`, creation, `putCheckpoint`, `trim`. `AtomicFileLog` reads format 4 only when opened for it, and refuses it otherwise. `SegmentedLogHistory` checks each checkpoint against a replay of the log's history, for tests. |
| intentlog-memory | `InMemorySegmentStore`: limits in blocks and bytes, and the fault hooks of `InMemorySharedLog`. |
| intentlog-azure | `AppendBlobSegments`: a `SegmentStore` on `AppendBlobStore` (Append Block with no condition; `appendBlockCounted`, the reply's block count). `BlobUrlSegments`: segments named by their Blob URLs, each in the container its URL names, through a store opened for that container (D13). AZURE_LOG.md "Modules". |
| iceberg-fileio-catalog | `AzureLogs` opens a `SegmentedLog`: the catalog object on the catalog's FileIO, segments where it says (D13), through `BlobUrlSegments` with each container signed by its account's key or signature; a log it creates at `fileio.catalog.log.location`, or the default `AzureLogs.defaultPrefix` derives. `LocalCatalogMode`'s `AZLOG*` modes run it over `InMemoryAtomicFileIO` and the in-memory Azure store. |
| spec/tla | `SegmentedLog.tla` and its configurations (`sg-*`) in `check.py`. |
| fuzz | `fuzz/mutants/segments.sh`; ce-fuzz's `azure` job runs `TestSegmentedCommitProtocol`. |

## Invariants

| | Invariant | Why it holds |
|---|---|---|
| SG1 | The log is the catalog object's checkpoint, then the records of its segments in ordinal order, each up to its end. Every reader of a segment reads the same frames, in the same order, to the same end. | Append Block is atomic and reads are strongly consistent; ends are limits and seal frames, both in the store's order (D1). |
| SG2 | A reader reads segment `m+1` only after reading `m` to its end, so what it returns is a prefix of the log (P1). | Reading, step 2. |
| SG3 | No write voids a record a read has returned. | A seal frame lands after it; a limit is fixed before the segment takes records (D1, D2). |
| SG4 | Ordinals are contiguous from the checkpoint's. Each Install names a segment its installer created under a fresh name before sending it. | The catalog object's condition, replay's ordinal rule, nonce names (D8). |
| SG5 | After the first Install, no record frame in the catalog object is in the log. | Replay of the catalog object. |
| SG6 | A named segment is deleted (by a checkpoint or the sweep) only after a checkpoint covers it wholly and its TTL has passed since it was retired, and its Retired entry is dropped only once it is deleted. The sweep deletes an unnamed blob only if it is its own log's and its ordinal is at most the newest Install's, so no Install in flight can name it, and no other log's catalog object does. | Retirement happens only in `putCheckpoint`, for segments before the position's; replay takes an Install only of the next ordinal; the sweep lists only its log's id (D12). |
| SG7 | P1–P6 as the log meets them. P4 is not claimed: appends are blind. | As stated. |
| SG8 | Every segment can end. Before its end it holds fewer than K frames, so a seal frame fits. | K is at most the store's block limit B, checked when the log opens, and the largest frame is at most a (B − 1)th of the store's largest object less a seal frame, so K − 1 of them and a seal fit whatever K a segment's installer set (`TestSegmentedLog#theLargestRecordsLeaveRoomForASealAtTheStoresLimit`). |
| SG9 | A record applies at most once, at its first copy in the log. | Only intentions are copied. The committed set skips a copy of one that applied; S2 keeps a rejected one rejected. |
| SG10 | Every client of a log names its segments under one prefix, which never changes: the one its catalog object records, or the default. | The creator records its prefix unless it is the default; a checkpoint restates the object's; replay takes it only right after `checkpoint_through`; a client reads it before any request of a segment, and one that derives no default for an object recording none fails (D13). |
| SG11 | Every Retired entry carries its segment's end, a position in that segment, so a copy in a retired segment is void exactly when it lies past the entry's end. | A checkpoint retires a segment only with its end, as read or read now, and is not sent if it cannot read it; a reader fails a catalog object whose entry has no end, or one in another segment (`SegmentedLog.parse`, `LogEnvelope`; `TestSegmentedLog#aCheckpointThatCannotReadWhereASegmentEndedIsNotSent`, `#aRetiredEntryWithoutItsEndFailsTheRead`). |

The mistakes, each a switch that must break a property. The model (`SegmentedLog.tla`) has
the first fourteen. `fuzz/mutants/segments.sh` puts each in the Java but `catalogseal`,
`limitatnext` and `sealcount`, which have no Java to mutate (no catalog record states an end, an
Install sets only its own segment's limit, and a seal frame carries no count), and `nested`,
replay's refusal of a provider record in a view, which `TestReplay` holds:

| Switch | The mistake | Breaks |
|---|---|---|
| `catalogseal` | a catalog record states a segment's end from an earlier read (a `SealSegment` record) | SG3, P1 |
| `limitatnext` | a segment's limit set by the next segment's Install | SG3 |
| `sealcount` | a seal frame ends its segment at a count from an earlier read, not where it lands | SG3 |
| `readahead` | a reader applies `m+1` before `m` has ended | SG1, SG2 |
| `voidack` | `readThrough` accepts a frame past its segment's end | SG3, an honest outcome |
| `createonmissing` | a writer that finds a segment missing creates it | SG3 |
| `sweepearly` | the sweep deletes a segment the catalog object names | SG4, P5 |
| `sweepinflight` | the sweep deletes an unnamed blob of the next ordinal | SG4: a delayed Install names a deleted segment, and the log stops |
| `sweepothers` | the sweep lists every log's segments at the prefix | SG6, and P1 and P5 for the other log: its named segments are deleted |
| `sdkretry` | a timed-out append is resent below the runtime | the shared-log model's `dup` |
| `overlimit` | an Install sets a limit above the store's block limit | SG8: a segment fills before its end, takes no seal frame, and the log stops |
| `shortvoid` | `readThrough` takes a short read that neither reaches its copy nor shows the segment's end for void | D4: a copy judged void is in the log, and a commit all of whose sends were void is rejected though its record applied (the model's `VoidNotInLog`) |
| `ckheldlive` | a checkpoint built from the catalog object held sends its replace conditioned on the live version | SG4, SG6: an Install that landed since is dropped, its segment named by no catalog object, and a later checkpoint may go back |
| `sweepunlanded` | a checkpoint whose replace lost is held as written, and the trim's sweep acts on it | SG6: at a TTL of 0 the sweep deletes segments the live object still installs |
| `nested` | replay of a segment takes an Install or a Retired entry in it | SG1, SG4 |
| `lastcopy` | `readThrough` decides by a later copy while an earlier one is in the log | an honest outcome, when a compaction drops the id between them (LOG.md's `dup`) |
| `kbound` | a writer sizes its largest record by its own K, not the store's block limit | SG8: a writer with a small K fills a segment another installed with a larger K before its end, with no room for a seal, and the log stops |
| `gccopy` | an append near its segment's end copies a GC record too | SG9: the copy applies again once the segment before it ends, and drops the ids at or below its watermark that applied between |
| `retireendless` | a checkpoint that cannot read where a segment ended retires it without its end | SG11: a stale writer's void append past the segment's end reads as trimmed, not void |

The last five are below the model's level: it has no frame bodies or sizes, no
committed set, no kinds of record, and no ends in Retired entries. The model's compactor, like
the Java's, works from
a catalog object it holds, a version it read or wrote, and reads it at any point: it sends
a checkpoint's replace from that one wherever it names the checkpoint's segment, and sweeps
from it whatever its checkpoint covers. So it takes every path the Java's reads first
avoid, and two mutants of those reads have no switch: a checkpoint sent from the object
held whatever its log read of another writer's compaction (`ckunguarded`) costs only an
upload, and a trim that sweeps from an object held whose checkpoint does not cover the
trim (`trimuncovered`) fails only the trim's own P5 check, made on that object (the model's
sweep has no position to check).
Two mistakes can't happen here, and so have no switch. Replay taking an
Install of any ordinal (`ordinalgap`) needs an Install that lands on a catalog object it
didn't read, which the catalog object's condition refuses. Replay applying record frames in
the catalog object (`rootrecords`) needs a writer that appends one, and no writer does:
a client without a segment store refuses a format 4 object. Replay keeps both rules, each
with a unit test. A receipt's offset taken from a length read before the append
(`offsetfromlength`) is caught by the read-through's length and CRC check.

## Testing

As LOG.md "Testing a provider" asks:

- **The model**, `SegmentedLog.tla` (spec/tla/README.md "The segmented log"). The catalog
  object has conditional appends and CAS replace. Segments have blind appends, a block limit,
  record limits and seal frames. The model also has Installs ahead, the Install race,
  copies, appends delayed past an end, readers holding older catalog objects,
  compaction with positions, retirement, and the sweep, both from a catalog object the
  compactor holds, which may be older than the live one. The sweep runs at TTL 0: it may
  delete a retired segment as soon as a checkpoint retires it, and a reader that finds
  its segment gone reads again, as the Java does. The TTL half of SG6 is not modelled.
  `check.py` holds each of the model's switches to its verdict. `catalogseal`'s trace is
  D1's example.
- **`SharedLogContract`** on `SegmentedLog` (`TestSegmentedLogContract`), over
  `InMemorySegmentStore`, with segments of three records and of the store's limit.
- **`TestSegmentedCommitProtocol`** (intentlog-fileio): the testkit's `CommitProtocol`
  fuzzer on `SegmentedLog` over `InMemoryAtomicFileIO` and a segment store. It
  draws:
  - the segments' store: `InMemorySegmentStore`, or `AppendBlobSegments` on
    `InMemoryAppendBlobStore`, whose replies say the block count or don't; and the catalog
    object's, with appends or without (each Install a replace, as on a Block Blob);
  - faults on any request of both stores, as the commit or step of maintenance running
    draws them (`CommitProtocol`'s budget: throttle runs past the runtime's attempts,
    failed checkpoints, trims, retired segments' deletes and sweeps);
  - small limits and block limits, Installs ahead, early seals, and copies;
  - appends delayed until after an end;
  - one to three instances with stale catalog objects, each given the prefix, another, or none,
    with or without a default (D13: the catalog object's prefix must never move), and in two
    runs of three its own K up to the block limit, copying or not on its own, and its own
    install-ahead margin (the default, two, or the whole segment) (writers whose properties
    differ: each Install's K is the installer's), taking
    requests in stretches drawn from the seed, so one may sleep through several
    checkpoints, retirements and sweeps; the oracle reads its own instance;
  - retirement TTLs of 0, 20 or 200 ms on the schedule's clock, and a store that refuses
    listings (a SAS without list) a quarter of the time;
  - another log at the same prefix of the same store, which must read its records at the
    drain.

  A copy of a landed record must change nothing a read finds, and a split compaction's
  PageOut landing late only what its block's page out does. Before the oracle reads the log
  ahead of either, the harness ends each segment that hasn't ended before the last that holds
  a frame (a seal frame, as a reader of a record there would): a record in a later segment
  counts once those end, so the copy or PageOut filling one, or its read through sealing one,
  would let it count. For the same reason a commit staged on a read taken while the log holds a
  record back is raced, though no write landed since its read, as one on a read that lags: its
  read through may let that record count ahead of its own (a GC record that a compactor behind
  the log sent past a segment with room, and stopped before reading through, raises the horizon
  past the commit's id).

  At the drain, every replica a read returned must read on to the end, and every segment ever
  installed that the store still holds must be installed or retired by the newest catalog
  object (its entries are the only references to it). No segment may be deleted while the
  catalog object installs it, nor a retired one before its TTL has passed (SG6's TTL half,
  which the model leaves out).
- **`TestSegmentedLog`**: the regressions, one case each, named above where a decision or
  invariant rests on one.
- **Mutants** (`fuzz/mutants/segments.sh`): each switch above that the Java can hold, put in
  the code, fails the fuzzer or `TestSegmentedLog`; `fastvoid` (the read through skipping its
  read where the reply puts a copy past its limit) is equivalent, since such a copy is never in
  a receipt. Mutants of the Java alone: a checkpoint sent from the catalog object held whatever
  its log read of another writer's compaction (`ckunguarded`, an upload for nothing) and a trim
  that sweeps from the object held where its checkpoint does not cover the trim
  (`trimuncovered`) fail `TestSegmentedLog`'s request counts and sweeps; a checkpoint that
  drops an expired Retired entry without deleting its segment (`dropretired`, a leak), a log
  that ignores an entry's location (`nolocation`) and a creator that loses and keeps its
  segment 0 (`creationleak`, a leak) fail `TestSegmentedLog`; and an Install by replace, on a
  catalog object without appends, that drops the version's last record (`replacedrops`), puts
  the Install before the version's records (`replacereorders`), frames it as another
  incarnation's (`replaceincarnation`), writes the whole object as another incarnation
  (`reincarnate`, which only `TestSegmentedLog`'s byte comparison tells), or conditions the
  replace on the live version (`replacelive`, a lost update). `fuzz/mutants/budget.sh` holds
  the fuzzer to the paths its budget reaches: a write throttled on every attempt reported
  rejected (`throttlereject`), a checkpoint that drops the entry of a segment whose delete
  failed (`dropundeleted`), a retired segment deleted before its TTL (`expiredalways`), and a
  CAS replace of the catalog object over an Install appended since (`casoverappend`).
- **Catalog suites**: `TestLocalCatalog`, `TestLocalCatalogTransaction` and
  `TestLocalViewCatalog` in the `AZLOG*` modes. Also `TestCatalogFaultProperties` and
  `TestCatalogRaceProperties`, which draw this log, and `TestAzureLogs`: catalogs configured
  with another location, or none, share their creator's log; one of a catalog object on Azure
  records no prefix (D13).
- **Real account**: `AzureLogCatalogIT` (the catalog suites with their segments on the
  account and their catalog objects in memory, so each records its prefix) and
  `ADLS*Segmented*` (the catalog object on the account through the ADLS FileIO, at the default
  prefix): AZURE_LOG.md "Testing".

## Configuration

A catalog keeps this log with `fileio.catalog.log` = `azure-append`. `fileio.catalog.log.location`
is where a log the catalog creates keeps its segments (D13: the catalog object records it unless
it is the default, so a client opening the log needs none). `fileio.catalog.log.segment.records`
is the K each of this client's Installs sets, at most the store's block limit (SG8); the
largest record does not depend on it. `fileio.catalog.log.copies` turns on copies near a
segment's end (D11), and `fileio.catalog.log.retire.ttl.ms` is how long a retired segment stays
before a checkpoint or the sweep deletes it. Their defaults, and the compaction rule's
settings, are in [CONFIGURATION.md](CONFIGURATION.md) "The log on Azure"; AZURE_LOG.md
"Configuration" says what they mean on Azure. The install-ahead margin is not a property: a
tenth of each segment's K.

## Later

Not built:

- Records in the catalog object again, as a segment there (D9).
- Several Installs in one write.
- Segment stores for S3 Express (positioned appends, 10,000 per object; a blind append
  is a size read and an append at it) and SQS FIFO (one segment, never ended; the
  provider's retention must outlast the checkpoint interval, or replay finds a gap). A log
  in Kafka is the stream log instead ([KAFKA_LOG.md](KAFKA_LOG.md)).
- The conditional ablation on segments (the position condition at the tail's offset).
- A migration between stores: compact, then install a segment elsewhere. Entries with a
  location are read where they are; nothing writes one.
- Sealing a segment early by its bytes or age, if retention needs it.
- Copies by default near a segment's end, if measurement favors them.

## Open questions

1. K's default and the install-ahead margin. K is 5,000 on Append Blobs, where reads of a blob
   slow as it gains blocks under appends (AZURE_LOG.md "Measurements"), and the margin a tenth
   of K; neither is derived from the store's costs (errata D43 (segment limit not derived)).
   Should K come from recent commit rates or a service instead?
2. `SegmentedLogHistory` checks each checkpoint against a replay of the log's history,
   every segment's frames in memory. Sample them instead, for long runs?
