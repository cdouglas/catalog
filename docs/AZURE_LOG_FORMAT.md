# The Azure log: format and protocol

The segmented log on Azure Append Blobs, specified from the code: what it stores, in what
bytes, and the requests each operation makes. [LOG_SEGMENTS.md](LOG_SEGMENTS.md) is its design
(the decisions D1–D13 and invariants SG1–SG11 cited here are its), and
[AZURE_LOG.md](AZURE_LOG.md) is why it is built on Azure this way.

## 1. Scope

- **Code:** `SegmentedLog` (intentlog-fileio), over `AtomicFileLog.segmented` for the catalog
  object; `org.intentlog.segments` (intentlog-core: `SegmentStore`, `SegmentFrames`,
  `SegmentPosition`); `AppendBlobSegments`, `AzureAppendBlobStore` and `InMemoryAppendBlobStore`
  and `BlobUrlSegments` (intentlog-azure); `AzureLogs` and `FileIOCatalog.ioProperties`
  (iceberg-fileio-catalog).
- **Schema of record:** intentlog-core's `log.proto` (`LogCheckpoint`, `LogRecord` with
  `InstallSegment`, `RetiredSegment`, `checkpoint_through` and `segment_prefix`).
- **Not here:** the runtime above the SPI (LOG.md), and the catalog's payloads (SPEC.md).

## 2. Objects

| Object | Where | Written by |
|---|---|---|
| Catalog object | the catalog's FileIO, `<warehouse>/catalog`; on Azure a Block Blob | an Install: a conditional append, on a Block Blob a Put Blob (`If-Match` the version read) of that version's bytes and the Install's frame; a checkpoint: a CAS replace, one Put Blob (`If-Match`, or `If-None-Match: *` to create the log) |
| Segment | `<prefix>/<log id>/seg-<ordinal %020d>-<nonce %016x>`, an Append Blob, or the location (a Blob URL) its entry names | Append Block with no condition |
| Page | the FileIO, `<warehouse>/catalog.committed/` | as the one-object log's (COMMITTED_PAGING.md): a conditional create, one Put Blob of a Block Blob |

`<prefix>` is the catalog object's (D13): a Blob URL,
`https://<account>.blob.<suffix>/<container>/<path>` in canonical form (the container's URL in
lower case, the path percent-encoded but for its slashes), its `segment_prefix` if it records
one, else the default derived from the object's own location. For a catalog object
`abfs[s]://<container>@<account>.dfs.<suffix>/<path>` (or `wasb[s]://` and `.blob.`; scheme,
endpoint and case aside, and repeated slashes in the path collapsed), the default is
`https://<account>.blob.<suffix>/<container>/<path>.segments`; any other location (another
store, no container, a port, another host) has none. The creator
records the prefix it was given (`fileio.catalog.log.location`) unless it is the default; a
client given another uses the object's. A segment is named by its URL, and its requests go to
the container the URL names, signed by the credentials the client has for that account; a
container of an account it has none for fails the request, naming the account. `<log id>` is the
log's id, the checkpoint's `log_id` (a UUIDv7) in its 36-character text form: every catalog
object of the log holds it, so an entry names its segment by `seg-<ordinal>-<nonce>` alone, and
logs given one prefix keep their segments apart, each sweep listing only its own (D12). A
segment's name carries a fresh nonce, drawn until a create-if-absent takes it, so a stale writer
never reaches a newer blob under an old name (D8). The log writes no location. An entry that
names one (a migration that moves the prefix would write one into each entry of a segment it
leaves at the old one; none is built: LOG_SEGMENTS.md "Later") sends every request for that
segment, its deletion among them, there (`SegmentStore.nameAt`: the location's canonical URL).

## 3. Wire formats

### 3.1 The catalog object (format 4)

Format 3's object ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md)) under format number 4: the magic
`LCAT`, the version 4 (u32be), then frames, each a varint length, a body, and the 20-byte trailer
(the object's incarnation, the frame's offset, CRC32C). The bytes are the same whatever the
blob type: on Azure a Block Blob, since a catalog on this log gives the FileIO it loads
`adls.atomic.blob-type` `block-blob` (errata D58 (Block Blob catalog object)), or an Append Blob
with `append-blob`. The frames are, in order:

1. the checkpoint: a `LogCheckpoint`, opaque to the log (the runtime's carry `through`, the
   position below, which it checks against the next frame's);
2. a `LogRecord` with `checkpoint_through`: the checkpoint's position (3.3);
3. a `LogRecord` with `segment_prefix`, the prefix (UTF-8), unless it is the default: one frame
   of 23 + n bytes for a prefix of n ≤ 125 bytes (its length, the tag `0x42` and n, the prefix,
   the trailer), none at the default;
4. `LogRecord`s with `install_segment`: segments `c, c+1, …, t` from the checkpoint's segment
   `c` on, each with its name (`seg-<ordinal>-<nonce>`, under the log's id), its location (if
   any) and its record limit K;
5. `LogRecord`s with `retired_segment`: segments a checkpoint covers wholly, each with its
   Install's name and location, its end position (required: once retired, the only record of
   where the segment ended, which voids a late append there; LOG_SEGMENTS.md SG11) and when it
   was retired.

Installs appended later follow. Replay of the object takes `segment_prefix` only as the frame
right after `checkpoint_through`, an Install only of the next ordinal, and ignores every other
record frame but a Retired entry. A log opened without a segment store refuses a format 4
object ("this catalog keeps segments"), and a segmented log refuses format 3.

### 3.2 Segment frames

```abnf
segment = *frame
frame   = record / seal
record  = varint body trailer   ; varint length n > 0, then a LogRecord's n octets
seal    = %x00 trailer          ; 13 bytes: ends the segment, taking the rest of its limit
trailer = ordinal crc           ; the segment's ordinal (u64le), CRC32C (u32le) of all before
```

Each frame is one block. A segment ends at its Kth record or at its first seal frame, whichever
comes first; every frame after the end is void. A record whose body is a provider record (an
Install, a Retired entry, a checkpoint position) is malformed: replay refuses it.

### 3.3 Positions

```abnf
position = ordinal records offset ; each a u64be: 24 bytes
```

The end of the last record read: its segment, the segment's records before that point, and the
byte offset after the record's frame. A checkpoint's position is where it was taken. Positions
order by (ordinal, records), and are never moved to the start of the next segment, so two tails
at one place have equal bytes.

### 3.4 Receipts and views

A receipt lists the append's copies in ordinal order, each `(ordinal, name, offset, index,
length, crc)`, and the record. The index is the reply's committed block count (0 or less: the
store can't say). A view is a checkpoint (or none: records after a tail), its records, and where
each starts; `start()` is the checkpoint's position or the tail the records follow.

## 4. The store's requests

| Operation | Requests |
|---|---|
| `read()` | the catalog object (a GET, after the one held: a tail read); each segment from the checkpoint's position (ranged GETs), under the prefix the object gives |
| `readAfter(tail)` | the tail's segment from its offset; the catalog object only for an Install the instance doesn't know |
| `append` | Append Block; on a void reply or a full segment, the next segment's; an Install when none is next |
| install | Put Blob (Append Blob) if absent; the catalog object's conditional append: on a Block Blob, a Put Blob of the version's bytes and the Install's frame, `If-Match` that version (on an Append Blob, an Append Block at its position, `If-Match`) |
| `readThrough` | none, if the reply put the copy at the kept view's end; else ranged GETs; a seal frame (Append Block) for each earlier segment that hasn't ended |
| `putCheckpoint` | the catalog object (a GET) only where the one held may not be current (below); Delete Blob for each Retired entry past its TTL; its CAS replace, a Put Blob `If-Match` (again after a GET, if it lost) |
| `trim` (the sweep) | the catalog object (a GET) only where the one held does not cover the trim; Delete Blob for each Retired entry past its TTL; List Blobs under `<prefix>/<log id>/seg-`; Delete Blob for each unnamed blob at or below the newest Install's ordinal |

A compaction after a commit (its GC record, `putCheckpoint`, `trim`) reads no catalog object
where its writer holds the current one: its GC record's Append Block, the CAS replace and the
listing (`TestSegmentedCommitRequests`,
`TestSegmentedLog#aCheckpointAndItsTrimReadNoCatalogObject`).

## 5. Algorithms

LOG_SEGMENTS.md "Reading", "Writing", "A commit's outcome" and "Compaction, retirement and the
sweep" are the algorithms; the code follows them, with these particulars:
- **An append's target** is the first segment this instance knows open: from the newest whole
  view's tail on, past segments it saw end, which take no send (a tail read learns that segments
  ended without moving that view:
  `TestSegmentedLog#anAppendSpendsNoSendsOnSegmentsTheLogKnowsEnded`). After two ended segments
  (void replies, full), or after a read-through found an append void, it reads the catalog
  object and goes to the newest. It makes `sendAttempts` (8) sends, then fails unsent
  (`LogNotSentException`).
- **Installs ahead:** the margin is the last tenth of a segment's K (at least one index; of the
  segment's own K, so writers whose K differ agree on it). The append whose index is the
  margin's first installs the next segment from the catalog object it holds, if that names
  none; the one at the margin's midpoint reads the catalog object and installs it if no Install
  of it landed. A failed Install is ignored: the next append that needs the segment installs
  it. A store whose replies don't say the index installs nothing ahead.
- **Copies:** with `copies`, an append of an intention whose index is in its segment's last 1%
  (the margin, where the log's options set one) also sends a copy to the next segment if the
  catalog object held names it; a GC record or a PageOut is never copied. A copy whose outcome
  the store can't say makes the append's outcome unknown.
- **A read-through** takes the receipt's copies in order. A copy the checkpoint covers is void
  if its retired segment's end lies at or before it, else trimmed. Each other copy is read
  through: an earlier segment that hasn't ended is sealed and read again; the copy is the record
  if its segment hadn't ended before it (its length and CRC checked), else void. Every copy void
  is `LogVoidException`.
- **A checkpoint** restates the object's prefix, if it records one, and the Installs from its
  position's segment on, and retires those before, each with its end (as read, or read now; one
  that cannot read an end is not sent, since the end is what voids a late append there). It
  keeps the older Retired entries, but those past their TTL whose segments it deleted (where
  the entry locates them): an entry is dropped only once its segment is gone. A checkpoint at
  the object's own position with other bytes is refused (I11).
- **An Install that lost** to another Install of its ordinal, or to a catalog object of
  another log, deletes its blob.
- **A checkpoint's catalog object** is the one the instance holds, with no read, unless the
  instance read another writer's GC record (by its first byte, `LogEnvelope.isAdvanceHorizon`)
  after that object's checkpoint, or the checkpoint's position is within its segment's
  install-ahead margin with no next segment held, or the object names no segment the position
  is in; then a read. The replace is conditioned on the version it was built from; one that
  loses reads and is sent again.
- **A trim** first checks that the catalog object's checkpoint covers it (P5), then sweeps, from
  the object the instance holds where that one's checkpoint covers the trim, else from a read.
  The sweep lists its log's segments alone, and a listed name that is not one of them (another
  log's, or no segment's) is ignored.
- **Creation** creates segment 0 under the new log's id and the prefix the creator was given (or
  the default; given none and deriving none, it fails before any request), then the catalog
  object if absent: the checkpoint, position `(0, 0, 0)`, the prefix unless it is the default,
  Install 0. A catalog object with the same checkpoint is this creation, retried; another is
  another writer's log (`LogConflictException`), and the creation deletes its segment 0. So
  does one whose put of the catalog object failed with unknown outcome if the object it then
  reads is another log's.

## 6. Invariants

LOG_SEGMENTS.md "Invariants" (SG1–SG11), and P1–P6 of LOG.md but P4 (appends are blind). The
code checks some at run time: a segment that holds the store's block limit without having
ended fails a read (SG8), a catalog object that names a segment the store lacks fails an append
(SG4), and replay refuses a provider record in a view.

## 7. Failure mapping

AZURE_LOG.md "Failures".

## 8. Versioning and limits

- **Formats:** the catalog object's format number 4; a segment frame has no version of its own
  (a change to it is a new format number for the catalog object).
- **K** (5,000 by default on Append Blobs, `AppendBlobSegments.defaultLimit`) is at most the
  store's block limit (50,000), and K − 1 of the largest frame and a seal frame fit a blob
  (50,000 × 4 MiB), so a segment can always end (SG8). A segment's K is its installer's, and a
  record may land in a segment any writer installed, so the largest frame is sized for the
  largest K, the block limit: at most the store's block and a 49,999th of a blob less a seal
  frame, whatever K the writer sets. The largest record is therefore about 4 MiB (4,194,370 B;
  4,194,287 B on a service version before 2022-11-02, whose blocks are 4 MiB) at any K
  (`TestSegmentedLog#theLargestRecordsLeaveRoomForASealAtTheStoresLimit`). It is the log's
  `maxRecordBytes`: the commit loop rejects a larger record (`TOO_LARGE`), and the catalog
  sends a record's inline table updates to metadata files, largest first, until it fits
  (SPEC_TM.md "Size Budget").

## 9. Open issues

Limitations of the log as built, each with the code it concerns.

| | Issue | Where |
|---|---|---|
| OI-2 | **A reader trusts that a ranged GET's body runs to the reported length.** The walk parses the bytes returned and takes the segment's length from the reply; nothing checks `from + bytes == length`. If the service returned fewer bytes with the full total, the reader would end its view early (a prefix, so P1 holds), not skip frames. AZURE_LOG.md's Q2 asks this of Azure. | `SegmentedLog.walk`, `AzureAppendBlobStore.read` |
| OI-5 | **The sweep runs only inside a trim.** An idle log keeps unnamed and retired segments until its next compaction. | `SegmentedLog.trim` |
| OI-7 | **`readThrough` retries without a pause** until `wait` has passed and `readAttempts` were made. | `SegmentedLog.readThrough` |
| OI-10 | **Some unnamed blobs are never swept.** An installer's blob of a higher ordinal than the newest Install's waits until that ordinal is installed. A creator's segment 0 stays for good if its creation lost and its delete failed, or if its creation failed while the catalog object was still absent (its put might land yet): it is under a log id no catalog object holds, which no sweep lists. All are empty. | `SegmentedLog.sweep`, `SegmentedLog.create` |
| OI-13 | **Only an account key or a shared access signature** reaches the segments from a catalog, per account: not a connection string or the default credential. | `AzureLogs.containers` |
| OI-15 | **A catalog object that takes no more appends** (its store's append limit) takes no Install: once the newest segment has ended, appends fail unsent until a checkpoint replaces the object, which needs its GC record to land. Only a catalog object kept as an Append Blob (`adls.atomic.blob-type` `append-blob`) has such a limit, 50,000 appends, far above an interval's Installs; a Block Blob takes each Install as a replace. | `SegmentedLog.install` |
| OI-16 | **An instance's memory of segments grows**: the names it saw end, and their ends, are kept for the instance's life. | `SegmentedLog.skip`, `ends` |
| OI-17 | **Unnamed blobs need a listing.** The sweep lists its log's segments (`<prefix>/<log id>/`) on every trim to find the blobs no catalog object names: an installer's that lost and failed to delete it. They are empty. A SAS without container scope cannot list, and they stay; retired segments are deleted by name regardless. | `SegmentedLog.sweep` |
| OI-18 | **A location must be reachable by the client.** A segment's URL, under the prefix or an entry's location, is opened in whichever container and account it names, but only with the credentials the client has for that account; through `AzureLogs.open` with one `AppendBlobStore` (catalog-bench's timed store), the store's container alone. | `BlobUrlSegments`, `AzureLogs.containers` |
| OI-19 | **The default prefix is part of the format.** A catalog object that records none is read at the default its client derives from the object's location, so a client that derived another, or none, from another form of the same location would look elsewhere: it fails, finding no segment (or, deriving none, before a request). The rule maps every form it knows of an Azure location to one prefix and derives none from a form it doesn't know; changing the rule moves every default log. | `AzureLogs.defaultPrefix` |
