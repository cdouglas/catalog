# The atomic-file log

`AtomicFileLog` (intentlog-fileio) keeps an intention log ([LOG.md](LOG.md))
in one object of a store with conditional writes, through the Iceberg fork's
`SupportsAtomicOperations`: S3 (by CAS on general-purpose buckets, and by
append too on Express One Zone), GCS (by CAS) and ADLS (both).
`FileIOCatalog` keeps its catalog this way, in the object
`<warehouse>/catalog`: the catalog file.

This document specifies the object's layout, and how the log's operations
and the commit loop map onto the store's conditional writes. The envelope of
the checkpoint and of each record is the log's
([LOG.md](LOG.md) §"The envelope"); what the catalog puts inside them is in
[SPEC.md](SPEC.md). For a byte-level walkthrough of real files, open
[format-explorer/index.html](format-explorer/index.html) in a browser.

## Layout

A fixed 8-byte header, a framed checkpoint, then the framed records appended
after it. Each frame is a varint length, the message, and a 20-byte trailer
(format 3, since 2026-11-10; [TAIL_READS.md](TAIL_READS.md) step 2):

<!-- RFC frame generated with luismartingarcia/protocol, then trailers added by hand:
protocol "Magic = LCAT:32,Format Version = 3:32,Checkpoint Length (varint):16,LogCheckpoint (protobuf - variable):48,Trailer (20 bytes):32,Record Length (varint):16,LogRecord (protobuf - variable):48,Trailer (20 bytes):32" -->
```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                          Magic = LCAT                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Format Version = 3                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   Checkpoint Length (varint)  |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|              LogCheckpoint (protobuf - variable)              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trailer (20 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|     Record Length (varint)    |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|                LogRecord (protobuf - variable)                |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trailer (20 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

As a grammar (a `frame` is a varint byte length, the bytes of that protobuf
message, and its trailer):

```abnf
log-file    = header checkpoint *record
header      = magic version
magic       = %x4C.43.41.54        ; "LCAT"
version     = u32                  ; big-endian, currently 3
checkpoint  = frame                ; protobuf LogCheckpoint (log.proto)
record      = frame                ; protobuf LogRecord (log.proto): an intention or a GC record
frame       = varint *OCTET trailer ; varint length L, then L octets, then the trailer
trailer     = incarnation offset crc
incarnation = u64le                ; the object's: the same in every frame of it
offset      = u64le                ; where the frame starts in the object (its varint)
crc         = u32le                ; CRC32C of the varint, the body, incarnation and offset
```

```
Offset  Size   Field             Description
------  ----   -----             -----------
  0       4    magic             "LCAT" (0x4C 0x43 0x41 0x54)
  4       4    formatVersion     Big-endian int32, must be 3 (AtomicFileLog.FORMAT_VERSION)
                          Total: 8 bytes
```

Everything after the header is variable-length. The bit-grid widths of the
varint and protobuf regions above are schematic: a varint is 1 or more bytes,
and the protobuf bodies are tag-keyed, with no fixed offsets (the same caveat
applies to the frames in [SPEC.md](SPEC.md) §"Worked examples"). Each object
has exactly one checkpoint, and every record in it follows that checkpoint:
a record is never written without the checkpoint it replays onto.

**Trailers.** Each frame names the object it was written into and where it
starts. The incarnation is a random 64-bit number that each replace draws for
the object it writes (every attempt its own), in every frame it writes; an
append copies it from the version its condition names. The offset is that of
the frame's varint. The checksum (CRC32C, `java.util.zip.CRC32C`) covers the
varint, the body, the incarnation and the offset, so it catches a splice inside
a frame, which the other two cannot. The trailer comes last, so that a reader
can check the frame that ends at any length N from the 20 bytes before N
(a tail read, [TAIL_READS.md](TAIL_READS.md)). It costs 20 bytes a frame.
Why every frame names its object truly, by induction over the store's writes,
is TAIL_READS.md §"Why a tail read is sound".

A read (`AtomicFileLog.read`) reads the whole object, checks the magic and
the version, and splits the rest into the checkpoint and the records, checking
every frame: it lies within the object, its checksum holds, its offset is where
the frame before ended, and its incarnation is the checkpoint's. A read that
fails a check, or whose object ends before the length its lookup found, was
torn by a write that raced it or served wrong by the store
(`FrameCheckException`), and `read()` reads again (below). Replay is the log's
([LOG.md](LOG.md) §"Replay"). `AtomicFileLog.encode` (with or without an
incarnation), `extend` (an append's bytes) and `decode` turn a checkpoint and
records into an object's bytes and back, for tests and tools; `decode` also
reads format 2, unchecked, for captured logs.

## Operations

| `SharedLog` | On the object |
|---|---|
| `capabilities()` | appends if the FileIO does at the object's location (`supportsAppend(location)`), conditionally; replaces (fused); no separate checkpoints; reads its own writes |
| `read()` | the whole object, bound to the version it found: one GET where the store's reads record their version (`readsRecordVersion()`: S3, ADLS), else a lookup and a GET (GCS); a read cut part way by a write reads on from where it stopped (below) |
| `probe()` | the object's version and length, without reading it; a tail that does not exist if the object does not |
| `append(record, tail)` | appends the record's frame at the tail's length, conditioned on its version (`Strategy.APPEND`), naming that version's incarnation: from the view this log read or wrote at the tail, or, for a tail a probe found, from that version's last trailer, read pinned to it (a version superseded since fails as a lost race, unsent). An unconditional append is refused. Where the store takes no append at the object's location (`supportsAppend(location)` false), it is a replace conditioned on the tail's version (`Strategy.CAS`) writing that version's bytes and the frame, of its incarnation: the object the append would have left, so tail reads continue across it; from a probed tail, whose bytes it did not read, it is not sent. The runtime never appends there (`capabilities()` says no append); a segmented log's Installs do (an Azure catalog object kept as a Block Blob, errata D58 (flat namespace: Block Blob object)) |
| `replace(tail, checkpoint, records)` | writes `[header][checkpoint][records]`, framed with an incarnation drawn for the write, as the whole object, conditioned on the tail's version, or on the object's absence if the tail does not exist (`Strategy.CAS`) |
| `readThrough(receipt)` | the object the write left, so its record is among the records (P3): without a read when the write says what it holds (a replace holds what it wrote; an append conditioned on a tail whose bytes this log read or wrote holds those bytes and the record), else by reading the version the write wrote, or the live object if a later write superseded it |
| `readAfter(tail)` | from a tail whose bytes this log read or wrote (incarnation X, length N): a GET of the bytes of the object's version V from N - 20 to its end, as one request where the store's reads record their version, else after a lookup of V and its length L (pinned, step 0). If those 20 bytes are the trailer of the frame the tail ends with, V is X extended, and the view is the tail's checkpoint and records (the same arrays) and the frames after N, each checked; else (another incarnation, or a shorter object) V read whole, a GET of it from its start. From a tail a probe found, a whole read ([TAIL_READS.md](TAIL_READS.md) "Reads") |
| `putCheckpoint`, `trim` | not supported (a replace checkpoints) |

**Tails.** A tail is the object's version (an ETag or generation) and length.
The next conditional write names that version: an append at that offset (S3
Express's write offset, an Azure Append Blob's position), a replace of that
version (if-match, a generation precondition). A tail has always looked the
object up: `read()` and `probe()` take the length through the snapshot the next
write names (`getLength()`), which pins the version it saw on every store. The
fork's atomic writes take a snapshot that has seen no version to name an absent
object (a CAS from it creates the object only if none exists, with no lookup),
so a tail that had not looked would turn a replace into a failed create. A tail
continues an earlier one if the object did not shrink and, where the log read
or wrote the bytes at both, it is the same incarnation: a replace that made
the object longer does not continue it. A tail a probe found is compared by
length; the commit loop with tail reads off resends from it, framed from the
probed version's last trailer, which costs a resend at most: the record is the
same, and replay applies it once. A tail has a position (its incarnation and
length, LOG.md "Positions") where the log read or wrote its bytes.

An append conditioned on a tail must fail unless the object is exactly the
version the tail is bound to, not merely as long: a provider requirement the
fork's `SupportsAtomicOperationsContractTest` checks
(`appendPinnedToAVersionReplacedAtTheSameLengthFails`; S3 Express's `If-Match`
with the write offset, an Azure Append Blob's `If-Match` with the append
position). A read through such an append, from a tail whose bytes the log read
or wrote, rests on it: the object is those bytes and the record, known without a
read.

**Reads.** A read is of one version: the fork's read contract
(`SupportsAtomicOperations`, whose contract suite has read cases). Where the
store's reads record the version they find (`readsRecordVersion()`: S3,
ADLS), the read is first: one GET, whose response reports the version and the
object's length, which the file keeps, and every later request of the read
asks for that version (`If-Match`). Elsewhere (GCS, whose reads record none,
or `fileio.catalog.read.lookup`) the lookup that binds its tail chooses the
version, and the GET asks for it (GCS's `if-generation-match`). A write that
lands between two requests of a read fails the later one as stale
(`StaleReadException`) rather than return part of another object, and so does
one that lands while a single request streams, which ADLS reports whether or
not the request asked for a version (409 BlobModifiedWhileReading, which the
fork's `ADLSInputStream` throws as stale: Bug 167 (ADLS concurrent-append read
failed)); the read then reads again. One read
may be several requests: ADLS's SDK downloads blocks of 4 MiB, each after the
first asking for the version the first found, so under steady appends a read
of more than a block seldom finds a quiet stretch as long as its blocks. A
read cut after it read some bytes keeps them and reads on from there, with a
GET of the version live then, joining what it read before (Bug 114 (big ADLS
reads fail under appends)); a read cut before it read a byte, or whose join
fails a check, reads again from the start (up to `READ_ATTEMPTS`). A tail read
that found the object replaced reads it whole, asking for the version its GET
found; if that read fails, the next attempt reads the live object whole rather
than from the replica's tail again, which would find another incarnation again
(a replace is never undone) and ask for a version that an object appended to as
often as it is read has superseded by then (Bug 169 (replaced-replica read
fails stale): w2 on S3 Express, a maintenance writer's replica from before a
compaction failed every attempt under 16 writers' appends). An append
leaves the bytes before the cut as they were, so the join is the live
version. A replace does not, and its join fails the frames' checks: every
frame must check and name one incarnation, so a cut after any frame meets
the new object's incarnation; a cut inside the first frame (a checkpoint
longer than a block) meets the frame's own trailer, which must give its
offset and checksum, and each version a read was cut in must end where a
frame of the join ends. Only a replace that holds the cut version's bytes up
to the cut passes (one that wrote the same checkpoint again), and then the
join is that replace. A store without appends (GCS) reads again from the
start, since no version there extends another. A page of the log is written
once, so its read is one GET on any store. A
store that breaks that contract, serving the live version or the rest of one
from a reopened stream, serves bytes the frames' checks reject, unless they are
of the same incarnation: a version that extends the one read, or a prefix of
it that ends at a frame's end, where a shorter live version ended the stream (a
GET from past an object's end is the stream's end). So a read ends where its
version does. After a lookup it reads the length the lookup found, and a stream
that ends sooner fails it. In one GET it reads to the stream's end, which must
be the length the GET reported for the version, which the file keeps (no
request): a prefix of the version, every frame of which checks, is not the
version, and a read that took it for the version could go back behind a
replica it continued, and reject a commit whose record had applied (Bug 122
(spliced read went backwards)). Either way, `read()` reads again. A read
through an append from a probed tail, whose version a later write superseded,
reads the live object, which holds the append's record unless a replace folded
it into a checkpoint (then the commit is ambiguous, P3). A store's accelerated
read path (S3's analytics accelerator, GCS's analytics core) reads the live
object, and a catalog's FileIO must leave it off (errata T6).

**Signals.** Each write is prepared (`AtomicOutputFile.prepare`, which
computes the checksum the store checks) and then sent (`writeAtomic`). The
fork's exceptions map onto the log's ([LOG.md](LOG.md) §"Failures"):

| Store | Log |
|---|---|
| a failure in `prepare` | `LogNotSentException`: nothing was sent |
| `StorageThrottleException` (a 429, a 5xx, GCS's per-object update rate) | `LogThrottledException`. Mapped before `CASException`, its superclass |
| `SegmentLimitException` (S3 Express: 10,000 parts; an Azure Append Blob: 50,000 blocks) | `LogFullException` |
| `StorageRefusedException` (a client error that proves nothing landed: 400, 401, 403, 413, 501, ... on the write's only attempt; never 404, 408, 409, 412, 429, nor a 4xx after the SDK's retries, which an earlier attempt may have landed before) | `LogRefusedException`: the commit is rejected at once (`REFUSED`; Bug 118 (refused writes reported unknown)) |
| `CASException`, `AppendException` | `LogConflictException` |
| any other failure | the write's outcome is unknown |

## Commits on one object

The commit loop ([LOG.md](LOG.md) §"The commit loop") appends a record when
it can, and replaces the object with its record when no append can carry it:

- the FileIO cannot append at the object's location (`supportsAppend(location)` is
  false: `GCSFileIO`, and `S3FileIO` outside directory buckets);
- an append was refused as full (`SegmentLimitException`): the object holds as
  many writes as the store allows, whatever the thresholds say (Bug 66);
- the record is larger than one append to the store writes
  (`maxAppendBytes`, less the record's length prefix; ADLS's `AppendBlock`
  limit), whatever the thresholds say (Bug 71);
- or the compaction policy is due even on an object with no records after its
  checkpoint (`max.append.count` 0, CAS only); with
  `fileio.catalog.compact.after.commit` false (fused, for ablation), whenever it
  says the object is due: the read it staged on holds at least
  `max.append.count` intention records, or its record would take the records
  after the checkpoint past `max.append.size` bytes (the whole object, with
  `max.append.size.basis` `object`).

Such a replace writes `[header][checkpoint][gc][page-outs][record]`: the
checkpoint of the state the writer read (after a lost race, one it read
again), a GC record at its watermark (none when GC is off), the PageOuts that
seal the committed set's oldest blocks (none until the set outgrows the page
threshold), and its own record, which replay verifies against the checkpoint
and applies as it would an append ([LOG.md](LOG.md) §"The committed set and
GC"). Afterwards the object holds one intention record.

Otherwise a writer compacts after its commit (the default): once its record
has landed in an object past the policy's limits, at a point past them it
draws, it replaces the version its record landed in with
`[header][checkpoint][gc][page-outs]`, a checkpoint of that version and no
record, conditioned on that version; one that loses its race to an append is
dropped, and the commit stands ([LOG.md](LOG.md) §"Compaction",
[TAIL_READS.md](TAIL_READS.md) "Compaction after the commit"). Afterwards the
object holds no intention record.

**Pages.** The committed set's pages are objects beside the catalog's, at
`<catalog location>.committed/<level>-<index>-<digest hex>`
([COMMITTED_PAGING.md](COMMITTED_PAGING.md)), and snapshot pages beside them
([SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md)). A page's name is a content address,
so another writer may put a page that exists: a put creates the page only if
no object has its name, in one conditional write (a CREATE: a write that
requires the name to be free, for an object nothing appends to), and one that
finds the page there writes nothing and succeeds. A store may keep a page in a
form that takes no append: on Azure a CREATE is one Put Blob of a Block Blob,
where the catalog object's CAS stages an Append Blob and renames it onto the
object (a rename is billed as about a hundred writes); S3 and GCS write a page
as they create the catalog object, with one conditional PUT. It never writes a
page in place: on a GCS zonal
bucket a plain write is an appendable upload, visible before it is finalized,
so a reader of a page a checkpoint names, during another writer's put of it,
found it short, and a writer that crashed in the put left it short (Bug 116
(zonal page re-put not atomic)). A replace puts the pages its
PageOuts name before it writes; the checkpoint it writes is the replay of the
version it replaces, so it still holds those blocks, and the next replace's
checkpoint holds their references instead. The replace whose GC record drops a
page deletes it once the write lands, and then sweeps the orphans (pages no
PageOut references whose node the floor has passed), which needs a store that
lists by prefix. Replay never reads a page; a writer reads one only to learn
whether a commit whose id the floor has passed applied.

| Property | Default | Purpose |
|---|---|---|
| `fileio.catalog.max.append.count` | 1000 | Soft limit on intention records (GC records not counted): past it, a writer whose commit landed compacts after it, at a point it draws (fused: a writer that reads at least this many replaces instead of appending). The log can run past it: compactions lose races to appends. The stores bound it (S3 Express 10,000 parts, Azure Append Blob 50,000 blocks): an append past one is refused, and the writer replaces the object with its record instead, so a count above the store's limit costs a refused append, not a stuck catalog. It was 100 until 2026-11-10, the best of 0, 100 and 1000 on S3 Express before tail reads (design.md §"Choosing append vs CAS"); 1,000 is provisional (errata D14). **0 replaces on every commit**, which an S3 general-purpose bucket needs |
| `fileio.catalog.compact.after.commit` | `true` | Whether a writer compacts after its commit (`true`) or the commit past the limits replaces the object with its record (`false`, for ablation) |
| `fileio.catalog.max.append.size` | 16777216 | Soft target for the records after the checkpoint (a reader replays them, a compaction rewrites them) |
| `fileio.catalog.max.append.size.basis` | `tail` | What `max.append.size` bounds: `tail`, the records after the checkpoint, or `object`, the whole object (for ablation) |
| `fileio.catalog.checkpoint.memoize` | `true` | Whether a checkpoint writes an inline table unchanged since a decode or an earlier encode as the bytes it had (docs/CHECKPOINT_PLAN.md R0.2); `false` encodes every table (for ablation) |
| `fileio.catalog.throttle.retry.min-wait-ms` | 200 | First wait before sending again a write that storage throttled ([LOG.md](LOG.md) §"The commit loop") |
| `fileio.catalog.race.retry.basis` | `latency` | What bounds the random wait after a lost race or a write whose outcome is unknown, before the writer reads or probes the object again: `latency`, 4 of its writes' observed latency, doubling per lost race or unknown write up to 64; `fixed`, `race.retry.min-wait-ms` ([LOG.md](LOG.md) §"The commit loop") |
| `fileio.catalog.race.retry.min-wait-ms` | 100 | With `race.retry.basis` `fixed`, or `latency` before the writer has timed a write, the first bound of the wait after a lost race or a write whose outcome is unknown, doubling up to 1 s; 0: no wait, either basis |
| `fileio.catalog.committed.retention.ms` | 1800000 (30 min) | How long the committed set keeps an id ([LOG.md](LOG.md) §"The committed set and GC") |
| `fileio.catalog.committed.admission.ms` | 300000 (5 min, provisional) | The admission window A: a replace pages only blocks of ids older than this, and a commit slower than it is rejected and retried ([COMMITTED_PAGING.md](COMMITTED_PAGING.md)) |
| `fileio.catalog.committed.page.threshold` | 1048576 (1 MiB) | The threshold T: a replace pages the oldest blocks while the inline set is larger |

**CAS-only mode.** A store that replaces conditionally but cannot append
needs every commit to replace. On GCS (a generation precondition) the log
forces it: `GCSFileIO.supportsAppend()` is false. So it does on an S3
general-purpose bucket (if-match): `S3FileIO.supportsAppend(location)` is true
only in directory buckets (S3 Express), the only buckets that take an append
at a write offset. A replace that loses a race rebases on a
fresh read, so concurrent commits whose preconditions do not overlap all
succeed, as they would by append.

**Races.** No hint in the object says when to compact: each writer decides
from the record count of the version its commit landed in (fused: the version
it last read). After a lost append race the loop reads what followed its
replica (tail reads; with them off, it probes the object's length, and if the
object grew it resends at the new length, its count a lower bound). Writers
configured with different thresholds disagree on when to compact, but cannot
corrupt the catalog: every write is conditional (P4).

**Creating the object.** `FileIOCatalog.initialize` calls
`CatalogLog.bootstrap`, which commits an intention setting the catalog's
conflict encoding (SPEC.md §"Conflict Encodings") to a log that does not
exist: a replace conditioned on the object's absence, writing the
checkpoint of the empty catalog, a GC record, and the bootstrap record,
whose id joins the committed set like any other. Writers may
bootstrap at once: one creates the object, and the others find it created.

## Schema evolution

The header's `formatVersion` must equal `AtomicFileLog.FORMAT_VERSION` (3), or,
for a segmented log's catalog object, `SEGMENTED_FORMAT_VERSION` (4): the same
frames, holding the checkpoint, the position it covers, where the segments are
(unless at the default) and the segments' Installs and Retired entries
([LOG_SEGMENTS.md](LOG_SEGMENTS.md),
[AZURE_LOG_FORMAT.md](AZURE_LOG_FORMAT.md) §3.1). A log opened for one refuses
the other, so a client without a segment store never appends to a segmented
log's catalog object.
Version 1 was the layout before the envelope, with the catalog's checkpoint
and transactions framed directly; version 2 framed the envelope with no
trailers. A log refuses any other version; `AtomicFileLog.decode`, for tools,
reads 3 and 4, and version 2 unchecked (captured logs). Changes
inside the envelope are gated by `LogCheckpoint.min_reader_version`
([LOG.md](LOG.md) §"The envelope"), and changes to the catalog's messages by
`Checkpoint.min_reader_version` ([SPEC.md](SPEC.md) §"Schema Evolution").

## Key files

| File | Purpose |
|------|---------|
| `intentlog-fileio/src/main/java/org/intentlog/fileio/AtomicFileLog.java` | The layout; reads, appends and replaces through `SupportsAtomicOperations` |
| `intentlog-fileio/src/test/java/org/apache/iceberg/io/InMemoryAtomicFileIO.java` | An in-memory store that enforces conditional appends and replaces, with faults, segment limits, append size limits and read modes (a stream that binds at its open, or a lazy GET pinned, live or spliced, as S3 before step 0 could serve one), for tests |
| `intentlog-core/src/main/java/org/intentlog/LogRuntime.java` | The commit loop |
| `intentlog-core/src/main/proto/log.proto` | The envelope |
