# The atomic-file log

`AtomicFileLog` (intentlog-fileio) keeps an intention log ([LOG.md](LOG.md))
in one object of a store with conditional writes, through the Iceberg fork's
`SupportsAtomicOperations`: S3 (by CAS on general-purpose buckets, and by
append too on Express One Zone), GCS (by CAS) and Azure (both where the
object is an Append Blob, by CAS where it is a Block Blob: the ADLS FileIO's
`adls.atomic.blob-type`). `FileIOCatalog` keeps its catalog this way, in the
object `<warehouse>/catalog`: the catalog file.

This document specifies the object's layout, and how the log's operations
and the commit loop map onto the store's conditional writes. The envelope of
the checkpoint and of each record is the log's
([LOG.md](LOG.md) §"The envelope"); what the catalog puts inside them is in
[SPEC.md](SPEC.md). For a byte-level walkthrough of real files, open
[format-explorer/index.html](format-explorer/index.html) in a browser.

## Layout

A fixed 8-byte header, a framed checkpoint, then the framed records appended
after it. Each frame is a varint length, the message, and a 20-byte trailer
(format 3; [TAIL_READS.md](TAIL_READS.md) "The format (version 3)"):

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
records into an object's bytes and back, for tests and tools; `decode` reads
formats 3, 4 and 5 (below), and format 2 unchecked, for captured logs.

## Operations

| `SharedLog` | On the object |
|---|---|
| `capabilities()` | appends if the FileIO does at the object's location (`supportsAppend(location)`), conditionally; replaces (fused); no separate checkpoints; reads its own writes |
| `read()` | the whole object, bound to the version it found: one GET where the store's reads record their version (`readsRecordVersion()`: S3, ADLS), else a lookup and a GET (GCS); a read cut part way by a write reads on from where it stopped (below) |
| `probe()` | the object's version and length, without reading it; a tail that does not exist if the object does not |
| `append(record, tail)` | appends the record's frame at the tail's length, conditioned on its version (`Strategy.APPEND`), naming that version's incarnation: from the view this log read or wrote at the tail, or, for a tail a probe found, from that version's last trailer, read pinned to it (a version superseded since fails as a lost race, unsent). An unconditional append is refused. Where the store takes no append at the object's location (`supportsAppend(location)` false), it is a replace conditioned on the tail's version (`Strategy.CAS`) writing that version's bytes and the frame, of its incarnation: the object the append would have left, so tail reads continue across it; from a probed tail, whose bytes it did not read, it is not sent. The runtime never appends there (`capabilities()` says no append); a segmented log's Installs do (an Azure catalog object kept as a Block Blob, errata D58 (Block Blob catalog object)) |
| `replace(tail, checkpoint, records)` | writes `[header][checkpoint][records]`, framed with an incarnation drawn for the write, as the whole object, conditioned on the tail's version, or on the object's absence if the tail does not exist (`Strategy.CAS`) |
| `readThrough(receipt)` | the object the write left, so its record is among the records (P3): without a read when the write says what it holds (a replace holds what it wrote; an append conditioned on a tail whose bytes this log read or wrote holds those bytes and the record), else by reading the version the write wrote, or the live object if a later write superseded it |
| `readAfter(tail)` | from a tail whose bytes this log read or wrote (incarnation X, length N): a GET of the bytes of the object's version V from N - 20 to its end, as one request where the store's reads record their version, else after a lookup of V and its length L, the GET pinned to V. If those 20 bytes are the trailer of the frame the tail ends with, V is X extended, and the view is the tail's checkpoint and records (the same arrays) and the frames after N, each checked; else (another incarnation, or a shorter object) V read whole, a GET of it from its start. From a tail a probe found, a whole read ([TAIL_READS.md](TAIL_READS.md) "Reads") |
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
store's reads record the version they find (`readsRecordVersion()`: S3, ADLS),
the read is first: one GET, whose response reports the version and the
object's length, which the file keeps, and every later request of the read
asks for that version (`If-Match`). Elsewhere (GCS, whose reads record none,
or `fileio.catalog.read.lookup`) the lookup that binds its tail chooses the
version, and the GET asks for it (GCS's `if-generation-match`). A write that
lands between two requests of a read fails the later one as stale
(`StaleReadException`) rather than return part of another object, and so does
one that lands while a single request streams, which ADLS reports whether or
not the request asked for a version (409 BlobModifiedWhileReading, which the
fork's `ADLSInputStream` throws as stale); the read then reads again. One read
may be several requests: ADLS's SDK downloads blocks of 4 MiB, each after the
first asking for the version the first found, so under steady appends a read
of more than a block seldom finds a quiet stretch as long as its blocks. A
read cut after it read some bytes keeps them and reads on from there, with a
GET of the version live then, joining what it read before
(`TestChunkedReads`); a read cut before it read a byte, or whose join fails a
check, reads again from the start (up to `READ_ATTEMPTS`, 10). A tail read
that found the object replaced reads it whole, asking for the version its GET
found; if that read fails, the next attempt reads the live object whole rather
than from the replica's tail again, which would find another incarnation again
(a replace is never undone) and ask for a version that an object appended to
as often as it is read has superseded by then
(`TestChunkedReads#aTailReadFromAReplacedReplicaReadsTheLiveObjectPastAppends`).
An append leaves the bytes before the cut as they were, so the join is the
live version. A replace does not, and its join fails the frames' checks: every
frame must check and name one incarnation, so a cut after any frame meets the
new object's incarnation; a cut inside the first frame (a checkpoint longer
than a block) meets the frame's own trailer, which must give its offset and
checksum, and each version a read was cut in must end where a frame of the
join ends. Only a replace that holds the cut version's bytes up to the cut
passes (one that wrote the same checkpoint again), and then the join is that
replace. A store without appends (GCS) reads again from the start, since no
version there extends another. A page of the log is written once, so its read
is one GET on any store (unless lookups are asked for,
`fileio.catalog.read.lookup`). A store that breaks that contract, serving the
live version or the rest of one from a reopened stream, serves bytes the
frames' checks reject, unless they are of the same incarnation: a version that
extends the one read, or a prefix of it that ends at a frame's end, where a
shorter live version ended the stream (a GET from past an object's end is the
stream's end). So a read ends where its version does. After a lookup it reads
the length the lookup found, and a stream that ends sooner fails it. In one
GET it reads to the stream's end, which must be the length the GET reported
for the version, which the file keeps (no request): a prefix of the version,
every frame of which checks, is not the version, and a read that took it for
the version could go back behind a replica it continued, and reject a commit
whose record had applied
(`TestAtomicFileLog#aReadEndingShortOfTheVersionItsGetFoundReadsAgain`).
Either way, `read()` reads again. A read through an append from a probed tail,
whose version a later write superseded, reads the live object, which holds the
append's record unless a replace folded it into a checkpoint (then the commit
is ambiguous, P3). A store's accelerated read path (S3's analytics
accelerator, GCS's analytics core) reads the live object, and a catalog's
FileIO must leave it off (errata T6 (accelerated read path untested)).

**Signals.** Each write is prepared (`AtomicOutputFile.prepare`, which
computes the checksum the store checks) and then sent (`writeAtomic`). The
fork's exceptions map onto the log's ([LOG.md](LOG.md) §"Failures"):

| Store | Log |
|---|---|
| a failure in `prepare` | `LogNotSentException`: nothing was sent |
| `StorageThrottleException` (a 429, a 5xx, GCS's per-object update rate) | `LogThrottledException`. Mapped before `CASException`, its superclass |
| `SegmentLimitException` (S3 Express: 10,000 parts; an Azure Append Blob: 50,000 blocks) | `LogFullException` |
| `StorageRefusedException` (a client error that proves nothing landed: 400, 401, 403, 413, 501, ... on the write's only attempt; never 404, 408, 409, 412, 429, 499, nor a 4xx after the SDK's retries, which an earlier attempt may have landed before) | `LogRefusedException`: the commit is rejected at once (`REFUSED`; `TestAtomicFileLog#aRefusalIsARefusalNotAnUnknownOutcome`) |
| `CASException`, `AppendException` | `LogConflictException` |
| any other failure | the write's outcome is unknown |

## Commits on one object

The commit loop ([LOG.md](LOG.md) §"The commit loop") appends a record when
it can, and replaces the object with its record when no append can carry it:

- the FileIO cannot append at the object's location (`supportsAppend(location)` is
  false: `GCSFileIO`, `S3FileIO` outside directory buckets, and `ADLSFileIO`
  where it keeps the object as a Block Blob);
- an append was refused as full (`SegmentLimitException`): the object holds as
  many writes as the store allows, whatever the thresholds say
  (`TestCatalogRegressions$AppendsPastTheStoresLimit`);
- the record is larger than one append to the store writes
  (`maxAppendBytes`, less the record's length prefix and its trailer; ADLS's
  `AppendBlock` limit), whatever the thresholds say
  (`TestCatalogRegressions$AppendsPastTheStoresSizeLimit`);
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
record, conditioned on that version. One that loses its race to appends is
sent again, at most 4 times and only where it is likely to land
(`CompactionPolicy.resend`), conditioned on the version a tail read found,
with the records that beat it copied in front of its GC record:
`[header][checkpoint][records][gc][page-outs]`. Otherwise it is dropped, and
the commit stands whatever becomes of it ([LOG.md](LOG.md) §"Compaction",
[TAIL_READS.md](TAIL_READS.md) "Compaction after the commit"). Afterwards the
object holds no intention record, or only those the resend copied.

**Pages.** The committed set's pages are objects beside the catalog's, at
`<catalog location>.committed/<level>-<index>-<digest hex>`
([COMMITTED_PAGING.md](COMMITTED_PAGING.md)), and snapshot pages beside them
([SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md)). A page's name is a content
address, so another writer may put a page that exists: a put creates the page
only if no object has its name, in one conditional write (a CREATE: a write
that requires the name to be free, for an object nothing appends to), and one
that finds the page there writes nothing and succeeds
(`TestAtomicFileLog#aPagePutThatLosesItsCreationSucceeds`). A store may keep a
page in a form that takes no append: on Azure a CREATE is one Put Blob of a
Block Blob, where a catalog object kept as an Append Blob is replaced by
staging one and renaming it onto the object (a rename is billed as about a
hundred writes); S3 and GCS write a page as they create the catalog object,
with one conditional PUT. It never writes a page in place: on a GCS zonal
bucket a plain write is an appendable upload, visible before it is finalized,
so a reader of a page a checkpoint names, during another writer's put of it,
would find it short, and a writer that crashed in the put would leave it
short. A replace puts the pages its PageOuts name before it writes; the
checkpoint it writes is the replay of the version it replaces, so it still
holds those blocks, and the next replace's checkpoint holds their references
instead. The replace whose GC record drops a page deletes it once the write
lands, and then sweeps the orphans (pages no PageOut references whose node the
floor has passed), which needs a store that lists by prefix. Replay never
reads a page; a writer reads one only to learn whether a commit whose id the
floor has passed applied.

**Settings.** [CONFIGURATION.md](CONFIGURATION.md) lists every property and
its default; for this log they mean the following. The compaction policy's
limits are `fileio.catalog.max.append.count`, the intention records after the
checkpoint (GC records not counted; 1,000, provisional: errata D14 (fixed
compaction knobs)), and `fileio.catalog.max.append.size`, their bytes (16 MiB:
a reader replays them, a compaction rewrites them; `max.append.size.basis`
`object` bounds the whole object instead, for ablation). Both are soft: past
them a writer compacts after its commit, at a point it draws, and compactions
lose races to appends, so the object can run past them. A count of 0 replaces
on every commit. The store's own cap bounds the object whatever the count says
(S3 Express 10,000 parts, an Azure Append Blob 50,000 blocks): the append past
it is refused, and the writer replaces the object with its record, so a count
above the cap costs a refused append, not a stuck catalog.
`fileio.catalog.compact.after.commit` false makes the commit past the limits
replace the object with its record instead (fused, for ablation).
`fileio.catalog.checkpoint.memoize` writes an inline table unchanged since a
decode or an earlier encode as the bytes it had (`CheckpointMemo`,
[CLIENT_MEMORY.md](CLIENT_MEMORY.md)); off, a checkpoint encodes every table
(for ablation). The waits after a throttled write, a lost race and an
ambiguous write are the commit loop's ([LOG.md](LOG.md) §"The commit loop"):
by default a lost race waits by the latency of the writer's own writes, so no
setting depends on the store. The committed set's retention (30 minutes),
admission window A (5 minutes, provisional) and page threshold T (1 MiB) say
how long a writer learns its outcome exactly, and which ids a replace pages
([LOG.md](LOG.md) §"The committed set and GC",
[COMMITTED_PAGING.md](COMMITTED_PAGING.md)).

**CAS-only mode.** A store that replaces conditionally but cannot append
needs every commit to replace. On GCS (a generation precondition) the log
forces it: `GCSFileIO.supportsAppend()` is false. So it does on an S3
general-purpose bucket (if-match): `S3FileIO.supportsAppend(location)` is true
only in directory buckets (S3 Express), the only buckets that take an append
at a write offset. And so it does on Azure where the object is a Block Blob,
which one conditional Put Blob replaces (`adls.atomic.blob-type` `block-blob`,
the ADLS FileIO's default on an account without a hierarchical namespace:
`ADLSFileIO.supportsAppend(location)` is false there). A replace that loses a
race rebases on a fresh read, so concurrent commits whose preconditions do not
overlap all succeed, as they would by append.

**Races.** No hint in the object says when to compact: each writer decides
from the record count and size of the version its commit landed in, against a
point past the limits it draws (fused: from the version it last read, at the
limits). After a lost append race the loop reads what followed its replica
(tail reads; with them off, it probes the object's length, and if the object
grew it resends at the new length, its count a lower bound). Writers
configured with different thresholds disagree on when to compact, but cannot
corrupt the catalog: every write is conditional (P4).

**Creating the object.** `LogCatalog.initialize` (a `FileIOCatalog`'s) calls
`CatalogLog.bootstrap`, which commits an intention setting the catalog's
conflict encoding (SPEC.md §"Conflict Encodings") and its snapshot paging
([SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md)) to a log that does not exist: a
replace conditioned on the object's absence, writing the checkpoint of the
empty catalog, a GC record, and the bootstrap record, whose id joins the
committed set like any other. Writers may bootstrap at once: one creates the
object, and the others find it created.

## Schema evolution

The header's `formatVersion` must equal `AtomicFileLog.FORMAT_VERSION` (3); for
a segmented log's catalog object, `SEGMENTED_FORMAT_VERSION` (4): the same
frames, holding the checkpoint, the position it covers, where the segments are
(unless at the default) and the segments' Installs and Retired entries
([LOG_SEGMENTS.md](LOG_SEGMENTS.md),
[AZURE_LOG_FORMAT.md](AZURE_LOG_FORMAT.md) §3.1); for a stream log's catalog
object, `STREAM_FORMAT_VERSION` (5): the same frames, holding the checkpoint,
the position it covers and the stream its records are in, replaced only by a
checkpoint ([KAFKA_LOG.md](KAFKA_LOG.md)). A log opened for one format refuses
the others, so a client without a segment or stream store never appends to
such a catalog object (`AtomicFileLog.segmented`, `streamed`). A log refuses
any other version. `AtomicFileLog.decode`, for tools, reads 3, 4 and 5, and
format 2 (format 3's frames without trailers) unchecked, for captured logs.
Changes inside the envelope are gated by `LogCheckpoint.min_reader_version`
([LOG.md](LOG.md) §"The envelope"), and changes to the catalog's messages by
`Checkpoint.min_reader_version` ([SPEC.md](SPEC.md) §"Schema Evolution").

## Key files

| File | Purpose |
|------|---------|
| `intentlog-fileio/src/main/java/org/intentlog/fileio/AtomicFileLog.java` | The layout; reads, appends and replaces through `SupportsAtomicOperations` |
| `intentlog-fileio/src/test/java/org/apache/iceberg/io/InMemoryAtomicFileIO.java` | An in-memory store that enforces conditional appends and replaces, with faults, segment limits, append size limits and read modes (a stream that binds its version as it opens, or a lazy GET served pinned, live or spliced, as a store that breaks the read contract could serve one), for tests |
| `intentlog-core/src/main/java/org/intentlog/LogRuntime.java` | The commit loop |
| `intentlog-core/src/main/proto/log.proto` | The envelope |
