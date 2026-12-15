# Reading the log's tail

A reader that holds a replica of the catalog's log reads only what follows it:
on one object, a ranged GET from where its replica ends; on a shared log, a
read after the replica's tail; either way folded onto the replica. This doc
gives what any log's reads must show for that to be sound (positions), how one
object shows it (format 3's frame trailers), the tail read and why it is
sound, and what tail reads change around them: the commit loop reads after a
lost append race instead of probing, a writer compacts after its commit
rather than with it, and a commit's first attempt may stage on the table its
operations hold. The settings are `fileio.catalog.read.tail`,
`fileio.catalog.read.lookup`, `fileio.catalog.compact.after.commit` and
`fileio.catalog.commit.refresh` ([CONFIGURATION.md](CONFIGURATION.md) "Reads
and loads", "Commits and compaction"): their defaults are this design, and
the other values are ablations.

## Why

Without tail reads (`fileio.catalog.read.tail` false), `AtomicFileLog` reads
the whole catalog object every time. A writer that holds a replica replays
only the records after it (LOG.md "Replay"), but still transfers the
checkpoint. A commit through Iceberg then reads the object at least twice,
for the table's load and for `SnapshotProducer.apply`'s refresh, and an
append that lost a race once more: the loop probes the new length and resends
without reading, so its read through the resend has no bytes to extend and
reads the object back.

catalog-bench measured that cost before format 3 (campaign `e1-d20`: E1, the
paper's w1, at its lowest offered load, on S3 Express `s3x-2026-11`, which
prices a read at 7 ms a MiB; three runs each):

| Mode      | Tables | MiB a GET | GETs a merge append | MiB read a merge append | p50                  |
| --------- | ------ | --------- | ------------------- | ----------------------- | -------------------- |
| inline ML | 100    | 2.5       | 2.1                 | 5.1                     | 149 ms               |
|           | 300    | 7.5       | 2.4                 | 18.3                    | 350 ms               |
|           | 1,000  | 24.3      | 4.1                 | 99.3                    | 8,528 ms (saturated) |
| inline TM | 100    | 0.8       | 2.1                 | 1.7                     | 128 ms               |
|           | 300    | 2.5       | 2.3                 | 5.7                     | 163 ms               |
|           | 1,000  | 8.2       | 3.1                 | 25.4                    | 558 ms               |
| pointer   | 3,000  | 1.1       | 3.2                 | 3.5                     | 242 ms               |

Every one of these commits appended. E1's tables are shallow, so snapshot
paging (SNAPSHOT_PAGING.md) does not shrink them: the object grows with the
number of tables, about 25 KB a table inline ML and 8 KB inline TM here. At
1,000 inline-ML tables one GET of the catalog is about 170 ms of transfer, and
a merge append made four.

Only a store that appends gains much: S3 Express, and ADLS where the catalog
object is an Append Blob. Where every commit replaces the object (S3
general-purpose buckets, GCS, an ADLS catalog object kept as a Block Blob), a
read after another writer's commit reads a new object, whole.

## Positions: what every log's reads must show

Tail reads are one object's case of a question every log answers: how a
reader knows that what a read returned is the log (P1, LOG.md). It needs
three things, whatever the deployment:

1. **One prefix.** The view's checkpoint and records are one prefix of the
   log, not pieces of two versions of it.
2. **The joint.** The records start where the checkpoint ends, with none
   missing between. A log that stores its checkpoints apart from its records
   (the segmented log's catalog object and segments, the stream log's catalog
   object and Kafka topic) can serve a checkpoint and records that do not
   meet.
3. **A suffix continues.** The records a read returns after a tail the
   reader holds (`SharedLog.readAfter`) follow that tail, and are not those
   of a log that replaced it.

Each is a statement about positions. Every record has one in the log's
order, and every checkpoint covers the log through one; a read is right if
each record's position follows the one before it, starting at the
checkpoint's or at the held tail's. An overlap is harmless: a record that a
checkpoint holds, read again after it, does not apply twice (replay drops it
by its id in the committed set, or by the floor; the commit-protocol
fuzzer's DUPLICATE steps). A gap or a splice is not: the missing records'
effects are lost, and a spliced view is a state the log never held.

What prepared a record does not matter here. A record written against
checkpoint C_k that lands after C_{k+1} is judged where it lands: replay
checks its preconditions there. The reader needs only to know truly where
each record landed.

Who knows the positions depends on the log:

- **A log that assigns them** (a sequencer's offsets: `InMemorySharedLog`'s
  1, 2, ...; Kafka's offsets under the stream log) returns each record with
  its position, so its reads are already positions. What it needs besides is
  the joint. With checkpoints in an object and records in Kafka, Kafka's
  retention could delete records whatever the checkpoints say, and a consumer
  whose reset policy is `earliest` would skip the gap silently. So a
  checkpoint stored apart names the position it covers, and a read checks
  that the records after it start there.
- **One object** (`AtomicFileLog`) has none to return: a byte store returns
  bytes. Its writer knows each record's position exactly, though, since its
  append is conditioned on the exact version and length it extends; so it
  writes the position into the frame. That is the trailer below: the
  object's incarnation and the frame's offset are the record's position,
  and the checksum binds them to the frame's bytes. A replace writes the
  checkpoint and its records in one write, so the trailers check the joint
  too.

Writes need none of this. A write is conditioned on the tail its writer
read (P4), so it lands only where the writer expected. `AtomicFileLog`'s
receipt for an append from a view it read or wrote holds that view and the
new record (`append`), contiguous by the store's condition, not by a check.
Only reads rest on the store's word.

So, for every log:

- A checkpoint stored apart names the position it covers:
  `LogCheckpoint.through`, opaque bytes the provider encodes from the tail
  the compaction read, which `putCheckpoint(LogTail through, ...)` writes. A
  replace, which writes a checkpoint and its records in one write, names
  none; its provider checks the joint (one object's trailers). A read checks
  that the records after a checkpoint start where it says.
- A view of records alone (`readAfter`) states the position they start
  after (`LogView.start()`), and the runtime folds them onto a replica only
  if that is the replica's tail (`LogRuntime.checkFollows`; else
  `LogGapException`). A whole view's fold compares bytes
  (`LogRuntime.continued`).
- Each provider checks its records' chain by its own rule: dense positions
  for `InMemorySharedLog`, the trailers for one object, a segment's ordinal,
  record count and offset for the segmented log (LOG_SEGMENTS.md), and
  contiguous offsets for the stream log, where a read that skips one fails
  (KAFKA_LOG.md K4: its topic has neither transactions, whose markers would
  take offsets, nor compaction).

Positions are opaque bytes the runtime compares only for equality
(`LogTail.position()`, null where the provider cannot say: on one object, a
tail a probe found). That they are true is the provider's word (LOG.md
"Positions").

Resyncing on a suffix is then an optimization a log offers or not. From a
tail the reader holds, the provider returns what follows it, or a whole view,
or fails (`TrimmedException`), and the runtime reads whole. The hazard is a
suffix read that should fail and does not. A Kafka fetch at a trimmed offset
fails if the consumer's reset policy is `none`, as the stream log's consumers
set it. An S3 GET cannot be conditioned on "still the object I read" (an
append changes the ETag), so on one object the check is on the bytes that
come back.

## What a tail read must show

A reader holds a replica read at a tail: the object's version and its length
N, and the bytes up to N. It wants the bytes from N to the end, and the
object's version there, as the next conditional write's condition. The bytes
from N on are the log's records after the replica only if the object is still
the one the replica read, extended by appends. Nothing but the bytes can say
so:

- A length does not. A replace can write an object longer than N (a
  compaction that keeps a large tail, or a checkpoint that grew), and the
  bytes at N then fall anywhere in it. A check of lengths alone would read
  such a replace as growth. The commit loop would survive it (a resend of the
  same record applies once), but a reader that took the bytes at N for
  records would replay a state the log never held. The worst case is a frame
  boundary at N in the new object: the compaction that wrote C_{k+1} kept
  records whose frames happen to end there. The frames from N decode, and the
  reader would replay them after its own, missing whatever C_{k+1} holds
  before N. Only the position tells N in C_{k+1}'s object from N in C_k's.
  The reader need not reread the header to see it: the frame that ends at N
  names its object, in the 20 bytes the tail read's GET starts with (below).
- A version does not. An append changes the ETag or generation, and no store
  says whether one version extends another.
- A read pinned to a version (S3's and ADLS's `If-Match`, GCS's
  `if-generation-match`) shows that the bytes come from one object, not that
  the object extends the prefix the reader holds.
- A precondition on the GET cannot say it either. A ranged GET can carry
  `If-Match`, and is then served from that version or not at all. But the
  version the reader holds is the one before the appends it wants, so
  `If-Match` on it fails exactly when there is something new to read; what
  the reader needs is "the same incarnation, extended", and no store offers
  that condition (each append changes the ETag or generation). So whatever
  names the object must come back with the bytes, in the same response: in
  the bytes themselves (the trailer, inside the range the read needs anyway)
  or in the response's headers (an incarnation in object metadata, which a
  GET returns; [Alternatives](#alternatives-considered)).

Pinned reads are needed all the same. An unpinned GET that raced a replace,
or a stream reopened mid-read, could return the start of one object and the
rest of another. So every read of the fork's FileIOs asks for the version its
file has seen, a read of a superseded version fails as
`StaleReadException`, and `AtomicFileLog` reads again after one (the read
contract, ATOMIC_FILE_LOG.md). The fork's contract suite
(`SupportsAtomicOperationsContractTest`) checks it on every store: a file
that looked reads that version after a replace and after an append, and on a
store whose reads record their version (S3, ADLS), a file whose first request
was a read reads that version by a reopened stream, a range read and a new
stream, keeps its length, and fails a CAS rather than replace a version it
did not read. S3 Express honours `If-Match` on a GET. A store that broke that
contract could still serve a splice at a frame boundary, which would decode
without the trailers.

So the format carries what a tail read checks: each frame names the object
it belongs to and where it starts, with a checksum over both and its bytes. A
nonce in the checkpoint alone, which a provider of separate checkpoints needs
([Positions](#positions-what-every-logs-reads-must-show)), is not enough on
one object: the checkpoint is at the object's head, so a tail read would need
another request to see it, and a whole read spliced after the checkpoint
would still decode, since the frames after it would name nothing.

## The format (version 3)

The byte layout is ATOMIC_FILE_LOG.md "Layout": the header (`LCAT`, version
3), then the checkpoint's frame and each record's, each a varint length, the
body and a 20-byte trailer of the incarnation, the frame's offset and a
CRC32C. What each field is for:

- **incarnation**: a random 64-bit id that each replace draws for the object
  it writes, in every frame it writes (the checkpoint and the records after
  it); an append writes the incarnation of the object its condition names.
  No two objects share one, so a frame naming X was written into X.

  The trailer is the writer's statement, and the writer can only make it
  truly: [Why a tail read is sound](#why-a-tail-read-is-sound) proves, by
  induction over the store's writes, that every frame names the object it
  is in, and walks two writers' retries through a replace.
- **offset**: the byte offset at which the frame starts. An append is
  conditioned on the exact version and length it extends (ATOMIC_FILE_LOG.md
  "Operations"), so within one incarnation the frames are contiguous and
  each offset is the end of the frame before.
- **crc**: CRC32C over the length, the body, the incarnation and the offset.
  It catches a splice inside a frame, which the other two fields cannot: a
  trailer from one object after a body spliced from another.

The trailer comes last so that a reader can check the frame that ends at N
from its last 20 bytes, whatever the frame's size (the checkpoint's is the
object's bulk). It costs 20 bytes a frame, about 6% of a 330-byte record. The
trailer is `AtomicFileLog`'s framing, not log.proto's: the runtime's records
and checkpoints are the same bytes on every log.

Reading checks every frame: one incarnation throughout, each offset where the
last frame ended, each checksum. A read that fails a check raced a write or
was served wrong (`FrameCheckException`); `AtomicFileLog` reads again, up to
`READ_ATTEMPTS` (10) times, and then fails the read. Frames without trailers
(format 2) are left to `AtomicFileLog.decode`, for tools; the log reads and
writes format 3 alone (and its descendants: format 4 for the segmented log's
catalog object, 5 for the stream log's).

## Reads

**A whole read** (`read()`) is one GET of every byte where the store's GET
reports the version and length it read (`readsRecordVersion()`: S3, ADLS),
and a HEAD then a GET elsewhere (GCS), checked as above. One GET reads to the
stream's end, which must be the length the GET reported: a store that served
a superseded version's bytes up to where a shorter live version ends would
end the read at a frame's end, every frame checking, and a prefix of the
version is not the version, so such a read is read again
(`TestAtomicFileLog.aReadEndingShortOfTheVersionItsGetFoundReadsAgain`). A
view records its incarnation and its last frame's trailer.

**A tail read** (`readAfter(since)`), from a tail whose bytes this log read or
wrote (incarnation X, length N). Where the store's reads record their
version, it is one GET of [N − 20, end) of the version V it finds, which
reports V and its length L, where the read must end; then the checks of
items 3 and 4 below. If those bytes are not X's trailer, or the GET found
nothing (V ends before N − 20: a 416, which the stream reports as its end),
V is read whole, a second GET of V from its start. Elsewhere (GCS, or with
`fileio.catalog.read.lookup`):

1. A HEAD: the version V and its length L. If L < N, the object was replaced:
   a whole read (a GET of V's bytes). On a store without appends at the
   object's location (`supportsAppend(location)` false) every change is a
   replace, so L > N is a whole read too: a GET from N − 20 would only find
   a trailer that is not X's, and the whole read after it would cost a GET
   more ([Measured on S3 Standard](#measured-on-s3-standard);
   `TestAtomicFileLog.aLongerObjectOnAStoreWithoutAppendsIsReadWholeAtOnce`).
   L = N goes on to the GET, whose 20 bytes tell an unchanged object from a
   replace of the same length.
2. A ranged GET of [N − 20, L): the trailer of the frame that ends at N, then
   the frames after it.
3. If those 20 bytes are not the trailer the replica holds, the object was
   replaced (it is no longer X, or no longer X's bytes at N): a whole read.
   Else every frame after N must name X, start where the last ended, and
   check; a read that fails is read again, as above.
4. The view: the replica's checkpoint and records (the same arrays) and the
   new records, at a tail bound to V and L.

The GET asks for V, so its bytes are V's or it fails as stale and the read
starts again. A read cut after it read some bytes (ADLS's SDK sends a request
per 4 MiB block, each asking for V) reads on from where it stopped, with a
GET of the version live then; the frames after N, which must all name X,
reject a join across a replace (ATOMIC_FILE_LOG.md "Operations";
`TestChunkedReads`). A tail read that found the object replaced and then
failed as stale (the version it found superseded by an append before its
second GET) reads the live object whole on its next attempt, not the
replica's tail again: a replace is never undone, so a tail read would find it
again (`TestChunkedReads.aTailReadFromAReplacedReplicaReadsTheLiveObjectPastAppends`).

A GET whose bytes at N − 20 are X's trailer read V, and V is X extended:
within one incarnation every write is an append, so V's bytes up to N are the
replica's. The trailer stands in for the byte comparison a whole read's fold
makes ([Replaying a suffix](#replaying-a-suffix)). The view a tail read
returns continues the replica's view byte for byte, so the runtime folds the
new records onto the replica (LOG.md "Replay") and the comparison is of the
same arrays. A tail read's tail is one this log read, so an append from it
knows what the object holds, and its read through the append needs no
request.

**One request a read.** A GET's response reports the version and length it
read (S3's `ETag` and `Content-Range`, ADLS's equivalents), and the fork's S3
and ADLS files keep them, so a read needs no lookup before it. The fork
declares which stores' reads do (`SupportsAtomicOperations.readsRecordVersion()`:
S3 unless the analytics accelerator is on, ADLS; not GCS, whose client library
reports no generation a read found), and reports a GET from an object's end
or past it, which those services answer with 416, as the stream's end. A GET
pinned to a version (`If-Match`) from past the end of a shorter object that
replaced it gets a 412 on S3 Standard and ADLS, but a 416 on S3 Express, which
checks the range first; the fork's S3 stream then asks a HEAD for the version
and fails as stale if it is gone (contract case
`aSeenVersionReadPastTheEndOfAShorterReplacementIsNotCutShort`). So on those
stores a whole read is one GET, a tail read one GET from N − 20 (two where the
object was replaced, or the GET found nothing), and a page of the log one GET
on any store (a page is written once). On GCS a read of the catalog object
looks it up first, so that the lookup binds the generation the GET asks for.
`fileio.catalog.read.lookup` puts the lookup back everywhere, for ablation.

**A probe** (`probe()`, a HEAD) serves what needs only existence and length
(`LogRuntime.empty`, `bootstrap`), and the commit loop with tail reads off
([Tail reads off](#tail-reads-off)).

## Why a tail read is sound

The claim: a replica holds the first N bytes of an object of incarnation X,
and the last 20 of them are the trailer t of its last frame. If a tail read's
GET, pinned to a version V at least N long, finds t at N − 20, then V's first
N bytes are the replica's, and folding V's frames after N onto the replica
replays V ([Replaying a suffix](#replaying-a-suffix)). It rests on six
assumptions:

- **A1, the append condition.** An append lands on exactly the version it
  names, at that version's length, or nowhere
  (`appendPinnedToAVersionReplacedAtTheSameLengthFails`, every store).
- **A2, pinned reads.** A read of a version returns that version's bytes or
  fails (the contract's read cases, every store).
- **A3, fresh incarnations.** Each replace attempt draws its incarnation at
  random (64 bits), so no two objects share one.
- **A4, frames from reads.** `AtomicFileLog` frames an append only from the
  tail its condition names: from bytes of that version it read or wrote, or,
  for a tail a probe found, from that version's last trailer, read pinned to
  it. No frame takes its incarnation from another version.
- **A5, no rewrites.** A version changes only by an append, which extends it,
  or by a replace, which starts a new incarnation. Where the store takes no
  append at the object's location (an ADLS catalog object kept as a Block
  Blob), `AtomicFileLog.append` replaces the version its tail names with that
  version's bytes and the frame, of the same incarnation: byte for byte the
  object an append would have left, so for this argument it is one.
- **A6, no forgery by accident.** The 20 bytes at N − 20 of an object of
  another incarnation are not t: they would have to hold X's 64 random bits
  at that offset.

**The invariant.** In every version V the store holds, every frame names
V's incarnation and its own offset; and of two versions with one
incarnation, the shorter is a prefix of the longer.

**By induction on the store's writes:**

- *A replace* writes a new object. Its frames name the incarnation it drew,
  by construction, and no earlier version has that incarnation (A3), so the
  prefix half holds trivially.
- *An append* to V writes V's bytes and a frame f. By A4 its writer read V,
  and by A2 what it read is V's bytes, whose frames name V's incarnation
  (the induction); it gives f that incarnation and V's length as f's offset.
  By A1 the append lands only on V, so the new version extends V, keeps its
  incarnation, and f names both truly. A transport retry of the append
  resends the same request under the same condition: it lands on V or
  nowhere.
- Nothing else changes a version (A5).

**The claim follows.** t names X. If V's incarnation is X, V and the version
the replica read share an incarnation, so the shorter is a prefix of the
longer (the invariant); both are at least N long, so their first N bytes
agree. If V's incarnation is not X, every frame of V names another
incarnation (the invariant), so V does not hold t at N − 20 (A6): the check
fails, and the reader reads V whole.

**Two writers through a replace.** X = C_k l_1 … l_n, of length a, read by
writers T_i and T_j, each preparing a record. A compaction replaces X with
Y = C_{k+1} l_{n+1} … l_m, of length b.

1. T_i sends l_i framed (X, a) under X's version at a. It fails: the object
   is no longer that version (A1). T_i tail-reads from (X, a): the bytes at
   a − 20 of Y are Y's, not l_n's trailer, so it reads Y whole, replays it,
   frames l_i (Y, b) and sends it under Y's version at b. It lands.
2. T_j sends l_j framed (X, a). It fails too, and so does its tail read from
   (X, a), for the same reason. So T_j reads Y whole, l_i included, and
   replays it: it knows whether l_i applied before it sends anything. It
   frames l_j (Y, b + |l_i|) and sends it under the version that holds l_i.
3. Had T_j read Y before l_i landed, its tail read from that point would have
   found its own trailer and returned l_i, and its fold would have replayed
   it.

A writer cannot land a record after one it has not read, because its
condition names the version it read (A1, A4). Whether l_i applied is
replay's verdict on those bytes, the same for every reader, and l_j is
judged on the state l_i left, applied or not. What the writer prepared
against does not enter: the proof is about which bytes are the log, and
replay decides what they do.

A resend framed from no read would break A4: a frame given the incarnation of
an older read, appended under a probed version's ETag, would carry the old
object's incarnation into a new one, and every check of the new object would
fail from that frame on, until a replace. `CatalogCommit.tla` states the
invariant with incarnations ([Testing](#testing)), and its switches for a
check of the length only, for no trailer check and for such a resend each
break it.

## Replaying a suffix

A tail read hands replay only the records after the replica's tail, never
the checkpoint they follow. That is already how most reads replay. Replay is
a deterministic left fold over the records (LOG.md "Replay"), so the state a
replica holds, folded with the records after it, is the state a replay of
the checkpoint and every record reaches. `LogRuntime` folds whenever a new
view continues the one a replica was replayed from (`continued`): every read
with a floor, and a commit's read through its own write. What the checkpoint
fixes (the floor, the committed set's horizon, the conflict encoding,
snapshot paging) is in the replica's state, and changes only by a record (a
GC record, a `PageOut`), which a fold applies as a replay does. In the test
suites `-Dintentlog.replay.check=true` checks every fold against a replay of
the whole view: the state's checkpoint bytes, the committed set's bytes, the
record count and the outcome.

So a suffix cannot be read differently from the whole; it can only be the
wrong suffix: records that do not follow the replica's tail (a gap or a
splice; an overlap applies once). A whole read's fold rules that out by
comparing the bytes the replica holds with the new view's (`continued`). A
tail read does not have them, and the trailer at N − 20 stands in: the
object is still X, whose bytes before N cannot change. Under
`intentlog.fileio.tail.check` (`AtomicFileLog.CHECK_TAIL_READS`, which the
root pom sets for every module's tests) each tail read, and each read joined
across a cut, is also checked against a whole read of the version it found,
and the fold must match. That makes the trailer's argument the thing the
suites test.

## The runtime and the catalog

- `LogRuntime.read(floor)`: a tail read from the floor's tail when the floor
  is a replica of this log (`RuntimeConfig.tailReads`), whose fold replays
  only the new records, else a whole read. `CatalogLog.read()` passes the
  newest replica its catalog has read or committed in, so every load and
  refresh through Iceberg is a tail read once the catalog has read the
  object. `refresh(prior)` reads after prior's tail too.
- The commit loop's reads (after a lost CAS race, an ambiguous write, a stale
  base, an exhausted loop) read after the replica it holds (`current`); a
  replace since sends them to a whole read. After a lost append race on a log
  that replaces itself (one object), the loop tail-reads and appends again
  from the fresh replica, knowing what the log holds at that tail, so its
  read through the append reads nothing. Such a read is of the object as it
  is, so a record of the commit's that landed after all is in it. A shared
  log's reads may lag its appends and could hide the commit's own record, so
  there the loop resends the same record after a probe and its read through
  the resend settles it (P3).

What remains whole with tail reads: a client's first read, and the first read
after each replace (a compaction), once per client. With `max.append.count`
at 1,000 and k clients, that is about k/1,000 of the object a commit, against
two objects a commit with whole reads. That shifts the compaction trade
toward compacting less often (errata D14 (commit knobs fixed, not per
store)): after a compaction every reader pays the whole object. A process
that makes a `FileIOCatalog` per query holds no replica and reads whole
([Open questions](#open-questions)).

### Tail reads off

With `fileio.catalog.read.tail` false every read is whole, and after a lost
append race the loop takes a HEAD (the version and the length) and, if the
object continues the tail it lost at, appends the same record again
conditioned on that version, without reading what it now follows; if it does
not continue it, the loop reads the object whole. That is safe for the record:
its bytes name no base, replay checks its preconditions where it lands, and a
copy of a record that already landed applies once (by its id in the committed
set, or the floor). The writer only learns nothing about what it appended
after, so its read through the append reads the object back. The record's
bytes stay the same on every send, but its frame does not: `append` builds
each frame from the tail the send is conditioned on, and a probed tail has a
version and no view, so the resend frames its record from that version's last
trailer, read pinned to it (a 20-byte GET, `AtomicFileLog.incarnationAt`; a
version gone by then fails the append unsent, as a lost race). Every frame
then comes from a pinned read of the version its condition names (A4).
`FileTail.continues` asks for the same incarnation and no less length where
the log read or wrote the bytes at both tails, and compares a probed tail by
length alone; a resend from it still frames truly.

## A commit's first attempt

Iceberg's snapshot producers refresh the table before every attempt of a
commit (`SnapshotProducer.apply`): a catalog that commits only on the version
the changes were staged on (a CAS of the table's metadata location) needs the
newest. This catalog judges a record where it lands, by its conflict encoding,
so a commit staged on an older version lands or fails as one does that another
writer raced between its refresh and its append: it may conflict more, but it
never lands what a retry would not commit. The first attempt may then stage on
the table as its operations hold it, where that is about as fresh as a read
would make it. The fork's `TableOperations.canStageOnCurrent` is what
`SnapshotProducer` asks before a commit's first attempt, and only then: where
it answers true, the attempt stages on `current()` rather than on a
`refresh()`. It answers false by default, so every other catalog refreshes as
Iceberg does. `LogCatalog.FileIOTableOperations` overrides it
(`fileio.catalog.commit.refresh`, default `auto`). A first attempt staged on
the table held that fails as it applies there (another writer's expiry deleted
a manifest list of that version, a check fails on it) is applied again on a
refresh, as it would have been applied had it refreshed: staging on the table
held never fails a commit that a refresh would let land; it costs the read it
saved.

**The rule** (`auto`) depends on what a stale base costs the log's write.

- On a log whose appends are blind (the segmented log, the stream log:
  `LogRuntime.appendsBlind`, an append with no condition on the tail), the
  first attempt always stages on the table its operations hold, however long
  ago they read it. The record lands either way, and the commit learns its
  outcome by reading through whatever landed before it, which is what a
  refresh would have read: the refresh buys no request there. What
  judges the record is its table's own conflict check, so a stale base costs
  something only where its table changed in a way the encoding rejects. Then
  it costs three things: readers decode the rejected record until the next
  checkpoint, the staging is wasted, and Iceberg waits
  (`commit.retry.min-wait-ms`, 100 ms by default) before a retry that
  refreshes.
- On one object (`AtomicFileLog`: a replace, or an append at an offset), the
  write is conditioned on the whole object, so a commit to any table since
  the base was read makes it lose. It then pays a failed write (on a store
  without appends, an upload of the whole object), the race backoff, the read
  it skipped, and a resend. So the first attempt stages on the table its
  operations hold only if they read it (a load, a refresh, or the replica
  their last commit landed in) less than one read of the log ago, by the
  log's observed read latency L (`LogRuntime.readLatencyNanos`: a moving
  average of weight 1/8 of the runtime's reads, request and replay, as the
  write latency the race backoff follows is); else it refreshes.

Why L on one object: a commit conflicts with the records that land between
the read its changes were staged on and the point its own record lands.
Staged on a table read a ago, its record lands one read sooner than after a
refresh (it does not wait for one), and its base is a older, at that point,
than a refreshed base would be. Bounding a by L makes the trade even: at most
one read latency more of conflict window for one read latency less of commit
latency. Past it, the base would be older than the read costs. L is the
store's and the client's, observed as it runs, so the rule needs no setting
per store (errata D14's rule); a runtime that has timed no read refreshes. In
catalog-bench's jobs (a load, then the commit) a is the time to build the
update, well under a read; in an engine that loads a table, writes for
minutes and then commits, a is minutes, and on one object the commit
refreshes as Iceberg's does, while on a blind log it stages on its load and
its record is judged against what its table took meanwhile.

A retry refreshes whatever the rule says: it lost to records it has not read
(it does not adopt the replica it lost to, which would make that read free:
errata D44 (loads not served from replicas)). `Table.refresh()` stays exact,
a read each time. A table transaction's and a catalog transaction's producers
stage on the transaction's own state, which the rule does not touch; a
catalog transaction reads the log once for all its tables
(CATALOG_TRANSACTIONS.md "One read"). For ablation, `stale` applies the
read-latency rule on every log, `always` refreshes before every attempt, as
Iceberg does, and `never` stages every first attempt on what the operations
hold, however old, on every log. The catalog module's suites run with
`fileio.catalog.test.commit.refresh=never`, so every first attempt of theirs
stages on its handle's table, and the fuzzers draw `always`, `stale` or
`auto` for a fifth of their writers (`WriterKnobs`). The differential and
rebase properties refresh `always`: a first attempt staged on a table another
writer changed since merges where it lands, as its encoding admits, which
commits what Iceberg's retry would but not in the retry's layout (the
summary's manifest counts are the writer's, and the list keeps the order and
the manifests of the one it was staged on), and those two compare layouts, or
a commit with the retry exactly.

**What it saves** (`TestSegmentedCommitRequests`, on the segmented log, the
stream log and one object alike): a fast append through catalog-bench's
driver, a load and then the append, reads the log once, for the load, where
Iceberg's refresh would make it twice
(`aFastAppendReadsTheLogOnce`); where another writer's record landed before
its append it reads twice, the load and the read through the append, against
three (`aRacedFastAppendReadsTheLogTwice`). A retry after a conflict reads
through its first append, then refreshes. An append made 200 ms after its
load, with reads of 40 ms, reads once on the segmented log and twice on one
object (`byDefaultALateFirstAttemptStagesOnItsTableWhereAppendsAreBlind`).
The stream log reads one fetch more in each case where its append landed with
nothing before it: it reads through every append it makes, where the
segmented log learns the append's place from its reply and one object from
its conditional write.

## The table a commit leaves

A commit's table operations take the replica its record landed in as the
table's state, so a look at the table after the commit, and the next
commit's first attempt, read nothing. A pointer table whose landed catalog
names the metadata file the commit wrote holds that file's metadata as
written. An inline table whose record landed on the version it read holds the
metadata Iceberg's builder made for the commit
(`FileIOTableOperations.adopted`, `InlineTableMetadata.adopt`): at the
version's location, with no changes, holding what a lazy load holds of its
snapshots (its refs' targets and the commit's own, as `InlineSnapshot`s of
the landed state's lists, whose manifests carry the sequence numbers the
commit assigned, and the same supplier of every snapshot), and the builder's
own objects for the rest. A load of the version would make the table again
from replay's fields: copy its snapshot log, walk its inline snapshots for the
refs' targets, validate it all. The record landed on its base where the
commit staged a delta on a read that held the table inline and the table's
version where it landed is the next: no record merged into it, and no later
record that its read through its write folded changed the table, whose
changes come with the next refresh. Anything else (a merged record or
expiry, a later record of the table, a create, a full update, a table leaving
inline storage, an eager load) loads the landed version as any load does.
Under the replay check each adoption is compared with that load
(`checkAdopted`: the location, the head as JSON, the same snapshots held),
and a builder's metadata that cannot make the version fails the check;
without it, the table is refreshed. The heads compare as one table
(`LogCatalog.sameHead`): the builder keeps properties and statistics files in
hash maps, so the commit's metadata may list them in another order than the
catalog's form of the same version (`TestAdoptedMetadata`).

## Pricing

The latency model prices a ranged GET by its bytes. `LatencyFileIO`
(fileio-catalog's tests, and catalog-bench's `sut-fileio`) charges a stream's
GET when it first reads, by the bytes from the position a seek left to the
end, and a seek the open GET cannot read through (backward, or forward past
S3FileIO's 1 MiB skip size) starts another, as `S3InputStream` does. It acts
on a lookup, a GET and a conditional write halfway through its latency.
catalog-bench's tiered FileIO counts a GET per stream and the bytes a stream
returns (`IoStats`); its time is `LatencyFileIO`'s.

**The HEAD.** A lookup of a file that no request has bound is a HEAD, in
the model as on the stores, and opening a stream binds nothing: its first
read is the GET. A GET binds its file only where the store's response
reports the version and the object's length and the client keeps them: the
fork's S3 and ADLS FileIOs (`readsRecordVersion()`), and in the model
`LatencyFileIO` on a profile whose store does (`StoreProfile.
readsRecordVersion`: every profile but `gcp`). A stock client's GET binds
nothing (Iceberg's `S3InputFile` looks a length up with a HEAD whatever its
streams read), so in catalog-bench's `ModelStore` a manifest list's read is a
HEAD and a GET (`AvroIterable` opens a stream, then asks the file's length),
as on S3, for every client. So `AtomicFileLog`'s read is one GET on S3 and
ADLS, and a HEAD and a GET on GCS, whose reads record no generation, so that
the lookup must bind the version the GET asks for.

## Measured

The campaigns below ran catalog-bench on havoc, on `s3x-2026-11` unless they
say otherwise, with campaign names and the experiment names of the time (E1
is the paper's w1, E3 its u5). The model has changed under them in two ways
that bear on their numbers. Before `tr7y` it took a stream's open as binding
its file, so a lookup after the open cost nothing: every client's read one
request short where it looked a file up after opening it (about 6 ms on
`s3x-2026-11`, 27 ms on S3 Standard, two or more a commit); each campaign's
arms were short alike. And before `tr7y` it answered a HEAD at its end and a
GET at its start, where it acts on each halfway ([Pricing](#pricing)).

### Tail reads on and off

Campaign `tr6` (2026-11-10: catalog-bench 5ca116a, fileio 66cee32; three runs
a point, 300 s measured). A merge append, tail reads off → on:

| Point | Mode | p50 | p90 | p99 | catalog MiB read | catalog GETs | lost appends |
| ----- | ---- | --- | --- | --- | ---------------- | ------------ | ------------ |
| E1, 300 tables | inline ML | 265.6 → 74.9 ms | 508 → 365 | 1,136 → 929 | 12.5 → 1.55 | 2.81 → 2.22 | 0.42 → 0.17 |
|                | inline TM | 136.8 → 94.2 ms | 278 → 188 | 592 → 673 | 6.26 → 0.80 | 2.64 → 2.25 | 0.32 → 0.23 |
| E1, 1,000 tables | inline ML | 7,642 → 2,366 ms | 33,227 → 40,491 | 65,474 → 66,243 | 73.2 → 15.2 | 11.3 → 12.7 | 7.16 → 9.14 |
|                  | inline TM | 2,439 → 594 ms | 10,481 → 12,015 | 23,478 → 26,191 | 33.1 → 7.27 | 8.28 → 9.07 | 4.23 → 5.88 |
| E3, 1,000 snapshots | inline ML | 69.0 → 35.9 ms | 157 → 122 | 378 → 341 | 3.67 → 0.12 | 2.11 → 2.03 | 0.053 → 0.029 |
|                     | inline TM | 79.1 → 66.6 ms | 131 → 112 | 247 → 229 | 1.50 → 0.05 | 2.15 → 2.06 | 0.075 → 0.058 |
| E3, 7,200 snapshots | inline ML | 113.5 → 43.9 ms | 235 → 159 | 682 → 720 | 7.55 → 0.24 | 2.18 → 2.05 | 0.088 → 0.044 |
|                     | inline TM | 117.0 → 74.1 ms | 211 → 156 | 431 → 411 | 4.85 → 0.16 | 2.20 → 2.07 | 0.100 → 0.063 |

At 300 tables and in E3 every merge append committed in both arms. TM's p99
at 300 tables rose in every run (612-703 ms, against 549-631): in its slowest
1% a commit's catalog requests took less time with tail reads (129 against
190 ms) but it lost more append races (1.64 against 1.38).

At 1,000 tables (16.7 merge appends a second offered) the driver is the limit
in both arms (CPU 66-94% of its 16, GC 17-38%: `run_flags.saturated`), and
with tail reads not every merge append committed: 105 of 4,003 inline ML and
42 of 13,582 inline TM failed (Iceberg's last try out of attempts, after
44-46 lost append races), against 4 and 1 off. The commits that lost no
compaction (CAS) race, 61-65% of them, do better with tail reads: a p50 of
564 against 2,356 ms (ML) and 276 against 840 (TM), and fewer lost appends
(3.1 against 4.5, 2.3 against 3.5). The rest lose about twice the append
races with tail reads (20.8 against 10.7, 12.9 against 5.4) and take more of
Iceberg's tries (2.58 against 1.77, 1.98 against 1.31), and every failure is
among them. The traces found why: writers that learn the log's exact record
count compact together ([Compaction after the
commit](#compaction-after-the-commit), which these runs fused with the
commit). Nor is the off arm the catalog before format 3, whose resend after a
probe read no trailer: at this point fileio e505a0f (campaign `e1`,
2026-11-02, the same configuration) committed inline TM at a p50 of 558 ms,
16.7 a second, with no failures, 1.35 lost appends and 0.18 lost CASes a
commit, against 4.23 and 0.95 off here (2,439 ms, 13.2 a second) and 5.88 and
0.54 on (594 ms, 15.0 a second); inline ML was as saturated then (8,528 ms,
3.9 a second).

The first runs of the 1,000-table point overlapped about 24 fuzz jobs on
havoc; rerun on a quieter havoc (`tr6q`), they gave the same picture, and the
table gives the rerun. The 300-table and E3 runs overlapped fuzz rounds too,
each point's arms side by side.

### Measured on S3 Standard

Campaign `p4r` (2026-11-11) was the first on S3 Standard, a store without
appends, and every one of its S3 Standard points was slower with tail reads.
Where every commit replaces the object, a tail read of a changed object no
shorter than the replica's GETs the bytes from N − 20, finds a trailer that is
not X's, and reads the object again whole: a GET more a read. Campaign `tr6s`
ran p4r's S3 Standard points with tail reads on and off (catalog-bench
f03ea57, fileio c015f5d, with a lookup before each read; two runs an arm). E1
at 300 tables, a merge append's latency and its catalog requests:

| Mode | Workers (offered a second) | Tail reads | committed a second | p50 | p99 | GETs | CAS lost |
| ---- | -------------------------- | ---------- | ------------------ | --- | --- | ---- | -------- |
| pointer | 32 (5.1) | on | 5.1 | 823 ms | 4.7 s | 7.7 | 2.1 |
|         |          | off | 5.1 | 640 ms | 2.9 s | 3.5 | 1.5 |
|         | 64 (15.3) | on | 9.8 | 4,034 ms | 25.8 s | 26.6 | 10.8 |
|         |           | off | 13.6 | 2,859 ms | 21.3 s | 11.4 | 8.9 |
|         | 128 (51.6) | on | 11.2 | 6,243 ms | 27.8 s | 34.5 | 14.4 |
|         |            | off | 15.3 | 4,484 ms | 25.2 s | 15.2 | 12.4 |
| inline TM | 32 (5.1) | on | 5.1 | 1,565 ms | 13.3 s | 12.7 | 4.5 |
|           |          | off | 5.1 | 847 ms | 6.5 s | 4.6 | 2.6 |
|           | 64 (15.3) | on | 6.2 | 6,796 ms | 31.5 s | 31.9 | 13.6 |
|           |           | off | 7.8 | 5,113 ms | 29.3 s | 15.1 | 12.3 |
|           | 128 (51.6) | on | 6.1 | 9,980 ms | 39.7 s | 40.7 | 17.5 |
|           |            | off | 7.7 | 8,231 ms | 33.6 s | 19.2 | 16.0 |

- The GET is the whole difference: tail reads on took 2.2-2.5 GETs an
  attempt, off 1.1-1.4, as `e1-d20` (whole reads, before format 3: 1.1-1.5).
  It lengthens each attempt's window between its read and its CAS, so more
  attempts lose, and each lost one reads again.
- In E3 (10 tables, 8 workers, depths 6,000 s and 60,000 s) tail reads on
  took 1.2-1.7 GETs a merge append more, and its median was 7-24% longer
  (pointer at 6,000 s: 511 ms against 459).
- With tail reads off, pointer at 64 and 128 workers still committed below
  `e1-d20` (13.6 and 15.3 a second against 15.3 and 19.0), losing more races
  a commit at the same GETs an attempt; inline TM matched or passed it. Not
  explained.

So on a store without appends, a tail read after a lookup that finds the
object longer reads it whole at once ([Reads](#reads)): a whole read where the
object changed, and still a lookup and a 20-byte GET where it did not. A whole
read is always a read the model allows, so the protocol is unchanged. Where
the store's reads record their version (S3 Standard among them), a tail read
is a GET from N − 20 and, where the object changed, a GET of the version from
its start: as many requests as a lookup and a whole read, the same bytes, and
one GET of 20 bytes where it did not change.

### Measured at E1's largest pointer point

Campaign `p4r` committed fewer merge appends a second than `e1-d20` (fileio
e505a0f, before format 3) at E1's 3,000 pointer tables and 128 workers on
`s3x-2026-11`: 37.8 against 49.9, losing 8.2 append races a commit against
1.4. Four campaigns at that point found why and removed it (catalog-bench lab
campaigns `tr6x`, two runs an arm; `tr6y`, `tr7y` and `tr8y`, one run an arm
with every commit traced, `trace_commits`; 300 s measured). A merge append,
compaction after the commit on:

| Campaign | Tail reads | merge appends/s | p50 ms | p99 ms | lost appends/op | CPU ms/op |
| -------- | ---------- | --------------- | ------ | ------ | --------------- | --------- |
| `tr6x`: the model's reads at their ends and starts | off | 49.9 | 442 | 6,129 | 3.3 | 55 |
|  | on | 36.0 | 1,876 | 16,597 | 8.4 | 143 |
| `tr6y`: the same, traced | off | 49.8 | 556 | 7,828 | 4.0 | 65 |
|  | on | 40.9 | 1,602 | 15,397 | 7.7 | 114 |
| `tr7y`: reads answered halfway, one request a read | off | 49.8 | 878 | 10,610 | 5.4 | 54 |
|  | on | 47.5 | 1,250 | 13,721 | 6.7 | 101 |
| `tr8y`: and a fold that copies only what it changes | off | 49.9 | 767 | 9,656 | 5.1 | 37 |
|  | on | 49.8 | 222 | 2,971 | 2.0 | 19 |
| `e1-d20`: before format 3 (count 100, compaction fused) | off | 49.9 | 242 | 1,693 | 1.4 | 51 |

The point offers 51 commits a second, 49.9 of them merge appends (configs
`tr6x-e1.json`, `tr6y-e1.json`, `tr7y-e1.json` and `tr8y-e1.json` in
catalog-bench). Builds: `tr6x` and `tr6y` catalog-bench f03ea57 and fileio
c015f5d; `tr7y` fileio 5a577d7; `tr8y` fileio 4366211. `tr6x` also ran
compaction after the commit off: 49.9 merge appends a second with tail reads
off, 43.4 with them on.

**The landing chain.** At this point the catalog object is a chain of
appends, each conditioned on the version before it, and a writer that lost a
race appends again conditioned on what it then read. Its resend lands only if
no other append takes effect between the store's answer to that read and its
own append taking effect: the resend's window. Landings come no closer
together than the windows of the resends that make them, and 51 commits a
second offer one every 19.6 ms. The traces of `tr6y` measured the windows
under the model of the time (catalog-bench's lab page `commit-traces`, from
the medians of each part): 12.8 ms after a probe (the HEAD; a pinned GET of
the probed version's last trailer, 8 ms; half an append) and 19.1 ms after a
tail read (the GET, 7.4 ms; folding the records that beat it and building the
replica, 6.8 ms of CPU; half an append). With probes, landings came 17.8 ms
apart at the median, with 57 of the 128 writers in the commit loop and 75%
of resends lost; with tail reads 22.4 ms apart, with 107 writers in the loop
and 87% lost. The commits queued (the pool's wait, p99 64 s, flagged the run),
and a commit's CPU grew with its losses, at a third of the driver's CPU: slow
commits, not a driver at its limit.

**Two causes, neither in tail reads.**

- The model's reads: `LatencyFileIO` answered a HEAD at its end and a GET at
  its start, and acted on a conditional write halfway. A writer resending
  after a probe knew the object half a HEAD fresher than a store would tell
  it, and one after a tail read half a GET staler: 6.7 ms of window against
  tail reads. `tr7y` ran with the store answering all three halfway, and
  with one request a read (a tail read one GET, a probe one HEAD, as
  `tr6x`'s model charged them). Tail reads committed 47.5 merge appends a
  second, their window 16.6 ms against the probe's 14.5 (12.8 in `tr6y`).
- The fold: a fold onto the replica copied each of the catalog state's
  table-keyed maps and rebuilt its lookups, 8.2 ms of CPU a resend at 3,000
  tables in `tr7y` (fold 4.8, build 3.4), all of it inside the window; a
  resend after a probe folds nothing. `tr8y` ran with a fold that copies only
  what its records change (`SharedMap`): a fold took 1.0 ms and a build
  0.02, and the tail read's window was 9.3 ms against the probe's 14.5.

**Tail reads win there.** In `tr8y` both arms met the offered rate, and tail
reads took under a third of the probes' time: a p50 of 222 ms against 767 and
a p99 of 2,971 ms against 9,656, with 2.0 lost appends a commit against 5.1,
half the resends lost against 80%, 16 writers in the commit loop against 77,
landings 10.0 ms apart at the tenth percentile against 14.3, and 19 ms of CPU
a merge append against 37. Iceberg retried almost no merge append (1.003
attempts each, against 1.155), and every one committed in both arms.

The probes are slower than `e1-d20`'s, before format 3 (a p50 of 767 against
242 ms): their resend reads the probed version's last trailer inside its
window (a resend's write took 16.2 ms in `tr8y`'s traces, a first write 9.6),
which `e1-d20`'s did not, and `e1-d20` ran under the old model, which answered
its probes at their ends. Tail reads come within `e1-d20`'s median (222
against 242 ms) with a longer tail (p99 2,971 against 1,693 ms), at a count of
1,000 and compaction after the commit (7 compactions landed in the run)
against a count of 100 fused (139); the campaigns differ in the model and the
configuration, so they are not compared further.

Not measured again: E1's 300 tables at 256 workers, where every arm of
`tr6x`, `p4r` and `e1-d20` ran at the driver pool's limit (65.5-71.7 merge
appends a second against `e1-d20`'s 118.4; the pool's wait p99 1.2-2.6 s, CPU
14-28%), so the switches did not tell its arms apart.

## Compaction after the commit

**What the traces showed.** `tr6`'s failures at E1's 1,000 tables were traced
(intentlog's `CommitTrace`, catalog-bench's `trace_commits`; campaign `tr6t`,
one run an arm, compaction fused with the commit at a count of 100, no cap on
appends to one object modelled). With tail reads every writer learns the
log's exact record count, so at 100 records they all turn to compaction
together: about 55 writers encoded a checkpoint for each compaction that
landed (inline TM: 2,549 compactions lost, 46 landed; ML: 771 and 14), and
every one that lost lost to another writer's compaction. While they
compacted, nobody appended; then everybody did, and appends in the burst
after a compaction lost 91-94% of their races, against 59-71% otherwise. With
tail reads off, writers learn the count late and keep appending, and
compactions lose to appends instead (TM: 31 of about 4,073 landed; ML: 10 of
1,022). Either way a compaction cannot beat concurrent appends: its
checkpoint (8.5 MiB TM, 16.6 MiB ML at 1,000 tables) takes about 2 s (TM) or
5.5 s (ML) to encode (550-650 ms of CPU on a saturated driver) and 0.5-1.8 s
to PUT, while appends land about every 65 ms at 15 a second. A commit that
failed spent its ten attempts losing appends as the count climbed, one
compaction of 2-6 s that lost, and more lost appends in the burst after;
Iceberg retried it five times, each the same way. A resend after a tail read
was not slower than one after a probe (6-13 ms of think time against a
probe's extra request): the herd was the cause, not the read.

**The design.** On one object the commit does not compact:

- Past the policy's limits a commit still appends. Once its record has landed
  in a replica `R`, its writer may compact: it replaces `R`'s version with a
  checkpoint of `R`, a GC record and PageOuts, and no record of its own. The
  replace is conditioned on `R`'s version, so it lands only if no write landed
  since, and then holds exactly the state the log held (I11). One that loses
  its race to a replace, fails or stays throttled is dropped; the commit
  stands whatever becomes of it, as a compaction after a commit does on a
  shared log (LOG.md "Compaction").
- A writer compacts once the log's progress past the limits (the larger of
  its count's and size's fractions, `CompactionPolicy.progress`) reaches a
  point it draws in [1, 2) of the limits, so that writers do not all compact
  at the same record. After each compaction it tried, its next point is the
  progress then plus a draw in [0, 1), doubled for each loss in a row (up to
  2^10): a loss says the log is busier than one compaction's encode and PUT,
  and writers that keep it busy try ever more seldom. A log compacted since
  (its progress fell) resets both (`LogRuntime.drawn`, `tried`).
- A commit replaces the object with its record when no append can carry it:
  the store refused an append (its cap on writes to one object: 10,000 on S3
  Express, 50,000 blocks on an Azure Append Blob), it has no append, the
  record is larger than an append stores, or the policy is due even on a log
  with no records (CAS only). Then nobody compacts after it.
- `fileio.catalog.max.append.count` is 1,000 (provisional, errata D14): a
  reader that folds pays for a record once, and a record is about 200-230
  bytes, so 1,000 add 0.2 MB to a checkpoint of 8.5-16.6 MB; the count bounds
  a cold reader's whole read and how often every writer decodes a new
  checkpoint. It beat 100 in the measurements below.
- `fileio.catalog.compact.after.commit` (`RuntimeConfig.compactAfterCommit`,
  default true) false fuses the compaction with the commit, for ablation.

**Resending a compaction that lost to appends.** A compaction's window is
mostly its encode, and at a few commits a second an append lands inside it:
in campaign `tr6k` (E1 at 300 tables, about 5 commits a second, one run an
arm), before the resend, 9 of 126 inline-ML compactions after the commit
landed at a count of 100 (7%), and none of 33 at 1,000. A lost one took a
median of 600 ms, 500 of it encoding (900 and 750 at 1,000), against an
append every 200 ms. A writer whose compaction lost dropped it, and its next
point was twice as far, so a log that fell behind stayed behind: the 1,000
arm ran its whole measurement 31,000-32,300 records past its checkpoint (its
pack's: catalog-bench's setup clients then compacted by size alone, so aged
packs ended far past their checkpoints, and the fused arms replaced them at
their first commit). A fused commit's replace gets through because the commit
retries it until it lands. So a compaction that lost to appends is sent
again:

- Its writer reads the log after the version it lost on (a tail read, or a
  whole read that continues the lost version byte for byte:
  `LogRuntime.grown`). If the object is that version, grown, it sends the
  checkpoint it already encoded, conditioned on the version it read, with
  the records that beat it copied in front of its GC record and PageOuts:
  `[checkpoint][records that beat it][gc][page-outs]`. They replay on its
  checkpoint as they did on the version it checkpointed, and its GC and
  PageOuts follow them; a PageOut whose block they changed is refused, and
  its page swept later. A resend costs a tail read and a PUT, not an encode.
- It is sent again if, at the rate the appends that beat it landed over its
  window, less than one is expected while it is read and sent again, so that
  it lands with probability above 1/e (`CompactionPolicy.resend`); at most 4
  times (`LogRuntime.MAX_COMPACTION_RESENDS`). At 300 tables (a PUT of about
  90 ms, 3 appends in a 600 ms window) that says yes; at the 1,000-table knee
  (a PUT of 0.5-1.8 s, an append every 65 ms) it says no, and the limit below
  stands.
- One that lost to a replace (another writer's compaction, or a commit that
  replaced the object) is dropped.

catalog-bench's setup clients compact every 1,000 records (fused, whatever
the arm), so a pack ends fewer than 1,000 records past its checkpoint, as a
catalog compacting at the default count would.

**Its limit.** A compaction lands only between appends. Under load that
keeps every gap shorter than one compaction's encode and PUT, none lands,
and the log grows until the store refuses an append; then every writer's
commit replaces the object with its record, one wins, and the rest append
to its short log: the herd once a cap, not once every count. catalog-bench's
store profiles model the cap (`StoreProfile.maxAppends`). A small checkpoint
would let a compaction land between appends ([Later](#later)).

**The code.** `LogRuntime.commit` calls `compactAfter(landed)` on a log that
replaces itself; `prepare(on, record, ownMs)` builds a commit's replace and a
compaction's (no record, nothing kept below); `drawn` and `tried` keep a
runtime's point; `CompactionPolicy.progress`, `draw`, `resend` and
`withDraws` (a test's draws, for the points and the resends);
`RuntimeConfig.compactAfterCommit`; `LogCatalogProperties.COMPACT_AFTER_COMMIT`;
`CommitTrace.Kind.COMPACT`. Tests: `TestLogRuntime` (a commit past the limits
appends and its writer compacts; a compaction that loses is dropped, or sent
again with the record that beat it; one that loses to a replace is dropped;
at most 4 resends; the resend rule; the drawn points and the backoff; fused;
CAS only; a traced compaction), `TestProtoCommitKnobs`.

**The model.** `CatalogCommit.tla` holds it (`CompactAfter`; spec/tla/README.md
"Compaction after the commit"): past the limits `MustCAS` holds only when the
policy is due on an empty log (`DueEmpty`); a commit judged committed on any
path may move to `compact` (`CompactDue`; the model takes both choices, as
any draws give); `Compact` is one conditional replace of `R`'s version,
`[chk][gc][page-outs]`, with every write fault; the commit ends committed
whatever it does. The resend is `CompactRead` (`CompactResends` times): after
a loss a tail read, and if the object grew, `compact` again, conditioned on
the version read, with the records after the lost version in front of its
payload's. `CheckpointIsReplay` says that a CAS's checkpoint is the replay of
a prefix of the version it replaces and its log begins with the rest. Each
switch breaks a property: `compactbase` (a checkpoint of the replica the
commit staged on, conditioned on the version its record landed in:
`HonestCommitted`), `compactresend` (a loser resent on the object as it is,
as if the records that beat it were in its checkpoint: `HistGrows`),
`compactfail` (a loss fails the commit: `HonestFailed`), `compactcopyafter`
(the copied records after the GC and PageOuts: `CheckpointIsReplay`),
`compactreplaced` (a replace as long as the lost version taken for growth:
`HonestCommitted`); and `nodigest` (a PageOut checked by its block's node,
not its digest) breaks `PagesExact` on one object only with resent
compactions (`after-nodigest`), whose PageOuts were computed before the
records they copy. The model's multi-writer
oracle checks each compaction apart from the commit before it, since its
damage is in the compaction's writes, not the commit's; so do the Java
oracles.

**The fuzzers** draw it: the protocol fuzzer from its seed (and its points
from the seed), the fault fuzzer per writer (each writer's points fixed: 0,
0.4 and 0.8 of the limits past them), the race fuzzer and the multi-writer
fuzzer per run. `CatalogTestSupport`'s logs and `LocalCatalogMode`'s catalogs
compact at the limits themselves (`CatalogTestSupport.atTheLimits`), so
suites repeat. The race fuzzer on one object counts A's writes from its
trace, which tells a compaction after A's commit from A's commit's writes;
the multi-writer fuzzer (`TestMultiWriterProperties`, `MultiWriterStorage`)
takes a replace whose intention records are the last ones of the version it
replaced for a compaction and checks it apart from the commit before it (it
changes no state, and its checkpoint is a replay). The protocol fuzzer's
preempting commits run on a runtime of their own (another process, with its
own drawn point), so a commit's compaction loses to appends as well as to
compactions, and runs that compact after the commit also preempt the first
request after a commit's first write (its compaction's replace); its
statistics count compactions sent, sent again, lost and landed, from the
runtime's trace. Its checkpoint oracle on one object (`AtomicFileLogHarness`)
says what `CheckpointIsReplay` says, and `CheckpointRoundTrip`, which the
multi-writer and fault fuzzers run on every write, recognises a resend
(`copied`: the replace's records begin with the version's last ones, and its
checkpoint is the replay of the rest); it asks that the first record after a
checkpoint apply only of a commit's own replace. The mutant set
`fuzz/mutants/compaction.sh` holds `compactbase`, `compactprobe` (the
model's `compactresend`, as a compaction conditioned on a probe of the
object), `compactfail`, and the resend's `compactnocopy` (sent again without
the records that beat it), `compactcopyafter` and `compactreplaced`. The
one-object protocol fuzzer catches all six. The multi-writer fuzzer catches
`compactbase`, `compactprobe` and `compactfail`, and of the resend's three
only `compactcopyafter`: it reaches a resend about 18 times in 300,000 tries,
each after one record that replay rejected, so a resend that drops that
record changes nothing it sees. Resends that copy a record that applied are
the protocol fuzzer's to catch.

**Measured** (catalog-bench campaign `tr6m`, 2026-11-11: catalog-bench
bdd280c, fileio 3765a17; `s3x-2026-11` with its cap of 10,000 appends; packs
fewer than 1,000 records past a checkpoint; havoc, with the 300- and
1,000-table runs side by side and a load of 16-33 from other users). E1 with
tail reads, merge appends, fused or after the commit at a count of 100 or
1,000. At 300 tables (5 a second offered), two runs an arm of 900 s, every
merge append committed:

| Mode | Arm | p50 | p90 | p99 | compactions landed (after a resend) / begun |
| ---- | --- | --- | --- | --- | -------------------------------------------- |
| inline ML | fused, 100 | 75.4 ms | 358 | 994 | |
|           | fused, 1,000 | 51.8 ms | 133 | 606 | |
|           | after, 100 | 69.5 ms | 323 | 706 | 77 (65) / 124 |
|           | after, 1,000 | 44.9 ms | 122 | 413 | 10 (10) / 14 |
| inline TM | fused, 100 | 89.5 ms | 181 | 540 | |
|           | fused, 1,000 | 69.5 ms | 146 | 365 | |
|           | after, 100 | 88.6 ms | 172 | 452 | 78 (52) / 116 |
|           | after, 1,000 | 67.2 ms | 140 | 285 | 10 (10) / 11 |

At 1,000 tables (16.7 a second offered), one run an arm of 1,200 s:

| Mode | Arm | p50 | p99 | committed a second | failed | compactions landed / begun | records past the checkpoint (median, max) |
| ---- | --- | --- | --- | ------------------ | ------ | -------------------------- | ----------------------------------------- |
| inline ML | fused, 100 | 1,767 ms | 102.6 s | 3.05 | 108 of 3,762 | | 46, 100 |
|           | fused, 1,000 | 918 ms | 76.9 s | 8.91 | 67 of 10,763 | | 502, 1,000 |
|           | after, 100 | 1,282 ms | 24.3 s | 14.57 | 63 of 17,550 | 0 / 752 | 4,552, 9,999 |
|           | after, 1,000 | 1,460 ms | 25.1 s | 13.89 | 56 of 16,718 | 0 / 406 | 4,955, 10,000 |
| inline TM | fused, 100 | 272 ms | 5.0 s | 16.66 | 0 of 19,995 | | 53, 100 |
|           | fused, 1,000 | 410 ms | 30.5 s | 16.32 | 20 of 19,608 | | 485, 1,000 |
|           | after, 100 | 179 ms | 9.4 s | 16.66 | 1 of 19,995 | 0 / 914 | 4,849, 10,000 |
|           | after, 1,000 | 172 ms | 3.2 s | 16.67 | 0 of 19,998 | 2 / 608 | 2,932, 10,007 |

- At 300 tables the resend is what lands compactions: at a count of 1,000,
  20 of 25 landed, every one sent again, against none of 33 without it
  (`tr6k`, whose packs started 31,000 records behind), and the logs stayed
  within 1,102 records of a checkpoint. After the commit at 1,000 is the best
  arm in both modes at every percentile: its p99 is 32% (ML) and 22% (TM)
  below the fused arm's at 1,000.
- At 1,000 tables, as [its limit](#compaction-after-the-commit) says, a
  compaction after the commit does not land: 2 of 2,680 begun in the four
  runs. The resend's rule declined almost every resend (1.0 sends a
  compaction). The logs grew to the store's cap, and there commits replaced
  the object (7-80 a run, one or two landing) and the log began again.
  Even so it is the best arm. Inline TM committed every merge append at the
  offered rate with a p99 of 3.2 s, against 20 failures and 30.5 s fused at
  1,000. Inline ML, bound by the driver's CPU in every arm (65-94% busy,
  `run_flags.saturated`) and losing 7-8 appends a merge append in each,
  committed 13.9-14.6 a second against 8.9 fused at 1,000. Writers that
  hold a replica read only the log's tail (0.09-0.12 MiB a merge append).
- The count: 1,000 beat 100 at 300 tables in every arm, and in E3 (`tr6k`,
  10 tables at depths 1,000 and 7,200: the p99 28-74% lower, fused or
  after). At 1,000 tables, fused ML committed 8.9 a second at 1,000 against
  3.05 at 100 (`tr6k`: 9.65 against 3.27). Fused TM at the knee is noise at
  one run an arm: `tr6k` failed 15 at 100 and 2 at 1,000, `tr6m` 0 and 20.
- What the knee still costs: a log at the cap makes a cold reader read up
  to 10,000 records whole, and every writer still encodes compactions that
  cannot land ([Open questions](#open-questions)).

## Testing

- **Read modes.** `InMemoryAtomicFileIO.readMode` serves reads as a store
  could: `OPEN` (a stream binds its version as it opens, the default),
  `PINNED` (the first read is the GET, of the version a lookup bound or else
  the live one; a GET of a superseded version fails as stale, as `If-Match`
  does), `LIVE` (that GET returns the live version's bytes, as an unpinned
  GET does) and `SPLICE` (it returns the superseded version's bytes up to an
  offset and the live one's after, as a reopened unpinned stream can).
  `setReadsRecordVersion` says whether a GET binds its file, one GET a read
  with no lookup (S3, ADLS), or not (GCS). The commit-protocol fuzzer on one
  object (`TestAtomicFileCommitProtocol`), the multi-writer fuzzer and the
  race fuzzer draw both; the fault fuzzer (`TestCatalogFaultProperties`)
  draws `OPEN` or `PINNED` only, since its model orders a preempting
  operation first, which a read served from the version before it would
  contradict.
- **The oracle of held states.** Every replica a read or a commit returns
  must be a state the log held (`LogHarness.held`, `CommitProtocol`): on one
  object, the replay of a version the object took. It catches a runtime that
  skips the joint's check, a tail read that misreads a replace, and a read
  that decodes a splice.
- **Tail reads against whole reads.** Under `intentlog.fileio.tail.check`
  (the root pom sets it) every tail read, and every read joined across a cut,
  is compared with a whole read of the version it found
  ([Replaying a suffix](#replaying-a-suffix)). Fuzzers that preempt a
  command at a request turn it off where the check's own read would see the
  preempting command's write: the fault and multi-writer fuzzers always, the
  protocol fuzzer under `LIVE` and `SPLICE`. Under `intentlog.replay.check`
  every fold is compared with a replay of the whole view.
- **`AtomicFileLog`.** `TestAtomicFileLog`: a replace longer than the tail, a
  replace of the same length, a splice at and inside a frame (two objects
  spliced at every byte), a tail read with nothing new, a tail read whose GET
  finds the object shorter than its lookup did, a longer object on a store
  without appends read whole at once, and reads served short of their
  version at a frame's end (a whole read, a tail read, a read through an
  append, a refresh, and a commit that settles an append whose reply was
  lost). `TestChunkedReads`: reads cut by writes between the blocks of one
  stream, read on past appends and read again across replaces.
- **Positions.** `SharedLogContract` on every provider
  (`aReadAfterATailHasTheRecordsSince`, `aReadAfterATailSaysItFollowsIt`,
  `aTailsPositionNamesWhereTheLogEnds`, `checkpointsAtOnePositionAreTheSame`);
  `TestSharedLogRuntime`'s positions cases (a read whose records do not start
  where its checkpoint ends fails, as does a refresh whose records do not
  follow its tail); the commit-protocol fuzzer's gap reads on the shared log
  (`ReadFault.GAP`: a checkpoint and records with a gap between, which every
  read must refuse).
- **The store.** The fork's contract suite on every store
  (`SupportsAtomicOperationsContractTest`: pinned reads, a first read from an
  offset, a read from the end or past it, a seen version read past the end of
  a shorter replacement), `TestS3PinnedReads` and `TestADLSInputStream`.
- **Request counts.** `TestCommitReads` and `TestSegmentedCommitRequests`
  count the log's requests an operation through Iceberg's API makes;
  `TestLatencyFileIO`, and catalog-bench's `TestTieredFileIO` and
  `TestModelStore`, the model's pricing (a manifest list's read is a HEAD and
  a GET).
- **Mutants.** `fuzz/mutants/tailreads.sh`: `lengthonly` (a tail read that
  compares lengths only), `notrailer` (no frame checks), `probeinc` (a resend
  after a probe framed with an incarnation no read of the probed version
  gave), all three caught by the one-object protocol fuzzer and
  `TestAtomicFileLog`; `nochecksum` (incarnations and offsets checked, no
  checksum), caught by `TestAtomicFileLog` alone, since the fuzzer's
  checkpoints rarely keep their length across a replace; `nojoint` (records
  replayed wherever they start), caught by the memory protocol fuzzer; and
  `foldnogc` (a fold that drops the GC records among its records), caught
  only by the replay check.
- **The model.** `CatalogCommit.tla` carries each object's incarnation and
  each record's frame, and builds replicas as the runtime does (a tail read
  folds onto the replica, a read through a write from the write);
  `NoUnheldState` asks that every replica a writer holds be a state the
  object held, and `Readable` that every frame name its object. The switches
  `lengthonly`, `notrailer` and `d20stale` (a read through an append after a
  probe answered from the write) break `NoUnheldState`, `probeinc` breaks
  `Readable`, and the shared-log model's `nojoint` (a compactor's read served
  with a gap, replayed) breaks `Deterministic` and `CheckpointIsReplay`. The
  probe path has configurations of its own (`probe-*`). spec/tla/README.md
  "Tail reads".

## Alternatives considered

- **Pinned reads alone**, without format 3. They stop a whole read splicing,
  but not a tail read misreading a replace that grew (above), and they are
  each store's guarantee rather than the format's.
- **The incarnation in the object's metadata** (S3's `x-amz-meta-*`, ADLS's
  metadata), which a replace sets, an append keeps, and a lookup and a GET
  return. With pinned reads, a tail read would be one ranged GET from N
  whose response names the version, the length and the incarnation (the
  headers), with no change to the format, and a probe would learn the
  incarnation, so the commit loop could resend after one. Each check would
  rest on three behaviours of each store, which a store could change, so
  probes would run with the contract, as canaries. The trailer rests on
  none, is tested by the fuzzers' read modes alone, catches a store that
  breaks its read contract, and leaves the bytes self-describing for tools
  (the format explorer) and copies. Metadata is the smaller change, for a
  deployment that prefers a store's word.

  It would fit `SupportsAtomicOperations` as one more thing a file reports:
  an incarnation that a CAS draws and sets with the object it writes, that
  an append keeps, and that a lookup and each GET report for the version
  they found (a fork interface beside `InputFile`). GCS needs none: the
  fork's GCS writes are replaces only (Rapid buckets too: nothing appends to
  a catalog's live object, `GcsRapidCanaries`), so a tail read never
  applies. The fork's probes (`S3ExpressMetadataProbes`,
  `AdlsMetadataProbes`) found all three behaviours on S3 Express and ADLS:

  - A replace sets the metadata with its bytes: S3's conditional
    `PutObject`, and on ADLS the staged Append Blob's metadata, which the
    rename that replaces the live object carries onto it.
  - An append keeps it: S3 Express's `PutObject` at a write offset, ADLS's
    `AppendBlock`. Neither can change it: ADLS's `AppendBlock` takes no
    metadata, and S3 Express refuses an append that names some (400
    `InvalidArgument`, "Cannot specify both a write offset value and
    user-defined object metadata for existing objects").
  - A ranged read reports it, with the version and the object's length
    (`Content-Range`), for the version that served it, in one response; a
    read pinned to a version an append or a replace superseded gets a 412
    (on S3 Express, a range past a shorter replacement's end gets a 416,
    which the fork's stream resolves by a HEAD: [Reads](#reads)).
- **The incarnation in the header or the checkpoint only**, read by a
  second ranged GET. S3 serves one range a GET, so a tail read would take
  three requests, and a whole read spliced after the checkpoint would still
  decode; the trailer puts the check in the range the read needs anyway.
- **A digest chain** (each frame naming its predecessor's digest). It detects
  what offsets and checksums do, at the cost of a digest the writer must hold
  for the frame before; the offset is checkable from the trailer alone.
- **The trailer at the frame's head.** A reader would have to read from the
  start of the frame that ends at N, which may be the checkpoint.
- **Records in a separate object** (a tail object beside a checkpoint
  object). That is a different provider, whose joint the checkpoint's
  `through` checks ([Positions](#positions-what-every-logs-reads-must-show)):
  the segmented log and the stream log are two (LOG_SEGMENTS.md,
  KAFKA_LOG.md).

## Later

- **A small checkpoint.** At E1's 1,000-table knee no compaction after the
  commit lands: its checkpoint takes seconds to encode and send, longer than
  any gap between appends, so the log grows to the store's cap. A checkpoint
  that is a small root naming pages of the state (pages by table, as the
  committed set's and old snapshots' pages are: COMMITTED_PAGING.md,
  SNAPSHOT_PAGING.md) would make a compaction short enough to land between
  appends. Not built: the committed set and sealed snapshot blocks page, the
  tables' rows do not.

## Open questions

- **Skipping compactions that cannot land.** A writer could estimate a
  compaction's chance from its log's growth rate against its last
  compaction's time, as the resend's rule does for a resend, and skip one
  that cannot land; at the knee every writer still encodes them (errata D14
  (commit knobs fixed, not per store)).
- **A writer that read the records that beat it** (after a lost append race)
  could check its intention against them and stop before sending a record
  that will not apply. The loop resends, and replay rejects it.
- **A replica shared across a process's catalogs**, for engines that make a
  catalog per query: such a catalog holds no replica, and its first read is
  whole.
- **The checksum's cost on a large checkpoint.** CRC32C runs at several GB/s
  in the JDK; not measured on the log's reads (`ReplayBench` decodes the
  checkpoint's message, not the object's frames).
