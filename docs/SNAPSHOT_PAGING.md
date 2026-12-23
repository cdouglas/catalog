# Paging a table's snapshots

An inline table keeps its recent snapshots in the catalog's checkpoint (the
root) and its older ones, with their manifest lists, in immutable pages the
root names. Replay never reads a page; a load reads one only when Iceberg asks
for history. This doc describes the design as built: blocks and sealing, the
root and the pages, manifest lists as changes, bringing a sealed snapshot
back, expiry, lazy loads, page GC and re-inlining. Paging is on by default
(B = 256, W = 1,024; `fileio.catalog.snapshot.block` and `.window`,
[CONFIGURATION.md](CONFIGURATION.md)); evicting idle tables by a writer's
policy is not built ([Whole tables](#whole-tables)). SPEC_TM.md "Sealed
snapshot blocks" specifies the format, and errata D18 (inline-ML root grows)
what still grows. The committed set pages apart
([COMMITTED_PAGING.md](COMMITTED_PAGING.md)), since its ids differ from
snapshots in lifetime and key.

## Context

Unpaged, an inline table lives whole in the checkpoint (`InlineTable`,
catalog.proto):

- **Its metadata (TM).** The structural codec's bytes hold a JSON head (schemas,
  specs, sort orders, properties, refs, statistics and the snapshot log), every
  snapshot in one columnar block, and the metadata log, bounded by
  `write.metadata.previous-versions-max`.
- **Its manifest lists (ML).** The pool holds each manifest's entry once; each
  snapshot's list names pool ordinals, as a change of its parent's list
  ([Lists](#lists-stable-ordinals-and-deltas)).

So the checkpoint grows with every snapshot a table keeps:

| Measured | Per snapshot | Source |
|---|---|---|
| inline TM, structural | about 45 B | FORMAT.md (ingest capture) |
| lists, merge appends | about 19 B, plus 59 B per manifest in the pool | FORMAT.md (ingest capture) |
| an ML table, merge appends | about 180 B: 1.28 MB at 7,200 | catalog-bench E3, paging off ([Sizes](#sizes)) |

Every compaction writes all of it, and every reader without a replica reads
it. A load that makes every snapshot and list pays for all of them: 664 ms and
533 MB allocated at 3,000 fast-append snapshots with lists written whole,
whose lists held 4.5 million entries (REPLAY_BENCH_RESULTS.md).

Iceberg is eager in snapshots and lazy in lists. Reading a metadata file
parses every snapshot in it, on every commit and load, and on a worker too:
`SerializableTable` ships the file's location and parses the file on first
use, even for the current snapshot. Only REST's
`snapshot-loading-mode=refs` sends just the refs' snapshots and loads the
rest on demand. A snapshot's manifest list, though, is read only when
something asks for its manifests, one snapshot at a time. This catalog is
lazy in both ([Loads](#loads)): lists made when first asked for, as Iceberg
reads list files; snapshots through a supplier; and a `SerializableTable`
that ships the inline snapshots and where the pages are.

Most of it is history that replay never needs. A commit lands on its branch's
head, and its conflict window reaches back over the commits on that branch it
did not see. Old snapshots matter to loads that ask for history or time
travel, to expiry, and to a ref moved back onto one. So a table keeps its
recent snapshots inline and moves older ones, with their lists, into
immutable pages the root names.

## Replay never reads a page

Replay is a function of the root and the records: no part of a checkpoint's
encoding, and no check a record's replay makes, depends on anything paged
out. Records carry what replay needs of sealed history
([Bringing a sealed snapshot back](#bringing-a-sealed-snapshot-back)), expiry
applies natively ([Expiry](#expiry)), and a record whose window reaches into a
sealed block conflicts, which stays so under any later record (S2), since a
block only becomes sealed. Loads and compaction read pages; replay does not.

Each read replay makes of a table's history, and where it comes from in a
paged table:

| Replay reads | For | Reach | In a paged table |
|---|---|---|---|
| every snapshot id | a new snapshot's id is unique (NativeDelta, Landing, the builder) | all | the root keeps the ids of sealed snapshots ([The root](#the-root-and-the-pages)) |
| a ref's target | it exists (rollback, set ref, tag, fast-forward cherry-pick) | any snapshot | a ref's target is always inline; a record that moves a ref onto a sealed snapshot carries it ([Bringing a sealed snapshot back](#bringing-a-sealed-snapshot-back)) |
| the parent's list | a new snapshot's list is its parent's, changed | the writer's parent | inline, within W or held by a ref (a branch's head); a sealed parent is brought back by the record, or conflicts |
| the parent's summary | `inherits_parent_extra` | the writer's parent | as above |
| the head, its list and pool entries; whether the snapshots since the base have inline lists | a merge onto a changed table (Landing) | the branch's head, and its commits since the writer's base | the head inline: a ref holds it; one since the base the sealing line passed conflicts |
| the window | manifest-window: the snapshots from the head back to the record's parent, at most 1,000 | the commits on the branch since the writer's base | inline within W; a window that reaches a sealed snapshot conflicts, as one that reaches a missing snapshot does |
| the pool, by path | the dedup (a pooled path's entry never changes: SPEC_ML.md) and `pool: restates a pooled manifest` | every pooled path | the root's pool covers the inline lists; a page keeps its own |
| the whole snapshot log | the log rebuilt when one delta moves main through several snapshots | all | the log stays inline, whole |
| everything | Iceberg's builder (updates other than snapshots, refs and properties), full updates, expiry | all | snapshot updates apply natively; the builder sees the head without snapshots; a full update carries the head; expiry is native ([Native replay](#native-replay)) |

Scalars need no history: the last sequence number, the next row id, Landing's
shifts, partition-vector's buckets, and the concern encodings' stamps.

## Native replay

Every table delta applies to the table's fields (`NativeDelta`), in passes
split at the delta's manifest updates, as the writer's builders ran. The
snapshot updates (snapshots added and removed, refs set and removed, the
snapshot log, statistics keyed by snapshot), the properties and the metadata
log apply to the fields, reproducing `TableMetadata.Builder` exactly. The head
updates (location, schemas, specs, sort orders, and the removal of schemas and
specs) go through the builder on the table's head (`TableFields.head`: its
metadata without snapshots, refs, logs or statistics, none of which they
read). The builder sees no snapshot rather than some: on a partial snapshot
list, its `updateSnapshotLog` silently drops the log entries of snapshots it
cannot see. design.md "Replay State" has the details.

An expiry applies natively ([Expiry](#expiry)). A full update of an inline
table carries its head, not the whole table (`head_only`): the head with only
the snapshots the version it read lacks and its refs' targets, and the ids of
that version's snapshots it drops (`removed_snapshot_ids`). Replay keeps that
version's other snapshots, in their order, and appends the new ones
(`NativeDelta.full`, merged when the table is next read:
`InlineTable.ofHeadOnly`); a head-only update of a pointer table fails the
read. So no record's replay needs a table's history beyond its snapshot ids,
its refs' targets and its logs, and none builds the whole table.

The replay check (`fileio.catalog.replay.check`, on in the test suites)
compares each native apply with the builder on the whole table, and requires
both to reject the same records. A table with sealed blocks is not whole in
replay, so the check skips it there; `TestInlineDifferentialProperties` holds
a paged catalog to one that never pages ([Testing](#testing)).
REPLAY_BENCH_RESULTS.md ("Records that built the whole table") measures what
native replay saves.

## Blocks

**The grid.** A table's snapshots are cut into blocks by sequence number:
block k holds the snapshots with sequence numbers in [k·B, (k+1)·B).

**Sealing.** Block k is sealed once the table's last sequence number reaches
(k+1)·B + W (`SnapshotPages.sealedThrough`). Replay checks after each record
that applies to a table (`SnapshotSealing`), so a record whose parent is in
the block lands before the seal its own snapshot causes. The block's content
is the snapshots in its range that exist at that record and that no ref
targets.

- *A function of the state.* Every replica seals the same block at the same
  record, so every checkpoint is the replay of the log before it (I11). No
  record is needed and no clock is read. The committed set's floor needs a
  PageOut record because its blocks fill by time, which a compactor's clock
  judges. A table's sequence numbers are state.
- *Sealed blocks never change.* A new snapshot's sequence number is above the
  table's last, so a block gains nothing once its range is behind. A merge
  (Landing) shifts the new snapshot's number, never an old one's (I3a).
  Expiry removes ids from the root's live set; the page is never rewritten
  ([Expiry](#expiry)).
- *Ref targets stay inline.* A snapshot that a ref targets when its block
  seals is left out of the block and stays inline: a tag holds its snapshot
  in the root for as long as the tag lives. Iceberg also requires it: a
  `TableMetadata` whose snapshots load lazily must still hold every ref's
  target (`validateRefs`). A snapshot left inline this way stays inline after
  its ref moves on, until it expires. Such stragglers number at most the ref
  moves off an old snapshot, which are rare.
- *v1 tables do not page.* Their snapshots all have sequence number 0.

**B and W** are fixed by the catalog's first record (`SetSnapshotPaging`), as
the conflict encoding is: a catalog that opens an existing log uses that
log's, whatever its properties say. A setting that writers chose could let
two compactors at one position write different roots. B = 0 pages nothing.
The defaults are provisional ([Open questions](#open-questions)):

- **W = 1,024** sequence numbers inline behind the head. A commit whose
  window reaches a sealed snapshot conflicts and retries on a fresh base, so W
  covers the windows manifest-window merges: at most 1,000 commits on the
  record's branch (`ManifestWindowEncoding.MAX_WINDOW`). The two count
  differently. Every commit to the table, on any branch, takes a sequence
  number; the window counts only commits on the record's own branch. On a
  table whose only active branch is main they agree. Where other branches
  commit in between (write-audit-publish, an audit branch), a writer fewer
  than 1,000 commits behind on main can find its base sealed, and retries
  where an unpaged catalog would merge. Such a writer is already far behind,
  so the retry is accepted rather than counting W per branch. Smaller W pages
  more and turns more stale merges into retries.
- **B = 256** snapshots a block. A page is then tens of KB to a few hundred
  (snapshots, lists and the pool entries they first name), a GET dominated by
  latency. Each block costs the root a reference.

## The root and the pages

An inline table in the root keeps:

- **the head**: the JSON head (with the whole snapshot log), the inline
  snapshots, their lists, the pool entries they name, and the metadata log;
- **for each sealed block** (`SealedBlock`): its index, the table's version
  at the record that sealed it, its page's digest, the Merkle root of its
  snapshots ([below](#bringing-a-sealed-snapshot-back)) and how many it
  sealed (its leaves), and its live ids: the sealed snapshots that have not
  expired, sorted, 8 B each;
- the row, prefix, codec and conflict state, as an unpaged table does.

A sealed snapshot costs the root its id (8 B) and its snapshot log entry
(about 10 B, if main ever pointed to it). The live ids serve replay's
uniqueness check exactly, and tell a load which of a page's snapshots still
exist. Which block holds a snapshot is a search of an index of the table's
live ids (`SnapshotPages.SealedBlockMap`: every live id, sorted, with its
block; 12 B each, in memory only), however many blocks the table has sealed:
snapshot ids are random, so no block's ids fall in a range of their own. A
seal makes the index again when it is next asked; an expiry or a snapshot
brought back keeps it, an entry whose block no longer holds its id being
found stale where it is looked at, until as many are stale as are live.

The snapshot log stays whole because Iceberg cannot load it lazily. The
`TableMetadata` constructor checks the log's order, and
`snapshot-loading-mode=refs` in the REST protocol likewise sends the whole log
with only the refs' snapshots.

**A page** holds one sealed block (catalog.proto):

```protobuf
message SnapshotPage {
  int32  min_reader_version   = 1;   // SnapshotPages.READER_VERSION, now 1
  string table_uuid           = 2;
  int32  table_id             = 3;
  uint32 table_version        = 8;   // the table's at the record that sealed it
  uint64 block                = 4;   // k: sequence numbers [k·B, (k+1)·B)
  bytes  snapshots            = 5;   // structural snapshot block, gzipped
  repeated ManifestFileEntry pool = 6;      // entries their lists name, once
  repeated SnapshotManifestRefs lists = 7;  // inline lists, by index in pool
}
```

- **Name.** `snap.<table id>.<table version>.<block>.<digest hex>` in the
  log's page store (`PageStore`, which the committed set's pages share under
  another prefix). A page is a function of the block's snapshots, lists and
  entries, so every replica that seals a block makes the same bytes, and
  racing compactors' PUTs agree. The table's version in the name means a
  table that leaves inline storage and comes back seals its blocks under new
  names, so a page dropped once is garbage for good.
- **Written before the root that names it.** Until a compactor stores a page,
  it exists only in the replicas that replayed its seal
  (`SnapshotPages.Pending`), and a load reads those bytes first. The runtime
  puts a state's pending pages before any checkpoint it writes
  (`StateMachine.pages`), so no root precedes its pages; a page put that
  fails fails the compaction before anything is sent. Every replica builds
  the pages it seals, though only a compactor writes them: errata D51
  (every replica builds pages).
- **Its pool** copies the entries its lists name from the table's pool. A
  pooled path's entry never changes (SPEC_ML.md), so a copy never goes
  stale.

## Lists: stable ordinals and deltas

Paging takes old lists out of the checkpoint; the lists left inline are
encoded so that they do not repeat themselves, with or without pages. Written
whole, as indices into a pool sorted by path, each list under fast appends
holds every manifest the table has, and one new manifest renumbers every list
that names a later path: the lists grow with snapshots × manifests (12.8 MB at
3,000 fast-append snapshots, REPLAY_BENCH_RESULTS.md). Instead:

- **Ordinals, not positions.** A manifest's ordinal is assigned once, when
  the table first pools it, from a counter in the table's row
  (`next_ordinal`); the checkpoint writes the pool in ordinal order
  (`pool_ordinals`). A list names ordinals, so a new manifest renumbers
  nothing.
- **A list is its parent's, changed.** A snapshot's list
  (`SnapshotManifestRefs`) is whole (`ordinals`) or a change of its parent's
  (`base`, the entry that many before it; `removed`, positions in the
  parent's list, as `RemoveManifestDelta` is on the wire; `added`, positions
  in the new list with their ordinals), whichever is smaller. A change keeps
  the longest run of the parent's manifests that the list holds in the
  parent's order (`ManifestLists`). A list is whole where its parent has no
  list before it, and every 64 lists along a chain (`ManifestLists.CHAIN`),
  so that decoding one never walks far. Lists go in the table's snapshot
  order, a parent's before its children's. A page's lists are the same, by
  index into the page's pool, each a change only of a parent in the page. A
  table whose metadata does not decode has its lists written whole, by
  snapshot id.

The checkpoint then grows with the snapshots plus the manifests, not their
product: at 1,000 fast-append snapshots a table's checkpoint is 134 KB, against
1.27 MB with lists written whole (REPLAY_BENCH_RESULTS.md, "Lists by ordinal and
as changes"). That needs no page. The head's own list still names every
manifest a table without merges has, as its manifest list file would.

## Bringing a sealed snapshot back

A ref moved onto a sealed snapshot needs that snapshot inline: its target
must be ([Blocks](#blocks)), and the next commit on that branch builds on its
list. Rollbacks, `setCurrentSnapshot`, tags and branches created on old
snapshots, and fast-forward cherry-picks of old staged snapshots all do this.
So does a new snapshot built on a sealed one, which replay builds on its
parent's list and summary: a transaction that moves a ref onto a sealed
snapshot and commits there moves the ref on past it, so that no ref of the
record targets the snapshot it built on, and the record brings back the
parent of each snapshot it adds that its writer's read holds sealed
(`TestSnapshotPaging.aTransactionCommitsOnTheSealedSnapshotItMovesARefOnto`).
A ref the record does not move needs nothing: a catalog transaction's delta
from the version it loaded, staged on a newer read in which commits since
have sealed main's target as the transaction loaded it, brings that snapshot
back no more than it moves main, and so is not held to the version it read
(below; `TestCatalogRegressions$ATransactionDeltaOnAReadWhereItsHeadIsSealed`).

The record carries the snapshot (`BroughtBack`), and replay checks it against
the root without reading the page:

- **A leaf** is a snapshot's canonical encoding, standalone, with its list
  resolved to manifest entries (`SnapshotPages.leaf`). A block's Merkle root
  covers the hashes of its leaves in sequence order (SHA-256, truncated to 16
  bytes, as the committed set's digests are).
- **The writer** has the snapshot from the pages, which its load read when
  Iceberg checked the target (writers may read pages). Its record carries the
  leaf and the sibling hashes up to the block's root: 8 hashes at B = 256.
- **Replay** checks that the id is in the block's live ids and that the leaf
  hashes up to the block's Merkle root. It then moves the snapshot inline,
  removing its id from the block's live ids, and applies the ref change. A
  record whose proof fails, or whose snapshot has expired since its writer
  read it, does not apply (`sealed: ...`), and its writer retries on a fresh
  read.

**The pool.** A snapshot brought back joins the inline lists, whose manifests
share one pool entry per path that never changes. On a table upgraded to v3,
whose lists give row ids (a first row id) to the manifests they keep, a list
brought back can name a manifest with another entry than the record's other
lists or the pool name:

- *A brought-back list and the pool.* The list predates the upgrade, and a
  later inline list pools the manifest with row ids. That list's own snapshot
  sealed first, so nothing in the pool held the old entry then. Such a record
  does not apply (`sealed: snapshot ... restates pooled manifest ...`): replay
  would otherwise pool the old entry, and the current snapshot's list would
  read the manifest without its row ids. Its writer, seeing the restatement
  in its read, writes a metadata file instead, as for a list it adds that
  would restate the pool
  (`TestCatalogRegressions$ABroughtBackListThatRestatesThePool`).
- *A list the record adds and one it brings back.* A v3 snapshot built on a
  sealed snapshot from before the upgrade (main rolled back onto it and
  appended to) gives row ids to the manifests it keeps, which the
  brought-back list names without them, and the pool, its snapshot sealed,
  no longer holds. The new list is its parent's, changed, and keeps those
  manifests by path, so replay would read them without row ids and cannot
  tell. Its writer compares the lists it sends with the lists it brings back,
  as with the pool, and writes a metadata file
  (`TestCatalogRegressions$ARowIdOfAManifestOfABroughtBackList`).
- *Two lists it brings back.* Each in its own page: the list from before the
  upgrade, and the later one that pooled the manifest with row ids once the
  first had sealed, and then sealed itself. A record that brings both back
  (two tags in one transaction) would pool one entry and read the other list
  with it; its writer compares the lists it brings back with each other, and
  writes a metadata file
  (`TestCatalogRegressions$TwoBroughtBackListsOfOneManifest`).

Replay judges a record's lists as they join the pool, in order: the lists it
brings back, each against the pool and the ones brought back before it, then
the manifests its own lists add, against the pool and every list it brings
back. A record whose brought-back lists name one manifest with two entries
does not apply (`sealed: snapshot ... restates manifest ... of snapshot ...`),
nor does one whose own lists add a manifest with another entry than a list it
brings back names (`pool: restates a pooled manifest`), as one restating the
pool does not (`TestCatalogRegressions$ARecordThatRestatesAListItBringsBack`).
Both depend on the record alone once its leaves are proven, so either
rejection holds wherever the record lands. A check against the pool does not:
the pool holds a path only while an inline list names it, and once the
snapshots whose lists named it expire or seal, a later version holds it no
more, or holds another entry, which came back with another list. A copy of a
record rejected for restating the pool, landing there, would apply: a blind
append that brings back a sealed snapshot it does not need, merged past an
expiry or past the commit that sealed the pooling list. So a record that
brings snapshots back applies only on the version it read, where the table is
as its writer read it, whatever the encoding (`merge: it brings back sealed
snapshots`; `TestCatalogRegressions$ARecordRejectedForRestatingThePool`). No
writer's merged record is refused: a writer brings a snapshot back for a ref
it resets onto it, which Iceberg commits once, or for the parent of a
snapshot it adds, which a merge replaces with its branch's head (`merge: its
parent has no inline manifest list`). The manifests a record's own lists add
are held to the same (SPEC_ML.md, AddManifestDelta).

**What the record names.** What it brings back is inline where its delta
applies: a new snapshot whose parent it brings back (a snapshot staged on a
branch the record creates at, or rolls main back to, a sealed snapshot) may
take that parent's extra summary entries and remove manifests by their
indices in its list, and replay's check that the delta's references resolve
reads the brought-back leaf for them, as the check of what needs a sealed
snapshot does. Its writer builds that snapshot's list on the brought-back
list too, the list the leaf carries, as replay does, not as a whole list on a
parent it holds no inline list for
(`TestSnapshotPaging.aTransactionStagesOnTheSealedSnapshotItBringsBack`),
whether the record is a delta or a full update, and also where the record
removes the parent (an expiry in the same transaction), which its metadata
then lacks. A sealed snapshot whose list is a file (the table's history while
a pointer writer had evicted it) comes back with its leaf naming the file, so
replay holds no inline list for it, and a snapshot on it carries its whole
list, as on any parent whose list is a file
(`TestSnapshotPaging.aTransactionStagesOnASealedFileListItBringsBack`,
`aFullUpdateStagesOnASealedFileListItBringsBack`).

Any other record that needs a sealed snapshot's content conflicts with the
same reason: a commit whose parent its writer's read held inline (a stale
writer, a stale branch), or, landing on a later version than the one it
read, a window that reaches one. On the version it read nothing landed
after it, so there is no window to walk, nor for a branch the record moves
onto a snapshot built on another branch's head (a fast-forward in the
transaction that appended it:
`TestSnapshotPaging.aTransactionFastForwardingABranchOntoItsAppendCommits`).

Those checks read what is sealed where a record lands, and a sealed snapshot
comes back inline when a record brings it back: alone, they would not keep a
rejection one (S2). A copy of a record rejected for its sealed parent, whose
writer gave up and deleted the manifests it wrote, would apply once a tag
brought the parent back, and its table would name a manifest that no longer
exists. So a record that adds snapshots, landing on a later version than the
one it read, also conflicts where the sealing line crossed, since its base,
the block of the snapshots numbered after its base's last sequence number
(`sealed: a snapshot added since its base`) or the block of a parent it does
not add or bring back (`sealed: parent <id>, its block sealed since its
base`; `TestCatalogRegressions$ARecordRejectedForASealedSnapshot`). The line
is a function of the table's last sequence number, which only grows, and of B
and W, which the catalog fixes; a block it crossed never seals again. So a
record that needed what the line sealed since it read stays rejected,
whatever comes back inline:

- **A parent sealed where it lands**, inline at its base, was sealed by a
  block crossed since then (a block seals once, and a target in it stays
  inline for good): brought back, the parent's block still counts.
- **A window that reaches a sealed snapshot** reaches one numbered after the
  record's base: a branch's history from its head back to the record's
  parent holds only snapshots added since, unless the branch was reset,
  which the record's witness reads. Its block is at or past the block of
  base + 1.
- **A ref moved onto a sealed snapshot** the record does not add is a reset,
  which every encoding judges by the version alone past the version read.

A record whose parent the line passed while a ref held it inline is refused
too, though nothing of it sealed (the state keeps no record of which
snapshots were targets then): only one in flight as that block is crossed,
or W or more snapshots behind, which the checks above refuse in nearly every
case, and its writer's retry, reading past the crossing, lands.

A parent whose block the line had crossed by the record's base is the
other way round: sealed at the base, unless a ref held it as the block was
crossed or a record brought it back before, and the state does not say
which. A record built on a parent its base held sealed, which it did not
bring back (no writer sends one: a writer brings a sealed parent back), is
rejected there (`sealed: parent <id>`), and once a tag brought the parent
back, a copy of it would apply under every encoding that merges, its parent
inline and its block crossed before the base. So a record admitted past its
base on such a parent applies only where the parent is still its branch's
head (`sealed: parent <id>, behind the sealing line at its base`;
`TestCatalogRegressions$ARecordRejectedForASealedParent`). A branch's head
was its head at the base unless the branch was reset onto it since (an
advance moves a branch only to a new snapshot), which the witness of a
record advancing the branch reads under every encoding that merges. A
writer's record builds on its branch's head at its base, so this refuses
only one whose branch moved since while its head was behind the line, or a
new branch's on a main that far behind; its writer's retry lands. This check
comes after the conflict encoding's, which read a table that holds the
parent: a record either refuses keeps the encoding's reason. The rule does
not wait for the table to hold a sealed block: every snapshot of every block
may have come back or expired since.

The other sealed reasons come before the conflict encoding's, which would
judge a table that lacks the snapshot (a merge whose parent's summary is
gone, a window whose parent "is not an ancestor"): conflict counts would
otherwise take a record paging rejected for a conflict
(`TestCatalogRegressions$SealedRejectionsSaySealed`). Replay's own check walks
back from the branch's head, which a branch the record creates does not have
yet; manifest-window walks from where the branch lands (main's head, for a
new branch), and its walk says `sealed: window reaches <id>` when it meets a
sealed snapshot (`TestCatalogRegressions$ASealedWindowSaysSealed`).

## Expiry

Expiry is maintenance an operator runs, not a side effect of commits:
Iceberg expires nothing on its own. A job (Spark's `expire_snapshots`, a
scheduled service) commits a removal by the table's retention, by default
the snapshots older than 5 days (`history.expire.max-snapshot-age-ms`) past
the newest of each branch (`history.expire.min-snapshots-to-keep`, 1), then
deletes the files only the removed snapshots reached. It is a writer's
change, not a hint: once it lands, no reader may load those snapshots, and
their files may be gone. How the catalog keeps the removed metadata is its
own affair. Here a removed snapshot leaves the table at once (the root's
live ids), and its bytes stay in its page, which nothing reads for it, until
every snapshot of its block is gone and the page is collected. Expiry is by
snapshot; reclamation is by block.

Expiry applies natively. A `RemoveSnapshots` record:

1. removes each id from the inline snapshots, or from its block's live ids;
2. drops every ref that targets a removed snapshot, as the fork's builder
   does;
3. rewrites the snapshot log as Iceberg's `updateSnapshotLog` does: an entry
   whose snapshot is gone clears the history before it. The log is inline,
   so this needs no page;
4. drops the statistics files of removed snapshots;
5. drops from the inline pool the manifests no inline list names
   (`removeSnapshotManifests`, over the inline lists only).

A block whose live ids empty drops from the root, and its page becomes
garbage. Pages are never rewritten. Expiry by age or count removes the oldest
snapshots, so it empties the oldest blocks whole. A block that keeps a few
live snapshots (a branch retaining its own ancestors, or an expiry's cutoff
inside the block) keeps its page, and the root keeps only those snapshots'
ids. Rewriting a block to drop its dead snapshots would save bytes at rest,
not in the root ([Alternatives](#alternatives-considered)).

Paging leaves admission alone: an expiry merges onto a changed table as
SPEC.md "Conflict Encodings" says, removing what it chose. The writer still
reads every page: Iceberg's expiry reads all snapshots to choose what to
remove and which files to delete.

## Loads

**Replay** keeps an inline table that no record touches as bytes. A record
that touches it decodes its columns (`StructuralInlineMetadataCodec`'s
`decodeFields`) and makes each snapshot from them when first read
(`Chain.lazy`), as the parser would; a checkpoint's list stays a change of
its parent's until read (`ManifestLists.Stored`). What replay validates
needs no more of a table's history than its snapshot ids, its refs' targets,
the window behind a stale record, and scalars, so it makes few snapshots. The
work a read skips is making snapshots, not reading their columns, so the root
keeps a table's inline snapshots in one columnar block; the grid's blocks are
encoded only as pages (`encodeSnapshotsBlock` on a block's snapshots). A
service that follows the log can keep its inner loop on the newest snapshots,
and rebuild a table's metadata, its history included, in the background.

**A load** (`fileio.catalog.load.lazy`, default true) builds the head's
`TableMetadata` with the snapshots its refs target (Iceberg requires them:
`validateRefs`) and those a commit through the same operations added, the
whole snapshot log, and a snapshots supplier (`setSnapshotsSupplier`, upstream
since #6811; `LogCatalog.LazySnapshots`). The supplier makes the table's other
snapshots from the root's bytes and from the pages of its sealed blocks,
keeping those the live ids name, once, when first asked. It is made by a
static method (`allSnapshots`) of what it needs, since a version's metadata
is kept on its `InlineTable`, which later states share while the table is
unchanged: it holds neither the read it was loaded from nor the operations
that loaded it (`TestCatalogRegressions$LazyLoadsHoldNoRead`,
`$PagedLoadsHoldNoOperations`). `InlineSnapshot`s make their lists only when
asked for their manifests, as Iceberg reads a list file; a catalog's loads
reuse the ones earlier loads made (`LogCatalog.InlineSnapshots`,
`TestInlineSnapshotReuse`), diffing lists against the last load's
(`PersistentMap.diff`), and an unused one holds only its state's pool
(`$LazyListsHoldOnlyTheirStatesPool`). The pages a history read reads are kept
with the table's decoded forms, within the catalog's budget
([CLIENT_MEMORY.md](CLIENT_MEMORY.md)). A reader that plans a scan of the
current snapshot or of a ref reads no page
(`TestSnapshotPaging.aLoadThatAsksForNoHistoryReadsNoPage`). With the switch
false, a load makes every snapshot and list at once, a paged table's from its
pages, for ablation.

What calls a lazily loaded `TableMetadata`'s supplier, in Iceberg:

- `snapshot(id)` for an id not yet loaded, and `snapshots()`: history, time
  travel by id, the snapshots metadata table, expiry;
- **`TableMetadata.buildFrom(base)`** upstream, which copies
  `base.snapshots()`. Every commit calls it (`SnapshotProducer`), as do
  transactions, and `SnapshotProducer`'s probe that a new snapshot id is
  unused loads them too;
- `TableMetadataParser.toJson`: pointer-mode writes.

`currentSnapshot()`, `ref()` and `history()` do not call it. Iceberg's
supplier is all or nothing: the first call for a snapshot not yet loaded
makes every snapshot and reads every page of the table. A time-travel query
to one old snapshot pays for all of them. Loading one block would take a
supplier per snapshot id, a change to Iceberg's API that this design does not
make.

Two fork changes keep commits and workers lazy, of the same kind as those
errata S1 (fork changes for inline tables) records:

- **Commits stay lazy.** The fork takes open upstream PR #18073, under which a
  commit loads no snapshot it does not need: the builder and the id probes do
  not force a load, and a refresh under REST's `snapshot-loading-mode=refs`
  keeps a supplier (#17830). It helps any client that loads snapshots lazily,
  so it is on the fork's `core-perf` branch, below `atomicio`, which the
  benchmark's baseline clients run too (catalog-bench DESIGN.md, "Baseline
  clients"). The catalog's replay still checks a new snapshot's id against
  every id, sealed ones included. After a commit the producer looks its
  snapshot up in the table its operations hold (`ops.current().snapshot(id)`,
  upstream's too), and the load of the table a commit landed in holds the
  snapshots the commit added, so it finds it without the supplier, even where
  another writer's record followed it in that replica and no ref targets it
  there. The catalog's own commit path reads only the snapshots a commit
  adds (`SnapshotChange`): when the commit's metadata still holds its base's
  supplier, uncalled, those are the snapshots its changes past the base's add
  (`InlineTableMetadata.addedSnapshots`); a builder that removes a snapshot,
  or moves a ref onto one it has not made, makes them all first, so such
  metadata removes none. Each added snapshot is numbered past the base's last
  sequence number, so the base cannot hold it. Otherwise, as on format 1, the
  two versions are compared
  (`TestSnapshotPaging.aCommitMakesNoSnapshotItDoesNotAdd`: merge and fast
  appends, an append to a branch, a staged append). Iceberg itself still
  makes every snapshot in three cases ([Open questions](#open-questions)).
- **`SerializableTable`** ships a paged table's snapshots as a supplier a
  worker calls (the fork's `ShippableSnapshots`; `PagedSnapshots`): the
  inline snapshots and their lists, encoded as a page, and where each sealed
  block's page is, which the worker reads through the catalog's FileIO when
  something asks for the history, each page read joining the table's index
  of what its pages hold, which the copy's FileIO serves from. A block no
  compactor has stored goes with its page's bytes. The supplier holds no
  FileIO of the operations whose load made it, which would hold their last
  read (`$PagedLoadsHoldNoOperations`). A table with no sealed block, or a
  log whose pages are not files (`PageStore.location`), ships every snapshot.

Both sit in Iceberg core and in the catalog's load path, above the shared
log, so every provider gains alike.

## Page GC

Pages are one-way. A page a compactor sealed is garbage once:

- its block is behind the sealing line ((k+1)·B + W at or below the last
  sequence number) and the root has no entry for it: every one of the
  block's snapshots expired; or
- its table is gone (dropped, or evicted to a pointer), its id below the
  catalog's table counter and absent from the root.

An import page ([Re-inlining](#re-inlining)) is garbage once the root's
version of its table has passed the version the page was staged on, and the
root does not name it.

None of these can be undone. Sequence numbers and table versions only rise,
snapshots never come back, and table ids are not reused. So a sweep needs no
clock and no grace period: list the page store and delete the garbage a read
of the catalog shows, from any read, however stale
(`CatalogStateMachine.garbagePages`). A page whose block is not yet sealed in
the read (one a compactor ahead wrote) is not garbage.

The compactor whose root drops a page deletes it once the root lands
(`StateMachine.droppedPages`). A root does not record the pages it dropped:
a page whose delete failed, or whose compactor died first, and an import
page whose record did not land, are found only by a sweep. The sweep is a
maintenance call, as a table's orphan-file removal is:
`LogCatalog.deleteOrphanPages` reads the catalog, lists the page store once,
and deletes the snapshot pages that are garbage under the read and the
committed set's orphans ([COMMITTED_PAGING.md](COMMITTED_PAGING.md)), a
delete per page (`LogRuntime.sweep`). An operator schedules it (daily, say,
and after a writer crashed or a store failed deletes); nothing in the catalog
calls it.

- On a shared log with checkpoints apart, a reader may start from any
  checkpoint the provider still serves, and replays the records after it
  before it loads: a page those records dropped is garbage for it too, so
  the sweep needs no list of checkpoints (spec/tla `SharedLogCommit.tla`'s
  `StatePagesExist`; its switch `sweepnewest`, a sweep of what the
  checkpoint stored last does not name, breaks it).
- A reader holding metadata from before a block emptied, or from before its
  table was evicted, reads the snapshots it held from the table as it is
  now, less those expired since. That is a REST catalog's lazy load: its
  supplier loads the table as it is when asked, and Iceberg's
  `TableMetadata` keeps what the supplier gives of the snapshots it
  inherited and drops those past its last sequence number. A pointer
  handle holds them all; matching it would take a grace period, a clock in
  the sweep, and REST's semantics are enough. A load whose page is missing
  reads the catalog again. If the table has moved past the version it read
  and no longer names the page, the page was collected
  (`LogCatalog.PageCollectedException`), and the load answers with its
  version's inline snapshots and those of its sealed blocks' live ids that a
  load of the table now has (a snapshot never changes, wherever the table
  keeps it). Only a dropped table's are gone, and the load answers that the
  table does not exist (`NoSuchTableException`), as a REST catalog's supplier
  does and as the handle's commits and refreshes do
  (`TestSnapshotPaging.aStaleHandleReadsCollectedPagesAsTheTableIsNow`,
  `TestCatalogRegressions$AStaleHandleOfADroppedPagedTable`). Iceberg and its
  callers read a stale handle's history outside the commit retry (an expiry
  choosing its cutoff, for one), so a load that failed there would fail an
  operation a pointer catalog runs. A commit staged on such a read fails as
  stale (`CommitFailedException`), which Iceberg's retry cures with a
  refresh, and a catalog transaction's commit by staging again on a fresh
  read
  (`TestCatalogRegressions$ATransactionStagedOnAReadWhosePageWasCollected`).
  A missing page the table still names is a loss, never taken for collected
  (`SnapshotPages.MissingPage`). The differential test's stale steps pick
  among the snapshots the table still has, where both catalogs agree.
- A drop that purges, through `dropTable` or a catalog transaction, reads
  the history of the version it drops before the drop lands, while the
  catalog names its pages: a compaction after the drop (its writer's,
  compacting after the commit, or another writer's) deletes them, and a
  purge that read them after would find nothing to delete and leave every
  file of the table (`TestCatalogRegressions$APurgeOfAPagedTable`); a
  transaction's read after its commit landed would report the landed commit
  as failed (`$ATransactionThatPurgesATable`). A page of that history lost
  from the store fails nothing: the table is dropped and its files left, as
  with a lost metadata file (`$PurgeOfATableWithALostMetadataFile`).
- A copy shipped to a worker reads its version's pages through the catalog's
  FileIO and has no catalog to ask: a page collected since fails there, as
  a lost one does ([Open questions](#open-questions)).

A table outlives its blocks. Its head is never sealed (a ref's target stays
inline, [Blocks](#blocks)), and Iceberg's expiry never removes it: main is
always retained, each retained branch keeps its newest
`min-snapshots-to-keep` snapshots (at least 1), and a snapshot a retained
ref targets cannot be expired (`RemoveSnapshots`). A table whose old blocks
have all emptied keeps its head and its last snapshots inline. It ends only
by a drop, and leaves inline storage only by eviction ([Whole
tables](#whole-tables)).

## Whole tables

What moves a table out of the root is a record, as an eviction to a pointer
(a metadata file and manifest list files) is (`UpdateTableLocation`), so a
record staged on the inline table before it does not apply under any
encoding: replay never resolves the pointer to validate it
(`TestConflictAttribution.aRecordOnATableEvictedBeforeItLandsDoesNotApply`).
A writer evicts a table when an update does not fit inline, restates a pooled
manifest, or is in a record larger than the log stores (SPEC_TM.md "Inline →
Pointer (Eviction)"); the evicting writer reads the table's pages to write
the old snapshots' list files.

Evicting a table untouched for a while, by a writer's policy (which tables,
after how long), is not built; errata D18 (inline-ML root grows) tracks it.
Paging makes it matter less: an idle inline table costs the root its head,
its last W snapshots and its sealed ids. An idle table of 3,000 snapshots
costs the root 134 KB with inline table metadata and 216 KB with inline
manifest lists too (176 KB and 393 KB unpaged; `ReplayBench`, B = 256, W =
1,024); one of 7,200 an estimated 190-270 KB, so 100 such tables add 13-27 MB
to every whole read of the catalog. Evicting one leaves a pointer entry, but
costs, once, a metadata file of its whole history and, with inline lists, a
list file per snapshot (3,000 writes at that depth); its next write brings it
back ([Re-inlining](#re-inlining)). A smaller window for idle tables would
leave the sealed residual, about 18 B a snapshot (130 KB at 7,200), so it
barely helps the deepest. And Iceberg's default expiry (5 days, at least 1
snapshot kept) shrinks an idle table to its last snapshot within 5 days where
maintenance runs: the cost stays only for deep tables nobody expires. The
trigger to build it is a workload with many idle deep tables.

Re-inlining works as SPEC_TM.md "Pointer → Inline (Re-inlining)" has it: an
inline writer's next commit to a pointer table re-inlines it in full mode
when the head fits in a record; otherwise the table stays a pointer table and
the commit writes another metadata file. The snapshots keep the manifest list
files they have. With pages a table comes back at any depth
([Re-inlining](#re-inlining)). Nothing re-inlines a table on its own (a
compaction, or a reader moving a cold pointer table back).

## Re-inlining

Paging bounds what an inline table costs the root, whatever its depth: its
head, its last W snapshots and about 18 B a sealed snapshot. So a pointer
table of any depth comes back inline, its history going to pages rather than
into the record.

**Import pages.** The re-inlining writer has the pointer table's metadata
(its commit loaded it). A full update of a pointer table in a catalog that
pages (`LogCatalog`'s table operations, `stageUpdate` and `importBlocks`)
cuts the snapshots behind the sealing line at the table's last sequence
number into blocks on the table's grid, keeping inline its refs' targets and
any snapshot whose list the update sends inline, and puts each block's page
while staging, before it sends its record, as a compactor puts a page before
its root. An import page is a `SnapshotPage` whose snapshots keep the manifest
list files they have (a snapshot's list location is part of the snapshot; the
page has no pool or lists). The record is a full update, on the table's
version: the head, the inline snapshots, and for each block its entry
(`imported_blocks`, field 12 of `UpdateTableInline`: index, live ids, Merkle
root, digest, leaf count, version), from which the page's name follows. That
is about 18 B a snapshot and 50 B a block, 0.8 MB at 43,200 snapshots, within
one record. Replay installs the blocks as sealed and reads no page
(`ProtoCodec.UpdateTableInlineAction`).

- *The writer's word.* Replay cannot check an import page against the ids
  and Merkle root its record carries, just as it cannot check a pointer
  table's metadata file against the location a record names. It checks what
  the record shows (reason `import: ...`): blocks of the version the update
  makes, ascending, nonempty, apart from each other and from the head, no ref
  on one, and only on a full update, not a head-only one, of a pointer table.
  A compactor's page is a function of the replayed state; an import page is
  the writer's, named by its digest. A later record that brings one of its
  snapshots back is checked against the importer's Merkle root, so loads and
  bring-backs agree.
- *Garbage.* An import page is named, as a sealed page is, for the table
  version the record makes (one past the version it was staged on):
  `snap.<table>.<version>.<block>.<digest>`. The record applies only on the
  version it read, so once the table's version has reached the page's and
  the root does not name the page, nothing ever will ([Page GC](#page-gc)). A
  crashed import's pages wait for the table's next commit; no clock is
  read.
- *Policy.* An inline writer re-inlines a pointer table on its next commit to
  it (SPEC_TM.md); with import pages this holds at any depth. A table evicted
  comes back when it is written again. `LogCatalog.reinline(TableIdentifier)`
  re-inlines a table without a data commit, as a maintenance call: a full
  update of its current metadata, unchanged, retrying a conflict on a fresh
  read; it returns whether the table is inline, false when its head or its
  record does not fit or the catalog does not inline. A compaction never
  re-inlines: it writes no table records.
- *A table upgraded to v3.* Its first commit after the upgrade lists its kept
  manifests with row ids that the pool's entries lack, which evicts it
  (errata D22 (v3 upgrade evicts table)). Its next commit re-inlines it, with
  or without paging: a pointer table has no pool, so the lists start a new one
  with the upgraded entries, and the old snapshots keep their list files (in
  import pages, when paged;
  `TestSnapshotPaging.aTableUpgradedToV3ComesBackInline`).

## Sizes

A table's part of the root, measured 2026-11-07 at the defaults (B = 256,
W = 1,024):

- **E3** (catalog-bench): 10 tables of mix A (merge appends), as their
  catalog object's median size over a run's measured window, divided by
  10. Lists written whole is e3-d20 (fileio e505a0f), lists as changes with
  paging off is e3-sp4's ablation, and paged is e3-sp4 (fileio 4aca81c).
- **ReplayBench**: one table's checkpoint (REPLAY_BENCH_RESULTS.md, "Sealing
  and pages"). Lists written whole is the capture on the code before lists by
  ordinal; the other two are paging off and on.

The fast-append row is estimates past its first column, because the TM
capture of fast appends at 3,000 does not fit the dev box:

| Table | Lists whole | Lists as changes, unpaged | Paged, W = 1,024 | Its pages |
|---|---|---|---|---|
| ML, merge appends, 7,200 snapshots (E3) | 2.38 MB | 1.28 MB | 0.36 MB | 1.07 MB in 24 |
| ML, merge appends, 3,000 snapshots (ReplayBench) | 927 KB | 393 KB | 216 KB | |
| ML, fast appends, 3,000 snapshots | 12.8 MB | about 0.4 MB | about 0.3 MB | |
| TM only, 7,200 snapshots (E3) | 0.46 MB | the same | 0.23 MB | 0.32 MB in 24 |
| TM only, 3,000 snapshots (ReplayBench) | 176 KB | the same | 134 KB | |

The paged root still costs about 18 B a sealed snapshot (its id and log
entry), about 110 KB at 7,200, and a catalog of many such tables adds them
up ([Open questions](#open-questions)). A fast-append table's head list names
every manifest it has: paging cannot shrink that, and only a merge can.

**What it buys a commit.** E3 at 7,200 snapshots, from catalog-bench
e3-d20 and e3-sp4 (medians of 3 runs). Each cell is a merge append's
commit latency (p50 / p99) and the catalog bytes it read:

| Store, mode | e3-d20 | Paging off | Paged |
|---|---|---|---|
| S3 Standard, ML | 9,179 / 99,786 ms, 158 MiB | 2,811 / 48,911 ms, 74 MiB | 485 / 2,099 ms, 8.1 MiB |
| S3 Standard, TM | 824 / 9,328 ms, 13.5 MiB | 838 / 6,046 ms, 12.9 MiB | 475 / 1,301 ms, 5.1 MiB |
| S3 Express, ML | 904 / 5,447 ms, 56 MiB | 346 / 4,642 ms, 28 MiB | 109 / 723 ms, 7.2 MiB |
| S3 Express, TM | 358 / 1,425 ms, 9.6 MiB | 199 / 1,655 ms, 9.4 MiB | 117 / 403 ms, 4.6 MiB |

- **ML on S3 Standard.** Every commit there is a CAS of the whole object.
  With paging off, the driver saturated: its CPU, its GC (24% of the run)
  and its writer pool. It finished 174 of the schedule's 500 merge appends.
  Paged, it ran all 500 with GC at 2.3%, against e3-d20's 44.5%.
- **Pages read.** A paged merge append reads none. In e3-sp3 (fileio
  ebb621e), whose commits still made every snapshot of the table, it read
  about one (0.8-1.6 GETs), and its p50 was 547 ms on S3 Standard and 130 ms
  on S3 Express.
- **Pointer tables** are unchanged: 778 and 431 ms p50 against e3-d20's 807
  and 441.
- **TM and pointer on S3 Standard** flag the driver's writer pool in every
  arm. Their hourly expiry reads every snapshot's list file, 7,211 GETs, and
  takes 260 s; the table's merge appends queue behind it. ML's lists are
  inline, so its expiry takes 0.9 s.
- **Live heap at the end of a run** (after a full GC) at 7,200 ML
  snapshots:
  - S3 Standard: 1.47 GB paged, 2.04 GB with paging off (which ran a third
    of the commits), 6.85 GB for e3-d20.
  - S3 Express: 1.52, 2.36 and 5.17 GB.
  - Setup alone leaves 0.85 GB: the aged tables' files in the in-memory
    store.
  - At 1,000 snapshots, where no block seals, the run ends at 0.33-0.35
    GB, against e3-d20's 0.68-1.07.
  - The rest at 7,200, about 75 MB a client, is each of the run's 8
    clients' replica: the catalog object, each table's inline window, and
    Iceberg's snapshot log, which a table's metadata holds whole (7,200
    entries a table).
  - In e3-sp3, where every merge append made the table's whole history, the
    paged runs ended at 2.67 and 2.90 GB, with 1.8 and 1.5 times the CPU
    (2026-11-07; the S3 Express configuration, run locally from havoc's pack,
    ended at 2.91 GB, as on havoc). Its live heap grew 2.0 GB from the
    warmup's start: 589,000 `InlineSnapshot`s, 559,000 `BaseSnapshot`s and
    587,000 summary maps, 8 × 72,000, the 10 tables' 7,200 snapshots in each
    of the 8 clients; about 3.7 KB a snapshot, or 250 MB a client, most of it
    the summaries (a fresh map of strings per snapshot parsed from its JSON)
    and the manifest entries of the pages' lists. A commit's delta resolved
    its base's snapshot supplier (`computeDelta` compared the two versions'
    ids, and `manifestUpdates` looked through them for the new ones), which
    read every sealed block's page, and each client kept what it made. A
    commit's delta reads only the snapshots it adds (`SnapshotChange`,
    [Loads](#loads)); e3-sp4 measured the numbers above. A load that asks for
    history, an expiry or a transaction still reads every page, which the
    catalog keeps within its budget for decoded forms
    ([CLIENT_MEMORY.md](CLIENT_MEMORY.md)). One process per client, as in
    production, would hold one copy; the benchmark's driver hosts all 8
    (catalog-bench DESIGN.md, caveats 7 and 8).

## Where it is in the code

- **Replay**: `NativeDelta` (every delta on the fields, expiry, `full`),
  `SnapshotSealing` (the seals after each record, and the `sealed: ...`
  reasons), `ProtoCodec.UpdateTableInlineAction` (bring-backs and their
  proofs, imports), `Landing` (a record that brings snapshots back does not
  merge onto a changed table).
- **State**: `CatalogState` (a table's sealed blocks, `sealedBlockOf`),
  `SnapshotPages` (`SealedBlock`, `SealedBlockMap`, pages and their names,
  leaves and proofs, `Pending`, `MissingPage`), `ManifestLists` (lists as
  changes).
- **The runtime** (intentlog-core): `StateMachine.pages`, `droppedPages` and
  `garbagePages`, which `CatalogStateMachine` implements: `LogRuntime` puts a
  state's pages before a checkpoint, deletes the dropped ones once it lands,
  and sweeps (`LogRuntime.sweep`).
- **Loads**: `LogCatalog` (lazy loads, `LazySnapshots`, `allSnapshots`,
  `InlineSnapshots`, `PageCollectedException`), `InlineTableMetadata`
  (`createLazy`, `addedSnapshots`), `SnapshotChange`, `PagedSnapshots`.
- **Writers**: `LogCatalog`'s table operations (`stageUpdate`: bring-backs,
  `importBlocks`), `LogCatalog.reinline`, `LogCatalog.deleteOrphanPages`.
- **The fork**: a `TableMetadata.Builder` and `SnapshotProducer` that stay
  lazy through commits (#18073), `ShippableSnapshots`, and an
  `InlineSnapshot` that makes its list on first use.

## Testing

The cases that matter sit at the sealing line, as the committed set's sit at
its marks: records that touch a snapshot just inside the inline window, just
behind it, in a sealed block, pinned by a ref, brought back, or expired. A
table seals its first block when its last sequence number reaches B + W
(`SnapshotPages.sealedThrough`): 12 at B = 4, W = 8; 3 at B = 2, W = 1; 1,280
at the catalog's default (B = 256, W = 1,024).

**Unit tests.** `TestSnapshotPages` holds a page to its block (its snapshots
and their lists, the name that names it), each leaf to its proof under the
block's Merkle root, and blocks to the line they seal at.
`TestSnapshotPaging` runs mostly at B = 4, W = 8 (B = 2, W = 1 for stale
handles), on one object and on a shared log:

- the catalog's first record fixes its paging;
- a fresh catalog's load, lazy or not, reads every snapshot with its list,
  from the pages a compaction stored or, before one, from those its replay
  sealed;
- a commit makes no snapshot it does not add;
- a load that asks for no history reads no page, counted at the store (the
  catalog object's `.committed/` reads, or a shared log's page gets): its
  schema, refs, current snapshot and snapshot log, scans of main, of a branch
  and of a tag on snapshots that were sealed, a refresh, and merge and fast
  appends through it; one that asks for the history reads each page once;
- a rollback or a tag onto a sealed snapshot brings it back with its proof,
  and a proof for another place, or a forged leaf, proves nothing; a
  transaction stages on, and commits on, a sealed snapshot it brings back;
- an expiry that empties blocks drops their pages, which the compaction that
  writes the root without them deletes; a sweep deletes an orphan page of a
  version the root has reached and keeps one of a later version;
- `deleteOrphanPages` deletes the pages whose deletes a compaction failed;
- a stale handle reads collected pages as the table is now, and a page the
  table still names that the store lost is never taken for collected;
- a copy for a worker (`SerializableTable`) reads the history from the pages;
- re-inlining: a pointer table 40 snapshots deep comes back at B = 4, W = 8
  with 8 import blocks and 9 inline snapshots, and loads, time travel and a
  rollback into an imported block work; a table upgraded to v3 comes back
  after its eviction; an import whose record does not land is rejected and
  leaves pages a sweep deletes; replay checks what an import shows.

**The suites and the fuzzers.** `LocalCatalogMode` creates every catalog with
the paging `-Dfileio.catalog.test.snapshot.block` and `.window` (8 unless
set) give, and ce-fuzz passes `SNAPSHOT_BLOCK` and `SNAPSHOT_WINDOW` on to
them. Unset, a catalog takes the default, which seals nothing in the suites'
and fuzzers' schedules (the fault fuzzer's are at most 40 operations over
four tables). With paging set:

- `CheckpointRoundTrip.snapshotPagesProblem`, wherever the local suites and
  the fuzzers check their catalog files (`assertPagesExist`), checks each page
  the newest root names that replay still names: it exists, decodes as its
  name says, holds the block's live snapshots, and its leaves hash to the
  block's Merkle root. The checkpoint round trip compares a root's B and W
  and each table's sealed blocks (version, digest, Merkle root, leaves, live
  ids) with its replay's, and a checkpoint's bytes with the encoding of that
  replay (design.md I6, I11).
- `TestCatalogFaultProperties` loads every table whole through its checker
  and through a fresh reader, which reads sealed snapshots from the pages, and
  requires the same metadata and snapshots of both; its `REINLINE` operation
  and other commits that bring a pointer table back import pages; and it
  checks that a purge deleted every manifest and list the table had
  (`checkPurged`). It draws targets against the line: `ROLLBACK`
  (`rollbackTo` or `setCurrentSnapshot`) and `TAG_OLD` move main or a tag
  onto a snapshot the last check found sealed (one of the three oldest when
  none is), which brings it back with its proof, and `EXPIRE_OLD` expires a
  sealed snapshot, so a live id leaves its block or the block empties.
  `SWEEP` deletes orphaned pages as a fresh read holds the catalog or as a
  writer's own replica does, however stale; as a preempting command it runs
  at the first conditional write after the command it preempts put a page,
  before a compactor's root or a re-inlining's record lands. Its faults reach
  the page store (a put failed or landed with its reply lost, a failed delete
  or listing; on a shared log, a get that fails or finds no page, as if the
  store lost it, which must fail the operation and never read as an empty
  block) and the tables' plain writes (metadata files, manifests and lists: a
  commit's, a materialized drop's, an eviction's). Each run ends with a drain,
  on storage that no longer fails: a compaction must land, its root's pages
  put first however earlier puts of them failed; a sweep from a fresh read
  must leave every page the newest root names; and with every table dropped,
  a compaction and a sweep must leave no snapshot page in the store.
- `TestInlineDifferentialProperties` runs `TableScript`'s schedules (with
  rollbacks and refs on old snapshots) on a pointer catalog, which pages
  nothing, and on a paged inline one: each step must commit alike in both,
  and the tables read the same. Its second property is a reference: the
  schedule runs on two inline catalogs alike but for paging, one paged at a
  block and window it draws (1 and 0, 1 and 1, 2 and 1, 3 and 2) whatever
  the run sets, the other never paged, whose replay checks every delta
  against the builder. Each step must end alike in both, the tables must
  read the same (the paged one also as a worker reads it), and both must
  round-trip their checkpoints. About half its tries seal a block.
- `TestRebaseProperties` compares admission, record by record: in half its
  tries, each property but the reads oracle runs its subject unpaged beside
  a twin paged at a drawn block and window, which must end as its own
  reference does. R lands behind a window, which often seals what R built
  on. The twin may reject R's record where the subject admits it only with a
  reason that says `sealed`; its other rejections must be the subject's (one
  the subject's record met for its kind, no delta or a pointer table where
  it landed, stands for one of any reason: paging may keep a table inline
  that the subject moved to a metadata file), and it must admit nothing the
  subject rejects. Where the twin refused a commit of the window itself as
  `sealed`, its writer retried it where the subject landed it as sent, so R
  races another history in the twin (Iceberg's retry may merge manifests
  the landing kept, a drop a merged record reads): R's rejections there may
  exceed the subject's for any reason, but it must still admit nothing the
  subject rejects.

A round's faultA2 and faultB2 run at B = 2, W = 1, which reaches sealed
blocks and import pages: at B = 4, W = 8 the fault fuzzer's 40-operation
schedules reach no import (none in 200 tries), at B = 2, W = 1 about one try
in seven. The fault fuzzer reports the most sealed blocks of any table, the
refs and expiries it aimed behind the line, what its sweeps deleted and the
plain faults it injected, and at B = 2 fails a job of 100 tries or more
where fewer than 10% of its tries seal a block (19% and 13% of its two
properties' do). A paging round (`r0p`: `SNAPSHOT_BLOCK=2 SNAPSHOT_WINDOW=1`
for every job) runs the race, rebase and differential jobs there too
(fuzz/README.md).

**Calibration.** Three sets need sealed pages and run at `SNAPSHOT_BLOCK=2
SNAPSHOT_WINDOW=1` (fuzz/mutants/): `history.sh` (blocks lost or skipped by
an import or a checkpoint, a sealed expiry that takes its neighbour, a lost
page read as empty), `pagefaults.sh` (a page put that finds its page fails, a
failed put taken as put, a sweep without the version guard, a materialized
drop that ignores a failed write) and `drops.sh`'s `purgeafter` (a purge that
reads the dropped version's history only after the drop lands).

**TLA+.** Both models have the state's pages (spec/tla/README.md "The
state's pages"): puts before the root or checkpoint, sweeps from a writer's
view however stale, and `StatePagesExist`, which `statepages`,
`after-statepages` and the shared log's `log-statepages` hold and bug
switches break: `rootfirst` (a root written before its pages), `sweepstale`
(a sweep that deletes every page its view does not name, whatever the
version), and on the shared log `sweepnewest`. The models have no load, so a
missing page read as empty is checked in Java alone (`TestSnapshotPaging`,
above, and the fault fuzzer's lost pages: `history.sh`'s `missingempty`).
Neither model has import pages: their order (pages, then the record) is the
compactor's (pages, then the root), and their sweep is the same rule by
version.

**The runtime's handling, on every log.** The commit-protocol fuzzers run a
machine that pages its history and drops pages as the catalog seals and drops
snapshot blocks (`CommitProtocol.MACHINE`; LOG.md "Testing a provider"), on
the memory log, one object and the segmented log: puts before a checkpoint
under put faults, deletes after it lands, and sweeps from stale replicas, one
of them between a compactor's puts and its checkpoint's write. Calibration set
`statepages.sh` (fuzz/mutants/) holds the TLA+ switches `sweepstale` and
`rootfirst` (as `staterootfirst`) there, and mistakes of `putStatePages` and
the sweep.

**Measurements.** ReplayBench (one table's checkpoint, REPLAY_BENCH_RESULTS.md)
and catalog-bench's E3 at 7,200 snapshots ([Sizes](#sizes)).

## Alternatives considered

- **Seal by a record** (a PageOut per block, as the committed set does). It
  lets the policy change without a format change, but costs a write per
  block, refusals and orphans. A table's sequence numbers seal
  deterministically without a clock, so the record buys nothing here.
- **Rewrite blocks to drop expired snapshots** (an LSM's compaction). It
  saves bytes at rest. The root already drops their ids, and expiry empties
  old blocks whole. Worth it only if holes persist, which the fuzzers' branch
  retention will show.
- **A digest per snapshot in the root** instead of a Merkle root per block:
  16 B more per sealed snapshot in the root, against 8 hashes in the rare
  record that brings one back.
- **A filter alone instead of the sealed ids** (about 3 B an id; with proofs
  of absence it works, see [Open questions](#open-questions)). A false positive
  rejects a valid snapshot id, and `SnapshotProducer` keeps its id across
  retries, so the commit would fail every time it retried.
- **Lazy `InlineSnapshot`s only.** It cuts a load's cost, not the
  checkpoint's: [Loads](#loads) takes it, and the checkpoint still needs
  pages.
- **Inline snapshots cut by block in the root**, to reuse an unchanged
  block's bytes in a checkpoint. A read's cost was making snapshots, not
  reading their columns, and the checkpoint memo writes an unchanged table as
  the bytes it had, so the root keeps one columnar block ([Loads](#loads)).
- **Evict by size.** The table leaves inline storage whole and loses its
  single-write commits.
- **References in a tree.** Each block costs the root one reference (about
  50 B with its Merkle root, plus its live ids), so 7,200 snapshots need 28. A
  tree pays only for tables of millions of snapshots.

## Open questions

- **W and B**: their defaults, provisional, to sweep in experiments.
- **Commits that Iceberg makes whole.** The catalog's own commit path reads
  only the snapshots a commit adds ([Loads](#loads)). Iceberg's still makes
  every snapshot of a lazily loaded table in three cases, each of which reads
  every page of a deep paged table:
  - **A transaction.** `BaseTransaction.commitSimpleTransaction` notes the
    ids of the snapshots it started with, to clean up after a failure.
    `manageSnapshots()` commits through one.
  - **A transaction that moves main twice.** The builder rewrites the
    snapshot log without the intermediate snapshot and checks it against
    every snapshot.
  - **A staged snapshot.** Its producer looks for it, after the commit, in
    the version the operations adopted, and the supplier makes every
    snapshot of that version.

  Each is a fork change, upstreamable with the lazy loads it completes.
  None is on E3's path: its merge appends and compactions are single
  producers, and an expiry makes every snapshot anyway.
- **A worker's copy of a collected page.** A copy shipped to a worker reads
  its version's pages through the catalog's FileIO and has no catalog to
  ask, so a page collected since fails there, as a lost one does. That takes
  a job outliving its table's move past the version it shipped, and a
  compaction after.
- **The sealed ids and log entries.** A sealed snapshot still costs the root
  about 18 B: its id (8 B) and its snapshot-log entry (about 10 B). A table's
  depth is the snapshots it keeps, its commit rate times its retention;
  Iceberg's default retention is 5 days (`history.expire.max-snapshot-age-ms`),
  applied when expiry runs:

  | Writer | Commits | Snapshots kept over 5 days | Sealed residual |
  |---|---|---|---|
  | daily batch | 1 a day | 5 | none (inline) |
  | hourly batch | 24 a day | 120 | none (inline) |
  | Kafka Connect | every 300 s | 1,440 | about 7 KB |
  | Flink | every 60 s | 7,200 | about 110 KB |
  | Flink | every 10 s | 43,200 | about 760 KB |

  A table that never expires keeps growing. The residual adds up per catalog:
  1,000 tables written by Flink every minute carry about 110 MB. Cutting it
  takes two changes, both deferred until measurements call for them: log
  entries that name their snapshot by position in the ids (about 10 B to 3),
  and the ids replaced by a filter in the root (8 B to under 2), with a writer
  whose new id the filter flags attaching a proof that no sealed block holds
  it (each block's ids in a Merkle tree sorted by id). A lazy snapshot log
  would remove the entries entirely, but Iceberg validates the log whole at
  construction, so it is a fork change.

  Nesting is the general form: the root's per-block entries (the live ids,
  and the log entries) would move into pages of their own, the root keeping
  one reference per group of blocks, nested again as tables deepen, as
  [References in a tree](#alternatives-considered) does for the blocks'
  references. It meets the same two obstacles: replay checks a new id against
  every sealed id, so the ids leave the root only with the filter and its
  proofs, and Iceberg needs the whole log, so the log entries leave it only
  with the fork change. It is deferred with them, until a workload calls for
  it. A table that keeps tens of thousands of snapshots may be misconfigured:
  Iceberg itself rewrites a metadata file holding every kept snapshot
  (hundreds of bytes of JSON each) on every commit.
- **A table upgraded to v3** gives row ids to the manifests it keeps, which
  evicts an inline-ML table once (errata D22 (v3 upgrade evicts table)); its
  next commit brings it back ([Re-inlining](#re-inlining)). Whether to avoid
  the eviction (restating the pool's entries in one record) is open, for deep
  tables.
