# What a client catalog keeps in memory

A catalog keeps every inline table in its encoded form and holds its decoded forms within a
budget: a checkpoint leaves each table it encodes as bytes (rule 1), and the catalog evicts the
decoded forms of the tables it used least recently, weighed by size (rule 2).

## What a client holds

A client catalog's replica is the catalog's state: per table its row, and for an inline table its
metadata encoded (`InlineTable`'s bytes), its manifest lists and pool, and its sealed blocks. That
is the **canonical** form: everything else of a table is a pure function of it (design.md "Replay
State", invariant I11). On top of it a catalog makes, and keeps within its budget (rule 2):
- **fields** (`TableFields`): replay's decoded form, made by a record that touches the table, or by
  a load of a table that was bytes alone;
- **metadata** (`InlineTable.metadata`): a `TableMetadata` made whole from the fields or the bytes,
  for an eager load or another reader that needs the table whole, kept for the location it was
  made at;
- **loaded** (`InlineTable.loaded`): the `TableMetadata` a load made, with, once a client asks for
  history (an expiry, time travel, `snapshots`), every snapshot, sealed ones included;
- **made snapshots** (`LogCatalog.InlineSnapshots`): the `InlineSnapshot`s and the list copies loads
  made, kept so that the next load reuses them;
- **pages**: the sealed blocks' pages a history read read, decoded.

`RetainedSizes` (test scope) measures them. A writer makes 20 tables of 1,000 merge appends of 8
files each; a reader then loads and plans every table, reads each one's history, lets its handles
go, and evicts every table, the heap measured after collections (MB, all 20 tables; paging block
64, window 128, unless noted; lab run `summary-retained`, 2026-12-09):

| stage | MB | window 1,024 |
|---|---:|---:|
| the reader's first read (its replica) | +5.4 | +20.0 |
| every table loaded, handles kept | +3.5 | +9.0 |
| every table planned | +0.2 | +0.2 |
| every table's history read | +41.5 | +23.5 |
| handles let go | 0.0 | 0.0 |
| every table evicted | -44.4 | -29.5 |
| left: the replica (bytes, lists, pools, committed set) and what eviction keeps | 6.2 | 23.1 |

After a history read the derived forms hold 2.3 MB a table against 0.3 MB of canonical form (1.6
against 1.0 at the default window, where nothing is sealed). A client that loads and plans holds
0.2 to 0.5 MB a table more than its replica. Unbounded, a long-lived client (a Spark session, a
Flink job's committer, a maintenance service) would keep the derived forms of every table it ever
read until another writer's checkpoint replaced its state, and a client that compacts (each
writer does, `compact.after.commit`) would keep them longer still, since its state goes on from
its own checkpoint.

A table's handles hold what their loads made whatever the catalog keeps (a `Table` holds its
`TableMetadata`), as with any catalog. The budget is the catalog's own. A table's FileIO also
reads the few versions before its current one as files of their own lengths
(`InlineMetadataFileIO.EARLIER_VERSIONS`), each length made when first asked for of what the
version's encoding is made of (`InlineTable.encodedLength`: its bytes, its fields or a head-only
update to merge), and the version itself only while its state holds it: never the load a client
made of the version, which holds its own copy of the snapshot log and a supplier of every
snapshot over its own state's lists and pool.

A client's handles share one lineage of replicas. A commit stages on the catalog's newest read
(`CatalogLog.newest`) where that holds the version of the table its handle read, as a refresh would
find it, so its read through its write folds onto that replica, and every other table in the
replica it lands in is the newest read's. Staged on its own handle's last read, a commit would
fold the other handles' records onto a replica of its own, decoding each anew: a writer of 16
tables (u4's generator) would hold 16 copies of every snapshot and snapshot-log entry, one a
handle, and replay every record 16 times.

## Rule 1: a checkpoint leaves each table it encodes as bytes

A checkpoint's encode of a table replay changed makes a `TableMetadata` with every inline
snapshot, and `InlineTable.bytes()` keeps only the bytes: the metadata it encodes is made for the
encode alone (a load makes its own, at its location). Once the runtime has encoded a checkpoint to
store, whether or not it lands, the catalog leaves every inline table that has its bytes as those
alone (`StateMachine.checkpointed`, `InlineTable.leaveEncoded`): the next record or load that
touches a table decodes it again, lazily (`Chain.lazy`). A writer that compacts then holds after
its checkpoint what a reader of that checkpoint holds. The cost is one lazy decode per table that
a record or load touches again, which a reader pays after any checkpoint it reads.

Rule 1 rests on the checkpoint memo (`CheckpointMemo`, design.md "Checkpoint memo"): a
checkpoint writes an inline table unchanged since a decode or an earlier encode as the bytes it
had, matching the objects the encoding is a function of by identity. Its entry for a table is kept
on the table's row (`TblEntry.encoded`), which the table's next version replaces, so it lives as
long as some state holds the row and goes with it in the same collection.

The encodes the runtime's replay check compares are not checkpoints to store, and leave the tables
as they are. Without a checkpoint memo (`fileio.catalog.checkpoint.memoize` false, for ablation)
nothing is left encoded: a checkpoint's encode of a table with lists reads its fields for the
lists' order, which the memo spares the tables unchanged since the last, so each checkpoint would
decode every such table again.

## Rule 2: eviction within a budget

The catalog keeps the decoded forms of its tables, `InlineSnapshots`'s entries and the
`InlineTable` caches above, within `fileio.catalog.decoded.budget` bytes (estimated, below).

**Unit.** A table: its entry holds its made snapshots, the pages its history reads read (the
catalog keeps no page cache apart from its tables'), and the caches of the `InlineTable` it was
last used at. Evicting it drops all of those:
- its made snapshots and list copies (the next load makes those it needs);
- its pages (the next history read reads them again: a GET each);
- from the `InlineTable` of the catalog's newest state and of the version it was last used at, the
  loaded metadata always; the metadata where the table keeps another form; the fields where it
  keeps its bytes. A table changed since the catalog's last checkpoint is fields alone and keeps
  them: it is canonical there. Such tables are bounded by the records between checkpoints, and rule
  1 encodes them at the next one.

**Policy: segmented LRU.** A plain LRU is flushed by one pass over every table (maintenance
expiring each table, a reader listing the catalog), the pattern the clients most likely to hold
many tables run. The catalog keeps two segments, both in recency order:
- a table enters **probation** on its first use;
- a **use** is a new handle's first load of the table (`loadTable`, a catalog transaction's load); a
  second use while the table is held promotes it to **protected**, which takes at most 80% of the
  budget (its least recent table goes back to probation's most recent end);
- a handle's refreshes and commits, its history reads and the pages they read only **touch** the
  table: it moves to the most recent end of its segment and is weighed again;
- while the catalog holds more than its budget it evicts probation's least recent table, then
  protected's.

A pass over every table loads each once: those tables stay in probation and evict each other,
while a Spark session's tables, loaded once per query, are protected. A writer's handle refreshes
without a new use, so its table stays in probation unless something loads it again; evicting it
costs its next commit a remake of what that commit needs (the snapshots of its window that it reads:
lazily, on first use), not a read.

**Weights.** An estimate in bytes, weighed again at each use and touch (`InlineSnapshots`):
`TABLE_BYTES` (4,096) a table's head, `SNAPSHOT_BYTES` (1,856) a decoded snapshot (the most of:
the snapshots its last history read made, and those its loads made plus those in its pages) and
`LIST_ENTRY_BYTES` (8) a manifest list's entry (made lists and the pages' lists), and, on a
catalog that holds manifests' content (INLINE_MANIFESTS.md MD6), the bytes of the content its
pages hold, each manifest once. A snapshot after a history read is held about one and a half
times (its page's copy and its load's, which share its summary), so it weighs half again what the
loads' metadata alone measured. A snapshot's summary dominates its cost, so a table whose
summaries are larger than an append's weighs more than its estimate; `RetainedSizes` prints the
estimate beside each measurement. On the shape above, after every table's history read, with the
handles let go:

| | MB kept beyond the replica | estimate | tables held |
|---|---:|---:|---:|
| no bound | 45.2 | 45.1 | 20 |
| a budget of 32 MiB | 31.2 | 31.6 | 14 |
| every table evicted | 0.8 | 0 | 0 |

While a handle is held it keeps what its loads made, whatever the catalog evicts: 39.4 MB at
32 MiB with every handle held.

**Budget.** `fileio.catalog.decoded.budget`, bytes, per catalog: by default an eighth of the JVM's
maximum heap (provisional, as the other client knobs, errata D14 (knobs fixed, not per store)), 0
keeps nothing past each use (the test mode), a negative value no bound (for ablation)
([CONFIGURATION.md](CONFIGURATION.md)).

## Snapshot summaries

A snapshot's summary (an append's has 14 entries, most of them counts) is most of what a replica
holds of a snapshot. A replica keeps each as a `SummaryMap`: a read-only Map that reads as Iceberg's
`ImmutableMap` of the same entries in the same order (its iteration order, `equals`, `hashCode` and
`toString` are that map's, and Java serialization writes that map), whose keys are shared by every
summary with the same keys in the same order (`SummaryMap.Keys`), and whose integer values (as the
structural codec types one: text that `Long.toString` gives back) are longs, made into text when
read.
- **A snapshot decoded from a block** (a checkpoint's table, a sealed block's page) holds a row of
  its shape's columns: the values of the block's snapshots with the same keys in the same order
  (the structural codec's `SummaryBlock`; in a block whose snapshots all have the same keys, the
  arrays the decode read), which those snapshots share. A dictionary's value (the Iceberg version,
  an engine's name, the operation) is one string for every snapshot that has it.
- **A snapshot a record adds** holds a summary of its own (`SummaryMap.of`): the shared keys, a
  `long[]` of its integers and a `String[]` of its other values, whose strings it shares with the
  map it was made of (a value a snapshot takes from its parent's summary, the version among them,
  is its parent's string). One with no entry, or more than 64, is an `ImmutableMap`.

A summary encodes as the map it reads as, so a table decoded and encoded again is the same bytes
(I11).

Against a replica that keeps each summary as an `ImmutableMap` (compressed oops; lab runs
`summary-heap`, whose writer makes fast appends, and `summary-retained`, the shape above):

| | `ImmutableMap` | `SummaryMap` |
|---|---:|---:|
| a replica that replayed every record: 200 tables of 25 snapshots, B a snapshot | 2,681 | 1,649 |
| the same, 4 tables of 2,000 (most of it their lists and pools) | 5,161 | 4,568 |
| every table loaded and its history read, decoded from blocks and pages: 200 x 25 | 1,610 | 595 |
| the same, 4 x 2,000 | 3,430 | 2,264 |
| `RetainedSizes`' history read, MB | 65.2 | 41.5 |
| the same at the default window | 46.4 | 23.5 |

## Correctness

Every form evicted is made again from a canonical one by the code that made it the first time:
fields from bytes (the structural codec; I11's round-trip check at every encode), metadata from
fields, made snapshots from the lists and pool. An `InlineTable` always keeps one canonical form:
bytes, or fields (or a pending head-only update and the version under it) where it has no bytes,
or metadata where it was made of metadata alone (`ofMetadata`). The caches are volatile and each
reader takes one reference and uses it, so a form evicted while a reader uses it stays whole for
that reader, and one made while the catalog evicts is held until the next eviction. The catalog
decides what to evict under its own lock and drops it after releasing it, so no table's lock is
taken under the catalog's.

What is not exact is identity: a load after an eviction makes new `InlineSnapshot`s and list copies,
equal to the old. Iceberg compares manifests by path and snapshots by id.

## Testing

- `TestDecodedResidency`: the segmented LRU on its own (admission, promotion, demotion, the order of
  eviction, weights changing in place, a table over the whole budget).
- `TestClientMemory`: catalogs over the in-memory store. Rule 1 (after a checkpoint the state's
  inline tables are bytes alone; without a memo they stay decoded); the budget (after loads and
  history reads of many tables the catalog holds at most its budget, and a pass over every table
  leaves a table used twice resident); each table read back after eviction as before it
  (`TableViews.physical` and `logical`, its history, a commit on it); a table changed since the
  last checkpoint keeps its fields; a table's FileIO holds no load of its earlier versions; a
  client's handles fold their commits onto one replica; a dropped table is forgotten.
- The catalog module's surefire sets `fileio.catalog.test.decoded.budget=0`, so every suite and
  fuzz round evicts every table after each use, as `fileio.catalog.test.snapshot.block=4` pages
  every catalog; the tests of reuse (`TestInlineSnapshotReuse`) set no bound. The fault and race
  fuzzers' writers draw a budget (`WriterKnobs`: the run's, none, 16 KiB). The replay check that
  test JVMs run encodes every fold, which gives each table its bytes, so there eviction takes the
  bytes branch: the branches for a table without bytes are `TestClientMemory`'s unit test's.
- Calibration set `fuzz/mutants/eviction.sh`: eviction that drops a table's fields without its
  bytes, or its only metadata; a checkpoint that leaves a table without bytes without its fields;
  a catalog that never evicts, never promotes, or keeps an evicted table's made snapshots; a
  table's FileIO whose length of an earlier version holds that version.
- `TestSummaryMap` and `TestSummaryBlock`: a summary of either form reads, serializes and encodes
  as the `ImmutableMap` of its entries; calibration set `fuzz/mutants/summarymaps.sh` breaks the
  rows, the shared keys, the integer typing and the block's column forms.
- `RetainedSizes` with a budget: the heap after every table's history read stays within the
  replica and the budget.
