# Catalog transactions through Iceberg's API

This document describes catalog transactions through Iceberg's API, as FileIOCatalog, JDBC and
REST implement them (REST: SNAPSHOT table updates only, as its protocol allows). Judging a scan
read by its filter, rather than by its ref and schema, is not built (deferred in errata D12 (txn
updates pin version)).

A catalog transaction groups changes to several tables and to the catalog itself, and commits
them all or none. FileIOCatalog does that natively: a `CatalogMutation` stages namespace and table
creates, drops, renames, property changes, table updates and reads on one read of the log, and its
intention record applies all of them where it lands, or none (`spec/TestMultiWriterProperties`
fuzzes that layer directly, with a serial re-execution and an effects oracle). No engine calls
`CatalogMutation`. Engines use Iceberg's API:
`SupportsCatalogTransactions.createTransaction(isolation)`, a client-side `BaseCatalogTransaction`
that stages changes, and one `commitTransaction` call at the end. Iceberg itself has no such API
(errata S2 (API Iceberg lacks)). This one grew from upstream's prototype (apache/iceberg#6948,
closed unmerged) and differs from it in two ways:

1. Its commit carries the transaction's catalog changes with its table updates. The prototype's
   carried only table updates and reads: `asCatalog().dropTable` and `renameTable` went straight
   to the catalog, each its own commit at once, outside the transaction; `newTransaction()` on a
   transaction's table committed directly; creates and namespace changes threw.
2. A scan, not a load, is a read. Under the prototype's SERIALIZABLE, every table the transaction
   loaded was a read of its `main` branch, so an append-only transaction conflicted with every
   change that moved `main` (catalog-bench's E5w runs, part of w4: with loads as reads, the read
   witness changed nothing on mix F).

## Where the API lives

`CatalogTransaction`, `SupportsCatalogTransactions`, `CatalogCommit`, `BaseCatalogTransaction`,
`CatalogNames` and the suite `CatalogTransactionTests` live on the fork's `core-perf`, the Iceberg
every catalog in catalog-bench runs. `JdbcCatalog` and `RESTCatalog` implement the SPI there, so
JDBC and FileIOCatalog run the same client staging and the same test suite, and catalog-bench's
adapters all go through `BaseCatalogTransaction`. `atomicio` sits on `core-perf`, and
`FileIOCatalog` implements the same SPI.

## Semantics

**SNAPSHOT.** Each table the transaction writes is judged by its updates, as the catalog judges a
table commit: FileIOCatalog by its conflict encoding from the version the transaction first read
(errata D12 (txn updates pin version)), JDBC by the whole version (the metadata location it read).
Each catalog change is judged by its own condition (below). Nothing the transaction only read is
checked.

**SERIALIZABLE.** As SNAPSHOT, and every read the transaction made must read the same at the point
the commit takes effect: then that point is a serial order for the whole transaction. A read-only
transaction is checked the same way at its commit, against a fresh read of the catalog, with
nothing written. (Committing read-only transactions unchecked, as the prototype did, would allow
read skew between tables loaded at different times.)

### What a read is

As in single-table SERIALIZABLE (Spark's `SparkWrite` and `SparkPositionDeltaWrite`: from the
scan's snapshot, under the scan's filter, no conflicting data or deletes), a read is what the
transaction scanned:

- A *scan read*: the rows of a branch or tag under a row filter, as of the snapshot the scan read
  (none, if the branch had none), read with the schema the scan resolved: a branch's scan with the
  table's current schema, a tag's with its snapshot's. `TableScan` and `BatchScan` planning record
  it: the ref (`useRef`, else `main`), the snapshot, the filter and its case sensitivity. A scan of
  a fixed snapshot (`useSnapshot`, `asOfTime`) records nothing: its rows cannot change. It is
  unchanged at the commit if no data or delete file matching the filter was added to the ref since
  its snapshot, no data file matching it was removed except by a rewrite that keeps the rows
  (Iceberg's `REPLACE`), the ref was not reset to a snapshot that does not descend from it, and the
  schema it resolves is the one the scan read with: a rename, a drop and re-add or a type promotion
  changes what a branch's scan reads without moving the branch (the fork's `TestTableRead`).
  `TableRead.unchangedIn`, the coarsest judgment the API gives, compares the ref's snapshot and
  that schema.
- An *incremental scan's read* (`newIncrementalAppendScan`, `newIncrementalChangelogScan`, and
  the deprecated `appendsAfter`) is a scan read of each ref its range resolves: the branch whose
  current snapshot it ends at (`useBranch`, else `main`) when it names no end, and a tag it starts
  or ends at, which it resolves as `useRef(tag)` does. A range between snapshots fixed by their
  ids (`toSnapshot(id)`, `appendsBetween`) records nothing, as a scan of a fixed snapshot. An
  expiry that leaves the refs alone does not change the read, though a re-run of the scan over a
  range whose snapshots it expired would fail (`CatalogTransactionTests`' `anIncrementalScan*`
  cases).
- A *whole-table read*, as a declared read: a metadata table the transaction loads of a table it
  holds (`asCatalog().loadTable(ns.t.files)`, recorded as it is handed out; it reads the
  origin's version, not the transaction's staged writes), and a partition statistics scan, even
  of a fixed snapshot, whose statistics another writer may set or remove. A metadata table an
  engine builds itself (`MetadataTableUtils.createMetadataTableInstance`, as Spark's actions do)
  is not seen: such an engine declares its read. A serializable transaction's tables do not allow
  distributed planning, so an engine plans through `newScan` or `newBatchScan`, which record their
  reads.
- A *declared read*: `CatalogTransaction.declareRead(table)`, the whole version of a table as the
  transaction first read it, for engines that decide on a table's schema, properties or snapshots
  without scanning. Unchanged if the table's version is.

A load is not a read. Neither is a listing (`listTables`, `listNamespaces`), a table's existence
(`tableExists`, which loads it) or a namespace's (`namespaceExists`, `loadNamespaceMetadata`): a
serializable transaction that acts on one is not protected against tables or namespaces appearing
or disappearing (a gap, as in single-table Iceberg, where listings are never validated).

A scan of a table the transaction has already written reads its own staged changes; its read is of
the branch as the transaction first read it, plus those changes, so it is recorded against the
first-read snapshot, not the staged one. A scan read of a table the transaction also appends to is
kept beside the append: the append stays blind (a `FastAppend` validates nothing), and the read is
judged on its own.

### No false negatives

A catalog may judge a read more coarsely than above, and reject more, but never admit a read whose
rows, or the schema it read them with, changed. FileIOCatalog judges a scan read twice. The read
its commit stages on (the newest the catalog holds: "One read" below) compares the table with the
version the transaction first read: the snapshot the ref names, and the schema the scan resolves
(`read: schema`). Its record then holds the read until it lands, judged by the conflict encoding
from the version the commit staged on: under `concern-vector` and every encoding built on it
(`blind-append`, `partition-vector`, `manifest-window`), by the stamps of the refs it read (a
commit to one, a reset, a removal) and the schema stamp (`concern: schema`); under
`lamport-minus-properties`, by any change but a property's; under `lamport`, and on a pointer table
under every encoding, by the version. That record of the refs read is the read witness
(`fileio.catalog.txn.read.witness`, on by default; off, every read pins the table's version:
[CONFIGURATION.md](CONFIGURATION.md)). No encoding judges a read by its filter (errata D12 (txn
updates pin version)), so a commit to any partition of a branch read fails it. The schema stamp
moves on any schema update, the removal of an old schema included, and on a tag's read too, whose
scan reads its snapshot's schema: false positives the stamp cannot tell apart. JDBC judges every
read by the table's whole version.

The client does not check reads before the commit. Such a check is not atomic with the commit, so
it catches nothing the catalog's check misses and only adds false rejections: 2,042 of the failed
attempts in catalog-bench's E5w runs, which had one.

### Catalog changes

`asCatalog()` stages them, and also implements `SupportsNamespaces` when the catalog does:

| Change | Condition where the commit takes effect |
|---|---|
| create namespace (with properties) | absent (missing parents are created with it) |
| drop namespace | present, holds no tables or namespaces but those the transaction drops or renames out of it |
| set or remove namespace properties | present |
| create table (`buildTable(...).create()`, `createTable`, `createTransaction()`) | absent; namespace present |
| drop table (purge or not) | present, and the same table (uuid) the transaction read, if it read it |
| rename table | source present (same uuid, if read), target absent or freed by the transaction (a table it drops or renames out of that name), target namespace present |
| `newTransaction()` of a transaction's table | stages into the catalog transaction |

FileIOCatalog checks a name a change binds (a table create, a rename's target, a namespace create)
by the catalog's `fileio.catalog.create.condition`, against the read its commit stages on. By
`name`, the default, it checks the table's condition as stated, and one more: no name in the
namespace was freed (a table dropped or renamed out of it, a child namespace dropped) between that
read and the point the commit takes effect. A rejection then stays one, so a late copy of the
record never applies once the name is free again (SPEC.md, "Action Verification Rules"); a
transaction whose read a sibling's drop overtook fails, as one that conflicts does. By
`namespace`, it checks that the namespace's version is the one that read held, which any change
of its children moves (a sibling created, dropped or renamed; not a property, which moves no
version): a stricter condition than the table states, under which creates in one namespace land
one at a time. A create or rename into a name the transaction frees, of a table or a view, binds by
the namespace's version under either setting: the record drops or renames out what held the name
before it takes it, but replay verifies each action on the state before the record, where the name
is still taken. So such a transaction fails if anything changed in that namespace since its read,
where a create by name of a free name would hold
(`TestCatalogRegressions$ARenameIntoANameItsTransactionFrees`,
`$TransactionsTakeNamesTheyFree`). A table's create of a name its transaction drops is refused as
it stages, for every catalog: `BaseCatalogTransaction` creates through the origin's table builder,
which still finds the table.

FileIOCatalog stages a namespace's property change in the catalog's form
(`fileio.catalog.property.merge`, SPEC.md "Property Changes"): versioned, the default, on the
version of the namespace's properties the read holds, which another writer's property change since
moves, not a change of the namespace's children (a table created there); by key, conditioned on
nothing but the namespace's existence, so that another writer's property change since, of another
key or of the same one (which the transaction's then follows, in log order), leaves it alone too,
and only the namespace's drop rejects it. A namespace's drop reads the version of its children
alone, so a record staged on an old read, judged by what it read where it lands, is rejected only
on what changed of what it read; and a drop or a property change, writes that read nothing,
rejected so are staged again on the read the rejection was judged on ("One read" below), which a
versioned property change then holds as it lands, unless another changes the properties first,
and one whose namespace is gone there finds it gone.

### Staging checks

`BaseCatalogTransaction` checks what it stages as it stages it, as early failures: a create's name
free and its namespace present, a rename's target free, a namespace absent before its create and
empty before its drop. It checks them against the catalog's names as of one read (the fork's
`CatalogNames`), taken the first time it checks a name and kept until it ends, with its own staged
changes applied; `namespaceExists` and the listings of `asCatalog()` and `asViewCatalog()` answer
from them too, the same each time. Where those names would refuse an operation, the transaction
asks the catalog again first, so it refuses only what the catalog would now, with the exception
the catalog's own call would throw; an operation they let through that another writer has since
made impossible (a name taken, a namespace dropped or filled) fails at the commit, by the
conditions above, as any race between a stage and the commit does. Loads (`loadTable`,
`tableExists`, `loadView`, `viewExists`, `loadNamespaceMetadata`) read the catalog as it is now,
but for FileIOCatalog's tables ("One read").

FileIOCatalog's names are one read of its log, `CatalogLog.read()` (a tail read after the newest
replica the catalog holds, as its listings read), whose state answers every check
(`CatalogStateNames`: each namespace's tables, views and children grouped once, in the catalog's
listing order; a namespace the state lacks lists nothing). So checking any number of names reads
the catalog once. A table the names found absent stages its create without Iceberg's table builder
looking it up (`createsAbsentTablesUnread`, which JDBC sets too): the transaction stages the
table's snapshots through operations that read nothing (and, in an inline-ML catalog, pass on that
the catalog's are a `ManifestListSink`, so the snapshots' lists stay inline: the fork's
`BaseMetastoreCatalog.AbsentTableOperations`), and the commit stages the create through operations
of its own, on the read it stages on. JDBC reads its names in two queries.

### One read

A FileIOCatalog transaction reads the catalog's log once, when it first needs the catalog (a load,
a name check or listing, or its commit), and takes everything it can from that read: its names,
and every table it loads (`LogCatalog.loadTableAsRead`, through the fork's
`BaseCatalogTransaction.loadFromOrigin`), each at the version that read has, which its updates are
staged on (errata D12 (txn updates pin version)) and its reads recorded against. Its tables are
then one state of the catalog, not each the state its own load found: with a read for each load, a
two-table transaction's tables could come from two states with another writer's commit between
them.

Two kinds of question go to the catalog as it is now, each a fresh read: a refusal, as for every
catalog ("Staging checks"; a name the read holds is confirmed by loading the table from the
catalog now, `BaseCatalogTransaction`'s check of a create's name or a rename's target); and a load
of a table the read lacks, since the transaction reports a table absent only where the catalog has
none now. A table another writer created since the read so loads in the transaction, from the
fresh read, as any other: the read decides every table it has, and asks about the rest
(`CatalogTransactionTests.aTableTheTransactionDroppedOrRenamedAwayKeepsItsNameFromACreate`: a
table created since the transaction read its names loads). A load of a table whose metadata file
is gone since the read (a purge) is a fresh one too. Views and namespace metadata load as the
catalog is now (a read each).

The commit stages on the newest read the catalog holds (`CatalogLog.newest`, through the fork's
`BaseCatalogTransaction.commitToOrigin`): the transaction's own, unless a question above, or
another operation of the same catalog, read since. That is at least as new as every read the
transaction took, so what they let it stage, the commit stages too (a create of a name another
writer freed since the transaction's read, which the catalog confirmed free), and the record is
judged where it lands, as any.

The newest read may also be older than the catalog, which may have freed a name it holds (a view
this catalog renamed there, which another writer dropped since). A change the commit refuses as it
stages there (a name taken, a table, view or namespace absent, a namespace not empty) is not the
commit's answer: it stages again on a fresh read, and refuses only if that refuses too, as the
transaction asks the catalog again before any refusal of its own
(`TestCatalogRegressions$ATransactionRenameIntoANameItsCatalogLastSawTaken`). So does a table
there whose metadata file is gone, which the commit loads to stage what it changes, a table it
only drops too: a pointer table another writer committed to since, past its
`write.metadata.previous-versions-max` with `write.metadata.delete-after-commit.enabled`, which
deleted the file the newest read names (`LogCatalog.ChangedSinceReadException`;
`$ATransactionStagedOnAReadWhoseMetadataFileIsGone`); and a table there a page of whose sealed
snapshots the staging reads is gone (a snapshot it brings back inline, the parent of one it adds:
a page another writer's commit since dropped, and a compaction or sweep deleted;
`$ATransactionStagedOnAReadWhosePageWasCollected`).

A staging is the commit's whole record: the transaction's writes that read nothing (drops,
renames, namespace drops and property changes, the names it binds) take effect at the commit and
bind to the versions of the read it stages on; its table updates, view changes and reads stay
bound to the transaction's read, which that read must still hold as it does
(`TableRead.unchangedIn`). So a record the log rejects as a conflict only on the conditions of
those writes (a drop's or rename's table version, a namespace's version or removals, its
properties' version or existence for a property change, a name's binding:
`CatalogIntention.failsOnBlindWritesAlone`, which asks each failing action), where a newer read
binds them to versions that hold, is staged again on the read it was rejected on, with no read of
its own, and sent under a new id: the same drop lands past an append its own catalog made, which
the newest read holds, and past another writer's, which it lacks. One whose rejection that read
explains by its names (a name taken, a table gone), which a staging there refuses as well, fails
as that: a namespace drop that another writer's create made impossible fails as
`NamespaceNotEmptyException`.

The transaction applies at most once: a rejected record never applies, since an action's verify,
once false, stays false over every later record (S2, checked as N1), copies of it landing late
included. Each staging again happens once: a commit staged on a fresh read already (after a
refusal), or rejected again, fails as a conflict, as does one that fails a table update's or a
read's condition, which no newer read changes (`CommitCounts.restaged` counts each staging again:
`restagedOnRefusal` after a refusal or a table whose metadata file or snapshot page is gone,
`restagedOnRejection` after a rejection). A non-purge drop of an inline table staged again writes
the version it was staged on to its metadata directory, and what the rejected record wrote ahead
(that version, its updates' metadata files) is deleted once the record staged again has been sent,
whatever its outcome: the rejected record never applies, and the one staged again wrote files of
its own; a purge staged again purges the version it was staged on, with its history. A commit with
no changes, only reads (a read-only serializable transaction), still checks them on a fresh read,
with nothing written: they must hold where it commits, not only where it read.

The trade: a transaction whose tables another writer changed since its read, where no read of this
catalog has seen it, sends its record and is rejected where it lands (its write, and the metadata
files of its updates that do not go inline, which the cleanup deletes), where a read of the
commit's own would find the change and write nothing. The outcome is the same
`CommitFailedException`; its reason is the encoding's or the condition's (`whole: ...`,
`concern: ...`) rather than the read check's (`read: ...`). Likewise for a table the transaction
loaded inline that another writer moved to a metadata file since: its update goes as a delta only
where the read it stages on holds the table inline (`LogCatalog.stageJudged`). Where that read
holds the pointer table, the update is checked by its requirements and pinned to the version read,
and fails before its record is sent; where it holds the table inline (before the move, or again
once another writer brought it back), the delta is sent, and rejected wherever it lands, since
every encoding stamps every concern on a record that takes a table out of inline storage or brings
it back. A record rejected only on its writes that read nothing costs a second append, staged on
the read it was rejected on. On a log that bounds its records, a delta whose table changed unseen
is not moved last among the evictions (SPEC_TM.md "Size Budget").

The requests (`TestSegmentedCommitRequests`, on the segmented log and on one object): a
transaction of two merge appends reads the log once, and its commit reads through its append only
where another record landed before it: two GETs at most, where a read for each load, the commit's
own read and the read through would take four. A copy of Polaris' default tree in one
transaction stages on one read, and its commit reads nothing more on one object
(`TestCommitReads.aTreeCopiedInOneTransactionStagesOnOneRead`).

### The record's id

The record's id is minted as the commit sends it, after the floor of the committed set in the read
it stages on, on the writer's clock (LOG.md "The commit loop"). That read may be long past, and
another writer's clock may lead the writer's: where it leads by more than the admission window,
that writer's compactions page the committed set past the id (or, by more than the retention, its
GC drops the ids below it), and replay rejects the record wherever it lands. The commit loop then
rejects it beyond the floor (or the horizon), with no copy of it applied and none that can, and
the catalog sends the record again as it is, under an id minted after the floor of the read that
found the old one passed (`CatalogLog.send`, up to the commit loop's attempts;
`CommitCounts.renewed` counts them). Nothing else retries a catalog transaction: this resend is
what commits it (`TestCatalogRegressions$ARecordWhoseIdTheFloorPassed`). A rejected transaction
fails whole, where Iceberg's table transaction would apply its updates again (errata D67
(catalog transactions never retried)).

### What the commit carries

The transaction sees its own changes: a dropped table no longer loads, a renamed one loads under its
new name only, a created one loads and takes updates, listings include them. Every table it loads is
the transaction's, its changes staged into the transaction, including one another writer creates
as the transaction looks for it (the fork's
`TestJdbcCatalogTransaction#aTableCreatedAsTheTransactionLoadsItIsLoadedInTheTransaction`). The
commit carries the transaction's net effect against the catalog as the transaction found it, which
is what `CatalogMutation` records: tables created (with their final metadata, under the names they
end with: a rename of a table the transaction created is no rename, so another writer may take the
names it passed through before the commit), tables updated (by their names at the start, with the
version first read), renamed (start name to final name) and dropped, and namespaces created,
changed and dropped. `CatalogMutation` itself refuses a drop of a name a rename it staged took,
and a second drop of a table: a record drops tables by their start names and renames after them,
so it cannot drop a renamed table without losing the conditions the rename binds its name by,
which it must meet where it lands (`TestCatalogRegressions$ADropOfANameARenameTook`); the API drops
a renamed table by its start name, with no rename.

A purge reads the dropped version's history before the commit and deletes the table's files after
it lands; a file it cannot read or delete then is left and logged, and the transaction still
reports its commit (`TestCatalogRegressions$ATransactionThatPurgesATable`). A writer that fails
after the commit leaves the files for a GC by listing. A drop that keeps an inline table's files
writes the table to its metadata directory before the commit (SPEC.md, "Commits"); if it cannot,
the transaction fails and deletes what it wrote, unless `fileio.catalog.drop.force`, which drops
the table anyway and leaves its files as a purge interrupted after its commit does.

Views stage as tables do ([VIEWS.md](VIEWS.md) "Views in catalog transactions"): a view's create,
replace, property change, rename and drop, each on the version the transaction read; a change of
an inline view's properties alone (and no rename) by a catalog that changes properties by key
lands on a later version too, its keys after any change of them since (SPEC.md "Property
Changes"). Replace transactions, `registerTable` and `registerView` stay unsupported in a catalog
transaction and throw.

## The SPI

```java
public interface SupportsCatalogTransactions {
  CatalogTransaction createTransaction(IsolationLevel isolationLevel);

  /** Applies every change in commit where every condition and read holds, or none. */
  void commitTransaction(CatalogCommit commit);
}
```

`CatalogCommit` (immutable): the isolation level; the reads (`TableRead`: the table, the metadata
first read, and either a scan read's ref, snapshot id, filter and case sensitivity or a declared
read); the table changes (`TableChange`: the name at the start, the metadata first read, the
`TableCommit` of its updates if any, the final name if renamed, dropped and purge); the created
tables (name and metadata); the namespace changes (`NamespaceChange`); and the view changes
(`ViewChange`) and created views. Failures: `CommitFailedException` for a condition or read that
no longer holds, `ValidationException` for an update's own validation,
`CommitStateUnknownException` when the outcome is unknown, `UnsupportedOperationException` for what
the catalog cannot do. On a log that cannot replace itself (the segmented log on Append Blobs),
FileIOCatalog sends a transaction's largest inline table updates to metadata files until its
record fits in one append (SPEC_TM.md "Size Budget"), and throws `RecordTooLargeException` for one
that does not fit with none left.

`BaseCatalogTransaction` takes a catalog's names from a `Supplier<CatalogNames>`
(`CatalogNames.of(origin)` by default, a namespace at a time), and has two protected hooks a
catalog that reads itself more cheaply from one read overrides: `loadFromOrigin` (a table the
transaction holds) and `commitToOrigin` (the commit). FileIOCatalog passes its names and
overrides both hooks ("One read"); JDBC passes its names.

| Catalog | SNAPSHOT | SERIALIZABLE | Catalog changes |
|---|---|---|---|
| FileIOCatalog | yes, table updates by the conflict encoding | yes, scan reads by the encoding | yes, in the one record |
| JDBC (`core-perf`) | yes, by whole version | yes, by whole version (`SELECT ... FOR UPDATE` of each read table in the database transaction) | yes, in the database transaction |
| REST (Polaris) | yes, by the requirements of each table commit | no: throws | no: throws (the REST spec's `CommitTransactionRequest` carries table changes only) |

## Tests

- `CatalogTransactionTests` (`core-perf`): each catalog change committed with table updates, all or
  none when one fails; the transaction's own view; drops with purge deleting files only after a
  commit; loads that are not reads; scan reads that conflict (rows the scan matched) and that do
  not (another partition, another branch, a property, a rewrite); incremental, metadata-table and
  partition statistics reads; read-only transactions checked at commit; view changes; a table
  loaded before the transaction wrote to it reads the writes. Run on
  JdbcCatalog (SQLite, on the V1 schema; `TestJdbcV0CatalogTransaction` on V0, which has no views;
  catalog-bench's `sut-jdbc` races transactions on Postgres), on every FileIOCatalog mode, and on
  RESTCatalog (SNAPSHOT only; the rest throw).
- No false negatives (fileio-catalog): the rebase oracle for reads
  (`TestRebaseProperties.anAdmittedReadSeesTheRowsItRead`). A serializable transaction scans a ref
  under a filter on the column partitioned tables partition by (by value, set, range, bucket or
  truncation), writes another table, the same one or nothing, and commits after a window of commits
  it did not see, before its commit's read, before its record, or both; if admitted, the rows of its
  ref under its filter where it took effect must be the rows at its snapshot, read with the same
  schema (`TableViews.rows`: rows a rewrite keeps, each with the delete files that delete from it,
  and the field ids, names and types of the schema the scan resolves). The oracle is the same
  whether the catalog judges a read by its ref or by its filter; false positives are reported per
  encoding and table storage. `fuzz/mutants/reads.sh` calibrates it: a read unchecked at the
  commit, unheld by the record, a witness blind to its ref's advances, to its resets, to the
  schema, or to everything, and a filter judged by the data files added alone.
- A catalog transaction's writes against its members committed table by table (fileio-catalog):
  `TestRebaseProperties.anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable`. A
  transaction of two to four table commands alternating over two tables commits after windows of
  commits to both; the reference stages each table's members on the same read as an Iceberg table
  transaction and commits them after the windows, retried by Iceberg. Admitted, both tables must
  be logically those the reference commits; rejected, both as the windows left them (errata D12).
  Members an Iceberg table transaction refuses (scans, snapshot management) and expiries are left
  out.
- The race fuzzer's catalog transactions draw scans and catalog changes, under its serial-run oracle;
  `TableScript`'s catalog transactions likewise. A third of the race fuzzer's transaction races aim
  the transaction's change at what the racer before its first write changes (a drop or rename of
  the table it changes, a namespace's other property, a name freed beside the one it takes): a
  commit rejected as a conflict where the racers changed nothing it read or updates must have been
  staged again on the read it was rejected on. The fault fuzzer splices stale commits into three
  schedules in ten (`staleCommit`): a refusal on the catalog's newest read (a name this catalog
  took there, which another writer freed since), with the table the transaction updates changed
  since or not, and a rejection on writes that read nothing alone. Its model holds an update of a
  table that was a pointer table when the transaction loaded it to the version it loaded, however
  the commit staged it; its progress rule takes no change of a table the transaction only drops
  or renames, nor of a namespace's counter, for a reason to reject an unraced commit; and a record
  staged again after a rejection must name, if a namespace's counter, one that moved between the
  read it was first staged on and the one it was rejected on.
- Reads while staging (`TestCommitReads.aTreeCopiedInOneTransactionStagesOnOneRead`): a copy of
  Polaris' default tree (15 namespaces, 40 tables, 24 views: catalog-bench's `create_tree`) in one
  transaction, counting the requests that reach the catalog's log; `TestCatalogStateNames`: the
  names answer as the catalog's own calls do on their read; `TestLocalCatalogTransaction`'s
  `aTableCreatedInATransactionStagesItsSnapshotsAsTheCatalogStoresThem`: a table a transaction
  creates and appends to, in every mode, has its manifest lists inline in an inline-ML catalog
  and in files in any other.
