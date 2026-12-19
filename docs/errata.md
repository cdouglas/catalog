# Errata

Pending and deferred work in `FileIOCatalog` and the inline manifest-list
extension: shortcuts the implementation takes, functionality it defers, gaps
in its tests, and what is not yet measured. An entry leaves this file when its
work is done; the design docs describe what the work built. Within each group,
ordering is suggestive, not strict.

For invariants that must not regress, see [design.md](design.md). For the
wire format see [SPEC.md](SPEC.md), [ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md)
and [LOG.md](LOG.md). Bugs in Apache Iceberg itself are in
[ICEBERG_ISSUES.md](ICEBERG_ISSUES.md): upstream fixed C1 (1.11.0) and the
fork's `core-fixes` branch fixes C2-C46, so this project's tests work around
none of them. `TestIcebergCoreIssues` asserts each is absent (C37, C39 and C40,
in Iceberg's Flink module, in the Flink integration tests: `MaintenanceIT`,
`DynamicSinkIT`, `WritesIT`); on stock Iceberg 1.12.0 C2-C46 come back.

An entry's ID is not reused: a finished entry is deleted and its ID retired.
Retired: S3-S5, D1-D3, D5-D7, D9, D10, D11, D15, D17, D19, D20, D23, D24, D25, D26, D29, D30, D31,
D32, D34, D35, D36, D37, D47, D48, D52, D54, D55, D56, D65, T1, T2, T4, T5, T7, T8, T9, T10, U2, U3,
U6, U7, U8, U9
(`git log -p docs/errata.md` has each). Five IDs (S2, D9, D10, T4, T5) were
reused before this rule, so an older code comment or commit citing one may
mean an earlier entry.

## Current Shortcuts

### S1. Inline tables rely on fork changes to `TableMetadata.Builder` and `BaseSnapshot`

`TableMetadata.Builder.replaceSnapshots(Map<Long, Snapshot>)` swaps a
table's snapshots in place: `LogCatalog` uses it to give inline-ML
snapshots their sentinel before an encode (design.md I5) and their
manifest-list files when a table leaves inline storage. It is an
addition to `TableMetadata.Builder` in the iceberg fork, with a
`snapshotsReplaced` flag wiring it into `hasChanges()`. A load does not
use it: `wrapInlineManifests` builds the metadata with its
`InlineSnapshot`s directly (`InlineTableMetadata.create`, which calls
`TableMetadata`'s package-private constructor from this project's
`org.apache.iceberg` package, as `ManifestListFiles` does, with no fork
change). The fork makes three more changes to core for inline tables:

- `TableMetadata.Builder.setLastUpdatedMillis` lets replay pin the
  writer's last-updated-ms, which `buildFrom` resets and `setRef` and
  `build` otherwise take from the clock; a delta that only adds a
  snapshot needs it too (design.md I4).
- `BaseSnapshot.equals` accepts any `Snapshot`, not only a
  `BaseSnapshot`, so a `BaseSnapshot` and an `InlineSnapshot` of the
  same snapshot are equal both ways.
- `SerializableTable` ships a table whose metadata location is not a
  `metadata.json` with its metadata as JSON and its `InlineSnapshot`s'
  manifests, which a worker rebuilds with `replaceSnapshots`. Stock
  Iceberg loads a shipped table's metadata from its file, which an
  inline table does not have, so on it a Spark or Flink worker cannot
  read one (`TestSerializableInlineTable`).

Beside them, the fork's core holds the classes an inline list is made of
(`InlineSnapshot`, and the `ManifestListSink` a producer writes its list
through) and the footprints its producers attach to a snapshot
(`CommitFootprint`), which the conflict encodings read.

These work, but they are builder and equality changes in core that
would have to be upstreamed — or rewritten — before this catalog could
ride a stock Iceberg. For `replaceSnapshots`, the cleaner alternative is
a parser-level hook: detect the
`inline://<snapshotId>` sentinel during snapshot deserialization, look up
pool entries, and construct `InlineSnapshot` directly. **Trigger to
revisit:** any plan to drop the iceberg fork or upstream the changes.

### S2. Catalog transactions use an API Iceberg does not have

`FileIOCatalog` commits multi-table transactions through `SupportsCatalogTransactions`,
`CatalogTransaction` and `BaseCatalogTransaction`, a catalog-transaction API that Apache Iceberg
does not have, which `core-perf` (the Iceberg every catalog in catalog-bench runs) holds, so
`JdbcCatalog` and `RESTCatalog` implement it too (docs/CATALOG_TRANSACTIONS.md). It grew from
upstream's prototype (apache/iceberg#6948, closed unmerged) and differs from it:

- `commitTransaction(CatalogCommit)` takes the transaction's net effect on the catalog as it found
  it (namespace changes; table updates staged on the version first read, renames and drops; tables
  and views created and changed) and, under serializable isolation, what it read, so the catalog
  checks the reads in the commit that writes. The prototype took only table commits and a set of
  table names: drops and renames went straight to the catalog, each its own commit, a table's
  `newTransaction()` committed directly, and a change landing between the client's check of a read
  and the catalog's commit went unseen.
- A serializable transaction reads what it scanned (a ref's rows under the scan's filter, as of
  the snapshot it named) and what it declares (`declareRead`), not every table it loaded; a
  read-only transaction's commit checks its reads.
- `BaseCatalogTransaction` stages a table's updates on the version the transaction read, knows a
  table by the identifier it was loaded by, and stages partition statistics with the rest.

So this catalog is not a drop-in replacement in an existing Iceberg deployment: anything that
implements or calls `commitTransaction` must use this API. `RESTCatalog` commits snapshot-isolation
transactions of table updates only, each checked by its requirements, and refuses serializable
ones and catalog changes: the REST protocol carries neither reads nor them.

**Trigger to revisit:** any plan to drop the iceberg fork or upstream the API. The read set could
travel as requirement-only `TableCommit`s, which the REST protocol already carries, at the cost of
checking a read branch's snapshot (`AssertRefSnapshotId`) rather than its rows.

### S6. A commit on the in-memory shared log replays the log whole

`InMemorySharedLog` reads the records after a tail alone (`readAfter`), but does not declare
`Capabilities.positionalReads`: its read through a write after a tail is the SPI's default, a
view from a checkpoint. A client's read (a load, or the refresh before every Iceberg commit) folds
the records after its replica onto it by position, and the replica that fold makes keeps no view
(`LogRuntime.folded`). The commit staged on that replica then reads through its write from a
checkpoint, which no view the replica kept can be matched to (`LogRuntime.continued`), so it
replays the view whole: the checkpoint and every record after it, up to `max.append.count`
(1,000 by default). Measured 2026-12-03 on this runtime: 60 of 60 commits replayed whole, their
views 36 to 156 records on average as the log grew, while every client read folded; the log
generator (`LogTrace`), whose writers then shared the memory log directly, slowed from about 400
entries a minute to about 60 past 13,000 entries. The `MEMLOG*` modes compact every 3 records, so
the suites barely notice. None of the other logs does this: on one object a tail read's view
holds the replica's checkpoint, which a fold continues, and on the segmented and stream logs both
reads are positional. It costs time only: a fold and a whole replay of a view build the same
state, which surefire's `intentlog.replay.check` checks on every fold.

The log generator does not meet it: its writers reach the memory log through wrappers that
declare positional reads and read through a write by position (`LogTrace`'s `Turns` and `Own`),
so its commits fold too. The `MEMLOG*` modes and the fuzzers keep the shape, and the memory log is
the fuzzers' only provider of it: records alone after a tail, commits' views from a checkpoint.

**Trigger to revisit:** a provider of this shape, or a suite that needs the `MEMLOG*` modes'
commits to fold. Then give the memory log positional reads through a write (the records after
`since` through the receipt's record) behind a constructor option, declared on by the `MEMLOG*`
modes (and the generator, in place of its wrappers) and drawn by `TestMemoryCommitProtocol`, so
the fuzzer keeps the shape; and add a `SharedLogContract` case that flags a provider whose
`readAfter` returns records alone without declaring positional reads. A no-fold baseline for
measurement is better a runtime option on any log than this provider's mix of folded reads and
whole commits.

## Deferred Functionality

### D4. Rewriting table paths does not handle inline tables

Spark's `rewrite_table_path` (`RewriteTablePathSparkAction`) opens the
table's current metadata file by its location, and an inline table's,
`inline://<table>#<id>.<version>`, names none: Iceberg's codec check on
the name refuses it (`... is not a valid metadata file`) before the
action writes anything (docs/ENGINE_INTEGRATION.md E5,
`RewriteTablePathIT`). Past that, the path-rewrite utility writes a new
manifest list file for each snapshot, and an inline-ML snapshot has none
to rewrite: the fork's `RewriteTablePathUtil` fails fast with
`IllegalStateException` (`checkSnapshotIsNotInline`) on a
snapshot without a manifest list location, in both `replacePaths` and
`rewriteManifestList`. Rewriting the paths of an inline table is
unsupported: evict it to pointer mode first (a commit through a catalog
with `fileio.catalog.inline=false` does), which writes its metadata and
manifest lists to files.

### D40. Spark purges an inline table by writing it out, then deleting from the file

Spark's `DROP TABLE ... PURGE` on any catalog but REST notes the table's
metadata location, drops the table keeping its files, and then deletes
everything reachable from that location (`SparkCatalog.purgeTable`,
`deleteReachableFiles`). An inline table has no metadata file, so its drop
writes one (`drop.materialize`, with a list file for each inline-list
snapshot), which Spark reads and then deletes with the rest
(docs/ENGINE_INTEGRATION.md E4). The write exists only for Spark to delete
it. An option in the fork's `SparkCatalog` that purges through the catalog
(`dropTable(ident, true)`, as `rest-catalog-purge` does for REST) would
skip it, but the catalog's purge deletes the table's files from the
driver, where Spark spreads its deletes over the executors. Left for
later: the purge is correct as it is, at the cost of one metadata file and
the inline lists written and deleted.

### D41. No REST catalog server writes the catalog's log

An engine that reaches catalogs only through Iceberg's REST protocol
(PyIceberg, Trino's REST catalog, any client whose Iceberg is not Java's)
cannot use the catalog, since nothing serves it over REST
(docs/ENGINE_INTEGRATION.md leaves Trino and PyIceberg out for this
reason). A REST server whose backend is a `LogCatalog` would serve them:
each call that changes the catalog becomes one intention record appended
to the log, and the server's replica is its cache of the catalog's state,
brought up to date before it answers by a tail read (one request where the
store's reads record their version).

Most of it exists. Iceberg's `CatalogHandlers` (core) implement the REST
routes over any `Catalog`. A commit there refreshes the table, checks the
request's requirements against it, applies the updates, commits through
the backend's `TableOperations`, and on a lost race retries on a fresh
read. Iceberg's REST fixture server (`RESTCatalogServer`, in open-api's
test fixtures; the REST compatibility kit runs against it) builds its
backend from properties (`CATALOG_*` environment variables), so a
`FileIOCatalog` backend needs no code. The multi-table route
(`commitTransaction`) becomes one record of every table's updates. Several
server processes are several writers of one log: no leader, no database,
and their races are the log's, as any writers' are.

What a first server leaves open:

- **Conflicts.** REST admits a commit when its requirements hold on the
  table's current metadata and its updates still apply there: an added
  snapshot's sequence number above the table's last, and on v3 its first
  row id at or past the table's next (`CatalogHandlers` sends the client
  a conflict when either fails, and retries only a lost commit). A
  snapshot added since, on any ref, makes both stale. A record whose
  witness admits it only where nothing but properties changed since the
  server read the table never lands where REST would refuse it:
  properties appear in no requirement and in no update's validity. A
  property-only commit, which REST applies on any version, needs no
  witness. A witness more pessimistic than REST costs the server a retry,
  not the client a conflict: `CatalogHandlers` retries a lost commit on a
  fresh read and checks the requirements again. A finer witness maps each
  requirement onto the stamps the encodings keep (a ref's bucket for
  `assert-ref-snapshot-id`; the schema, specs and sort-order concerns for
  their requirements; the name binding for `assert-create`), with "no
  snapshot added since" for an update that adds one; it saves retries
  under contention. Whether a record can name such a set of stamps today
  or needs a witness that names concerns is to settle against
  catalog.proto. A REST client's snapshot carries no footprint, so the
  merges the encodings make for the fork's producers (an append onto a
  moved branch) are out of reach: the client assigns the snapshot's
  sequence number and writes its manifest list.
- **Manifest lists.** A load returns each snapshot's `manifest-list`
  location, never the list, and REST has no route that serves one. Iceberg
  1.12's client plans scans on the server when the load's config says
  `scan-planning-mode=server` (the server's word wins over the client's),
  and then reads no list for a scan; but every snapshot producer reads its
  parent's list to carry its manifests over, as do expiry and the
  metadata tables. So the server writes an inline-list snapshot's list as
  a file when a load first returns it (in REST's refs mode, the refs'
  snapshots), at a name its content fixes, by a conditional create that
  counts an existing file as written, as pages are put; racing servers
  write the same bytes. From then on it is an ordinary list file, deleted
  with its snapshot. The drop's write-out (`drop.materialize`) already
  writes such lists. A client's own commits write their own list files,
  which the server keeps as file lists or reads once to pool.
- **Metadata locations and purges.** A load returns the table's metadata
  in its body, so an inline table needs no metadata file to be served.
  Its `metadata-location` is `inline://`, which Iceberg's Java client
  never opens, but Spark does, to purge: unless the Spark catalog sets
  `rest-catalog-purge` (default false; the REST config response does not
  reach it), Spark drops the table and deletes what is reachable from
  the location it loaded. In the catalog's own process that works (E4):
  the table's FileIO reads a dropped version's location as the file the
  drop wrote, through the catalog's map of its recent drops. A REST
  client's FileIO has no such map. The server can instead return, as the
  metadata location, a name fixed by the version, and have the drop (or
  a load, for tools that read the location of a live table) write the
  version there; a writer that changes the table between a client's load
  and its drop leaves the client a name that is never written, and the
  table's files stay. With `rest-catalog-purge`, the server purges as
  the catalog does (D40).
- **The rest of a REST server.** Authentication, authorization,
  credential vending, metrics and events are not the catalog's; Polaris
  has them.

Besides the engines, it would give the benchmark an arm that separates
the protocol's cost from the store's: Iceberg's REST client over
`FileIOCatalog`, beside Polaris over its database (catalog-bench counts a
REST client's requests already, `CountingRESTClient`).

### D42. A checkpoint carries no summary of its rows

A checkpoint (catalog.proto `Checkpoint`) holds its id counters and its
rows, and nothing that says what the rows add up to. A reader that needs
such a number computes it. A checkpoint's decode sizes the builder's table
maps for the table rows it will read, so it first counts them by scanning
the rows' tags and lengths (`ProtoCodec.tableRows`). The scan costs under
1% of the decode: 0.26 ms of 55 ms at 100,000 pointer tables. The id
counters cannot stand in for the count, because a catalog's dropped tables
leave its next table id far above its rows.

The writer knows these numbers when it encodes the state. A summary of
them, a message of its own written ahead of the rows, would let the
reader size its maps without scanning. The reader would then check each
number against the rows it read, and fail the read on a mismatch, as it
already fails a row out of order or a counter not past its ids
(`CheckpointRows`). A count that disagrees with the rows means the writer
made a mistake, and the reader should say so. The cost is a few bytes a
checkpoint: two varints for the table counts, 4-8 bytes at 100,000
tables.

The work:
- **The summary.** A message in `Checkpoint` ahead of the rows, every field
  of which the reader checks against the rows. A field the rows cannot
  confirm would be a value the reader trusts unchecked, not a summary.
- **Computations that become checks.** Find where a reader, a writer or a
  test's checkpoint oracle (`CheckpointRoundTrip`) computes what the
  writer knew, and have the summary state it and the reader check it. The
  table rows' count is the first. The decode's other maps (namespaces,
  views, namespace properties) grow as they fill, for want of their counts.
- **The consequence.** A checkpoint whose summary disagrees fails every
  read, as a checkpoint with a malformed row does now. On one object no
  older checkpoint remains to fall back on, so a writer's miscount makes
  the catalog unreadable until it is repaired, where today a miscount
  costs nothing. That is the strict reading's trade (D33): a writer's
  mistake surfaces at once, named, rather than as states that part later.

**Trigger to revisit:** the next change to `Checkpoint`'s fields (bundle the
summary with it), or a reader that needs a count it would otherwise scan
for.

### D12. A transaction's other updates conflict on the table's whole version

A catalog transaction's update of an inline table that adds snapshots and
moves branches to them goes as a delta from the version the transaction first
read, unpinned, and the catalog's conflict encoding judges it where the record
lands, as it does a table commit's: it commits where a retry of the update
would commit the same. An append to an inline-ML table merges onto a branch
another writer moved; an inline-TM table's manifest list is a file built on
the branch's old head, so there it merges only past changes that leave the
branch alone (`TestLocalCatalogTransaction.aRacedAppendCommitsWhereARetryWould`).
Iceberg's REST server fails such a transaction on the raced table's
requirements.

Every other update of a table a transaction writes is pinned and applies only
on the version the transaction first read: a pointer table's, one that goes as
full metadata (one past the inline size), and a
schema, partition-spec or ref change, which Iceberg commits only on the
version it read. Applying those to a changed version, checked only by the
requirements Iceberg derives, as its REST server does, loses what the change
did: another writer's property change that a schema update's name
mapping rewrote, or a tag on a snapshot the transaction expired
(`TestCatalogRegressions$WrittenTableChangedSinceRead`). Under
serializable isolation the record names the branches the transaction scanned of
each table (a read witness, SPEC.md §"Commits"), which the encoding judges by
what changed of them and of the schema; a branch read with no snapshot, and a
declared read, hold the table's version (a read pin). A scan read is judged by
its ref and the schema it read with, not yet by its filter (below).

So there the catalog is stricter than Iceberg's REST semantics: a concurrent
property change, or a commit to another branch, fails a transaction whose
requirements still hold. The fork's `CatalogTransactionTests` names those
cases (`conflictsOnTableVersions`: a pointer table's; and
`conflictsOnTableVersionsForCommitOnceUpdates`: a branch the transaction
creates, in every mode). Its failure cases race real conflicts, which every
catalog rejects.

A transaction's table updates and reads are not retried, and a caller whose
transaction failed runs it again: a record rejected on one of their
conditions is a real conflict, but one rejected where a retry of its updates
would commit is not (D67 (catalog transactions never retried)). Only its
writes that read nothing (drops, renames, namespace changes, the names it
binds) are staged again, once, on the read the record was rejected on
(`LogCatalog.commitTransaction`; CATALOG_TRANSACTIONS.md "One read"). The
fork's `RESTCatalog` ignores the read set: its server checks only the
requirements.

The rebase oracle checks that a record admitted is what its members commit
(`TestRebaseProperties.anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable`):
R is a catalog transaction of two to four table commands alternating over two
tables, and windows commit to both before its record is written. The
reference stages each table's members on the same read as an Iceberg table
transaction and commits them after the windows, where Iceberg's retry applies
them again on the table as it is: staged on the read, a validated member
checks the windows' commits. A record admitted must leave both tables as
their references do; one rejected, both as the windows left them; a rejection
where the references commit (a pinned member, more than one snapshot on a
table that moved, a read) is a false positive, counted. Each table's part of
the record is built as a table commit's (`stageUpdate`), which the
table-transaction property checks (Bug 205 (transaction's undone writes
dropped)); this one checks the transaction's own: one record over two tables
that moved, the version each is staged on, and what it pins. It found Bug 206
(txn table blind to its own writes) in the fork's `BaseCatalogTransaction`.

Deferred:

- **Commit-once updates judged by what they change.** A ref change by the ref
  and the snapshot it names, a schema change by the schema, through the
  encodings' concern stamps (`TableChange`) rather than the whole version:
  what REST's requirements check, without the losses above (the properties
  concern catches the name mapping). The record would say an update is a
  transaction's, so a table commit's stays pinned as Iceberg commits it.
- **Scan reads judged by their filter.** A scan read is unchanged where nothing
  matching its filter was added to or removed from its ref; the encodings that
  judge validated writes by their filters (`partition-vector`,
  `manifest-window`) could judge it the same way, so an append to another
  partition would not fail it. The rebase oracle for reads judges that change
  as it judges the ref's: a serializable transaction's scan lands after commits
  it did not see, and if admitted must read the same rows under its filter,
  with the same schema, where it lands
  (`TestRebaseProperties.anAdmittedReadSeesTheRowsItRead`). Its
  statistics count, per encoding, the reads rejected whose rows had not
  changed: the false positives judging by filter would remove.
  `fuzz/mutants/reads.sh` calibrates it, `readfilter` among its mutants: a
  filter judged by the data files added alone, which misses delete files,
  removals and resets.
- **What the rebase oracle leaves out of catalog transactions.** Members an
  Iceberg table transaction refuses, which its reference could not run: those
  that scan the table (row deltas that read, position deletes, rewrites,
  deletes by name) and snapshot management. Expiries, whose merge removes what
  they chose on their base where Iceberg's retry chooses again. And catalog
  changes (creates, drops, renames, namespace and view changes): the race
  fuzzer checks them against a serial run of the same transaction, and the
  fault fuzzer's model applies the effects of a transaction's steps in order,
  all or nothing, with its check that each snapshot keeps the sequence numbers
  its parent gave its files.

**Trigger to revisit:** a workload whose transactions change refs, schemas or
partition specs while other commits race them. For scan reads judged by their
filter: catalog-bench's w4 on mix G (`configs/w4-*-mixg.json`, not yet run),
whose arm that scans the last closed partition (`read_slot` 1) meets no real
conflict: every read its serializable FileIOCatalog runs reject is a false
one, by an append to the current partition (which judging by filter would
commit) or by a compaction of the scanned one (which it would commit only if
it also judged a rewrite by the rows it keeps).

### D67. A catalog transaction is not retried where Iceberg retries its table updates

A catalog transaction whose commit fails fails whole: `BaseCatalogTransaction.commitTransaction`
marks it failed on any exception, and the caller runs it again from the start, loading, scanning
and staging anew (catalog-bench's drivers do: `Operations.catalogTransaction`). An Iceberg table
transaction retries its own commit instead: on a `CommitFailedException` it loads the table
again, applies its pending updates again on the version it finds
(`BaseTransaction.commitSimpleTransaction`), each snapshot producer validating the commits since
it began, and fails only on a `ValidationException`, on an update that commits only on the
version it read, or after `commit.retry.num-retries`. Iceberg's REST multi-table commit retries
nothing either: the client sends its updates and requirements once.

Under snapshot isolation a catalog transaction promises each table's updates what Iceberg's table
transaction promises them, so every rejection such a retry would turn into a commit is a failure
a table transaction would not have. The catalog-transaction rebase oracle counts them as false
positives (D12 (txn updates pin version)):

- **Several snapshots onto a table that moved.** A delta that adds more than one snapshot applies
  only on its base: a later snapshot's manifests name the earlier ones' sequence numbers and row
  ids, which the catalog cannot finalize on another version (`Landing.unmergeable`, SPEC_TM.md
  "Late-bound fields"; so too an expiry's removals). A transaction that writes a table twice, or
  commits a nested transaction and then writes again, fails on any commit to that table since its
  read, where a retry would build every snapshot again on the table as it is.
- **Encodings that do not merge the race.** `lamport` rejects every raced record, and
  `concern-vector` a commit past another on its own branch, where a table commit retries; an
  inline-TM table's data commit does not merge onto a branch that moved (its manifest list is a
  file written on the old head).

The retry would be Iceberg's, table by table. On a `CommitFailedException` from the commit (not a
`ValidationException`, nor `CommitStateUnknownException`), load each table the transaction wrote
again, apply its pending updates again on that version as `BaseTransaction` does, and commit the
catalog transaction again, its catalog changes staged as they are now (as they are already, once,
on the read a rejection was judged on: CATALOG_TRANSACTIONS.md "One read"), up to the tables'
retry limits. What runs again is each operation, not the caller's code: an operation the caller
built from what it scanned of the staged state is applied as built, and its own validation
decides, as in Iceberg's table transaction; snapshot isolation allows the write skew that leaves.
Updates Iceberg commits only on the version it read (schema, partition-spec and ref changes: D12's
pinned updates) fail the retry as they fail Iceberg's. It belongs in `BaseCatalogTransaction` on
core-perf, which holds each table's pending updates already (a `BaseTransaction` per table), so
JDBC's and REST's transactions retry too, and catalog-bench's baselines with them.

Under serializable isolation the same retry holds only where the transaction's reads still hold on
the version the retry stages on. The commit already compares each scan read there with the version
the transaction first read (CATALOG_TRANSACTIONS.md "No false negatives"), so a read that changed
fails the retry as it fails the first commit, and one that has not is judged from the new version
where the record lands.

The alternative merges a delta of several snapshots onto a moved table by moving its later
snapshots' late-bound fields where the record lands. Replay cannot rewrite manifest files, so that
works only where the manifests are the record's own content (D60 (inline content unmeasured),
D63 (what inline content keeps)), and covers only the first case above; a retry covers both, at
Iceberg's cost: new manifests and manifest lists at each attempt.

The rebase oracle would then check it: its reference is this retry already
(`TestRebaseProperties.anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable`), so under
snapshot isolation a rejection where the references commit, but for a pinned member, would fail
the property rather than count as a false positive.

**Trigger to revisit:** a workload whose catalog transactions write a table more than once, or race
other writers on the tables they write, where running the whole transaction again costs more than
applying its updates again; or a claim, in the paper or the docs, that a catalog transaction
retries as a table transaction does.

### D13. `partition-vector` retries a validated commit that `concern-vector` merges

`partition-vector` judges a validated record (an overwrite, a row delta,
a compaction) by its checks against the partition buckets, which stamp
the files every commit adds or removes on any branch. So a validated
commit on main after a commit to another branch in the same partition
conflicts there, and Iceberg retries it, although main did not move:
`concern-vector` and `blind-append`, which judge that record by the
branch it advances, merge it (design.md, "The same table, per conflict
encoding"; `TestConflictMatrix`). `manifest-window` reads the branch's
own history and merges it too. A validated record could be admitted if
either witness holds: both are stable, so their disjunction is.

**Trigger to revisit:** a workload of validated commits racing commits
to other branches (write-audit-publish) where `partition-vector` is the
chosen encoding.

### D59. Statistics files are whole files a record carries, never folded where it lands

A snapshot's summary counts that depend on where its record lands are deltas: replay derives the
six `total-*` counts and an inline list's `manifests-created` and `manifests-kept` from the parent
where the record lands and the snapshot's own counts ([SPEC_TM.md](SPEC_TM.md) §"Derived
counts"), as Iceberg's retry counts them again. Per-file metrics and manifests' partition
summaries describe one file or manifest and hold anywhere. So pruning and the summary totals
(engines' row-count and size estimates) are exact wherever an encoding admits a record.

Table statistics (Puffin files: NDV sketches, other blobs) and partition statistics files are
not. A record carries each as Iceberg's JSON of the whole file, naming one snapshot
(`SetStatistics`, `SetPartitionStatistics`; SPEC_TM.md §"Other Updates"); the catalog neither
computes nor folds them. Every encoding judges a record carrying one by the version its writer
read (`whole: statistics`: `ConcernVectorEncoding.reads` separates no witness for the
`statistics` concern), so:
- A commit of statistics alone (`Table.updateStatistics`, Spark's `compute_table_stats`) is a
  false positive after any commit since its read: Iceberg's retry sets the file on any version.
- An engine that writes statistics with its data commit, in one transaction, merging sketches of
  its new rows into its parent's file (Trino's collect-on-write, for one), is rejected on a
  changed table, and Iceberg's `BaseTransaction` retry then applies the same file, computed on the
  old parent, on the new one: that snapshot's statistics miss the rows committed in between. Any
  Iceberg catalog commits the same, one round trip sooner.
- A planner on a later snapshot than any file names uses an ancestor's file or none, as its
  engine chooses.

Statistics that commute would be deltas folded where a record lands, as the derived counts are:
- Partition statistics (record, file and delete counts per partition) are a function of a
  snapshot's manifests: a load could compute them for its snapshot, exact by construction with no
  wire change, reading no file for the manifests whose content the catalog holds
  (`fileio.catalog.inline.manifest.content`). Or a record could carry per-partition count deltas,
  which add and subtract exactly, at the cost of keeping per-partition counts in the table's state.
- NDV needs sketches no manifest holds. A record would carry a sketch of the rows it adds, which
  replay unions into its parent's where it lands. Theta sketches do not subtract, so after an
  overwrite or a delete the folded NDV is an upper bound until something computes it again. Where
  folded sketches live (the table's state, which checkpoints carry, or pages) and who writes them
  out as a Puffin file for engines are open.
- A file written with the snapshot cannot be corrected where its record lands: the delta has to
  be in the record, or in a delta file that maintenance folds.

Folding goes past what Iceberg's retry commits, which design.md I12 bounds an encoding to, so it
would be a documented divergence, and the rebase oracle's reference (`TestRebaseProperties`)
would have to compare statistics as folded, not as retried. `TestConflictMatrix` holds statistics
only as the commit that landed (W), not as the stale one (R).

**Trigger to revisit:** a planner whose plans depend on fresh NDV or partition statistics under
concurrent writers; an engine that writes statistics with its commits in a measured workload (its
false positives); or resuming the inline-manifest work (partition statistics from the pool).

### D14. `max.append.count` and compaction's draws are fixed numbers, not per store

`fileio.catalog.max.append.count` defaults to 1,000, provisional, chosen on one
store's latencies as the benchmarks inject them (S3 Express: endive's profile,
where a conditional append takes about 21 ms to land and 23 ms to lose, and
catalog-bench's measured `s3x-2026-11`; design.md §"Choosing append vs CAS").
The best value depends on the store and on the catalog. A reader that holds a
replica reads and folds only the records appended since (LOG.md "Replay"), and
a record is about 200 bytes, so the count bounds a cold reader's whole read and
how often every writer decodes a new checkpoint; a compaction's cost is the
checkpoint's size and its race with the others' appends. The wait after a lost
race follows the writes' latency as the writer observes it (LOG.md "The commit
loop"), so it needs no per-store setting.

A principled rule: **compact by cost.** Compact when the records after the
checkpoint cost a reader more than a compaction, amortized over the commits
until the next one, costs a writer: bytes or replay time of the tail against
the checkpoint's.

A writer compacts after its commit, at a point past the limits it draws,
backing off as its compactions lose (TAIL_READS.md "Compaction after the
commit"). The draws are not derived from the store either: a compaction lands
only if no append lands while it is encoded and sent, which a writer could
estimate from the rate its log grows and its last compaction's time, and skip
compactions that cannot land. A compaction that lost to appends is sent again
by that estimate (`CompactionPolicy.resend`), but the first one is not
skipped. Measured on S3 Express (campaigns `tr6k` and `tr6m`): 1,000 beat 100
at every point but one where one run an arm is noise. At w1's 1,000-table
knee, writers began 2,680 compactions in four runs and 2 landed; the store's
cap of 10,000 appends bounded the log.

A checkpoint holds the committed set's ids inside the admission window and
names pages for the rest (COMMITTED_PAGING.md): at 1,000 commits a second's
steady state, 3.4 MB of a 4.1 MB checkpoint at the median compaction (ingest
campaign `i11-paging`), while the ingest benchmark's captured catalog state is
under 1 MB. So a cost rule must count the set. The ingest benchmark
(`IngestBench`, campaign `i2-compaction`, lab page `ingest`) measures a
compaction's encode and decode as the catalog grows.

**Trigger to revisit:** a deployment on a store other than S3 Express, or
the contention benchmark's Azure and GCS profiles.

### D43. A segment's record limit and its install-ahead margin are not derived from the store

The segmented log's K defaults to 5,000 records on Append Blobs (`AppendBlobSegments.defaultLimit`,
provisional): Azure's reads of an Append Blob slow as it gains blocks while appends land on it,
and with segments of the blob's 50,000 blocks catalog-bench's w1 on Azure Standard (campaign
`w1segk`, AZURE_LOG.md "Measurements") had each commit's three reads grow from ~100 ms to ~480 ms
through a run; at 5,000 they stayed flat. One point was measured: a sweep of K (1,000 to 50,000,
at w1's rates) should derive it, from the read cost per block under appends against an Install's
cost a rotation.

The next segment is installed ahead by the writer whose append lands at the first index of a
margin before K (LOG_SEGMENTS.md "Writing"): a tenth of K, so that an Install lands before
writers reach the end at any rate the store takes (at 1%, campaign w1sk2's 1,000 commits a second
outran a 50 ms margin and created 15 blobs a rotation). A tenth is not derived either, but
installing early costs only an empty segment that exists sooner.

**Trigger to revisit:** the next Azure campaigns (w1-w4 on the segmented log), before the paper's
runs.

### D58. On Azure each Install uploads the segmented log's whole catalog object

A catalog on the segmented log (`fileio.catalog.log` `azure-append`) that loads its FileIO gives
the fork's `ADLSFileIO` `adls.atomic.blob-type` `block-blob` unless its properties name a type
(`FileIOCatalog.ioProperties`): its catalog object is a Block Blob that every change replaces whole
with one Put Blob conditioned on the version its writer read (`If-Match`, or `If-None-Match: *` to
create), on any account, with a hierarchical namespace or without (AZURE_LOG.md "The catalog
object's blob type").
That holds for an Install as for a checkpoint: where the store takes no append,
`AtomicFileLog.append` is a Put Blob of the tail's version's bytes and the Install's frame, the
object the append would have left (ATOMIC_FILE_LOG.md "Operations"). With `append-blob` (an
Append Blob that Installs append to and a staged rename replaces, on a hierarchical account only)
an Install is one Append Block of about 80 bytes. The one-object log keeps the FileIO's default,
`auto`: `block-blob` on a flat-namespace account, else `append-blob`.

**Cost.** Per operation on the catalog object, at westus list prices read 2026-12-10 (per 10,000:
write $0.055 flat, $0.072 hierarchical; Premium $0.0228 and $0.0296; read $0.0044 and $0.006,
Premium $0.00182 and $0.00237; a rename $0.0715 per 100, Premium $0.0296; the Data Lake pricing
page bills a read or write per 4 MiB it moves):

| Operation | Append Blob and rename (hierarchical) | Block Blob |
|---|---|---|
| checkpoint of S bytes | temp Put Blob, Append Block (S), rename: Standard $7.29e-4, Premium $3.02e-4 | one Put Blob (S): Standard $5.5e-6 flat ($7.2e-6 hierarchical), Premium $2.28e-6 ($2.96e-6) |
| Install, once per K records | one Append Block of about 80 bytes: $7.2e-6, Premium $2.96e-6 | one Put Blob of S + 80 bytes: $5.5e-6, Premium $2.28e-6 |
| lost race | the same requests, billed | the same request, billed |

A checkpoint costs about 130 times less as a Block Blob; an Install the same request count,
carrying the whole object, which is this entry's cost. The objects w1az5's and w3az5's compactions
wrote (catalog-bench's lab, `compaction_io`): w1's ten tables median 1.1 MB at 100 commits/s, 2.3
MB at 300, 3.3 MB at 701 (largest 7.7 MB; w1azx5 on Premium 4.2 MB at 981, largest 12.7 MB); w3's
40 tables 0.19-0.53 MB (largest 0.87 MB). At K = 5,000 and 701 commits/s an Install is due about
every 7 s: about 0.5 MB/s more upload for one writer. Over w1az5's request mix at 701/s on
Standard, per million commits: the catalog object's checkpoints (547: renames and their temps)
$0.40 hierarchical, $0.003 as Block Blobs flat; Batavia's whole bill (segment appends, GETs,
checkpoints, pages as CREATEs) about $10.2 hierarchical and $7.4 flat, the same requests at the
flat account's prices.

Latency (lab run `azure-flat-catalog-object-latency/20261210T174433Z-a6a8` in catalog-bench's
`results/spike`, from the laptop: a 20 ms round trip and a 4.8 MB/s uplink, which bounds sizes
from 256 KiB): an Install by Append Block p50 22-26 ms at any size, by Put Blob 28-46 ms at 16
KiB, 231-261 ms at 1 MiB, 864-940 ms at 4 MiB; a checkpoint at 16 KiB 199 ms by staged rename
and 43 ms by Put Blob on Standard (131 and 36 ms on Premium), at 1 MiB 378 and 254 ms (312 and
227). In the region an upload runs at the storage's ingress rate. An Install is installed ahead
of the segment's end (LOG_SEGMENTS.md "Writing"), so its latency delays an append only where the
segment fills first.

Appending to a Block Blob instead (Put Block, then Put Block List of the blocks and the new one,
`If-Match`) was probed and not taken: block ids must differ per writer (two writers staging one
id, the commit took the later staging's bytes), and Put Blob's content has no block id to name,
so each append would cost a Get Block List and two writes.

**Trigger to revisit:** Installs' uploads in the segmented log's latency or ingress at a knee
(catalog objects of several MB at K = 5,000): then a larger K on Azure, or a catalog object kept
small (the catalog's state in pages under a small root, as the committed set's old ids and old
snapshots already are: COMMITTED_PAGING.md, SNAPSHOT_PAGING.md).

### D44. A load reads the log even where the client holds a recent replica

Every load through the catalog's API (`loadTable`, `loadView`, the listings) reads the log: a tail
read from the newest replica the client holds, one GET on the segmented log and on one object.
Two reads are saved already: a catalog transaction reads the log once for every table it loads
and for its commit (CATALOG_TRANSACTIONS.md "One read"), and a commit's first attempt stages on
what the table's operations hold rather than refreshing: on a log whose appends are blind however
long ago they read it, on one object only within one read latency (TAIL_READS.md "A commit's
first attempt"; `fileio.catalog.commit.refresh`). With both, catalog-bench's fast append (a load,
then the append) reads the log once, for the load, and again only through an append that other
records beat. The load itself could be served from the client's newest replica, unread, while
that replica is younger than a bound: then a client that loads and commits in a loop would read
the log only through its appends. Not built.

Its hazards, which the two savings do not have:

- **Staleness across clients.** A load served from a replica shows only what this client read or
  committed; a commit another client made since is invisible until the bound passes. Iceberg's
  `loadTable` returns the table as the catalog has it now: a job that commits through one client
  and tells another, which then loads, expects the commit. Any bound above 0 breaks that, where
  staging a commit on an older version (the first attempt's saving) changes no answer a reader
  gets: the record is judged where it lands. A bound would have to be derived (errata D14's
  rule), and a read-after-message guarantee given up or kept by a flag.
- **Wider conflict windows.** A commit staged on a served table is staged on a state up to the
  bound older than a read's, so more of its records meet records they did not see: more
  rejections under `lamport`, and more merges, each judged, under the merging encodings. On one
  object each rejection is a lost conditional write of the whole object, whichever table it was
  for.

A conflict's retry does not adopt the replica its conflict was lost to. The commit loop reads the
log through the records its commit lost to before it reports the conflict
(`CommitRejectedException.state()`, `lostTo` in `CatalogLog.send`), but `CatalogLog` neither
records it as the catalog's newest replica nor gives it to the table's operations, so Iceberg's
retry refreshes from the replica before them and reads the same records again (one GET:
`TestSegmentedCommitRequests.aRetryAfterAConflictReadsTheLog`). Adopting it would make a retry's
refresh free; it is part of this entry because the retry's refresh is an explicit
`TableOperations.refresh`, which serves only what a read returns, and an adopted replica is one,
read microseconds before: a bound of 0 past the commit loop's own read.

**Trigger to revisit:** measurements where a load's read dominates an operation's latency (w1 on
the segmented log at its knee), or a workload whose clients load far more often than they commit.

### D45. The stream log fetches its own record through an append nothing preceded

A commit learns its outcome by reading through its append (P3). On the segmented log a read
through an append that landed right at the tail its writer read sends no request: the reply's block
count says nothing landed before it, and the view is that tail and the bytes the writer appended
(LOG_SEGMENTS.md "Reading"). The stream log's read through an append (`StreamLog.readThrough`)
fetches from that tail through the record's offset whatever the offset says, so where the produce
landed at the tail's own offset it fetches only the record it sent: one fetch a commit that the
segmented log does not send (`TestSegmentedCommitRequests`'s stream-log cases count it,
`readsThroughOwnAppend`). Its receipt holds only the offset. A receipt that also held the record's
bytes and the timestamp the broker stamped it with (`LogAppendTime`, in the produce response) would
let the read build the view unread where the offset is the tail's, as the segmented log does,
and fetch as now otherwise.

The Kafka arms (catalog-bench's `cloud-w2-fileio-kafka.json`, campaign `awsk`, 2026-12-07) ran with
the fetch: about one round trip to the partition's leader a commit (KAFKA_LOG.md "Reading": a read
through the store's own append, 1.58 ms at the median on one broker in Docker).

**Trigger to revisit:** a rerun of the Kafka arms, or a comparison of the Kafka log's commit
latency with the segmented log's.

### D46. A merged delete by name leaves a file of the same path a commit since appended

A delete that names a file (by path, or as a data or delete file) and finds it in its parent checks
nothing of that name (SPEC.md "Conflict Encodings"): a commit since that removed the file rewrote
the manifest the record removes, which a merge needs in its branch's head. If a commit since
appended a second file with the same path, Iceberg's retry, deleting by path, removes both
entries, where the merged record removes only its parent's. Iceberg does not forbid two live
entries of one path, though its writers do not make them (a data file's name holds a UUID).
A check would be `NO_DATA_ADDED` in the deleted files' partitions, which would fail the record
against every append there.

**Trigger to revisit:** a writer that reuses data file paths, or an engine that depends on a
delete by path removing every entry of the path.

### D51. Every replica builds a sealed block's page, though only a compactor writes it

Replay seals a table's old snapshot blocks as its last sequence number passes the window
(SNAPSHOT_PAGING.md "Blocks"), and every replica builds each sealed block whole as it folds the
record that seals it: `SnapshotPages.seal` gzips the block's snapshots, writes the manifest entries
its lists name and the lists into the page (each manifest looked up and encoded once a block, and a
fast append's list indexed from its parent's), takes the page's digest (its name), and builds the
block's Merkle root from a leaf per snapshot, each leaf hashing its snapshot and every manifest
entry of its list. A replica needs the page's bytes only where its compactor puts the page, and the
name and root where it writes a checkpoint (which holds both for every live block) or checks a
bring-back's proof. Until its compactor stores a page, the replica keeps the page's bytes
(`SnapshotPages.Pending`): a client that folds its log (the segmented and Kafka logs) holds every
page it sealed since it last compacted.

Measured (2026-12-09). In catalog-bench's driver profile of w1 (havoc: 128 clients in one JVM at
1,000 commits/s offered, the Kafka log, paging at its defaults), with a seal that encoded each
manifest entry once a list and looked each manifest up per list, sealing was 28% of the driver's
CPU (the leaves about 11%); with paging off a record's fold took 127-149 us rather than 364-436,
and goodput rose 60-75%. Paging stays on. On a capture of a w1-like log (40,028 records, 10
tables, 36 blocks sealed, lists of up to 1,300 manifests), a replica's fold took 1,665 us of CPU a
record with that seal (sealing 79% of it) and 131 us with the seal as it is (sealing about a
quarter; allocation 1,638 KB a record to 115; best of six passes each, on a loaded dev box; the
pages and checkpoints the same bytes), with the merge check's and apply's own costs cut alike.

What is left is the leaves' hashing: each leaf hashes every entry of its snapshot's list, so a block
of fast appends hashes its table's manifest entries about once a snapshot, 256 times (the leaf is
the format's: `SnapshotPages.leaf`). Building lazily does not avoid it. Every client writes a
checkpoint now and then (compaction after its commit), and a checkpoint needs each live block's
root and name, so a client would build the roots of the blocks it sealed at its next compaction:
the same hashing, from the page or from inputs it kept. Laziness saves only the blocks a client
seals after its last compaction and those an expiry drops before it, and costs memory: a block's
inputs (its snapshots decoded and its lists, about 20 times the page's bytes) or a decode of the
page. A leaf that hashed each entry once a block (the list as indices into the page's pool, each
entry hashed once) would cut the hashing to the block's distinct entries; that changes the format.

The hazards of a lazy build: a block holds its snapshots decoded until built, rather than as
gzipped bytes (the decoded budget, CLIENT_MEMORY.md, would need to count or drop them); the built
page must be the bytes the sealing record would have built, whatever the table did since, so the
inputs must be captured at that record, not read from the table later; and the replay check
(`fileio.catalog.replay.check`), `CheckpointRoundTrip`'s page checks and calibration set `paging`
must cover a block built late as one built at once.

On long lists it dominates. catalog-bench's long-history w1 (driver memory pass, havoc,
2026-12-09, config `mem-w1-deep`: 64 clients, 10 tables aged 300 s of fast appends, about 8,000
manifests in a list), on fileio edf2552f (the earlier seal), spent 81% of the driver's CPU
sealing (the leaves 56%, `ProtoCodec.encodeManifestFileEntry` 55%: each entry encoded once a list,
now once a block), a record's fold 12-34 ms, and committed in bursts with 20-40 s stalls (9.8 appends/s and 7.9
catalog transactions/s over the window; about 250 operations a second offered).

**Trigger to revisit:** w1 above 1,000 commits/s, or a replay-cost measurement (catalog-bench's
u1) where sealing shows.

### D53. A list-file snapshot stamps every partition, which only refuses records on other branches

Under `blind-append` and `partition-vector`, a snapshot whose manifest list is a file (a writer
that does not inline lists) sends no manifests in its delta, so it stamps every partition bucket
(`BlindAppendEncoding.stamp`; SPEC.md "Conflict Encodings"): a record that reads partitions, a
validated one or a blind append on a v3 table, fails if such a snapshot landed since its base. The
stamp keeps a merge from passing a snapshot whose changes the encoding cannot see; so does the
merge's walk of its branch's history back to the record's parent, which refuses any snapshot there
without an inline list (`Landing.inlineSinceBase`), and so refuses every such record on its own
branch whatever the stamps say. Partition stamps are the table's, not a branch's, so what the stamp
still refuses that the walk does not is a record whose branch never held the list-file snapshot:
one a list-file writer's commit to another branch, or to a branch since reset, fails, though
Iceberg's retry commits it as it is. Those are false conflicts.

Removing the stamp (calibration set `merges` keeps it apart as the equivalent mutant
`listfilestamponly`, and `listfilestamp` drops it and the walk together) would leave the walk as the
only guard, and change which records conflict; stamping only the branch the snapshot lands on would
keep a check per branch, at the cost of a stamp the layout does not keep (stamps are per partition
bucket, and per ref bucket only for refs).

**Trigger to revisit:** a workload that mixes writers that inline lists with writers that do not,
on several branches, where `partition-vector`'s rejections show `partition:` reasons after a
list-file commit to another branch.

### D16. The committed set's retention and admission window are not derived from the store

The committed set holds every id replay applied within the retention
(`fileio.catalog.committed.retention.ms`, 30 minutes): the ids inside the
admission window A (`fileio.catalog.committed.admission.ms`, 5 minutes) in the
checkpoint, and the older ones in pages while the inline set exceeds the page
threshold T (1 MiB; COMMITTED_PAGING.md). All three are provisional. What the
set must cover is how late a copy of a record can land, which a store may bound
(SigV4 and Azure Shared Key reject a request signed about 15 minutes earlier;
to be checked per store), and how long a writer may ask whether its commit
landed, which a writer's second oracle answers past the horizon (LOG.md "The
committed set and GC"). A commit
whose id the floor passes before it applies is rejected (`BEYOND_FLOOR`) and its
record sent again under a new id (LOG.md "The commit loop"), so a commit slower
than A costs a resend: A should outlast a commit's retries, which the runtime
could derive from the commit durations it observes (D14). Only A sizes the checkpoint, so the retention
could grow cheaply.

**Trigger to revisit:** a store whose late landings the retention does not
cover, or commits whose retries approach A. COMMITTED_PAGING.md "Open
questions" has the rest, and D21 the stamps the set leaves unbounded.

### D18. An inline-ML table's root grows with its unmerged manifests and its history

Snapshot paging ([SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md)) keeps an inline-ML
table's recent snapshots in the catalog's root and seals the older ones, with
their lists, into pages that replay never reads, and stores each list as a
change of its parent's. At 7,200 snapshots of merge appends (catalog-bench's
u5, then E3) a table's root holds 0.36 MB, and 1.07 MB lies in 24 pages
(SNAPSHOT_PAGING.md "Sizes"). What still grows:

- A fast-append table's head list names every manifest it has, which only a
  merge shrinks, and fast appends never merge.
- The root keeps about 18 B a sealed snapshot, so it grows with the history
  expiry leaves.
- Eviction is by the size of an update (`fileio.catalog.inline.max.update.size`)
  or of its record (the log's bound, SPEC_TM.md "Size Budget"), so a table
  whose deltas fit stays inline however large it grows. A writer's policy
  that evicts a table untouched for a while, or past a size, to pointer mode
  is not built (SNAPSHOT_PAGING.md "Whole tables"): an idle table of 3,000
  snapshots costs the root 134 KB with inline table metadata and 216 KB with
  inline lists too, one of 7,200 an estimated 190-270 KB, so 100 such tables
  add 13-27 MB to every read of the catalog; evicting one costs, once, a
  metadata file of its whole history and a list file per inline-ML snapshot,
  and its next write brings it back. Iceberg's default expiry (5 days, at
  least one snapshot kept) shrinks an idle table within 5 days where
  maintenance runs.

**Trigger to revisit:** an inline-ML workload of mostly fast appends,
tables whose history expiry does not bound, or a workload with many idle
deep tables.

### D21. A commit id's timestamp has no upper bound

A commit's id is a UUIDv7 stamped by its writer's clock, at least one past the
horizon the writer read (LOG.md "The committed set and GC"). Replay admits a record above the
horizon however far ahead its stamp is, and a GC record's watermark is its
writer's clock less the retention. Exactly-once holds whatever the clocks say;
a clock far ahead costs retention and liveness:

- A record stamped ahead stays in the committed set until the clocks reach
  its stamp plus the retention.
- A compactor whose clock is ahead by more than the retention drops the ids of
  commits in flight: they are rejected, or unknown if a write may have landed.
- Once such a compactor drops a stamp that is itself ahead (its own earlier
  commit's), the horizon moves ahead of every clock. Every writer then mints
  after it, and no other compactor's watermark reaches their ids, so the set
  grows until the clocks catch up. The horizon cannot come back down, since a
  lower one would admit copies.

LOG.md ("Clock skew") makes synced clocks a deployment requirement. No test
runs a writer ahead by more than the retention
(`TestCatalogRegressions.CommittedSetHorizon` runs one behind).
Paging keeps the exposure (COMMITTED_PAGING.md): its floor follows the oldest
block, not a clock, but a compactor's ceiling (now less the admission window)
does, so one far ahead can seal every block but the newest.

Fixes, not built:

- **Bound a writer's clock by the store's.** Every store answers with its time
  (a response's `Date`, an object's `Last-Modified`). A writer whose clock is
  ahead of it by more than a bound refuses to commit or compact. This catches
  skew, the usual cause, but not a writer that stamps ahead on purpose or by a
  bug.
- **A bound replay enforces.** Rejecting a record stamped too far ahead needs a
  time replay can trust and the writer does not choose: a shared log's append
  time, recorded with the record. One object records none.
- **GC by log time.** Cap a watermark also at the newest stamp in the
  compactor's base less the retention, so a compactor whose clock alone is
  ahead drops nothing younger than the retention. It does not help once
  stamps ahead are in the base.

**Trigger to revisit:** writers whose clocks one operator does not control.

### D22. A format upgrade to v3 evicts an inline-ML table

A v3 table gives every data row an id (row lineage). The first commit after
an upgrade gives each data manifest it keeps, and that had none, a first row
id (`SnapshotProducer`), so the new snapshot lists that manifest's path with
an entry that differs from the one the table's pool holds. A pooled path's
entry never changes (SPEC_ML.md "Delta Updates"), so the
writer evicts the table instead (`LogCatalog.restatesAManifest`): it writes
a metadata file and a list file per snapshot. An inline-TM table is not
affected: its lists are files.

The eviction is not for good. The table's next commit through an inline
writer re-inlines it (SPEC_TM.md, "Pointer → Inline"): a pointer table has no
pool, so its new lists start one with the upgraded entries, and the old
snapshots keep the list files the eviction wrote; with snapshot paging, a
table of any depth comes back, its history in import pages
(SNAPSHOT_PAGING.md "Re-inlining"). `TestSnapshotPaging.aTableUpgradedToV3ComesBackInline`
checks both. What the upgrade costs is the one eviction: a list file for
every inline-ML snapshot (read from its pages, if sealed) and a metadata
file.

Keeping the table inline would mean restating the pool's entries for the
kept manifests in one record, and either rewriting the old snapshots' lists
or letting an entry differ between a snapshot and its successors.
A paged table is evicted the same way.

**Trigger to revisit:** v3 upgrades of deep inline-ML tables in a workload
the paper measures, where the eviction's writes matter.

### D27. A view names its tables only in its SQL

A view's SQL names the tables it reads, and the engine resolves the names at
query time against the version's default catalog and namespace
([VIEWS.md](VIEWS.md), "Identity"). The catalog records no dependency, so a
drop or a rename of a table a view reads breaks the view at its next query, as
in every Iceberg catalog.

Dependency records would make a view's tables part of the catalog's state. A
view version would bind each table it reads in one of two ways, and could mix
them:
- **By id.** The version records each table's id. Its SQL refers to the table
  through that binding, not by text, and a load serves SQL that names the
  table's current identifier. So a rename keeps the view valid. That needs SQL
  the catalog can rewrite without parsing a dialect: references stored as
  bindings, substituted at load.
- **By name.** The version records the identifiers. A drop or a rename out of
  one is refused unless the same record binds the name again: a transaction
  that creates a table, or renames another, into its place. So the view stays
  valid across a swap.

Either way, a table a live view depends on cannot be dropped, as a namespace
with children cannot. The check must be stable (S2) as `DropNamespace`'s is:
- a view that depends on a table bumps the table's version, so a drop staged on
  a read without dependents fails if one has landed since;
- versions only grow, so a late copy of that drop fails too.

What blocks it is the input, not the format. Iceberg's `ViewBuilder` carries a
schema, SQL per dialect, defaults and properties, and no engine passes the
tables its query resolved. Bindings would need engines' cooperation, a
FileIOCatalog-specific property, or a catalog that parses each dialect. A
reference into another catalog cannot be bound.

**Trigger to revisit:** an engine integration that can supply a view's
resolved tables, or a claim about view integrity in the paper.

### D50. Writers assign schema and partition spec ids; the catalog only checks them

The catalog assigns its own ids where a record lands: a namespace's, a table's and a view's are
late-bound, and replay binds them from its counters. A schema's and a partition spec's are not:
the writer's Iceberg assigns them, past the table's last-assigned ids (`last-schema-id`,
`last-spec-id`), before its commit is sent, because the files it writes first name them. A
manifest list's entries name each manifest's spec id, and a manifest's header holds its schema
(with its id) and its spec id. So replay can only check a writer's choice: it fails the read on
a new id at or below the table's counter ([SPEC_TM.md](SPEC_TM.md#schema-and-spec-id-counters)). This project questions the
design that lets a client write objects naming an id that a later commit defines, but the files
it writes leave no other choice.

Inline manifests could leave the id unbound. A manifest whose content the catalog holds
([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md)) has no file until the catalog writes one, and its
header is made from the table's state where it is read, and an inline manifest list is the
catalog's alone. A commit whose new schema or spec is named only by inline manifests and inline
lists could send it unbound, as a create sends a late-bound table id, and replay would bind it
past the counter where the record lands, the manifests and lists inheriting it. A commit that
writes any manifest or list to a file would still bind the id itself. Data files hold field ids,
not schema ids, so they constrain nothing here. A read makes an inline manifest's header from the
table's schema of the id the content names, which is that writer's schema because no id is ever
assigned twice; a header digest that would check it instead (`InlineManifest.header_digest`, a
format change) is kept, unmerged, as tag
`archive/bug189-im-header-digest`, should ids ever be reassigned or bound by replay.

**Trigger to revisit:** inline manifest content (`fileio.catalog.inline.manifest.content`) on by
default, or a workload whose commits carry schema or spec changes often enough for their merging
to matter (a record that adds one lands only on the version its writer read).

### D49. A view replace carries the whole view, so a racing replace fails once

A view replace carries the whole `ViewMetadata` and applies only at the view version its writer
read ([VIEWS.md](VIEWS.md) V2, V6); a change of an inline view's properties alone carries only its
keys and, by key (`fileio.catalog.property.merge`), lands on a later version (V13). Iceberg's view replace is last-writer-wins in every catalog: a
REST replace asserts only the view's UUID, and a client whose replace fails retries it on the
fresh view. So when two replaces race here, the second fails with `CommitFailedException` and
Iceberg's retry lands it on a fresh read: the outcome Iceberg's semantics give, one round trip
later. Landing the record blind instead would drop what the version it lands on changed since its
read (a property set, the version log's entries), which Iceberg's retry keeps.

A delta would let it land blind: a replace's record names only its new version, the properties it
sets and that it makes the version current, and replay assigns the version id where the record
lands (past the view's last-assigned version id), as a create binds a late-bound id, applied as a
property change is, through Iceberg's builder on the view where it lands. The record is then
judged by the view's name and form alone (`identity_version`), as a property change by key is.

**Trigger to revisit:** a workload whose view replaces race on one view often enough for the
retries to show (w3 replaces views at Polaris' rate, spread over many views).

### D28. Pointer locations are full strings

A pointer table's or view's metadata location is a full string in every
record that moves it and in every checkpoint: catalog.proto
`Table.metadata_location`, `UpdateTableLocation`, `View.metadata_location`,
about 115-130 bytes for `s3://<bucket>/<warehouse>/<ns>/<name>/metadata/00003-<uuid>.gz.metadata.json`
(129 in VIEWS.md "Sizes").

A compact form would record the entity's location once, empty when it is the
catalog's default for its identifier at create, and per version a 16-byte
nonce and the version number, 17 bytes. The writer would name its file
`<metadata dir>/<version>-<nonce>.metadata.json`. `registerTable` and
`registerView` adopt a file of any name, so they keep the full string as the
oneof's other case. That saves about 100 bytes per pointer entity in every
checkpoint, and per record that moves one: 0.3 MB of w1's 3,000-table pointer
checkpoint; at 10,000 views, 0.45 MB against 1.5 MB (VIEWS.md "Sizes": a checkpoint row of 46
bytes against 161; a replace's record of 29 against 145).

**Trigger to revisit:** checkpoint bytes of a pointer catalog with many tables
or views mattering in a measured workload.

### D33. A reader cannot skip a record it cannot read (no scope witness)

A record a reader cannot read fails the read, naming the record
(`UnreadableRecordException`, [LOG.md](LOG.md) §"Replay"): one that does not
decode, or that holds an action type, a codec or a value this build does not
know or no writer sends. Only an operator gets past it, by having every engine
skip the record by its id (`fileio.catalog.replay.skip`), and every engine must
skip alike. So once a record lands that a reader does not understand, that
reader cannot read the catalog at all, even if it never touches what the
record names.

A scope witness would let it read on. A transaction's read witness bounds what
its commit depends on to the refs it read; a scope witness would bound what a
record may change to the entities it names. A reader that knows a record's
referents could then skip the record and still serve everything else:
- **Referents.** The record names each entity it may change, in a part every
  reader decodes apart from its actions: namespaces, tables and views by id,
  and each namespace whose names it may bind or free.
- **Taint.** A skipped record taints its referents: their state is unknown, and
  so is whether the record applied. A later record that names a tainted entity
  is tainted too, since its verdict depends on that state, and it taints its
  own referents. A malformed record over table A taints A; a later transaction
  over {A, B} then has an unknown outcome, so B is tainted too. Names count: a
  skipped create taints its namespace's version and names, so every later
  create in that namespace, rename into it, or drop of it is tainted.
- **Reads.** A load, a commit or a listing that touches a tainted entity
  throws, and the rest is served as usual. A commit whose own record is
  tainted has an unknown outcome.
- **Compaction.** A reader holding taint cannot write a checkpoint, because it
  does not know its tainted entities' state. It leaves compaction to a reader
  that read every record, or carries the tainted records past the checkpoint
  unapplied.
- **The committed set.** A tainted record's id joins the set only if the
  record applied. A reader that skipped it cannot say, so its lookup of that id
  is unknown.

The same part would let a reader skip records by choice, not only those it
cannot read. Today every reader decodes every record's actions; an action's
payload is decoded only when its encoding or its apply asks for it
(`TableAction.delta()`), and the Lamport witness needs none of it. The merging
encodings read their witnesses from the payload (the refs it moves, the
partitions its manifests touch, its footprint's checks), so one record format
serves every encoding and a witness cannot disagree with what its record does.
At 241 B a record, with decoding 12% of a fold ([FORMAT.md](FORMAT.md)
§"What replay costs"), skipping would save little. Manifests' content in
records (D60: a few hundred bytes to 64 KiB a manifest) and inline data (rows
in the log's segments, [INLINE_DATA.md](INLINE_DATA.md)) make most of a
record's bytes content that only its tables' readers need. Two ways to let the
others pass it over:
- **Skip by referent.** A reader serving some tables reads every record's
  referents, skips the records of the tables it does not serve, which taints
  them (above), and reads them when asked. A transaction that joins a skipped
  table to a served one taints the served one too, so the reader reads those.
- **Judge by summary, fetch content by range.** The content travels apart from
  the summaries the witnesses read (a manifest's entry and partition
  summaries, a row group's statistics): every reader judges and applies every
  record from its summaries, holding where each content is (a segment and a
  range, as INLINE_DATA.md's residence holds a row group's), and only a reader
  of the table fetches it. Nothing is tainted, but a segment's records must
  stay readable by range until a checkpoint copies their content out.

Either gains from an index of each segment's records by referent, so that a
reader fetches only the ranges it needs.

The converse case is a field a reader does not know inside a message it knows.
Replay skips it (protobuf's forward compatibility, SPEC.md §"Schema
Evolution"), where it fails the read on an action type, a table update type, a
codec or a footprint kind it does not know. A field that only adds information
is safe to skip, but a newer writer's field that changes what a record does (an
option on an update, a condition on an action, an entry a summary must hold)
would be applied by the readers that know it and ignored by the others, and
their states would part without either noticing. A scope witness does not help
here: the reader does not know it skipped anything that matters. Closing it
takes a record-level reader version or a list of the features a record needs,
which a reader must know or fail the read (as `Checkpoint.min_reader_version`
gates checkpoints), or failing the read on every unknown field of a record but
those declared skippable.

The prototype needs none of this. Every reader runs one build, and the format
has no older readers to keep (SPEC.md §"Schema Evolution"). Until it does,
failing the read is the safe default: an engine that rejected a record a newer
engine applies, or applied its guess at one, would part from that engine
without either noticing.

**Trigger to revisit:** two reader versions on one catalog: a rolling upgrade,
a mixed fleet of engines, or a format change that older readers must survive.
For skipping by choice: records that carry manifests' content or rows (D60),
most of whose bytes only their tables' readers need.

### D57. The structural codec reads non-canonical varints and text (lenient primitive reads)

An inline table's metadata (the structural codec, `StructuralInlineMetadataCodec`) fails its
decode on what no writer writes in its own layout: a snapshot block's summaries, for one, must be
in the one form their writer chooses (`SummaryBlock`). Its primitive reads are lenient, though. The
cursor takes a varint in more bytes than it needs (`0x80 0x00` for 0) and a string's bytes that are
not well-formed UTF-8, which decode to replacement characters. A writer writes neither: varints in
their fewest bytes and strings as Java's UTF-8 encoder writes them. Such metadata decodes and
encodes again as other bytes: in the suites I11's check fails it where a decoded table is encoded,
but elsewhere a reader serves what it decoded, and a compaction that encodes the table again
writes canonical bytes. The catalog's protobuf messages have the same leniency, as protobuf's
parsers do.

**Fix:** the cursor refuses a varint with a final zero byte after the first and a string that
does not round-trip through UTF-8 (`ProtoCodec.UndefinedValueException`), with a test of each.

**Trigger to revisit:** a review of the structural codec's reads as a whole, or a reader of
another implementation.

### D38. A drop keeping a busy inline table's files may never land

A drop never races a commit to its table: its record names the version its
writer read, and lands only where the table is still at it
([DropTable](manual/records/DropTable.md), "Judged by the version"). A commit
that lands first rejects it, and the drop tries again on a fresh read, up to 5
times, then throws `ServiceUnavailableException`. A drop that keeps an inline
table's files first writes the version it drops to the table's metadata
directory (`fileio.catalog.drop.materialize`): a list file for each inline-ML
snapshot, every manifest whose content the table holds
([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md) MD7), then a metadata file. A try
that loses deletes its lists and metadata file, keeps the manifests (their
paths are their own), and the next try writes all three kinds again. So each
try's window between its read and its record grows with the table's retained
history and held content, and a table that takes commits more often than
that, such as a streaming append target, rejects every try.

Not fixed by a table state that refuses commits while a drop writes the table
out (dropping, or frozen until a later delete): Iceberg has no such state. Every
other engine's commit to such a table would fail as a conflict and retry until
it gave up, and a writer that set it and crashed would leave a table that
refuses commits with nothing to clear it. A purge writes nothing before its
record, so it does not starve this way.

Within Iceberg's semantics, a try could write only what earlier tries did not:
a pooled manifest's content never changes (INLINE_MANIFESTS.md MI1), nor does an inline-ML
snapshot's list, so a retry needs only the lists and manifests of the
snapshots the table gained since. That needs a try's lists kept, not deleted,
when it loses. Not built.

**Trigger to revisit:** a non-purge drop that throws
`ServiceUnavailableException` in a benchmark or a deployment.

### D8. Typed-protobuf encoding for Iceberg structural types (skip JSON serde)

`AddSortOrderUpdate` is encoded structurally (see SPEC_TM.md §"Other
Updates"); the apply path synthesizes JSON only as the boundary into
`SortOrderParser`. `AddSchemaUpdate` and `AddPartitionSpecUpdate` remain
gzip-wrapped JSON. The split is driven by the size of the grammar each
type carries — sort fields are a closed 8-kind transform vocabulary and
a pair of two-value enums; schemas drag the full recursive `Type` system.

A typed encoder for the remaining two would (a) skip the JSON parse +
gunzip on the read path and (b) shrink the bytes further for small
payloads where gzip has little to compress. Constructor visibility
audit:

| Type | Visibility | How we'd build one |
|---|---|---|
| `TableMetadata` | package-private | factory in our `org.apache.iceberg` package: `InlineTableMetadata.create`, which replay's loads already use (same trick as `InlineDeltaSnapshots`) |
| `BaseSnapshot`, `SnapshotLogEntry`, `MetadataLogEntry` | package-private | same |
| `Schema` | public | direct `new Schema(...)` |
| `PartitionSpec` | **`private`** | public `Builder` API |

The hard part isn't constructors — it's the recursive `Type` system
(`StructType` of `ListType` of `MapType` of …, plus parameterized
primitives like `DecimalType(precision, scale)`). A protobuf grammar
mirroring `org.apache.iceberg.types.Types` is ~300-500 lines of
encoder + decoder, plus the ongoing burden of mirroring every new
upstream type (v3 row-lineage, future variant / geometry, etc.).
`PartitionSpec` is in the middle tier: its transform vocabulary
matches the one already implemented for sort order, so a typed encoder
is mostly mechanical — but it carries a `field_id` per partition field
and a `last_assigned_partition_id` that need careful handling.

For the delta-update path the marginal benefit over gzip(JSON) is small
— these updates fire only when those types change, which is rare. The
dominant cost (full `TableMetadata` JSON in `InlineTable.metadata`)
is already addressed by the `structural` codec.

**Trigger to revisit:** when we decide to upstream / drop the iceberg
fork — at that point the package-peer factory becomes load-bearing
elsewhere and a typed encoder removes it from the wire format
altogether. PartitionSpec is the cheaper of the two to lift next if a
workload motivates it independently.

### D60. Manifests' content in the catalog is built but unmeasured; inline data is not built

The catalog can hold small manifests' content in its records
(`fileio.catalog.inline.manifest.content`, off by default; [INLINE_MANIFESTS.md](INLINE_MANIFESTS.md)):
written, served, bounded per table and paged, and run by the local suites and the engines'
integration tests with it on. Not done: the measurement that would show what it saves against
inline lists alone, transcoding manifests into a denser form, and deletion vectors in v4 manifests
(INLINE_MANIFESTS.md "Deferred"). Inline data, small writes' rows in the log's records, which
needs it, is designed and not built ([INLINE_DATA.md](INLINE_DATA.md)). Both wait until the
paper's results are done.

**Trigger to revisit:** the paper's results done; INLINE_MANIFESTS.md's measurement first.

### D61. A merged expiry can leave a statistics file set since its read

An expiry merges onto a table that changed since its read where nothing it reads changed
(`ConcernVectorEncoding.reads`), and no witness reads statistics (D59). So a statistics file set
since the expiry's read on a snapshot the expiry removes lands first, and the expiry then merges:
replay removes the snapshot and its statistics, but the expiry's writer cleans up from the table
it read, which named no such file, and the file stays, unreferenced. Iceberg's retry would read
the table again and delete it. One file per such race, and only for statistics computed on a
snapshot being expired. Suspected by a review (2026-12-15); no test shows it yet.

Fixes: the expiry reads a `statistics` stamp (one more stamp a table keeps, a few bytes in a
checkpoint), or the catalog tells the expiry's writer the statistics files its record's removal
dropped where it landed, for its cleanup.

**Trigger to revisit:** a test that shows the file left; or statistics computed under concurrent
expiries in a measured workload.

### D62. A branch moved onto an existing snapshot and committed to in one record reads as an advance

`TableChange` takes a ref moved to a snapshot the record adds as an advance. A record that creates
a branch on an existing snapshot X and appends to it (one transaction), or moves a branch back to
X and appends, adds the new head Y alone, with X its parent, and reads as an advance: it stamps no
reset. An expiry that read before it, and chose X, then merges and removes X, the head's parent.
Iceberg's retry would choose again on the table with the branch, and keep X only where the
branch's retention keeps more than its head (`min-snapshots-to-keep` of 2 or more): by default it
removes X as well. No file is lost: the cleanup reads the table the expiry landed in. Whether a
branch reset and committed to in one record also defeats the rule that a commit to a branch the
table lacks reads main's resets (`ConcernVectorEncoding.mainResets`) is open. Found by a review
(2026-12-15); no test shows either yet.

A fix would take a chain whose parent is not the ref's head at the record's base (or any existing
snapshot, for a ref the table lacks) as a reset as well as an advance.

**Trigger to revisit:** a test that shows the expiry or the stale commit merging where Iceberg's
retry would not; retention that keeps several snapshots per branch in a measured workload.

### D63. Inline manifest content: what a transaction's expiry, the paged index and the budget keep

Three gaps in the inline manifest content (`fileio.catalog.inline.manifest.content`, off; the work
is deferred), found by a review (2026-12-15) and not tested:
- `InlineMetadataFileIO.files()` returns early without consulting `deleted()`, so the drops a
  catalog transaction's expiry cleanup records (`ownDrops`, kept by `keepOwnDrops`) are never
  cleared, and an older handle can serve content of manifests the cleanup deleted.
- `PagedManifests.retired`, the content of sealed snapshots' manifests that expiries retired, has
  no bound, is shipped with every copy of the table's handle, and is kept after the table's drop.
- `budgetExport` does not count the content a record brings back, so a table's held content can
  pass its budget.

**Trigger to revisit:** resuming the inline manifest work.

### D64. A catalog transaction's drop does not name the version it keeps

A drop that keeps an inline table's files writes the table to its metadata directory, and the
catalog's `dropTable` logs the metadata file to register (`dropView` likewise for an inline view
it writes out). A catalog transaction's drop (`stageTransaction`) writes the same file but neither
logs it nor returns it, so its caller must list the metadata directory to bring the table or view
back. Found by a review (2026-12-15).

**Trigger to revisit:** an operator who needs to bring back a table a transaction dropped.

### D66. Properties that decide what an operation does are outside the conflict witness

The conflict encodings judge a table's properties as one concern, a map of strings whose keys mean
nothing to replay: a change of properties alone by key commutes with every change but the table's
own, and a record that touches no property ignores changes of them. Some keys, though, decide what
an operation does, or must agree with other state, and Iceberg's retry reads them again where the
record lands. Each such dependency is handled where it was found, by a rule of its own:

- **Expiry and GC settings** (`gc.enabled`, `history.expire.max-snapshot-age-ms`,
  `history.expire.min-snapshots-to-keep`, `history.expire.max-ref-age-ms`): an expiry's witness
  reads no property, so it merges after a change that turned GC off or raised the retention, and
  its writer's cleanup deletes the files of what it chose. Iceberg's retry would read the settings
  again (C12 (expiry ignores newer settings)) and fail, or keep more. Judged on 2026-12-15 an
  order Iceberg allows, the expiry first, since the two overlap; `TestConflictMatrix` asserts the
  merge.
- **Metrics modes and the schema** (`write.metadata.metrics.column.<name>`): a change of properties
  by key reads the schema only if it sets a mode (`TableChange.setsMetricsModes`), which holds
  while no table's metrics config names a column the table lacks. A replace broke that until the
  fork's C46 (replace keeps dropped columns' properties); a table registered from a metadata file
  another catalog wrote may still hold such a key, and a property change by key then merges where
  Iceberg's retry fails.
- **Drops** (`gc.enabled`: whether a purge may delete the files, whether a dropped inline view
  keeps a metadata file for `registerView`): decided by the writer on the version it read, which
  the drop's condition, the version, holds it to.
- **Replay's own reads** (`write.metadata.previous-versions-max`, how many earlier metadata files a
  table lists; a view's `version.history.num-entries`, how many versions it keeps): read from the
  state each record lands on, as Iceberg's retry reads them.
- **A data commit's manifests** (`commit.manifest-merge.enabled`,
  `commit.manifest.min-count-to-merge`, `commit.manifest.target-size-bytes`): a merged record
  carries the manifests its writer built under the settings it read, where Iceberg's retry would
  build them under the settings where it lands; logically the same table, which is all I12 asks.

A general fix would name the keys that govern the catalog's or Iceberg's behaviour, a closed set
kept in step with the fork's `TableProperties`, and track them apart from the map: as one concern
that changes whenever any of them does (versioned together), which an expiry, a drop and a change
of metrics modes read; or as a stamp per key or per group (versioned individually), which costs
checkpoint state per table and witness bits per record. A change of a governing key might also go
versioned only, never by key, so that no writer that decided by one races a blind change of it. A
check that fails when Iceberg's `TableProperties` gains a key outside the set would keep the set
current.

**Trigger to revisit:** another dependency of this kind (from the fuzzers or a review); a release
of Iceberg that adds keys with such semantics; or work on the catalog after the paper.

## Test Coverage Gaps

### T3. Cloud integration tests rely on emulators for some behaviour

`mvn verify` runs the S3, ADLS, and GCS integration tests against
Testcontainers emulators by default (versitygw, Azurite, fake-gcs-server),
falling back to live cloud when the provider's env vars are set.
`mvn verify -Preal-cloud` requires live cloud and fails fast if any
required env var is missing. See [INTEGRATION_TESTING.md](INTEGRATION_TESTING.md)
for the env-var contract and the
[`IntegTestEnv`](../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/IntegTestEnv.java)
util for the constants.

`CloudMode#assumeRealCloud` skips individual tests when the configured
emulator does not implement the feature being exercised, and each skip
is paired with a canary in `*EmulatorCanaries` that asserts the gap is
still present. When an emulator image bump closes a gap, the matching
canary fails and the upgrader knows to delete the workaround.

**Residual gaps guarded by canaries:**

- **versitygw**: no S3 directory-bucket semantics; `writeOffsetBytes` is
  accepted and ignored (the object is overwritten). APPEND-mode commits
  (`maxAppendCount > 0`) skip on versitygw; `VersityGwEmulatorCanaries`
  asserts the gap, and positive canaries check that `If-Match` /
  `If-None-Match: *` are enforced and that concurrent conditional PUTs have
  exactly one winner. No open-source S3 emulator implements S3 Express
  append (checked 2026-10: versitygw, SeaweedFS and LocalStack ignore or lack
  it; RustFS rejects it with 501); AWS's own does, below.
- **Azurite** (3.37.0): no Data Lake endpoint. `ADLSFileIO` with
  `adls.atomic.blob-type` `append-blob` keeps the catalog file as an
  Append Blob: APPEND is one conditional `AppendBlock`, and CAS stages a
  temp Append Blob and renames it onto the catalog file through the Data
  Lake API, which Azurite answers with HTTP 400. Every test in `ADLSCatalogTest` /
  `ADLSFileIOCatalogTransactionTests` starts with a CAS (creating the
  catalog file), so on Azurite the whole class skips.
  `AzuriteEmulatorCanaries#azuriteRejectsDataLakeRename` asserts the gap;
  the positive `azuriteEnforcesAppendBlockConditions` checks that a stale
  `If-Match` and a wrong append position are rejected, the conditions the
  APPEND path relies on. The ADLS suites run against real ADLS only
  (`AZURE_STORAGE_ACCOUNT` etc., see INTEGRATION_TESTING.md).
- **fake-gcs-server** (1.56.1): standard-bucket CAS path works.
  `GCSFileIO` writes each CAS as one multipart upload (`storage.create`
  with `ifGenerationMatch`), which fake-gcs-server enforces;
  `FakeGcsEmulatorCanaries` checks `ifGenerationMatch` on multipart and
  resumable uploads. Zonal (Rapid) buckets take
  a single XML API PUT for CAS and an appendable upload for regular
  writes (manifests, data files), since they reject resumable uploads;
  fake-gcs-server has no zonal semantics, so those paths are covered by
  iceberg's `GcsRapidCanaries` and `GcsFileIOAtomicRapidTest` against a
  real Rapid bucket (`RAPID_BUCKET`), and by running these suites with
  `GCS_TEST_BUCKET` set to one.

**The AWS Emulator, tried and not adopted.** AWS's own emulator
(github.com/aws/aws-emulator, v1.0.338, tried 2026-11-12) implements
directory buckets, S3 Express sessions and append (`writeOffsetBytes`,
checked with `If-Match`), and ranged GETs pinned by `If-Match`. The fork's
`S3ExpressFileIOAtomicTest` and `S3StandardFileIOAtomicTest` pass on it, and
so do all twelve `TestS3*` suites, the APPEND ones included (876 tests, no
failures; the 80 skips are the suites' own). It is not mature enough to
adopt:

- It is young (first released 2026-09, several releases a day), ships as a
  1 GB native package with no container image, sends telemetry unless
  started with `--telemetry off`, and makes a new TLS CA on every start, so a
  JVM needs a trust store made after each start.
- It caps what it holds (1,000 objects and 64 MiB a bucket, 128 MiB in all,
  256 open S3 Express sessions; its own open issue 20261111T165323Z), so each
  suite needs an emulator and bucket of its own, and the catalog suites, which
  make a client per FileIO, need session auth off.
- It answers writes one at a time, so it never returns 409
  `ConditionalRequestConflict`, and it never refuses an append past 10,000
  parts (`TooManyParts`): the S3 error paths the commit loop depends on stay
  covered only by `InMemoryAtomicFileIO` and real cloud. The catalog's APPEND
  logic already runs locally on `InMemoryAtomicFileIO` (`TestLocalCatalog`,
  the fuzzers), so the suites it unskips add the S3 Express wire path alone.

**Trigger to revisit:** a container image and its caps lifted; it could then
replace versitygw for the S3 suites, and pre-check the fork's S3 contract
before a real-cloud run.

### T6. No test reads the catalog through a store's accelerated read path

A read is of one version (ATOMIC_FILE_LOG.md "Reads"): `If-Match` on S3 and
ADLS, `if-generation-match` on GCS, and `StaleReadException` once a write
supersedes it. The fork's contract suite checks it on every store, and the
fuzzers' `InMemoryAtomicFileIO` read modes serve what an unpinned store could.
The stores' accelerated read paths (S3's analytics accelerator, GCS's
analytics core; both off by default) read whatever is live. With the
accelerator on, the fork's S3 reports `readsRecordVersion()` false, so
`AtomicFileLog` looks the object up before reading it, and format 3's frame
checks reject a torn read; but neither path has a contract case or a fuzz
mode, so a catalog's FileIO should leave them off, and nothing makes it.

**Trigger to revisit:** when a catalog's FileIO enables an accelerated read
path.

### T11. The Kafka Connect sink runs in no worker

The paper's claims need no run of the sink, so it is not one of
ENGINE_INTEGRATION.md's engines: no build starts a Connect worker with the
sink's plugin beside the catalog's runtime jar, and no test talks to a Kafka
broker. What the catalog decides for the sink is its coordinator's commits,
which `iceberg-fileio-kafka-connect-it` drives through Kafka's mock clients
(`TestCoordinatorOnFileIOCatalog`): Iceberg's own `Coordinator` over
FileIOCatalog, a restarted coordinator finding its offsets in a snapshot the
catalog has sealed, and a zombie coordinator, raced by its successor, failing
on its offsets under `lamport`, `manifest-window` and `blind-append`. The
commits' shape (an append validated by its ancestry, each interval) is in the
fuzzers (`TableScript`) and in catalog-bench's `kafka_connect` archetype.
Untested: the plugin's class loading (the sink's distribution with the
catalog's runtime jar on its plugin path); a broker's transactions and
rebalances; the workers' writers, which write data files through the
catalog's FileIO; tables created and evolved by several tasks at once.

**Trigger to revisit:** a benchmark of the sink, or a user who runs it.

### T12. Real-cloud runs leave out the newer logs, views and the default encoding

[COMPAT.md](COMPAT.md) "Not covered" lists what no recorded cloud run of the store suites covers:
the one-object suites under the default `partition-vector`, the one-object log on a
flat-namespace ADLS account, the Kafka log with its catalog object on a cloud store, the
segmented log with its catalog object off Azure, the `gzip` codec and inline manifest content.
Beyond the store suites: the stream and log contracts (`KafkaRecordStreamsIT`,
`StreamLogOnKafkaIT`) run only on a broker each starts in Docker, never on MSK, where the paper's
runs put Kafka; `AzureLogCatalogIT` runs `CatalogTests` and `CatalogTransactionTests` with
segments on a real account, but not `ViewCatalogTests`; and the engines' integration tests run
the one-object log alone, never `azure-append` or `kafka`.

**Trigger to revisit:** the next real-cloud run of the suites, before the paper's results freeze.

## Known Unknowns

These are pending measurement or validation. None block current work;
each has a stated trigger condition.

### U1. Per-commit byte counts in production-like workloads

The record sizes in [FORMAT.md](FORMAT.md) ("What a record holds": 241 B on
average on the ingest benchmark's capture, 16 writers on 16 tables, mostly
merge appends; a p50 of 170 B on catalog-bench's u1 captures) come from
synthetic data files and partition specs we control. We have not measured
against:

- partitioned tables with high-cardinality string partitions (long
  bounds → larger `PartitionFieldSummaryEntry`);
- snapshot summaries with many `extra` entries;
- v3+ row-lineage tables.

**Trigger:** before publishing comparative benchmarks, validate the
estimates with an instrumented run.

### U4. Behavior under storage provider edge cases

We exercise S3, GCS, and ADLS conditional writes in integration tests,
but only for the conditions we know to test (CAS, append, reads of one
version, the stores' append limits). We have not exercised:

- ETag changes that aren't object replacements (provider-side metadata
  rewrites). Azure's HNS rename, which ADLS CAS relies on, keeps the
  source's ETag and returns it (checked 2026-10-14), so a CAS learns the
  new ETag without a HEAD that could see a later writer;
- region-failover redirects mid-write;
- conditional appends that succeed at the storage layer but return a
  partial offset (does any provider do this?).

**Trigger:** the first time a real workload sees an unexpected commit
failure on a specific provider.

### U5. `InlineSnapshot.equals` semantics interact with retention

`InlineSnapshot.equals` compares only scalar identity, not the manifest
list. This is load-bearing for `Set<Snapshot>` membership in retention /
expiration code. The behaviour is correct for the cases we tested, but
we have not exhaustively walked all upstream Iceberg code that builds
sets of snapshots — there could be a path that legitimately wants
manifest-list equality.

Manifests are compared as Iceberg expects: expiry's `ReachableFileCleanup`
compares `ManifestFile` objects, and inline snapshots hold
`GenericManifestFile` copies, equal by path. `TestCatalogFaultProperties`
expires snapshots of tables with tags, branches and replaced histories, and
checks that every retained snapshot's manifests exist.

**Trigger:** any retention or cleanup bug report that involves an
inline-ML table.

