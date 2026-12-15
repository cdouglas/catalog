# Inline data

A design that nothing implements: it is deferred, with the rest of the inline manifest work
([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md) "Deferred"), until the paper's results are solid. The
bytes go in the segmented log's records ([LOG_SEGMENTS.md](LOG_SEGMENTS.md)). It requires inline
manifests, which are built (INLINE_MANIFESTS.md), as inline lists require inline metadata. Its
purpose is the paper's: to show that the log's mechanisms (records judged by replay, the conflict
encodings, paging, compaction) reach the data layer. It is sized for a prototype measured on
synthetic workloads, not for production.

## Summary

DuckLake writes a small insert into its catalog database and flushes it to Parquet later. Here, a
small commit is one append. Its record carries:
- the table update, the list entry and the manifest's entries;
- for each partition it writes, a row group with its metadata (its entry in a footer);
- for each file it deletes from, the positions it deletes.

A table's row groups in one segment, of one schema, spec and partition, form an **open file**.
Writers append to it blind. No writer ever writes a footer or a whole deletion vector. Both are
**projections**, which replay assembles from the records that applied:
- **footer:** the row groups that landed, in landing order;
- **deletion vector:** the union of the positions deleted.

Since positions never move, concurrent writes to one file conflict only if they delete the same
row.

Iceberg's metadata can't describe a file that grows, so Iceberg sees each write's row groups as a
file of its own, a **piece**. A **seal** later replaces a run of pieces with the open file itself,
as one data file: a rewrite whose compaction map is a base offset per piece. Before a checkpoint
retires a segment, the compactor copies the live row groups into a **data page**, which no table
sees.

What it saves for a small commit:
- three sequential writes (data, manifest, log append) become one append;
- no objects are created per commit;
- a rejected record's bytes die with its segment, so failures leave no orphans.

What it costs: every replica reads every inline byte, so a budget bounds it
([Costs](#costs)).

## Scope

- **Single-process writers.** The committer must hold the bytes. Distributed engines (Flink,
  Kafka Connect, Spark) write files in tasks and commit from a driver, so they keep writing files.
  This is DuckLake's case, small inserts from one client, not streaming ingestion's.
- **Inline by size.** A commit inlines only while its record fits two limits:
  - the inline budget, `fileio.catalog.inline.data.max.bytes`, provisionally 256 KiB;
  - the log's record bound, about 4 MiB on Append Blobs (SPEC_TM.md "The record's bound").

  A larger commit writes files, as a record past the bound writes its inline manifests to their
  files and then evicts inline updates to metadata files (`CatalogMutation.shedLargest`,
  `evictLargest`; INLINE_MANIFESTS.md MD3).
- **Nested inlining.** Table metadata, manifest lists, manifests and data nest; each can be inline
  only if the one above it is. Data needs inline manifests for three reasons:
  - a data file in the log, named by a manifest on storage, would tie a segment's lifetime to a
    file the catalog doesn't track;
  - the one append needs the entries in the same record;
  - pieces' sizes and DVs' offsets are projections, which only replay can write into entries.
- **Format v3 tables, unencrypted.** Deletes are deletion vectors. Parquet's modular encryption
  binds row-group ordinals, which a seal renumbers.
- **Readers through the catalog's FileIO,** as for inline manifest lists and manifests. Exporting
  a table writes its projections out as files ([Exporting](#exporting)).

## The sketch and this design

The first sketch of inline data, and what this design does instead:

| The sketch | Here | Why |
|---|---|---|
| Each write appends a row group with its statistics, a DV, and an entry in the file's footer | A record carries a row group and its footer entry per partition, and DV positions per file it deletes from | One append per commit, and the committer holds the bytes |
| The footer is virtual, assembled from the valid entries in the log | Every footer and every DV is replay's projection of the records that applied | A writer-written footer or DV is cumulative, so writes to one file would be sequential, as v4's manifest DVs are |
| Concurrent writes to one file commute when their DVs don't overlap | At snapshot isolation, a record's deletes are admitted if no position they name was deleted since its read, and the DV becomes the union | Positions never move: new rows go last ([Concurrent deletes](#concurrent-deletes)) |
| The open file exists only when sealed | It exists in replay from its first row group. Iceberg sees it only once sealed, and each write as a piece before that | Iceberg data files are immutable ([ID3](#decisions)) |
| If a DV covers a whole row group, the footer omits it; the writer copies its rows into the new row group (regional copy-on-write) | Copies are cut into pieces of one row group, so a dead row group is a dead piece, which the update removes. In a file of many row groups, it leaves the footer at the next seal | Dropping a row group from a footer moves the positions after it, and a data file's positions are fixed ([Updates](#updates-copy-small-regions)) |
| A file never spans a segment | An open file is one segment's | Paging a segment moves whole files |
| Reify before reclaiming the segment | Page out before retiring it: a copy into a data page, not a table update | Paths don't change, so old snapshots still read; GC is the catalog's page GC |
| A schema change closes open files | An open file has one schema, spec and partition; a change starts a new one | A footer has one schema, and an Iceberg data file one partition |
| Distributed writers | Out of scope | Their bytes are in tasks |

## Terms

- **Open file:** the row groups that applied records added for one table, schema id, spec and
  partition in one segment, in landing order. It rolls at about 100 row groups (rmow-bench's
  footer bound: about 1.2 KB per row group listed at 11 columns, 5.3 KB at 50) or when its segment
  ends.
- **Piece:** what Iceberg sees of one record's row groups in one open file. A data file at a path
  the writer chose, whose footer lists only them.
- **Sealed file:** a prefix of an open file, as one Iceberg data file at a path the sealer chose.
- **Projection:** bytes that replay derives deterministically and no writer wrote. A footer, a DV,
  or a lineage column chunk. The catalog's FileIO serves them.
- **Residence:** where a row group's bytes are: a segment range, or a data page range.
- **Data page:** an immutable object in the log's page store holding one table's row groups, and
  their footer entries, copied out of a segment.
- **Live:** named as ADDED or EXISTING by a manifest that some retained snapshot reaches.

## Writing a commit

1. **Buffer.** The engine writes through the table's FileIO. On a table with inline data
   (`fileio.catalog.inline.data`), the overlay's `newOutputFile` returns a buffer for a data or
   delete file under the table's data location. The location is the engine's
   (`FileWriterBuilderImpl` takes it from the OutputFile), so Iceberg's core is unchanged. A
   buffer that outgrows the budget streams to storage at its path and becomes an ordinary file.
2. **Commit.** Iceberg's producer commits the files as any others; their entries are inline
   (INLINE_MANIFESTS.md). For each added file still buffered, the catalog encodes:
   - **a data file:** its row groups' bytes (the writer's file from offset 4 to the end of its
     last row group) and their `RowGroup` metadata from its footer. It drops the Parquet schema,
     the key-value metadata (`iceberg.schema`) and the page indexes; the projection regenerates
     the first two from the table. The entry's size becomes the piece's, known before the append,
     since a piece's offsets are its own.
   - **a deletion vector:** the positions it deletes that the file's DV, as the commit read it,
     lacks. The writer's Puffin file is cumulative, so subtracting the DV it was built on leaves
     the record's own deletes.
3. **Append.** The record goes in one append. If it is over the log's bound or the budget, the
   catalog first writes buffered files to their paths, largest first, then sheds manifests and
   evicts metadata as it does for inline manifests (INLINE_MANIFESTS.md MD3).
4. **Replay** judges the update as any other. An inline append's footprint is BLIND, as an append
   of files is, so the encodings that merge (SPEC.md "Conflict Encodings") merge it. Deletes are
   judged by [Concurrent deletes](#concurrent-deletes).
   - If the update applies, its row groups join their open files, in landing order. Replay notes
     each row group's offset in the segment: the frame's offset, plus its header, plus the bytes
     field's offset in the body. Records are not compressed, so the bytes sit verbatim. Its
     deletes join the files' DVs.
   - If the update is rejected, or is a duplicate copy, none of its row groups is ever listed,
     and none of its positions is ever deleted.
5. **No restatement.** A record that adds a path some inline file has ever had is refused,
   `data: restates an inline file`, as a pooled manifest's restatement is.

**Retries.** After a conflict, Iceberg retries with the same `DataFile`s. The buffer outlives the
attempt, so the retry's record carries the bytes again. It is released when the commit succeeds,
when it definitely fails, or when the engine deletes the path (a task's abort).

## Reading

The overlay's `newInputFile(path)` returns a virtual file for an inline path, or the path itself.
A virtual file is `PAR1`, then its row groups read from their residences, then its footer
projection. The footer's offsets are the virtual file's own.
- **Piece:** its own row groups.
- **Sealed file:** the open file's prefix. For v3 tables, the footer also lists `_row_id` and
  `_last_updated_sequence_number` column chunks per row group, projected from each piece's first
  row id and data sequence number. These are runs, so they compress to a few bytes per row group.
- **Deletion vector:** a virtual Puffin file holding the DV projection, at the content offset and
  size its entry gives. Iceberg reads a DV from those alone (`BaseDeleteLoader.readDV`).

Reads:
- **Stock readers.** rmow-bench reads the same kind of view with Iceberg's stock readers
  (`SplitFile.views`: an object's row groups followed by a footer built in memory).
- **Footers.** A footer projection is in memory, so a file's row groups don't each cost a footer
  read, as they do in stock readers (rmow-bench docs/DESIGN.md, "Costs a reader of the results
  should know"). Inline files carry no split offsets, so each is one split.
- **Caching.** A replica that read a record in its tail may keep its bytes, in a bounded cache,
  and serve them with no GET.
- **Workers.** A table shipped to workers (`SerializableTable`) carries its inline files' footer
  entries, residences and DVs.

A projection must be byte-identical on every replica, and at every later version that keeps the
file, since entries record its sizes and offsets. Footers are serialized canonically: Thrift
compact, fields in order, a fixed root name and `created_by`.

## Concurrent deletes

Iceberg's deletion vector is cumulative: a snapshot holds at most one per data file, with every
deleted position. A writer builds its DV on the one it read, so two row deltas on one file are
sequential, as two v4 manifest DVs are. Iceberg fails the second at either isolation level, by
two checks:
- `validateAddedDVs` refuses any concurrent DV on the same data file;
- `validateNoNewDeleteFiles` refuses any concurrent delete matching the operation's conflict
  filter.

A data file's positions never move. New rows go in new row groups, listed last, and a seal's map
is fixed. So two writers' deletes on one file commute when they name different positions. Replay
holds each file's DV and each record's own positions, so it can take the union:
- **Admit** a record's deletes on a file if none of its positions was deleted from that file
  since the version it read. The file's DV becomes the union.
- **Refuse** otherwise, `dv: overlapping deletes`. Positions deleted since a read only grow, so
  a refusal stands (S2).

This is snapshot isolation's write rule at row granularity: transactions conflict when they
delete or update the same row, and the first to commit wins. Iceberg's checks are file and filter
granular. Limits:
- **Snapshot isolation only.** The rule applies to footprints without a `NO_DATA_ADDED` check,
  which marks serializable isolation. A serializable operation's deletes can conflict without
  overlapping (write skew), so its checks stand. So does a catalog transaction's read witness.
- **Deletion vectors only.** A concurrent equality delete has no positions, so the filter check
  stands for it.
- **A deliberate divergence.** Iceberg's retry would fail. Every encoding admits fewer commits
  than Iceberg's retry, never more (SPEC.md, "Conflict Encodings"; design.md I12). This rule
  would be the first to admit more, so I12 would gain an exception with its own oracle: the
  window's logical view followed by R's deletes and inserts.
- **Seals compose.** A delete on a piece that a seal replaced translates through the seal's map,
  then meets the same rule ([Sealing](#sealing)).

The same move made inline manifest lists blind: Iceberg makes a writer rebuild every cumulative
structure (the manifest list, v4's manifest DV, a data file's DV, a footer). In the log each is a
fold of deltas, so writers append blind and replay refuses only real overlaps.

## Updates: copy small regions

An update can copy the row group it changes, with its changes, into the record's new row groups,
and delete the old one whole. These are rmow-bench's region designs:
- **RMoR:** a DV covers the old row group whole, and the reader skips it;
- **RMoW-external:** the new footer no longer lists the old row group. In the log this is free,
  since the footer is a projection.

rmow-bench's cut (`layout.cut`) writes the copy as several row groups, cut where the write changes
it. A hot row is then alone in its row group after its first update.

Positions decide where an old row group can leave a footer. Dropping one moves every position
after it, and a data file's positions are fixed: DVs name them, and Iceberg files are immutable.
- **Pieces.** The writer cuts its copies into pieces of one row group each. A dead row group is
  then a dead piece, and the update removes it. That is Iceberg's copy-on-write at the size of a
  row group (`OverwriteFiles`: remove the piece, add the copies). The footprint's existing checks
  judge it (no data removed, no deletes added, on that piece), so it needs no new rule.
  rmow-bench's merge compaction has the same rule: a file with no live row leaves the table.
- **Files of many row groups** (sealed files, loaded files). A DV covers the dead row group until
  the next seal drops it and remaps the positions after it. Until then, readers pay for it:
  Iceberg's `ReadConf` skips row groups by statistics, dictionaries and bloom filters, not by
  deletes. rmow-bench's skipping reader would avoid the cost ([Later](#later)).

**Conflicts become the region's.** A copy carries rows its writer didn't change, so a concurrent
update of any of them must conflict. Otherwise one writer's copy would revive the other's old row.
With the cut, a hot row is alone in its piece after its first update, so its conflicts are its own.

**Which to use is a size policy,** and rmow-bench measured it. Copying writes more and reads
less: ranges stay disjoint, so a footer's statistics place each row exactly, which point reads
need. At Iceberg's 128 MiB row groups, the cut read 1.16 times a window's live bytes (MoR: 14.4),
and wrote 3.04 times the bytes of rmow-bench's deferred merges (its lab page `region-cut.md`). So:
- **Small regions** (pieces, small tables) are copied, and conflicts are per region.
- **Large regions** (loaded files) take DV positions, merged at row granularity by
  [Concurrent deletes](#concurrent-deletes). Their new versions go in pieces, which are folded
  back by a density threshold (rmow-bench's RMoR-density, θ = 6%) or by its merge compaction.

In TPC-C, district and warehouse rows each end in a piece of their own. The current snapshot
holds one live piece per hot row. Each update is its own compaction, so no background rewrite
races it. Stock and customer rows, loaded as files, take DVs.

## Sealing

Sealing makes a prefix of an open file one Iceberg data file. It moves no data and writes no
bytes, since the footer is a projection. It is optional: a piece is complete without it. What it
buys:
- fewer data files to plan, and fewer manifest entries;
- one file per open file at export, instead of one per piece.

The steps:
1. **Choose** the open file's live pieces in landing order, up to a row group. A seal may also
   take the open file's previous sealed file, a shorter prefix. Its positions don't move, so its
   DV carries over unchanged.
2. **Commit** a `RewriteFiles` through Iceberg's API. It removes the pieces (and the earlier
   sealed file), and adds the sealed file. The sealer computes the file from its replica, as
   replay will:
   - its size, from the footer projection;
   - its metrics merged from theirs: sums, the least lower bound, the greatest upper bound;
   - the greatest of their data sequence numbers. A seal skips an open file when an equality
     delete's sequence number falls above the least and at or below the greatest: it applied to
     some pieces' rows, and wouldn't apply to the sealed file's;
   - one DV, the union of theirs, translated by the compaction map. That map sends piece i's
     position q to base(i) + q, where base(i) is the number of rows listed before piece i.
3. **Validation.** Iceberg's validations stand. A delete that lands on a chosen piece since the
   read fails the seal, which runs again later. [Later](#later) translates it instead.

A seal changes no row group, so rows deleted by DVs stay in the row groups. Applying DVs means
re-encoding row groups, which Iceberg's own compaction does: it reads inline files through the
overlay, like any files.

## Paging out

**When.** A checkpoint retires the segments before its own. Before its CAS, the compactor copies
the live row groups resident in those segments into one data page per table, with their footer
entries, and leaves dead ones behind. The checkpoint's state then gives each row group its page
residence and drops the entries it holds. This is snapshot paging's order: the pages go in
before the root (SNAPSHOT_PAGING.md). DV projections stay in the state, being a few bytes per
deleted run.

**Copying.** The compactor's replica may hold the bytes from its tail reads, and then writes the
page with one PUT. Otherwise Azure assembles it server side: one Put Block From URL per row
group's range of the segment, a Put Block for the entries, then Put Block List. Block blobs have
no minimum block size, unlike S3's 5 MiB multipart part.

**Pages are the catalog's.** They live in the log's page store, as `data.<table uuid>.<digest>`.
No table tool lists that store, which avoids rmow-bench's GC finding: a tool that lists the
table's location would delete live region objects, and Iceberg's expiry would never delete dead
ones.
- **Expiry.** Iceberg's expiry deletes an inline path through the overlay, which ignores it.
  Liveness in replay decides.
- **Page GC.** A page is garbage once no live row group resides in it. It is deleted after a root
  that drops it lands, and orphans go to the sweep (`LogRuntime.sweep`), as with snapshot pages.
- **Repacking.** A page whose live share falls below a threshold has its live row groups copied
  into the next page. rmow-bench's split-file compaction does the same for an object whose
  garbage passes a ratio, at the cost of the live bytes only.
- **Purge.** A table's row groups die with it, and so do its pages.

## Exporting

Two operations take a table out of the catalog's FileIO:
- a non-purge drop (`fileio.catalog.drop.materialize`);
- an eviction to a pointer table, whose metadata file any Iceberg catalog can register.

Both first write each live inline file's virtual file to its path. That takes a PUT, or Put Block
From URL for the row groups plus Put Block for the footer, then Put Block List. Paths don't
change, so the manifests written out name real files. Export is rare and costs one object per
live inline file.

## Footers

Bytes of one small Parquet file from Iceberg's generic writer (`Parquet.write` with
`GenericParquetWriter`, zstd), over the synthetic columns of INLINE_MANIFESTS.md, from a scratch
harness:

| Columns | Rows | File | Row group | Page indexes | Footer | `iceberg.schema` | Parquet schema | Statistics | Layout |
|---|---|---|---|---|---|---|---|---|---|
| 16 | 1 | 4,271 | 787 | 668 | 2,804 | 942 | 355 | 680 | 827 |
| 16 | 10 | 5,175 | 1,620 | 702 | 2,841 | 942 | 355 | 672 | 872 |
| 16 | 100 | 10,263 | 6,678 | 703 | 2,870 | 942 | 355 | 672 | 901 |
| 16 | 1,000 | 55,740 | 52,100 | 714 | 2,914 | 942 | 355 | 670 | 947 |
| 100 | 1 | 26,142 | 4,969 | 4,224 | 16,937 | 5,649 | 1,897 | 4,228 | 5,163 |
| 100 | 10 | 32,408 | 10,917 | 4,499 | 16,980 | 5,649 | 1,897 | 3,787 | 5,647 |
| 100 | 100 | 67,984 | 46,201 | 4,569 | 17,202 | 5,649 | 1,897 | 3,777 | 5,879 |
| 100 | 1,000 | 382,235 | 360,326 | 4,622 | 17,275 | 5,649 | 1,897 | 3,778 | 5,951 |

- **Columns.** Layout is each column chunk's offsets, sizes, encodings and counts, with its
  encoding and size statistics. Statistics are the chunks' minimums, maximums and null counts.
- **The writer's file.** Everything but the row group is about 3.5 KB at 16 columns and 21.5 KB
  at 100, whatever the rows. That is 69% of a 10-row file and 6% of a 1,000-row one.
- **The record** carries the footer entry: statistics and layout. That is about 1.5 KB at 16
  columns and 9.4 KB at 100. The chunks' statistics repeat the manifest entry's bounds, so
  encoding them once would leave about 0.9 KB and 5.6 KB ([Later](#later)).

## Costs

For a small commit on Azure, compared with an inline-ML table writing files:

| | Inline lists, files | Inline data |
|---|---|---|
| Sequential writes per commit | data PUTs, then a manifest PUT, then the log append | one log append |
| Record | the update and a list entry | the same, plus manifest entries (about 250 B a file at 16 columns, 1.4 KB at 100), row groups and footer entries (for example 3.1 KB for 10 rows at 16 columns), and DV positions |
| New objects | data files and a manifest per commit | none; one page per table per retired segment |
| Replica reads | the record | the record: at 10 commits/s of 5 KB, about 50 KB/s each |
| A failed commit leaves | its data files and manifest, until orphan removal | nothing |
| Two updates to one file | the second fails | both land unless they touch the same row (snapshot isolation) |
| Scan of recent data | a GET per file, plus footer reads | a ranged GET per row group from the segment or page, or none from a replica's cache |

Requests are priced by size, as rmow-bench prices them (its docs/LESSONS.md, "Pricing latency"),
with Azure's append and ranged-read profiles.

## Invariants

| | Invariant | Why it holds |
|---|---|---|
| DI1 | An inline row group's bytes are its writer's, wherever they reside. | Records carry them verbatim; paging and export copy ranges. |
| DI2 | Footers, DVs and lineage chunks are projections: the same on every replica, and at every later version that keeps their file. | Replay derives them from applied records in landing order; serialization is canonical. |
| DI3 | A rejected or duplicate record lists no row group and deletes no position. | Projections fold only applied records. |
| DI4 | A record's deletes on a file land only if none of their positions was deleted from it since the record's read, and only at snapshot isolation. | [Concurrent deletes](#concurrent-deletes); the rule is stable under later records (S2). |
| DI5 | Every inline file a retained snapshot reaches resolves: each row group's residence is a segment not yet retired, or a page that exists. | Paging comes before the root that retires the segment (DI6). |
| DI6 | A data page is deleted only when no live row group resides in it. | Page GC by liveness, which inline manifests make exact. |
| DI7 | An inline path names one content. | Replay refuses restatement. |
| DI8 | Sealing leaves the table's logical view unchanged: rows, positions under DVs, row lineage. | The compaction map, the lineage projection, the sequence-number rule, Iceberg's validations. |
| DI9 | Replay never reads a data page. | Residences are positions; readers read pages. |

## Testing

The catalog's harnesses, extended; none of this exists.

- **Differential** (`TestInlineDifferentialProperties`): one schedule on an inline-data table and
  on one writing files must read alike under `TableViews.logical`. Concurrent disjoint deletes
  are the exception: there the reference is the logical view of both, applied.
- **Fault fuzzer.** Commits draw tiny row groups (one row, as its data files are one-byte
  objects), with concurrent updaters of one file. It checks that every file a snapshot reaches
  exists; for an inline file that check resolves through the overlay (DI5), and at the drain no
  data page may be unnamed (DI6).
- **Commit protocol** (`TestSegmentedCommitProtocol`): projections from records under short
  reads, void appends and late copies (DI2, DI3).
- **Rebase oracle.** A seal as R and as a window step, against Iceberg's retry; disjoint deletes
  as R, against the logical reference (DI4).
- **Interop.** rmow-bench's harness reads virtual files with Iceberg's generic and vectorized
  readers, and exported files with pyarrow and DuckDB.
- **Calibration** (`fuzz/mutants/data.sh`):
  - `dvoverlap`: admit overlapping deletes (DI4);
  - `dvserializable`: take the union under serializable isolation (DI4);
  - `rejectedlisted`: a rejected record's row group joins a footer (DI3);
  - `arrivalorder`: list row groups in a replica's read order, not landing order (DI2);
  - `retirebeforepage`: retire a segment before paging it (DI5);
  - `pagelive`: page GC deletes a page a live row group resides in (DI6);
  - `restate`: replay admits a restated path (DI7);
  - `sealdv`, `seallineage`, `sealseq`: a seal drops a DV, projects no lineage, or ignores the
    equality-delete rule (DI8).

## Plan

Inline manifests, which the design requires, are built (INLINE_MANIFESTS.md). The rest, in order:

| Stage | Work | Done when |
|---|---|---|
| 0. Spikes | Iceberg's generic and vectorized readers on a piece's virtual file with a canonical footer. On the real account, Put Block From URL with a range of an append blob into a block blob. A bytes field's offset from a frame's offset | each a recorded yes or no |
| 1. One-append commits | Buffers, records with row groups and positions, open files, projections, reads, the budget and eviction | differential and fault properties green |
| 2. Updates | The admission rule for concurrent deletes, with its refusal and oracle reference; cut copies of small regions | DI4 mutants caught; a hot row in a piece of its own after its first update |
| 3. Paging | Page-out at checkpoints, page GC, repacking, export | DI5 and DI6 oracles; their mutants caught |
| 4. Sealing | The base-offset map, the lineage projection, the sequence-number rule | rebase oracle; DI8 mutants caught |
| 5. Measure | catalog-bench: a single-process archetype of small commits and updates on the Azure profile, inline data against inline lists with files: commit latency, conflicts, replica read bytes, scan requests | numbers for the paper |

## Later

- **Commuting seals.** A delete that lands on a piece after a seal replaced it translates through
  the seal's map into the sealed file's DV, then meets the same overlap rule. A seal then never
  fails on a concurrent delete.
- **The skipping reader.** Iceberg's Parquet reader skips a row group that its DV covers whole,
  as rmow-bench's does (`DeletedRanges`: a range check on the bitmap's containers). It is a
  fork change for files of many row groups.
- **Statistics once.** A footer entry's chunk statistics and the manifest entry's bounds encode
  one set of values ([Footers](#footers)).
- **Packing.** A seal that merges small row groups, re-encoding them with DVs applied, as
  rmow-bench's region merge does. Its bytes go in the seal record.
- **Containers for distributed writers.** Tasks append whole files to a single-writer append blob
  beside the log, under the log's prefix, each append conditioned on its position. A record
  names the containers its files use.
  - A data floor in the checkpoint (the compactor's clock less a window such as 3 days) closes
    older containers. Replay refuses files of closed containers, and a reachability pass collects
    closed containers that no snapshot reaches.
  - Publishing appends one footer listing a container's live files, and commits a `RewriteFiles`
    with base-offset DVs.

  This keeps bytes that tasks write out of records, so no replica reads them.
- **The one-object log.** Records in the catalog object's tail are dropped by every replace, so a
  compaction pages first.
- **S3 Express** (offset-conditioned appends, 10,000 per object).

## Decisions

| | Decision | Why |
|---|---|---|
| ID1 | A small commit's record carries its row groups, its delete positions and its manifest entries, in one append. | Single-process writers hold the bytes. The budget bounds what every replica reads. |
| ID2 | Inline data requires inline manifests. | One write per commit; exact liveness; entries whose sizes and offsets are projections. |
| ID3 | Iceberg sees each record's row groups as a piece until a seal. | Iceberg data files are immutable. A file that grew under one path would change its entry each commit. Incremental scans would then miss its new rows or repeat its old ones, its one data sequence number would misapply equality deletes, and its new rows would have no row ids. |
| ID4 | No writer writes a footer or a whole DV. Replay projects both from the records that applied. | A cumulative structure that writers write makes their writes sequential (v4's manifest DV). Folding deltas keeps appends blind. The footer entry is about 44% of the writer's footer and page indexes ([Footers](#footers)). |
| ID5 | Deletes on one file merge when their positions are disjoint, at snapshot isolation. | Positions never move, so this is snapshot isolation's write rule at row granularity. A deliberate divergence from Iceberg's retry. |
| ID6 | An inline file keeps its writer's path, and replay maps it to a projection over residences. | Core unchanged; retries reuse the `DataFile`; paging and export change no table; old snapshots still read. |
| ID7 | Sealing is an optional rewrite that publishes an open file's prefix. | It writes no bytes, never gates retirement, and translates positions by base offsets. |
| ID8 | A segment's live row groups are paged out before the checkpoint that retires it, into pages in the log's page store. | Snapshot paging's order, applied to data. Table tools never list the store (rmow-bench's GC finding). |
| ID9 | Applying DVs is Iceberg's own compaction. | Seals and pages copy or list bytes, and never re-encode. |
| ID10 | Distributed writers write files. | Their bytes are in tasks. Containers are Later. |
| ID11 | Updates copy small regions, cut where they change, into pieces of one row group; large regions take DV positions. | rmow-bench: copies keep ranges disjoint for point reads, and make an update its own compaction. A DV keeps a large region's write small. |

## Open questions

1. **Liveness under snapshot paging.** A sealed snapshot block keeps its own pool, which replay
   never reads. The row groups its manifests reach must stay live. Should the root keep a pin per
   block?
2. **The budget,** per record and per catalog. It should be derived from what replicas can read,
   not fixed.
3. **Workers' credentials** for segments and pages.
4. **Eviction.** A table with resident files that crosses the inline-metadata bound must export
   them all at once. Should inline data stop short of that bound instead?
5. **State size.** Footer entries of row groups not yet paged are in every replica's state, at
   about 1.5 KB each at 16 columns. Is the budget enough to bound them?
6. **Sealing after commit.** Should a writer seal after its own commit, as it compacts after one
   (`fileio.catalog.compact.after.commit`)?
