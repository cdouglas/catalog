# The log format at a glance

This page maps the documents that specify the catalog's log and ties each part of it to what it
costs, as measured, so that a change to the format can be judged by what it saves. The documents
listed below are the specs of record; this page restates only enough to name the parts.

## Where the format is specified

| Layer | Documents | What they cover |
|---|---|---|
| The intention log, for any state machine on any provider | [LOG.md](LOG.md), schema `intentlog-core/src/main/proto/log.proto` | The `SharedLog` interface and what a provider must guarantee (P1–P6), the checkpoint and record envelope, replay, the committed set and its GC, the commit loop, compaction, providers |
| The log in one object | [ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md), [TAIL_READS.md](TAIL_READS.md) | The catalog file: header, checkpoint, appended records, each frame's trailer; commits on one object; why a read of the tail alone is sound |
| The log on Azure Append Blobs | [LOG_SEGMENTS.md](LOG_SEGMENTS.md), [AZURE_LOG.md](AZURE_LOG.md), [AZURE_LOG_FORMAT.md](AZURE_LOG_FORMAT.md) | The segmented log: a catalog object holding the checkpoint and the segments' Installs, records in segments (D1–D13, SG1–SG11); its requests on Azure; its format and protocol, for review |
| The log on Kafka | [KAFKA_LOG.md](KAFKA_LOG.md) | The stream log: a catalog object holding the checkpoint, records in a Kafka topic (K1–K16) |
| The catalog as a state machine | [SPEC.md](SPEC.md), schema `iceberg-fileio-catalog/src/main/proto/catalog.proto` | The catalog's checkpoint and intentions, worked examples, wire format, replay, verification rules |
| Each record, message and checkpoint entity | [manual/](manual/README.md) | A page per record: its fields byte by byte, where it applies, what it changes, an example, the code; generated tables checked by the build |
| Conflict encodings | [SPEC.md](SPEC.md) §"Conflict Encodings", [SPEC_TM.md](SPEC_TM.md) §"Late-bound fields", [manual/conflict/](manual/conflict/README.md) | Each encoding's witness, the state it keeps per table and what it admits beyond `lamport`; how a delta admitted on a newer version is finalized there |
| Inline table metadata | [SPEC_TM.md](SPEC_TM.md) | Codecs, when a commit sends a delta, full metadata or a pointer, the delta's structure, replay determinism |
| Inline manifest lists and manifests | [SPEC_ML.md](SPEC_ML.md), [INLINE_MANIFESTS.md](INLINE_MANIFESTS.md) | The manifest pool and per-snapshot lists, and how writers in different modes interoperate; small manifests' content held in the pool |
| Views and catalog transactions | [VIEWS.md](VIEWS.md), [CATALOG_TRANSACTIONS.md](CATALOG_TRANSACTIONS.md) | A view's records and checkpoint rows; a multi-table transaction's record and what it reads |
| Invariants and conflict matrices | [design.md](design.md) | I1–I13 (I11: a checkpoint is the replay of the log; I12: an encoding admits only what Iceberg's retry commits); pairs of operations under each encoding |
| Bytes | [format-explorer/](format-explorer/index.html) | A decoder of catalog files in the browser, with scenarios generated from the codecs |
| Paging | [COMMITTED_PAGING.md](COMMITTED_PAGING.md), [SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md) | The committed set's old ids and tables' old snapshots paged out of checkpoints |
| Settings | [CONFIGURATION.md](CONFIGURATION.md) | Every property the catalog reads, its default and its effect; which the catalog's first record fixes |
| Known costs and shortcuts | [errata.md](errata.md), [REPLAY_BENCH_RESULTS.md](REPLAY_BENCH_RESULTS.md), the lab's ingest pages | Commit knobs, windows and segment limits not derived from the store, inline-ML growth, commit ids' unbounded stamps, the record and checkpoint sizes not yet measured on production-like data |

## The parts

A log is a checkpoint and the records after it. On one object (`AtomicFileLog`) both are in the
catalog file: an 8-byte header, the checkpoint, then each record, each frame its length, its
message and a 20-byte trailer (the object's incarnation, the frame's offset, a CRC32C;
ATOMIC_FILE_LOG.md). On a log with checkpoints apart (the segmented and stream logs, and the
in-memory shared log) the records are the log's entries and a checkpoint is stored apart, the
state through a position.

```
LogCheckpoint                                  log.proto
  log_id                                       the log's UUIDv7
  through                                      the position it covers, on a log with checkpoints apart
  committed: CommittedTransactions             ids replay applied: those inside the admission
                                                 window as blocks, ~11 B each; older ones as pages
  state: Checkpoint                            catalog.proto
    namespaces, tables, views                  ids, versions, names, properties
    Table                                      a pointer table: its metadata file's location
    InlineTable                                an inline table:
      metadata                                   TableMetadata, structural codec (gzip at its fastest level)
      manifest_prefix, manifest_pool             every manifest its inline lists name, once each, with its ordinal
      snapshot_refs                              per snapshot, its list as ordinals, or as its parent's changed
      sealed_blocks                              old snapshots sealed into pages: names, roots, live ids
      conflict_state                             what the catalog's encoding keeps of the table
    conflict_encoding, snapshot_paging         the encoding, its bucket hash and counts; B and W

LogRecord                                      log.proto
  id                                           the commit's UUIDv7
  intention: Intention                         catalog.proto: the transaction's actions, e.g.
    UpdateTableInline                            a table commit:
      id, version, pinned                          the table, the version its writer read
      delta: TableMetadataDelta                    or full_metadata (a move to a metadata file
                                                     is UpdateTableLocation)
        AddSnapshot                                  id, parent, summary (CompactSummary), footprint
        SetSnapshotRef                               the branch it moves
        AddManifestDelta, RemoveManifestDelta        the snapshot's list against its parent's
        RemoveSnapshots, AddSchema, ...              other updates
  | advance_horizon: AdvanceHorizon            a GC of the committed set
  | page_out: PageOut                          the oldest inline block of ids sealed into its page
```

Replay folds each record onto the state in log order: it decodes the record, the catalog's
conflict encoding judges each table action where it lands (verify), and an admitted action
applies to the table's fields (`NativeDelta`, with the head updates through Iceberg's
`TableMetadata.Builder` on the table's head) and to the manifest pool and lists. A reader
publishes the state after a batch of records (builds it); a compaction encodes the state as a
checkpoint.

## What a record holds

The ingest benchmark's baseline capture (`cap-i1`: 16 writers on 16 tables, 85% merge appends,
5% fast appends, 5% validated overwrites, 5% compactions, an expiry every 5 s keeping 100
snapshots), decoded by the format explorer (`format-explorer/anatomy.mjs`, every 50th record;
lab source `anatomy`, view `record_groups`). A record is 241 B on average (p50 199 B, p90 398 B,
p99 743 B). It was 744 B (p50 470 B, p99 8.9 KB) before records named what they keep of their
parents, the largest being merges that named every manifest they removed, and 333 B (p50 271 B,
p99 1.1 KB) before they named manifests and snapshot ids as numbers (both 2026-10-29; columns i8
and i9, each build's own capture of the same workload, campaigns i8-shapes and i9-format).

| Part | Bytes per record (i10) | Share | i9 | i8 |
|---|---|---|---|---|
| The names of the manifests it adds: their UUIDs and numbers under the table's prefix (`ManifestFileEntry.manifest_uuid`, `manifest_number`), and the prefix's digest (`TableMetadataDelta.manifest_prefix_digest`) | 32 | 13% | 88 | 87 |
| Snapshot ids: the new snapshot's own and its parent's; before, written again in each manifest update and ref | 18 | 7% | 50 | 72 |
| The other fields of the manifests it adds: counts, sequence numbers, partition bounds | 41 | 17% | 42 | 41 |
| Summary counts (`CompactSummary`'s typed fields) | 37 | 16% | 37 | 26 |
| The record's id and framing | 23 | 9% | 23 | 23 |
| Summary entries beyond the counts (`extra`), now only those that differ from the parent's | 3 | 1% | 3 | 214 |
| The manifests it removes from its parent's list (`RemoveManifestDelta`), now by index | 3 | 1% | 3 | 191 |
| Everything else: refs, footprints, expiry's snapshot ids, update framing | 84 | 35% | 87 | 91 |

Before, two parts named what the state already held: the summary's entries that are the same in
every snapshot (`iceberg-version` alone is ~110 B), and each removed manifest's path, which is in
the parent's list. A snapshot now keeps its parent's extra entries (`inherits_parent_extra`,
SPEC_TM.md "Summaries") and names what it removes by index in the parent's list
(`parent_indices`, SPEC_ML.md). Across i8-shapes' seven workloads records shrank by 41% (fast
appends only, 457 to 270 B) to 71% (one table, 1,226 to 351 B, where merges remove many
manifests).

Two more parts were text or repeats of what Iceberg makes as numbers. A manifest's path is its
table's metadata directory, the same for every manifest the table's writers make, and a name
`SnapshotProducer` builds from the commit's UUID and a counter. An inline table now holds the
directory as its manifest prefix, and a manifest named under it is written as its UUID's 16 bytes
and its number (SPEC_ML.md); a delta states its prefix's CRC-32, and replay refuses one written
under another prefix. A delta that adds one snapshot leaves its id out of the updates that name
it: its ref, its manifest updates and the manifests it wrote (catalog.proto `AddManifestDelta`).
Together they took another 26% off every workload (campaign `i10-format`: fast appends 270 to
201 B, one table 351 to 260 B, transactions on four tables 595 to 441 B). Beyond the many small
fields of "everything else", the largest parts now are the new manifests' counts and bounds, the
summary's counts, and the record's own id.

A summary's totals and an inline list's `manifests-created` and `manifests-kept` follow from the
table where the record lands, and a record states one only where the summary differs from what
replay derives on its base (SPEC_TM.md "Derived counts"). On the u1 captures (AWS, 2026-12-04;
210,845 records with a snapshot) no snapshot stated any: 21 B off every record (9.7%, p50 191 to
170 B). On cap-i1 and the i8-shapes captures, whose records this build no longer replays, their
fields give 24 B (7.4%) and 18 to 25 B (2.4% for transactions on four tables, 7.7 to 10.1% for
the others); on generated logs with production-sized totals (1.5 TB a table), 31 to 34 B
(10 to 12%).

## What a checkpoint holds

The checkpoint at the end of the capture, from the ingest benchmark's breakdown
(`compactions.jsonl`; campaign `i14-summary`, 2026-12-09, the baseline workload's capture made
again on that build, 184,300 records in):

| Part | Bytes | Share of the state |
|---|---|---|
| Manifest pools (4,130 manifests, about 59 B each: a name is its UUID and number under its table's prefix) | 242 KB | 54% |
| Manifest lists (2,890 snapshots, about 19 B each: a list as its changes from its parent's, by pool ordinal) | 55 KB | 12% |
| Inline table metadata (16 tables, about 8 KB each at about 181 snapshots each: about 45 B a snapshot) | 129 KB | 29% |
| Conflict state, namespaces, pointer tables, the rest | 24 KB | 5% |
| **The state** | **449 KB** | |
| The whole committed set: rate × retention ids at about 11 B each | 2 MB at 100 records/s, 20 MB at 1,000 (30 minutes) | |

A pool entry was about 108 B (i8-shapes, i9-format), mostly its path; named under its table's
prefix it is about 59 B, in every workload. A table's inline metadata was about 65 B a snapshot
before the structural codec wrote snapshot summaries as a block's keys, shapes and columns
(`SummaryBlock`): 176 KB for 2,729 snapshots on a capture of the same workload. At 1,000
records/s the whole committed set would be 98% of the checkpoint; without it, the pools and lists
are 66%. A checkpoint holds inline only the ids inside the admission window (5 minutes), and
names pages for the older ones while the inline set exceeds its threshold (1 MiB;
[COMMITTED_PAGING.md](COMMITTED_PAGING.md)): at 1,000 commits a second, the set was 3.4 MB of a
4.1 MB checkpoint at the median compaction (ingest campaign `i11-paging`).

## What replay costs

Measured 2026-10-28, on that day's build: the committed set whole in the checkpoint, and replay
applying snapshots, refs and properties to a table's fields and every other update through
Iceberg's builder. One thread, no storage (`IngestFoldBench`, JMH, the capture with its ids
retimed to 1,000 records/s and the committed set at its steady state for 30 minutes):

| | Ids in order, evenly spaced | Ids as commits mint them (Poisson landings, lognormal lateness, clock skew) |
|---|---|---|
| Publishing after every record | 22.0k ± 1.1k records/s | 15.6k ± 1.1k |
| Publishing after 64 records | 27.1k ± 7.4k | 25.3k ± 11.9k |

Where the time goes, publishing after 64 records with modeled ids (async-profiler,
`IngestFoldBench.fold`, each sample counted once, in the first of these it falls in):

| Phase | Share | What it is |
|---|---|---|
| Apply: new snapshots' lists | 19% | `NewSnapshotManifests`: a snapshot's list built from its parent's, less what it removes, plus what it adds |
| Apply: the table's fields | 18% | `NativeDelta`: snapshots, refs and properties applied to the table's fields |
| Apply: expiry | 9% | `removeSnapshotManifests`: an expiry's removal of lists and of the pool entries no list names (2% of records) |
| Apply: other | 9% | Iceberg's builder for what `NativeDelta` does not cover, the action's bookkeeping |
| Verify: finalization | 9% | `Landing.unmergeable`: whether a delta on a changed table can be finalized there |
| Verify: the encoding | 8% | manifest-window's witness and its judge over the window of manifests |
| Verify: what the delta changes | 8% | `TableChange.of`, which the judge, the observation and the finalization each need |
| Decode | 12% | the delta (8%), the record's envelope and intention (3%) |
| The committed set | 7% | late ids merged with the entries newer than them |
| Publishing, the loop | 2% | building the state after a batch |

A compaction encodes the state and the committed set on the same thread: 29 ms with the 20 MB set
for 1,000 records/s, 21 ms with the 2 MB one for 100 records/s; a reader decodes the checkpoint in
10 ms and 6.6 ms. With a compaction every 100 records, one thread ingests 3,074 records/s (2,861
with modeled ids) at 1,000 records/s, 4,037 at 100 (campaign `i7-retention`).

Where an encode's time goes:

- **The committed set.** Encoding the state 20,000 records into the capture with the 20 MB set
  takes 15.5 ms (`IngestFoldBench.encode`), 6.3 ms without it. With the set, 58% of the encode is
  the set: 19% concatenating its runs into the `CommittedTransactions` body, and 39% copying that
  body into the checkpoint's envelope.
- **The state, its tables' metadata already encoded,** as a compaction finds the tables no record
  changed since the last one:
  - the manifest lists are 49%, a third of that looking up each manifest's index in the pool by
    its path;
  - the pool's entries are 14%;
  - the rest is varints and copies.
- **The tables changed since the last checkpoint** are encoded again in a compaction proper. With
  one every 100 records (campaign `i6-compaction`, cbe9410's profile), gzip of the inline metadata
  is about 30% of the encode, the structural snapshots block 14%, and the pools and lists 18%.

The record formats of 2026-10-29 (records naming summary entries a snapshot shares with its
parent and removed manifests by index in the parent's list; then manifests named by UUID and
number under their table's prefix, and a delta's one new snapshot's id written once) were timed
side by side with the format before them (JMH `IngestFoldBench` on havoc, campaign `j1-fold`,
each build on its own capture of the same workload, steady set, batches of 64). Replay was within
JMH's error of the old format's in six of the seven workloads (one table 15% faster, at the edge
of the error: removals by index). On merge2, whose lists hold one or two manifests so that a
record's fixed costs dominate, j1-fold measured it 35% slower beside two other runs and a fuzz
round; alone, with three forks, 16% slower (37.2k to 31.2k records/s). Most of that was the
table's metadata log, up to 100 entries copied for every record, which cost more as the new
records changed what else replay touched (memory stalls: a lookup made faster, or a step skipped
outright, moved the time to the next one). Replay extends the log in place (`Window`), which
brings merge2 back to 37.2k and leaves the baseline workload within its forks' noise (-1% over
four runs); a lazier summary or skipping the reference checks gained nothing measurable. With a
compaction every 100 records, the three formats ingest within 5% of each other (campaign
`h1-shapes`).

## How it grows

| Part | Grows with | Cost now |
|---|---|---|
| A record | the commit's changes: the manifests it adds, its snapshot's summary | 241 B on average |
| The committed set | rate × admission window inline, older ids in pages | about 11 B per id |
| A table's manifest pool | its live manifests | about 59 B per manifest (108 B with paths as text) |
| A table's lists | its retained snapshots × the manifests they change | about 19 B per snapshot here |
| A table's inline metadata | its retained snapshots, schemas and specs | about 45 B per snapshot |
| A fold | the records folded | 40–65 µs per record |
| A fresh read | the checkpoint, plus the records after it | decode 6.6–10 ms here, plus the tail's fold |

## Where to improve it

In order of what the measurements say each would save:

- **Records** (the bytes every append and every read of the tail carries):
  - refs as the common case: `SetSnapshotRef`'s `ref_type` and `ref_name` are text, `branch`
    and `main` in nearly every record (14 B, 6%);
  - a validated commit's row filter, Iceberg's expression JSON (`FootprintCheck.filter`; 10 B
    per record on average, from the 5% of records that validate);
  - the delta's `last_updated_ms` as a varint of the epoch (7 B), where the snapshot's timestamp
    is already a small delta from it.
- **Replay** (the fold's profile above, of 2026-10-28):
  - a snapshot's list built without copying its parent's (19%);
  - `TableChange.of` computed once per action, not by each of its users;
  - expiry's list cleanup by reference counts instead of a scan of every list (9% for 2% of the
    records);
  - the cost in a fold of deriving a summary's counts where a record lands (SPEC_TM.md "Derived
    counts"), not yet measured (`IngestFoldBench`).
- **Encoding a checkpoint:** lists kept as pool indices, so a checkpoint writes them without
  looking each manifest up by its path (a sixth of the state's encode); the committed set
  written into the envelope without a copy.
- **Late ids:** keeping the newest few seconds of the committed set unpacked, so that an id older
  than the newest lands without a merge (29% of the fold, publishing after every record).
- **Compaction off the ingest thread:** not a format change. Any replica's checkpoint at a
  position is the same (I11), so a worker can encode a published state while the fold goes on.
