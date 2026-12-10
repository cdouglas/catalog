# What the numbers mean

Results of the multi-writer contention driver (`bench/run.sh`,
`iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/contention/`). Each run is one
configuration (`runs.params`, promoted columns in `runs`) run once: writers commit Iceberg operations
to tables of one `FileIOCatalog` over an in-memory store whose requests take a provider's latency.

## The store

- Latencies are endive's provider profiles (`StoreProfile`, from `endive/endive/providers/*.toml`):
  lognormal, floored. A GET or PUT is about a base plus a cost per MiB (endive's read cost per MiB is
  0: a large catalog read costs no more than a small one, which flatters big catalogs). A CAS is
  no faster than a PUT of its bytes. A conditional append has a landing latency and, when it loses
  its race, a failure latency (Azure's is about 2 s).
- The store answers a lookup (a HEAD), a GET and a conditional write halfway through its latency
  (endive's split), so writers race for the catalog object as they would over a network. Until
  errata D24's fix (fileio 5a577d7) a lookup saw the store at its end and a GET at its
  start, which favoured probes over tail reads wherever the commit loop set the limit.
- `s3` and `gcp` have no conditional append: the catalog compacts (CASes the whole object) on every
  commit there.
- `time_scale` scales every latency (1 = as measured).
- The dev box's monotonic clock may run slow (WSL, about 10%); durations are in its time, sleeps and
  measurements alike.

## The writers

- Each writer is a thread with its own `FileIOCatalog` instance (as each would be a process).
- Closed load (`arrival_rate` = 0): `writers` threads, each running one operation after another
  with an exponential think time of mean `think_ms`.
- Open load (`arrival_rate` > 0, per second): Poisson arrivals wait in a queue for one of
  `max_inflight` writers; `queue_ms` is the wait, and `latency_ms` includes it.
- Each operation loads the table, waits out its job's runtime (`runtime_ms` by kind, lognormal with
  `runtime_sigma`), then commits. Fast appends refresh the table when they commit (Iceberg's
  `apply`), so their runtime only paces the writer; validated operations validate from the
  snapshot the job read, so their runtime is their conflict window.
- Iceberg's commit retry is on (`retry_num`, default 4, with its backoff from `retry_min_wait_ms`).
- Tables: `tables` of them, created with `table_properties` (Iceberg's table properties, e.g.
  `commit.manifest.min-count-to-merge`, which sets how many manifests a merge append removes and
  writes); an operation's table is uniform or Zipf (`table_dist`, `table_zipf_alpha`, apart from
  the partitions' `zipf_alpha` since 2026-10-28).
- Operation kinds added 2026-10-28:
  - `catalog_txn`: a serializable catalog transaction that fast-appends (merge-appends with
    `txn_merge`) one file per partition into each of several tables, chosen as `table_dist`
    chooses them: `txn_tables`, or with `txn_tables_dist` exponential a draw of that mean,
    rounded down, from 1 to `txn_tables_max` (YCSB catalog-bench's is exponential of mean 1.6,
    at most 8). One record, whatever its width. The catalog does not retry a transaction that
    conflicts (errata D12), so the driver does, `retry_num` times with Iceberg's backoff, staging
    it afresh on each; a row's `tables` lists them (`table` is the first).
  - `schema`: a column added, or the oldest added dropped once a table has eight. Iceberg commits
    a schema change once, with no retry of its own: one that conflicts ends `retries_exhausted`.
- A maintenance thread expires all but the last `expire_retain` snapshots every `expire_every_s`
  (kind `expire`), keeping tables at a steady size; with `expire_older_than_s` (added after the
  p5 campaign; 0, its default, expires every snapshot but those) only snapshots older than that.
  A validated operation whose starting snapshot expires during its job fails Iceberg's validation
  ("Cannot determine history"): with 50 snapshots kept, at 10+ commits/s the history is shorter
  than a 5 s compaction.
- `expiry_merge` (added 2026-11-17 with errata D17's fix; default true): an expiry lands on a table
  changed since its read, removing what it chose on its base, under `concern-vector` and the
  encodings built on it; false holds it to the version it read, as replay held every expiry in
  the runs before (the key's earlier value, so those runs keep their hashes; a configuration that
  leaves it at true hashes anew). Campaign `d17-expiry` is the A/B.

## `ops` (one row per operation)

- `measured`: started after the warmup and before the end. Count throughput over measured rows and
  `duration_s`.
- `outcome`:
  - `committed`;
  - `validation_failed`: a real conflict (Iceberg's validation found a conflicting commit);
  - `retries_exhausted`: every attempt conflicted (`CommitFailedException` after `retry_num`
    retries; at once for a `schema` change);
  - `unknown`;
  - `nothing_to_do` (a compaction of a partition with one file);
  - `error`;
  - `dropped` (open load: the arrival queue was full).
- `catalog_commits`, `conflicts`, `rejected`, `unknown`, `attempts`: the operation's commits to the
  catalog by outcome (`CatalogLog.counts`). A conflict is a record replay did not apply where it
  landed, which Iceberg's retry then redid on a fresh read: one more attempt.
  - Conflicts in a committed operation are false positives: the retry repaired them.
  - An operation that ends `validation_failed` after conflicts saw a real one.
- Times, in ms from the run's start: `arrived_ms`, `started_ms` and `ended_ms`. Durations:
  `queue_ms`, `runtime_ms`, `commit_ms` (from the end of the runtime to the end) and `latency_ms`
  (arrival to end).
- `conflict_reasons` (since 2026-10-30): the operation's conflicts by reason, as replay (or the
  commit loop, on a fresh read before writing) explained each: `"<category>: <detail>"`, the first
  thing the record read that changed since its writer's read (`concern: properties`, `concern:
  snapshot removal`, `ref: advanced`, `partition: data files added`, `window: data files added in
  its checks' scope`), why its witness was the table's whole version (`whole: lamport`, `whole:
  removes snapshots`, `whole: commit once: a schema change`, `whole: pinned (a catalog
  transaction's table)`, `whole: a read pin`, `whole: full metadata`, `whole: a pointer table`), or
  why a record the encoding admitted could not merge (`merge: <Landing's reason>`), or, for a
  catalog transaction, what changed of a table it read, which its commit's read check found on a
  fresh read before writing anything (`read: advanced by append`, `read: advanced by replace`,
  `read: advanced by append+replace`: the operations of the snapshots its ref advanced by;
  `read: reset`, `read: removed`, `read: dropped`, `read: replaced`, `read: version`; since
  2026-11-16, before which the check counted no conflict). View
  `conflict_reasons`, one row per operation and reason. Encoding-specific: under `lamport` every
  conflict is `whole: lamport`.
- `txn_failures` (catalog transactions, since 2026-10-30): why each attempt failed. `catalog: its
  record conflicted` (its reason is in `conflict_reasons`), `read: a table it read changed`
  (serializable: `LogCatalog.commitTransaction`'s read check, before anything is written; its
  reason, `read: ...`, is in `conflict_reasons`), or another check before the catalog wrote
  anything, which no encoding sees: `requirement: ...` (the commits' requirements, e.g. `branch
  main has changed`). Runs before 2026-11-16 name the read check `isolation: a table it read
  changed` or `pin: a table it writes changed (D12)`, with no reason. View `txn_failures`.
  `txn_isolation` (default serializable) sets the isolation level.
- `cpu_ms`: the writer thread's CPU for the operation. Iceberg's worker pool (manifest writes) is
  not in it.
- Requests the writer thread made:
  - `heads`, `gets`, `puts`;
  - `cas_landed`, `cas_lost`, `appends_landed`, `appends_lost`;
  - `bytes_read`, `bytes_written`, `catalog_bytes_read`;
  - `store_wait_ms`.

  Manifest writes run on Iceberg's worker pool, so a writer's `puts` miss them; the run's totals in
  `manifest.json` (`summary.requests`) count every thread.

## `samples` (the catalog object, every `sample_every_ms`)

`catalog_bytes`, `checkpoint_bytes`, `records` (intention records after the checkpoint),
`objects` (in the store) and `heap_used`.

## The host

- `run_cpu` (views/30_flags.sql): the driver's process CPU over the run, per CPU the JVM saw.
  Above 60% (`cpu_bound`), the writers queued for the host's CPUs, which writers on their own
  machines would not: such a run measured the host as much as the protocol. havoc's shards had 4
  CPUs each in the p5 campaign; at 16 and 32 writers the merging encodings were CPU-bound there.
- A writer's CPU per operation grows with the catalog object, which grows with the table: fast
  appends never merge manifests, and an inline-ML checkpoint holds each snapshot's list of
  manifests (snapshots x manifests). A run that commits faster ends with a larger object. A
  compaction (a merging snapshot producer) merges manifests, which keeps the object small.

## The ingest benchmark (source `ingest`)

- A run replays a log the contention driver captured (`capture_log`: every record its writers'
  commits landed, in order, with no store latency) on one thread, with no storage: what an ingest
  service that tails the log would do, as fast as it can. The capture is real Iceberg writers'
  records (deltas, footprints, merges, rejections), cached under `bench/results/captures/`.
- The log's ids are retimed to `rate` records/s; the rate matters only through the committed set,
  which holds every id within `retention_s` (the catalog's default: 6 h until 2026-10-28, which
  campaigns i1-i6 ran with and their configs pin; 30 min since). `prefill` starts the set at its
  steady state for the rate (rate x retention ids), so a short log measures a long-running
  catalog's set: at 1,000 records/s that is 21.6 million ids at 6 h, 1.8 million at 30 min.
- How the ids are timed (since 2026-10-28; i1-i7 pin the old way, `arrivals` uniform with no
  lateness or skew): records land as a Poisson process at the rate, and an id's time is its
  landing less a lognormal lateness (`lateness_p50_ms` 585, `lateness_p99_ms` 2,980: a fast
  append's latency with 16 writers on s3x under manifest-window, c8-fold, which bounds a commit's
  from above) plus one of `clocks` writer clocks' offset (`clock_skew_ms` 10). Ids then reach the
  committed set out of order, as in production; with uniform timing every id is newer than all the
  set holds, its cheapest case. JMH (IngestFoldBench, 30-min steady set, 1,000/s): publishing after
  every record 15.6k records/s modeled against 22.0k uniform; in batches of 64, within noise.
- `batch` is the records folded before the state is built (published): a tailing reader's read.
  Building copies what the batch changed, and rewrites the committed set (its packed bytes) once
  per batch, so its cost per record falls with the batch.
- `windows.records_s` is ingest alone; `compact_ms` is the run's own compactions (GC record and the
  checkpoint encoded, then discarded), which a writer, not the reader, pays in the catalog. A
  batch ends where a compaction is due (`compact_every`; 0: none).
- Timings are one thread's wall-clock on the dev box (16 threads): run nothing else alongside.
- `rejected`, `rejection_reasons` (summary, since 2026-10-30): the capture's records replay
  rejected, by reason (as `conflict_reasons`), from one more replay of the log as captured. These
  are the writers' conflicts that landed: on a store with conditional append a writer that lost a
  race resends its record at the new tail and replay rejects it there; on a CAS-only store the
  commit loop verifies on its fresh read and writes nothing, so none land. Attempts that failed a
  client-side check (`txn_failures` other than `catalog:`) never reach the log either. View
  `ingest_rejections`.
- `committed` (summary, param): `keep` (the set as the catalog keeps it), `discard` (no ids: what
  the set costs), or `page` (since 2026-11-05, branch `committed-paging`): each compaction also
  pages, after its GC, the oldest blocks older than `admission_s` while the inline set exceeds
  `page_threshold_bytes`, as the runtime does (docs/COMMITTED_PAGING.md). Its compactions carry
  `pages_sealed` (by this compaction), `pages` (referenced after it: in the store), `page_bytes`
  (the bodies this compaction encoded and discarded, not those at rest: 0 in a compaction that
  sealed none) and `inline_ids_bytes`; since 2026-12-09 also `pages_dropped` (by its GC record,
  which a compactor deletes) and `committed_page_bytes` (the bytes of the pages its checkpoint
  names: at rest in the store). View `ingest_checkpoints` has `committed_page_bytes` for earlier
  runs too where no GC record has dropped a page (the bytes of every page put so far), else null.
  The first compaction of a prefilled run seals the prefill's blocks older than A at once (35 at
  1,000/s: its encode is the run's slowest). Campaign `i11-paging`.
- `snapshot_paging` (param, since 2026-12-08): `log` (the log's own snapshot paging, which its
  checkpoint or first record fixed: a trace's or capture's `snapshot_block` and `snapshot_window`)
  or `off`: the same records replayed onto the log's checkpoint with block 0, as a catalog created
  without paging holds them (refused for a checkpoint that sealed a block). It stands for a log
  generated without paging where its writers' records do not depend on their paging, as commits on
  a branch's head do not: on a 10k-entry trace of u4's workload that sealed from the start (block
  16, window 32), the trace generated without paging and the paged one ingested with `off` agreed
  byte for byte in every compaction's committed set, lists, pool and conflict state, and within 1%
  in metadata. View `ingest_paging` says what paged each run's checkpoints (`on`: both, `off`:
  neither, else `snapshots` or `committed`); `ingest_checkpoints` is every compaction's checkpoint,
  whole and in parts, by records ingested and paging, with the pages at rest beside it and the
  run's workload (`expiry`, `ids_s`): paper u4's Figure 6b, campaign `u4x`.
- `compact_at` (param, since 2026-12-09): the positions (records ingested, comma-separated) at
  which a run compacts instead of every `compact_every` records; batches end there. For an unpaged
  run it writes, at each, the checkpoint a compaction every 1,000 records writes, byte for byte
  (campaign `u4x-checks`), so an unpaged arm read at a few points need not encode its growing
  checkpoint a thousand times (u4's unpaged arm: 3.4 of its 3.7 h). A paged run's pages depend on
  when it compacts (each compaction seals and puts them): compact paged runs every 1,000. Its
  windows' rates are not comparable to other runs'.
- `checkpoint_sha256` (compactions, since 2026-12-09): the SHA-256 of the checkpoint, computed
  outside the timed encode, so two runs' checkpoints at a position compare byte for byte.
- A checkpoint's bytes depend on the log alone, but for the snapshots' timestamps, which are the
  generator's (or capture's) clock: two generations of one trace configuration differ in
  `inline_metadata` by under 1%, and so do the paging arms below the window (8 bytes: the setting).
- Captures and traces before `capture_format` 6 (2026-12-10) are unreadable on the
  snapshot-summary wire format's build and later: their checkpoints hold inline tables in
  structural format 2, which replay refuses (`Unsupported structural inline-TM format_version`).
  The format is in every capture's and trace's hash, so a run on a later build makes its own
  rather than fail on a cached one; their runs stay in the lab as they ran.
- Captures before `capture_format` 5 (2026-12-02) hold some records twice: a compaction after a
  commit that lost its race to appends is sent again with the records that beat it copied in
  front of its own, and the driver kept them both as the appends they were and as the replace's
  (`cap-i1-57ef34a665cd`: 13,782 of 180,643 records, 7.6%, in runs of 4-19). Replay skips a copy
  as committed, so those runs' end states and `rejected` stand, but `records`, `record_bytes`,
  `records_s` and `goodput_s` count every copy (a skip, far cheaper than a fold): their rates are
  high by up to about the copies' share. The driver's summary has reported `captured_copies`
  (the copies it left out) since.
- `i1-ingest` and `i2-compaction` ran before the pass checked `max_ingest_s` per batch: it checked
  at the end of a window (2,000 records), so their slowest runs overran it (1,000 records/s
  prefilled, batch 1: 1,729 s for one window). Their windows are measured alike.

## The log benchmark: generated traces (since 2026-10-30)

ContentionBench measures the log's contents, not the storage under it (a separate catalog
benchmark will measure storage latency and other catalogs). Its traces come from the log generator
(`LogTrace`, an ingest run's `generate` instead of `capture`; bench/results/traces/<label>-<hash>/):

- Writers are threads, each a `LogCatalog` of its own over one in-memory shared log (appends land
  unconditionally), taking turns as a seeded `Scheduler` picks them, one at a time, at each read
  and append of the log and at a job's work. No storage latency, no clock: logical time is the
  scheduler's steps, and a trace depends on its configuration and seed alone (`TestLogTrace`).
- An entry's window is the entries other writers landed between its writer's read of the log and
  its append (`windows` per op, `mean_window` per trace). `writers` (in flight), `runtime_steps`
  (a job's work between its read of a table and its commit, by kind) and `commit_steps` widen it.
  With 8 writers and no runtime the mean window is about 1.3 entries: each op takes 3-4 read turns
  per append.
- Contended trace (`oracle` false): replay judges each entry where it lands; a rejected entry stays
  in the log, and Iceberg's retry (or a transaction's job) adds another. Oracle trace (`oracle`
  true): an entry lands only if it applies at the tail (judged first, refused otherwise, and
  restaged by Iceberg's retry): every entry is a committed operation, judged by the encoding as
  the contended trace's are. Under `lamport` that means only fresh entries.
- Summary: `entries`, `rejected` and `rejection_reasons` (as `conflict_reasons`), `refused` and
  `refusal_reasons` (oracle), `outcomes` by kind, `steps`, `mean_window`. ops.jsonl: per op its
  entries, windows, conflicts and refusals by reason, and a transaction's `txn_failures` (attempts
  that never produced an entry: client-side checks).
- Ingested (`IngestRun`): `records_s`, and `goodput_s`, the entries that applied per second of
  ingest (every operation is one entry). A short fold (20k records: under a second) is noisy:
  compare with JMH over the traces (havoc `run.sh jmh` finds traces/ as captures/; the October
  folds are archived with bench/results/jmh, and no view reads them).
- The oracle trace's fold rate is not a ceiling on the contended trace's goodput where an entry's
  cost grows with the state (inline manifest lists that fast appends lengthen): a contended trace
  that applies half its entries ends with half the snapshots, and folds each applied entry more
  cheaply (g1: lamport's contended fast-append trace at 16 writers outran its oracle trace). The
  log's efficiency (applied / landed: `trace_ingest`) is what an encoding buys; compare fold costs
  at equal state.
- View `trace_ingest`: one row per ingest run of a trace (workload `trace_label`, encoding, oracle,
  writers; the generator's entries, rejected, refused, mean window; the ingest's rates).
- `generator` (since 2026-12-09; null before, `turns`): `single` makes an oracle trace of one
  writer on one thread, with no scheduler and no tail: each operation stages on the handle and
  replica the writer holds, the log's tail, so every entry applies, and the writer folds only its
  own records. One replay of the whole trace at the end must reach the writer's state with nothing
  rejected (summary `verified`, `generate_s`, `verify_s`). Its entries are the turns generator's
  with `writers` 1, size for size (10k entries of u4's workload: 1,969,867 bytes from both, and from
  the single writer with paging on or off). timeline.jsonl: per 1,000 entries the seconds since the
  generator started, the heap, and with a simulated clock or expiries `sim_s` and `snapshots` (the
  tables' live snapshots). Lab column `trace_generator`. It is no faster than four writers taking
  turns: the cost of an entry is the writer's commit on a table whose history grows, not the turns.
  On the dev box, u4's workload (16 tables, no expiry) took 29 s for 10k entries and 421 s for
  100k with the writer paging snapshots at the catalog's defaults (518 s without: unpaged, every
  load walks every inline snapshot), against 33 s and 442 s for the turns generator's four writers;
  an entry cost 2.2 ms at 10k and 5.8 ms at 100k, growing with each table's depth (the snapshot log
  every TableMetadata carries and the codec replays, sealing, the manifest pool). With expiries
  bounding the history (1 commit a simulated second a table, expiring every 300 s what is older
  than 900 s but the last 50: about 1,040 snapshots a table) it stays at about 2.6 ms an entry
  from 20k entries to 100k, and creeps to about 3.4 ms by 1M (u4x-1m: 52 min, its live snapshots
  flat at about 16.6k) with what the trace itself accumulates, the writer never compacting: every
  id in its replica's committed set and intention ids, and the trace's entries on the heap.
- The single writer's simulated clock (`sim_rate` above 0; `sim_rate_per`, `sim_arrivals`,
  `sim_lateness_p50_ms`/`_p99_ms`, `sim_clocks`, `sim_clock_skew_ms`, `sim_start_ms`, documented in
  `LogTrace.DEFAULTS`) draws each record's id time as the ingest benchmark draws one (its landing
  at the rate, less a lognormal lateness, plus one of several clocks' offsets), so ids spread as a
  run at that rate would. Ingest such a trace at `rate` 0, its ids as drawn (IngestBench refuses
  another rate, and a prefill): the committed set's retention and admission window then see the
  simulated times; snapshot paging seals by count and sees none. The snapshots' own timestamps,
  inside the records, are still Iceberg's, from the system clock: an expiry by age judges each
  snapshot by the simulated time of the commit that added it, kept by the generator
  (`SimulatedExpiry`: Iceberg's retention rules on those times, held to Iceberg's own on real
  timestamps by `TestSimulatedExpiry`), and Iceberg expires exactly the ids chosen. The timestamps'
  encoded deltas follow the generator's pace, not the simulated rate: a byte or two a snapshot.
- Expiries (`expire_every`, `expire_every_unit`, `expire_retain`, `expire_older_than_s`): every
  `expire_every` trace entries for every table (`entries`, as before), or, in the single writer,
  every `expire_every` of a table's own commits (`commits`) or simulated seconds (`sim_s`, each
  table on a phase drawn in the first period); each expires the table's snapshots older than
  `expire_older_than_s` on the simulated clock (0: any age) but its last `expire_retain`. ops.jsonl's
  expiry rows carry `expired` and `cutoff_ms`; the summary `expired`.
- `rewrite` (since 2026-12-09; lab column `trace_rewrite`): a trace made by rewriting the trace its
  configuration less the key generates (the same label, its own hash; its manifest's `rewrite_of`
  names the source). `strip-expiries` (`TraceRewrite`) drops a single writer's expiries and
  renumbers each later update of their tables one version lower per expiry dropped before it: a
  single writer stages every record on the state the records before it reached, so a record after
  an expiry names only what the table also has without it. It refuses what it cannot renumber
  exactly (actions but inline updates, full metadata, brought-back snapshots or a pin past a
  dropped expiry) and verifies the rewrite: its replay rejects nothing, and each table holds the
  source's snapshots as they are there plus exactly those the expiries removed, with the same refs,
  schemas, specs, properties and numbering. Checked against a generation expiring nothing in
  `u4x-checks`. `IngestBench --traces-only` makes traces and rewrites and stops.
- Generation is single-threaded by design (about 18 ms per entry on the dev box, mostly Iceberg's
  commit and refresh), so a campaign's traces run in parallel. Writers write and scan manifests on
  the calling thread (`Operations.MANIFESTS`): Iceberg polls a worker pool's futures every 10 ms.

## Record anatomy (source `anatomy`, fact `record_fields`, view `record_groups`)

- One run per capture (`docs/format-explorer/anatomy.mjs`): every Nth record (`config.every`,
  50 so far) decoded alone by the format explorer, bytes summed by leaf field's schema path, a
  field's tag and length included in it. `count` is occurrences of the field; a map's entries are
  split by key. Deterministic: rerunning over the same capture and format gives the same rows.
- An anatomy run's `config_hash` is its capture's; ingest runs promote theirs as `capture_hash`.
  The baseline's ingest runs name it `83601d8d3621` (the hash before new default keys changed it;
  the capture is the same, `cap-i1-b26a3a9fc131`), so join the baseline by label.
- A capture is in the format of the commit that captured it: after a format change, capture
  again (and give the captures a new hash) before decoding or ingesting.

## Known runs

- The p5 campaign (c1-c6, 2026-10-27, havoc, 8 shards of 4 CPUs) ran fileio-catalog 2afeb46 (its
  manifests' git_sha; rebased since as d85309b): before the backoff after a lost race, with
  lamport the default. CPU-bound at 16 and 32 writers (`run_cpu`). Superseded by p6.
- The p6 campaign (c1-c7 and c2r, 2026-10-27, havoc, 6 shards of 16 CPUs) ran 8636dda: the code
  merged, manifest-window the catalog's default (the campaigns name their encodings), the backoff
  after a lost race (20 ms unless `race_min_wait_ms` says otherwise).

- `c8-fold` (2026-10-27, havoc, 3 shards of 16 CPUs per build, both builds at once) runs c1's grid
  on 4e65a65 (before replay folded a read onto a replica) and 56facd8 (after), at the defaults of
  4e65a65 (100 ms backoff); tell the builds apart by `git_sha`. Both builds' runs are canonical:
  a page that reads the campaign must split them.

- `i8-shapes` (2026-10-28, 1e86cf5) and `i9-format` (2026-10-29) ingest the same seven workloads,
  i9's captured anew in the record format where a snapshot keeps its parent's summary entries and
  names removed manifests by index (`capture_format` 2). i9's first ingests (dd84699) resolved a
  summary's parent entries three times per snapshot and are superseded by a8bde7b's, on the same
  captures. The two campaigns replay different logs (another capture of the same workload), and a
  fold-only run lasts 1-4 s, so their fold rates differ by the log and the JIT as much as by the
  code: compare replay across formats with JMH (IngestFoldBench), each code on its own capture.
  Record bytes (source `anatomy`) and the runs with compactions compare directly.

- `i10-format` (2026-10-29, 32b408f) captures the seven workloads again in the format where a
  delta's one new snapshot's id is written once and manifests are named by UUID and number under
  their table's prefix (`capture_format` 3). It ran on a laptop that slept during some captures
  and ingests: its record bytes and checkpoint breakdowns compare with i8's and i9's, its
  timings do not. `h1-shapes` reruns the three builds side by side on havoc for the timings.

- `h1-shapes` (2026-10-30, havoc) runs i8-shapes' seven workloads on three builds at once, each
  capturing its own logs: i8 (1e86cf5), i9 (343f37b), i10 (03ab333); tell them apart by
  `git_sha`. Each build ran in one container (16 CPUs, 6g heap, 12g limit) beside a fuzz round.
  A first pass (not copied) lost i8's container to an 8g limit at its 13th run; these runs are
  the second pass, which reused the first pass's captures and ran only the ingests. Captures of
  one workload hold about the same records in every build (e.g. merge2 88.0-88.7k), so the
  builds compare. Fold-only runs last 6-15 s: compare replay with `j1-fold`.
- `j1-fold` (2026-10-30, havoc) is JMH IngestFoldBench.fold over each build's h1 captures, one
  JSON per build (source `jmh`, run ids `jmh/j1-<build>`; the capture is in `params['log']`).
  The secondary metric `records` is records/s, `score_error` a 99.9% half-interval.

- `c9-txn` (configured 2026-10-30): catalog transactions (fast appends into `txn_tables` tables,
  uniform or Zipf) racing fast appends to the same 16 tables, 16 writers on `s3x`, under `lamport`
  and `manifest-window`, serializable and snapshot isolation; the first campaign with
  `conflict_reasons` and `txn_failures`.

- `pilot-fa`, `pilot-mix` (2026-10-27) were pilots of the driver. The first `pilot-mix` runs gave
  fast appends the validated operations' 2 s runtime too; the runtime is per kind since.

- `u4` (2026-12-09, havoc, fileio e95e15a) was Figure 6b's first draft: u4's trace (four writers
  taking turns, no expiry) ingested at 1,000 ids a second, so a million records span 1,000 s and
  the committed set, kept 30 minutes, never aged (11 MB of ids unpaged at 1M; paged, its
  admission window's 300 s of ids stayed inline, 3.4 MB). Its unpaged arm compacted every 1,000
  records (3.4 of its 3.7 h).
- `u4x` (2026-12-10, the dev box, fileio af2db2ab: the snapshot-summary wire format) is Figure
  6b: four arms of one workload, u4x's single-writer trace (16 tables, a commit a simulated second
  each: 16 ids a second, so the set holds about 28,800 ids, 0.32 MB, under its 1 MiB page
  threshold: it never pages, in any arm) with its expiries (`u4xe-1m`, 1,004,000 entries) and
  without (`u4xn-1m`, the same trace less its 3,298 expiries: 1,000,702), paging off (compacting
  at the grid alone) and on. Its expiries keep each table near 1,050 snapshots, just past the
  snapshot window of 1,024: paging seals little there and the expiries drop nearly all it seals
  (the paged arm's pages at rest at most 99 KB, 45 KB at 1M), so the two arms with expiry end
  alike (2.84 and 2.80 MB at 1M). Without expiry paging bounds the lists and the pool but not the
  checkpoint: 26.8 MB at 1M, about 27 bytes a record (the tables' metadata, its snapshot log above
  all, 16.5 MB, and the sealed blocks' references, 8.0 MB), with 134 MB of snapshot pages at
  rest, against 140 MB unpaged. The draft runs of 2026-12-09 (fileio 248ea1fc, the format before)
  are superseded.
- `u4x-checks` (2026-12-09) holds the method: see its finding (`lab campaigns u4x-checks`).
