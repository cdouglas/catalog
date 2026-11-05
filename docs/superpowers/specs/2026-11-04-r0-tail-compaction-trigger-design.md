# R0: tail-based compaction size trigger and checkpoint memoization

Date: 2026-11-04
Status: design, for review
Repo: `../catalog` (fileio-catalog). Benchmark that exposed it: `../catalog-bench`.

## Problem

In a single-threaded throughput benchmark of the fileio-catalog storage system, commit
throughput collapses once a table accumulates many snapshots. The cause is the compaction
policy's size trigger.

The intention-log commit loop decides append-vs-CAS with
`CompactionPolicy.limits(maxRecords, maxBytes)`:

```
records >= maxRecords || bytes + recordBytes > maxBytes
```

`LogRuntime` evaluates this at two sites (`LogRuntime.java:246` post-commit, `:525` in the
attempt loop), passing `tail().bytes()` as `bytes`. But `LogTail.bytes()` is documented as
**"the size of the log in bytes, checkpoint included"** — it is the *whole object*, not the
records after the checkpoint.

For an inline-ML catalog each snapshot's manifest list is stored whole in the checkpoint
(errata D18), so the checkpoint grows with the snapshot count (near-quadratically as merge
appends re-list). Once the checkpoint alone exceeds `max.append.size` (default 16 MB),
`checkpoint + tail + record > maxBytes` is true on **every** commit. Every commit then CAS-es
(compacts) the whole object instead of appending, so single-threaded throughput falls to one
whole-object write per commit. The `max.append.count` trigger (default 100) never gets a chance
to matter; the size trigger dominates.

This is the pathology errata D14 describes ("compact by cost", not by whole-object size) and
D18 describes (the checkpoint growing with snapshots). R0 is the stopgap that unblocks the
benchmark; the principled "compact by cost" fix (D14) is a documented follow-on.

### State of the stopgap

`../catalog-bench` already assumes R0 exists: `FileIOSut.java:103-104` sets catalog properties
`fileio.catalog.max.append.size.basis` and `fileio.catalog.checkpoint.memoize`, `FileIOSut`'s
setup clients set `basis=tail` / `memoize=true`, and `configs/abl-r0.json` ablates them. But
**no branch of `../catalog` defines these properties** — `LogCatalogProperties` has neither, and
`LogRuntime` always passes whole-object bytes. The properties the benchmark sets are silently
dropped, so `abl-r0`'s two arms currently run identical engine behaviour. R0 lands the engine
support the benchmark already expects.

## Scope

In scope (R0, this spec):
- `max.append.size.basis`: `tail` (new default) vs `object` (today's whole-object behaviour).
- `checkpoint.memoize`: reuse unchanged tables' encoded bytes when writing a checkpoint
  (default `true`).

Out of scope (separate follow-on specs):
- The principled "compact by cost" trigger (errata D14).
- Not storing each manifest list whole in the checkpoint (errata D18).
- **Async / pipelined decode.** A largely orthogonal throughput lever. The catalog-size-
  proportional cost is `machine.decodeCheckpoint` (the whole-state decode: all tables, and for
  inline-ML every snapshot's manifest list, D16/D18), not the tail loop (bounded by
  `max.append.count` ≤ 100 small records). If pursued, the meaningful target is pipelining the
  **checkpoint decode** (decode tables in parallel / overlap checkpoint decode with the tail
  replay), measured first on the lab `ingest` / `i2-compaction` page before committing to the
  thread-safety constraints parallel decode adds to `decodeCheckpoint`. The tail-record pipeline
  (decode N+1 while applying N) is marginal by construction.

## Architecture

Two independent knobs, matching the property names the benchmark already sets.

### (a) `max.append.size.basis` — `tail` (default) vs `object`

The size trigger should measure the records **after** the checkpoint — what a replica-holding
replayer re-reads — not the whole object.

- `LogTail` gains `bytesAfterCheckpoint()` (tail-only size) beside the existing whole-object
  `bytes()`. Providers (`AtomicFileLog`, `InMemorySharedLog`) compute it from the checkpoint
  offset they already track: no new I/O.
- `CompactionPolicy.limits` is unchanged. The basis decides *which* size `LogRuntime` passes to
  `due()`: `object` → `tail().bytes()` (today), `tail` → `tail().bytesAfterCheckpoint()`.
- `RuntimeConfig` gains a `SizeBasis` enum (`TAIL` | `OBJECT`, default `TAIL`).

### (b) `checkpoint.memoize` — reuse unchanged tables' encodings (default `true`)

When a compaction serializes the checkpoint, tables untouched since the last checkpoint
re-encode byte-identically. Memoizing their encoded bytes cuts the per-compaction CPU and
garbage that makes aging deep inline histories slow (DESIGN.md: >30 min for 10 inline-ML tables
to 7,200 snapshots). Threaded from `RuntimeConfig` into the state machine's encode path
(`CatalogStateMachine` / `InlineDeltaCodec` / `ProtoCodec`).

## Components to change (smallest surface first)

A new branch off `main`.

| Component | Module | Change |
|---|---|---|
| `LogTail` | intentlog-core | add `bytesAfterCheckpoint()`; providers compute from checkpoint offset |
| `RuntimeConfig` | intentlog-core | add `SizeBasis` (default `TAIL`) and `boolean checkpointMemoize` (default `true`) |
| `LogRuntime` (`:246`, `:525`) | intentlog-core | choose size by basis: `OBJECT`→`tail().bytes()`, `TAIL`→`tail().bytesAfterCheckpoint()` |
| checkpoint encode path | intentlog-core / iceberg-fileio-catalog | per-table encoded-bytes memo keyed by `(tableIdentity, metadataVersion, codecVersion)`; reuse for unchanged tables |
| `LogCatalogProperties` | iceberg-fileio-catalog | add `MAX_APPEND_SIZE_BASIS` (default `tail`), `CHECKPOINT_MEMOIZE` (default `true`); parse into `RuntimeConfig`. Exact property names the benchmark sets |
| `docs/CHECKPOINT_PLAN.md` | catalog | new: R0 plan, basis/memoize semantics, forward pointer to the D14 principled fix |
| `docs/errata.md` | catalog | add **D19** (cited by the benchmark's `FileIOSut.java`): a checkpoint past the size would compact at every aging commit; R0 is the stopgap |

## Correctness / data flow

The basis change affects only **when a writer compacts**, never what a reader replays:

- Compaction is an optimization, not a correctness event. `due` only decides append-vs-CAS; both
  produce a valid log. Switching `OBJECT`→`TAIL` changes only how often compaction fires.
- Soft limits stay soft: tail-only bytes come from the replica the writer already holds, so no
  extra read. A writer that loses an append race resends without re-reading.
- The `oversized` / `full` / `!append` guards (`LogRuntime.java:522-524`) are untouched: a record
  too big for an append still forces CAS under any basis, so a giant record cannot be starved.
- Memoization must be byte-identical to a fresh encode, or two writers' checkpoints of the same
  state could differ and a replica-folding reader could mis-verify. Guard: key the memo by
  `(tableIdentity, metadataVersion, codecVersion)`; any miss encodes fresh. `CheckpointRoundTrip`
  is the oracle.

Failure mode R0 removes: with `OBJECT`, once checkpoint ≥ 16 MB every commit CAS-es the whole
object → throughput collapse. With `TAIL`, the trigger tracks only the ≤`max.append.count`
records after the checkpoint, so commits append until the tail genuinely warrants compaction.

## Testing

Grounded in existing suites (`CheckpointRoundTrip`, `TestLogRuntime`, `TestProtoCommitKnobs`,
`TestMultiWriterProperties`, Iceberg `CatalogTests`/`CatalogTransactionTests`).

- **Basis decision (`TestLogRuntime`):** a log whose checkpoint alone exceeds `maxBytes` but
  whose tail is small — `OBJECT` compacts every commit; `TAIL` appends until tail passes
  `maxBytes` or `maxRecords`. Assert append-vs-CAS counts (this reproduces the bottleneck). `TAIL`
  still compacts at `maxRecords` and at genuine tail overflow. `oversized` forces CAS under both.
- **`LogTail.bytesAfterCheckpoint()`:** per provider, `bytes() == checkpointBytes +
  bytesAfterCheckpoint()`; empty tail → `0`.
- **Memoization (`CheckpointRoundTrip`):** memoized vs fresh encode byte-identical for unchanged
  tables; a changed table's bytes re-encoded; round-trip decode equals pre-encode state.
- **Invariant / fuzz:** `CommitProtocol` fuzzer and `TestMultiWriterProperties` pass with
  `TAIL`+memoize; Iceberg `CatalogTests`/`CatalogTransactionTests` in inline-ML mode unchanged
  (`docs/COMPAT.md`).
- **Defaults:** `LogCatalogProperties` defaults `basis=tail`, `memoize=true`; properties parse
  into the right `RuntimeConfig` fields.

## Benchmark-side verification (`../catalog-bench`, no code change)

The benchmark is already sufficient to configure and observe R0 — audited 2026-11-05, no change
needed:

- **Configure.** `FileIOSutProvider` defaults declare `max_append_size_basis` and
  `checkpoint_memoize`; `FileIOSut.configure()` maps both to the catalog properties R0 adds
  (`FileIOSut.java:103-104`), and setup clients force `tail`/`true` (`:144-145`).
- **Observe.** `AtomicTieredFileIO` counts every conditional write as `APPEND_LANDED` /
  `CAS_LANDED` / `APPEND_LOST` / `CAS_LOST` per path class, into `Requests` →
  `ops.jsonl` `io.catalog.{cas_landed, appends_landed, ...}`.
- **Surface.** `lab/views/10_ops.sql`'s `kind_io` already projects `cas_landed`, `cas_lost`,
  `appends_landed`, `appends_lost` for the `catalog` class per commit.
- **Ablate.** `configs/abl-r0.json` crosses `sut.max_append_size_basis` [`tail`, `object`] ×
  `sut.checkpoint_memoize` [`true`, `false`] × `+depth` (10 inline-ML tables, 3 reps).

After R0 lands and the fork/catalog are rebuilt:

- Re-run `configs/abl-r0.json`. The `object` arm shows `cas_landed ≈ 1` per merge append at depth
  (whole-object CAS every commit, the pathology); the `tail`+memoize arm shows `appends_landed`
  dominating until genuine compaction, with the merge-append latency drop DESIGN.md predicts.
- Via the lab (`lab ingest`; `ingest` / `i2-compaction` pages, `run_flags`), confirm the `tail`
  arm is no longer `saturated` on single-thread throughput at depth.

**Interpretation caveat (not a bench gap).** The `object` arm reproduces the pathology only on a
store that supports conditional *append*; on an append-less profile (S3 Standard, GCS) every
commit CAS-es regardless of basis, so the two arms coincide for a trivial reason. `abl-r0.json`
uses `s3x-2026-11` (`LatencyFileIO` over `InMemoryAtomicFileIO`), which appends, so the ablation
is meaningful. A future run of this ablation on an append-less profile must not be read as "R0 did
nothing."

## Open questions

1. Where memoization lives exactly — `CatalogStateMachine` vs the codec (`InlineDeltaCodec` /
   `ProtoCodec`) — to be settled when reading the encode path during implementation.
2. Whether R0 should also carry the `max.append.count` default re-tuning D14 mentions ("toward
   compacting less often than the campaign's 100, after the fold"), or leave count untouched and
   change only the size basis. Default assumption: leave count untouched in R0.
