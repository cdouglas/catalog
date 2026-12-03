# fileio-catalog

A storage-only [Apache Iceberg](https://iceberg.apache.org/) catalog. The
entire catalog state — namespaces, tables, optionally table metadata,
optionally manifest lists — lives in a single object in cloud storage. No
separate metastore, no Hive, no Glue, no REST.

The catalog is a state machine replicated through an intention log
(`intentlog-*`, [docs/LOG.md](docs/LOG.md)): writers append intentions,
and every reader replays them in order from a checkpoint. The object in
cloud storage is one provider of that log. The same catalog also runs on
a shared log whose checkpoints are stored apart from its records, the
shape of Kafka, a queue with an archiver, or a ledger; an in-memory one
is implemented and tested, and the others are mapped on paper.

## Goals

- **One atomic write per commit.** Cloud-storage conditional writes
  (if-match ETag, generation number, append offset) are sufficient to
  serve as the catalog's transaction primitive. A multi-table transaction
  is one append or one CAS.
- **Absorb redundant writes.** A typical Iceberg data commit writes three
  files — manifest list (rewritten in full), table metadata (rewritten in
  full), and the catalog pointer. With both inline modes enabled, a
  commit becomes one atomic write to the catalog object, of about 240
  bytes on average in the ingest benchmark's workload
  ([docs/FORMAT.md](docs/FORMAT.md); each mode's footprint in
  [docs/sample](docs/sample/README.md)).
- **No new servers.** Anything that supports `SupportsAtomicOperations`
  (S3 with if-match, GCS with generation number, ADLS with AppendBlock)
  works as a catalog backend.

## Status

A research prototype. The on-disk format can still change without a
migration path. Catalog transactions are serializable across tables and
namespaces. A transaction's appends to inline tables are judged where they
land and commit wherever a retry of them would, which Iceberg's REST
requirements refuse after a concurrent commit to the branch; its other
updates (a pointer table's, a schema, partition-spec or ref change) fail if
the table changed after the transaction first read it, a property change
included ([docs/errata.md](docs/errata.md) D12). Under the default conflict
encoding, a serializable transaction's reads hold while the branches it read
do. On real S3 (general-purpose and
Express One Zone buckets), GCS (standard and zonal buckets) and ADLS
Gen2, it passes Iceberg's `CatalogTests` and `CatalogTransactionTests` in
every commit and inline mode each store supports
([docs/COMPAT.md](docs/COMPAT.md)); [Testing](#testing) describes the
fuzzers and the TLA+ model. Spark and Flink ship an inline table to
their workers as they ship any other (`SerializableTable`, by Java
serialization or Kryo). It does not run on stock Iceberg (see the next
section).

## What's in here

```
intentlog-core/                              the intention log: replicated state machine SPI,
                                             log SPI, replay, committed set, commit loop
                                             (LogRuntime); JDK only
intentlog-memory/                            a shared log in memory, with checkpoints apart
                                             (InMemorySharedLog, CORFU-like; fault hooks)
intentlog-fileio/                            the log in one object of a store with conditional
                                             writes (AtomicFileLog, over SupportsAtomicOperations)
intentlog-testkit/                           what providers' tests share: the SharedLog contract,
                                             a state machine of entity versions, and the
                                             commit-protocol fuzzer (CommitProtocol)
iceberg-fileio-catalog/                      the catalog module (Maven), under src/:
  main/java/.../LogCatalog.java              catalog over any shared log (Iceberg Catalog,
                                             namespaces, multi-table transactions)
  main/java/.../FileIOCatalog.java           LogCatalog over an AtomicFileLog
  main/java/.../CatalogLog.java              the catalog's log: reads, commits, Iceberg errors
  main/java/.../CatalogMutation.java         a transaction, staged on a read, as an intention
  main/java/.../CatalogStateMachine.java     the catalog as a state machine (CatalogState)
  main/java/.../ProtoCodec.java              wire encoding for catalog
  main/java/.../InlineDeltaCodec.java        wire encoding for TM/ML deltas
  main/proto/catalog.proto                   protobuf schema
iceberg-fileio-catalog-runtime/              the jar an engine loads beside Iceberg's runtime: the
                                             catalog and its log, Jackson relocated as the runtime
                                             relocates it; its tests check it links and runs there
iceberg-fileio-spark-it/                     Spark 4.2 on the runtime jar, in every storage mode,
                                             against Iceberg's JdbcCatalog, in the test JVM and on
                                             a local cluster (mvn verify)
  smoke/                                     Spark as an application on real cloud (run.sh):
                                             spark-submit, two executor JVMs, every store
iceberg-fileio-flink-it/                     Flink 2.3 on the runtime jar, in every storage mode,
                                             against Iceberg's JdbcCatalog (mvn verify)
iceberg-fileio-kafka-connect-it/             Kafka Connect's sink coordinator committing to the
                                             catalog, through Kafka's mock clients (mvn test)
docs/FORMAT.md                               the log format at a glance: where each part is
                                             specified, and what each costs, as measured
docs/LOG.md                                  the intention log: SPIs, envelope, replay, GC,
                                             commit loop, compaction, providers
docs/ATOMIC_FILE_LOG.md                      the catalog file: AtomicFileLog's layout and commits
docs/SPEC.md                                 the catalog's state machine: checkpoint, actions
docs/SPEC_TM.md                              inline table metadata
docs/SPEC_ML.md                              inline manifest lists
docs/design.md                               invariants, conflict matrix, best practices
docs/errata.md                               current shortcuts, gaps, known unknowns
docs/COMPAT.md                               cloud-store x commit-mode x inline-mode results
docs/INTEGRATION_TESTING.md                  running the suites on emulators or real cloud
docs/ENGINE_INTEGRATION.md                   engines (Spark first): how one loads the catalog, what
                                             broke, and the stages that test it
docs/ICEBERG_ISSUES.md                       Iceberg core bugs the fuzzers found, and their fixes
docs/iceberg-issues/                         one document per Iceberg issue, for upstream reports
docs/format-explorer/                        byte-level viewer of catalog files
docs/sample/                                 measured footprint of each inline mode
docs/COMMITTED_PAGING.md                     proposed: paging the committed set out of checkpoints
docs/*_BENCH_RESULTS.md                      replay (JMH ReplayBench), and the measurements behind
                                             the inline-metadata codec and the committed set's
                                             encoding
spec/tla/                                    TLA+ models of the commit loop and the fuzzers' oracles
bench/                                       the multi-writer contention driver's campaigns: configs,
                                             run.sh, shards on another host (havoc/), endive's
                                             predictions (endive/); results in bench/results/
lab/                                         labbook over the campaigns' results (DuckDB, MyST pages)
fuzz/                                        long fuzz rounds and mutant calibration, in a container
                                             on a bigger host
```

## Dependencies on the Iceberg fork

This project does not run against stock Iceberg. It consumes the fork at
[github.com/cdouglas/iceberg](https://github.com/cdouglas/iceberg), branch
`atomicio`, as a Maven `1.12.0-atomicio-SNAPSHOT` artifact: the fork is
based on the Iceberg 1.12.0 release and names it in its version. That
branch carries both the atomic-operations hooks used by the base catalog
and the manifest-list-inlining hooks used by `inline.manifests`.

The fork adds these extension points. Its other changes to stock Iceberg
include the fixes for core bugs C2 to C27 (branch `core-fixes`, which
`atomicio` sits on; see [docs/ICEBERG_ISSUES.md](docs/ICEBERG_ISSUES.md)),
`TableMetadata.Builder.setLastUpdatedMillis` for inline replay, a guard
that makes `RewriteTablePathUtil` reject inline-ML snapshots, catalog
transactions in `RESTCatalog`, and the fork's version
(`<release>-atomicio-SNAPSHOT`).

| Addition | File | What it provides |
|----------|------|------------------|
| `SupportsAtomicOperations` | `api/.../SupportsAtomicOperations.java` | FileIO extension with `AtomicOutputFile`, `CAS` / `APPEND` strategies, `CASException` (`StorageInvariantException`, `StorageThrottleException`), `AppendException`, `SegmentLimitException`, `StorageRefusedException`; `supportsAppend(location)` (S3: directory buckets only) and `maxAppendBytes(location)` |
| `AtomicOutputFile`         | `api/.../AtomicOutputFile.java` | `CAS prepare(Supplier<InputStream>, Strategy)` + `InputFile writeAtomic(CAS, Supplier<InputStream>)` |
| `FileChecksum`             | `api/.../FileChecksum.java` | Content checksum (`update`, `contentChecksumBytes`, `contentHeaderString`). The ETag / generation a write replaces is pinned by the `InputFile` passed to `newOutputFile(InputFile)` |
| `S3FileIO` atomic ops      | `aws/.../S3FileIO.java` | If-Match / If-None-Match conditional puts; APPEND at an offset on S3 Express |
| `GCSFileIO` atomic ops     | `gcp/.../GCSFileIO.java` | Generation-number conditional puts, one request per CAS (an XML API PUT on zonal buckets) |
| `ADLSFileIO` atomic ops    | `azure/.../ADLSFileIO.java` | APPEND: one conditional `AppendBlock`. CAS: stage an Append Blob, then rename it onto the target with If-Match |
| `SupportsCatalogTransactions`, `BaseCatalogTransaction` | `core/.../catalog/` | Multi-table transaction API. `commitTransaction` takes a read set: each table the transaction writes and, under serializable isolation, each branch it read, as it first read them |
| `ManifestListSink`         | `core/.../ManifestListSink.java` | Hook for `SnapshotProducer` to deliver finalized manifest list deltas instead of writing `snap-*.avro` |
| `InlineSnapshot`           | `core/.../InlineSnapshot.java` | `Snapshot` whose `manifestListLocation()` is null and whose manifests are held in memory |
| `CommitFootprint`          | `core/.../CommitFootprint.java` | What a snapshot producer's commit depends on (BLIND, VALIDATED with the checks its retry would make, OPAQUE), on its `InlineSnapshot`; the conflict encodings merge by it |
| `SerializableTable`        | `core/.../SerializableTable.java` | A table without a metadata file (an inline table) is shipped with its metadata as JSON and its inline snapshots' manifests, so a Spark or Flink worker reads it |

`InlineSnapshot` integration also requires a small builder change
(`TableMetadata.Builder.replaceSnapshots`) and a loosened `BaseSnapshot.equals`
in core, both listed in [docs/SPEC_ML.md](docs/SPEC_ML.md) ("Iceberg-Core
Hooks") and tracked as integration debt in
[docs/errata.md](docs/errata.md) (S1). The catalog-transaction API is
errata S2.

## Building

The fork builds with JDK 17 or 21, and this project targets Java 17.
Publish the fork to the local Maven repository first:

```bash
git clone --branch atomicio https://github.com/cdouglas/iceberg.git
cd iceberg
./gradlew publishToMavenLocal -x test -x integrationTest
```

This also publishes the fork's `tests` jars, from which this project
runs Iceberg's abstract `CatalogTests` and `CatalogTransactionTests`.
Then, in this repository:

```bash
mvn clean install
```

The root `pom.xml` is a reactor over the modules; build and test from the
root. `mvn test -Dtest=TestProtoActions` runs one class in whichever module
holds it, and `mvn -pl iceberg-fileio-catalog ...` runs a goal in one module
(add `-am` to build the modules it depends on).

The build resolves the Iceberg fork's jars (`publishToMavenLocal`) and
catalog-bench's `bench-core` from a local Maven repository. Where several
checkouts share a machine, each can have its own, in an untracked
`.mvn/maven.config`: `-Dmaven.repo.local=<its own>` takes its installs,
and `-Dmaven.repo.local.tail=<fork>,<shared>` (Maven 3.9) reads, without
writing, a directory the fork was published to
(`publishToMavenLocal -Dmaven.repo.local=<dir>`, a new one each time) and
the shared repository. No checkout's install or publish then rewrites a jar
another's build is reading.

`mvn test` runs unit tests, the in-memory end-to-end suites and the
property tests. `mvn verify` adds the runtime jar's checks
(`iceberg-fileio-catalog-runtime`: it links and runs on the fork's Spark
and Flink runtimes, which the fork's `publishToMavenLocal` puts in the
local repository), Spark's and Flink's integration tests (`iceberg-fileio-spark-it`,
`iceberg-fileio-flink-it`, left out by `-DskipEngineIT`; see
[docs/ENGINE_INTEGRATION.md](docs/ENGINE_INTEGRATION.md)) and the cloud integration suites (S3, GCS, ADLS); these need credentials
or emulators (versitygw, fake-gcs-server, Azurite). On Azurite, which has no Data Lake rename, the ADLS catalog
suites skip; see [docs/INTEGRATION_TESTING.md](docs/INTEGRATION_TESTING.md).

## Testing

- **Iceberg's catalog suites.** `TestLocalCatalog` and
  `TestLocalCatalogTransaction` run `CatalogTests` and
  `CatalogTransactionTests` in every local mode (append, CAS and
  compaction, each with pointer, inline TM and inline ML tables) over
  `InMemoryAtomicFileIO`, which enforces the conditions of CAS and
  append writes, and on a shared log (`InMemorySharedLog`) in each table
  mode. The cloud suites run the same tests against each store
  ([docs/INTEGRATION_TESTING.md](docs/INTEGRATION_TESTING.md)).
- **Property tests** ([jqwik](https://jqwik.net/)), in `mvn test`:
  - `TestCatalogFaultProperties` runs concurrent writers, each in its own
    commit and inline mode, through Iceberg's table and catalog APIs on
    storage that fails, throttles, lands a write but loses its reply, or
    reports a landed write as a conflict. After each operation the
    catalog must match a model: an acknowledged operation took effect
    once, a failed one not at all, an unknown one entirely or not at all,
    and every table loads, alike through a fresh reader, and keeps its
    row lineage and the sequence numbers and row ids its commits
    assigned. Its javadoc lists the operations and checks.
  - `TestCatalogRaceProperties` runs other operations just before an
    operation's catalog writes, and requires the result of a serial run.
    It and `TestCatalogFaultProperties` draw the catalog's log: one
    object, or a shared log, and each writer's create condition
    (`fileio.catalog.create.condition`) and its other settings that no
    record carries (`WriterKnobs`: inline limit, compaction sizes,
    lookups, loads, checkpoint memo, expiry merges, read witness,
    committed-set paging, a segmented log's K, copies and retirement TTL,
    and properties naming another conflict encoding and snapshot paging
    than the catalog's first record set, which a writer must ignore).
  - `TestInlineDifferentialProperties` runs one schedule of table
    operations on a pointer catalog and an inline one, and requires the
    same results and reads, also of the inline table as a worker it is
    sent to reads it; `TestInlineDeltaProperties` checks that every
    inline delta replays to the metadata it committed.
  - `spec/` checks the format itself: concurrent writers (on one object
    and on a shared log, with copies of records appended again, and
    sends that land late; one property binds and frees a few names, and
    copies the records replay rejected once their names are free),
    invariants, codecs, canonical state, and N1,
    that every action's verify is stable: an action rejected where its
    record lands is rejected on every later state, so a late copy of a
    rejected record never applies (`TestVerifyStabilityProperties`).
  - `CommitProtocol` (intentlog-testkit) fuzzes the commit protocol on
    each provider (`TestMemoryCommitProtocol`,
    `TestAtomicFileCommitProtocol`), over a state machine of entity
    versions: faults, compactors and GC records inside commits, stale
    reads, and copies of any record that ever landed, which must never
    apply again. `SharedLogContract` holds each provider to the SharedLog
    obligations.

  - The conflict encodings: each one's test extends
    `ConflictEncodingContract` (deterministic, stable, total), and
    `TestRebaseProperties` runs an operation after commits it did not
    see, under the encoding and under a reference that lets Iceberg
    retry: a record the encoding merges must be what the retry commits.
    It also lands a serializable transaction's scan after commits it did
    not see: an admitted read must read the same rows under its filter
    where it takes effect. `TestConflictMatrix` pins the per-encoding
    matrix of design.md.

  Each property's `tries` is in its `@Property` annotation; raise it for
  a longer run. Every bug the fuzzers or reviews found in this project
  has a regression test in `TestCatalogRegressions` (Bug *N* in commit
  subjects). Bugs they found in Iceberg itself are in
  [docs/ICEBERG_ISSUES.md](docs/ICEBERG_ISSUES.md), and
  `TestIcebergCoreIssues` checks that each is still fixed.
- **Format checks.** `CheckpointRoundTrip` checks every catalog file the
  suites and fuzzers write against `catalog.proto`, that its inline
  manifest lists are well formed, and that its replayed state equals a
  checkpoint of it. `TestFormatExplorer` checks the codecs'
  field numbers against `catalog.proto`.
- **Engines.** `TestSerializableInlineTable` ships a table to a worker
  as Spark and Flink do (`SerializableTable`, by Java serialization and
  by Kryo), in pointer and inline modes, and requires the copy, and a
  copy of each of its metadata tables, to read as the table.
- **Model checking.** [spec/tla/](spec/tla/README.md) models the commit
  loop in TLA+, on one catalog object and on a shared log with
  checkpoints apart from it, and states the fuzzers' oracles over the
  models. The commit-loop bugs the fuzzers and reviews found are switches
  in the model that put each bug back; each one must break a property,
  and the fuzzers' oracles must catch it.

## Benchmarks

- **Replay.** `ReplayBench` (JMH, in the catalog module's tests) measures
  how fast a reader tests and applies records, and what a read and a
  table load cost ([docs/REPLAY_BENCH_RESULTS.md](docs/REPLAY_BENCH_RESULTS.md)).
- **Ingest.** `IngestBench` replays, on one thread with no storage, a log
  the contention driver captured from real writers, with its ids retimed
  to a production rate and the committed set at its steady state:
  records/s as the catalog grows, with compactions encoded, and checkpoint
  bytes by part; `IngestFoldBench` (JMH) times the fold alone.
  [docs/FORMAT.md](docs/FORMAT.md) ties each part of the format to what it
  costs, from these.
- **Contention.** The contention driver (`org.apache.iceberg.io.contention`,
  test scope) runs N writers, each with its own catalog, over an
  in-memory store that injects a provider's latencies (endive's
  profiles), under a workload of appends, overwrites, compactions and
  property changes, and records every operation. `bench/run.sh` runs a
  campaign of configurations locally; `bench/havoc/` packs one to run as
  shards in containers on another host. [lab/](lab/NOTES.md) ingests the
  results with labbook and compares them with the predictions of
  endive, a discrete-event simulator of Iceberg's optimistic commits
  across cloud stores (`bench/endive/` runs a checkout of it beside this
  one, or at `ENDIVE`).

## Configuration

| Property                          | Default       | Effect |
|-----------------------------------|---------------|--------|
| `fileio.catalog.inline`           | `false`       | Inline table metadata (no `metadata.json`) |
| `fileio.catalog.inline.manifests` | `false`       | Inline manifest lists (no `snap-*.avro`); requires `inline=true` |
| `fileio.catalog.inline.strict`    | `false`       | Reject loading a table with both inline and file manifest lists, instead of logging a warning |
| `fileio.catalog.inline.max.update.size` | `4190208` | Largest inline table update (a delta, or full metadata); a table whose update does not fit gets a `metadata.json` and leaves inline storage until an update fits in full. On a log that bounds a record (the segmented log on Azure Append Blobs: a block), a commit whose record is over the bound sends its largest inline updates to `metadata.json` files too, until it fits (SPEC_TM.md "Size Budget") |
| `fileio.catalog.inline.tm.codec`  | `structural`  | Codec for newly-written inline `TableMetadata` bytes: `structural` (binary, columnar; default) or `gzip` (Iceberg-style gzipped JSON). Decode follows the on-wire codec tag, so writers can change this setting freely |
| `fileio.catalog.max.append.count` | `1000`        | Soft limit on the records after the catalog's checkpoint: past it, a writer whose commit landed compacts the catalog after it. `0` replaces the catalog on every commit. Where the store takes no appends at the catalog's location every commit replaces whatever this says: GCS (`GCSFileIO.supportsAppend()` is false) and S3 general-purpose buckets (`S3FileIO.supportsAppend(location)` is true for directory buckets only) |
| `fileio.catalog.max.append.size`  | `16777216`    | Soft target for the records after the checkpoint before compaction |
| `fileio.catalog.max.append.size.basis` | `tail` | What `max.append.size` bounds: `tail` (the records after the checkpoint) or `object` (the whole file; for ablation) |
| `fileio.catalog.checkpoint.memoize` | `true` | Write each inline table unchanged since a decode or an earlier encode as the bytes it had; `false` re-encodes every table (for ablation) |
| `fileio.catalog.committed.retention.ms` | `1800000` (30 min) | Minimum age before a committed-txn UUID becomes eligible for GC at compaction. `Long.MAX_VALUE` disables; `0` GCs aggressively (not recommended) |
| `fileio.catalog.throttle.retry.min-wait-ms` | `200` | First wait before retrying a write that storage throttled; each later wait doubles, up to 5 s |
| `fileio.catalog.race.retry.basis` | `latency` | What bounds the random wait after a commit loses a race for the catalog, or sends a write whose outcome is unknown: `latency`, 4 of its writes' observed latency (a moving average), doubling with each loss up to 64; `fixed`, `race.retry.min-wait-ms` (for ablation) |
| `fileio.catalog.race.retry.min-wait-ms` | `100` | With `race.retry.basis` `fixed`, or `latency` before the writer has timed a write, the first bound of the random wait after a lost race or a write whose outcome is unknown, before the writer reads again; each later loss doubles it, up to 1 s. `0` resends at once, either basis |
| `fileio.catalog.txn.read.witness` | `true` | A serializable catalog transaction's record names the branches it read of each table, which the conflict encoding judges by what changed of them; `false` holds each table it read to its version (for ablation) |
| `fileio.catalog.drop.materialize` | `true` | A drop that keeps an inline table's files (purge false) first writes the table to its metadata directory as a pointer table's is (a manifest list file per inline list, then a metadata file), so `registerTable` brings it back; a drop that cannot write it fails, and deletes what it wrote |
| `fileio.catalog.drop.force` | `false` | A drop that cannot write an inline table to its metadata directory drops it anyway and logs a warning; the table's files stay with no metadata file to register, for a GC by listing, as a purge whose writer fails after its drop landed leaves them |
| `fileio.catalog.create.condition` | `name` | What every name a writer binds requires of its namespace where the record lands: table creates (with `registerTable` and create transactions), a renamed table's new name, and namespace creates, in catalog transactions too. `name`: the namespace exists, has freed no name since the read (its removals), and the name is free, so creates of different names in one namespace do not conflict; `namespace`: the namespace's version is the one read, so creates in one namespace land one at a time (for ablation). Each record says which it sent, so writers may differ |
| `fileio.catalog.log` | `atomic-file` | The log the catalog keeps: `atomic-file`, one object at `<warehouse>/catalog`; `azure-append`, a segmented log whose catalog object is there and whose segments are Azure Append Blobs ([docs/AZURE_LOG.md](docs/AZURE_LOG.md) "Configuration": credentials, K, copies, retirement, compaction) |
| `fileio.catalog.log.location` | the default | With `azure-append`, where a log this catalog creates keeps its segments, a Blob URL. The catalog object records it, so a client opening an existing log needs only credentials, and one given another is warned that it is ignored. By default a catalog object on Azure keeps them beside it, at its Blob URL with `.segments` appended, and records nothing; a catalog object elsewhere needs it to be created ([docs/LOG_SEGMENTS.md](docs/LOG_SEGMENTS.md) D13) |
| `fileio.catalog.conflict.encoding` | `manifest-window` | How replay decides whether a table update conflicts with what landed since its writer read the table; fixed when the catalog is created ([docs/SPEC.md](docs/SPEC.md) "Conflict Encodings") |
| `fileio.catalog.conflict.ref.buckets` | `16` | Under an encoding that buckets refs (all but `lamport` and `lamport-minus-properties`), the buckets a ref's name hashes into: refs that share one conflict where apart they would not. Named by the catalog's first record with the encoding; 1 to 4,096 |
| `fileio.catalog.conflict.partition.buckets` | `64` | Under `blind-append` and `partition-vector`, the buckets a partition hashes into, as `conflict.ref.buckets` |
| `fileio.catalog.conflict.bucket.hash` | `murmur3_x86_32` | How refs and partitions are hashed into buckets: Iceberg's bucket hash (the table spec's Appendix B), the only one; named by the catalog's first record ([docs/SPEC.md](docs/SPEC.md) "Conflict Encodings") |

A `FileIOCatalog` keeps its log in the object `<warehouse>/catalog` (its
pages under `<warehouse>/catalog.committed/`), unless it is given another
location, and a table without a location of its own goes under its
namespace's: `<warehouse>/<level>/.../<table>` (with a suffix under
Iceberg's `unique-table-location`). The catalog refuses, with
`IllegalArgumentException`, a namespace whose location would be the
object's or under it (at the default location, the top-level namespace
`catalog` and any namespace in it, also as a missing ancestor or in a
catalog transaction), and a table without a location whose default
location would be: a store with directories (ADLS with a hierarchical
namespace) cannot hold a path as a file and a directory at once.

A commit that definitely failed (its record never takes effect) leaves
nothing it wrote ahead of its record: once its outcome is known, its
operation hands the metadata file and manifest lists it wrote (an update
or create that goes to a metadata file, a dropped inline table's version)
to the catalog's cleanup, which deletes them off the operation's thread,
on two daemon threads the JVM's catalogs share. A commit whose outcome
is unknown keeps them, as its record may name them. Closing a catalog
waits up to 2 s for its deletes, then drops the rest; those, a delete
that fails, and deletes queued when the JVM exits leave their files for
a GC by listing. The catalog's own parallel work (writing an inline
table's manifest lists to files, for a drop that keeps its files or an
update that leaves inline storage) runs on Iceberg's worker pool unless
`LogCatalog.executeWith` gives it an executor: a direct one runs it on the
calling thread, as a benchmark that attributes requests to operations
needs.

See [docs/LOG.md](docs/LOG.md) for the commit protocol,
[docs/ATOMIC_FILE_LOG.md](docs/ATOMIC_FILE_LOG.md) for how the catalog file
commits, and [docs/design.md](docs/design.md) for guidance on choosing
append vs CAS and which inline mode and codec to enable.

## Maintenance

Two calls on `LogCatalog` (and so `FileIOCatalog`) are for an operator to
schedule, as a table's orphan-file removal and expiry are; nothing in the
catalog calls them.

- `deleteOrphanPages()` deletes the log's orphaned pages and returns their
  names: snapshot pages a compaction's root dropped whose delete failed or
  whose compactor died first, import pages of a re-inlining whose record
  did not land, and the committed set's orphans. It reads the catalog,
  lists the page store once, and deletes each page that is garbage under
  that read, which no later state can name, so it is safe while writers
  commit. Run it daily, say, and after a writer crashed or the store failed
  deletes ([docs/SNAPSHOT_PAGING.md](docs/SNAPSHOT_PAGING.md) "Page GC").
- `reinline(TableIdentifier)` brings a pointer table back into inline
  storage without a data commit ([docs/SNAPSHOT_PAGING.md](docs/SNAPSHOT_PAGING.md)
  "Re-inlining").
