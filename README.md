# fileio-catalog

An [Apache Iceberg](https://iceberg.apache.org/) catalog kept in object storage alone. The
catalog's namespaces, tables and views, and optionally its tables' metadata and manifest lists,
live in one object beside the tables' files, and every change to the catalog is one conditional
write to that object. There is no metastore, database or catalog service to run: any store with
conditional writes (S3, S3 Express One Zone, GCS, Azure Blob Storage and ADLS) is enough.

It is a research prototype. It runs on a fork of Iceberg 1.12.0 ([below](#the-iceberg-fork)), and
its format may still change without a migration path.

## How it works

### The catalog is a log

Iceberg's other catalogs keep a pointer to each table's metadata file and swap it on each commit,
with a database or a service to order the swaps. This catalog keeps an **intention log** instead: a
checkpoint of the catalog's state followed by records, each record one transaction's intention
(create this table, add this snapshot to that one, rename a view). A writer reads the log, stages
its change on the state it read, and appends the change as one record. Every reader replays the
same records in the same order, and replay applies a record only where the preconditions it
carries still hold; where they do not, it skips the record, and its writer retries on a fresh
read, as Iceberg retries any commit that conflicts. Replay is deterministic, so every reader
reaches the same state without coordinating with any other
([LOG.md](docs/LOG.md), [SPEC.md](docs/SPEC.md)).

By default the log is one object, `<warehouse>/catalog`, written only by conditional writes
([ATOMIC_FILE_LOG.md](docs/ATOMIC_FILE_LOG.md)):

- Where the store takes conditional appends (S3 Express One Zone directory buckets, ADLS with a
  hierarchical namespace), a commit appends its record at the end its writer read.
- Elsewhere (S3 general-purpose buckets, GCS, Azure accounts without a hierarchical namespace), a
  commit replaces the object, conditioned on the version its writer read, with a checkpoint and
  its record.
- Once the records after the checkpoint pass a count or a size, a writer whose commit landed
  compacts: it replaces the object with a checkpoint of the state it landed in.
- A reader that holds a replica of an object appended to since reads only the bytes appended
  after it, in one ranged GET, and folds their records onto the replica. A writer that loses a race
  does the same, and tries again ([TAIL_READS.md](docs/TAIL_READS.md)).

The catalog runs on any log with the same small interface (`SharedLog`, intentlog-core). Two more
are built: a segmented log whose records go to Azure Append Blobs, appended without conditions
([LOG_SEGMENTS.md](docs/LOG_SEGMENTS.md), [AZURE_LOG.md](docs/AZURE_LOG.md)), and a log whose
records go to a Kafka topic ([KAFKA_LOG.md](docs/KAFKA_LOG.md)). Each keeps its checkpoint in the
catalog object.

### Each commit lands once

Each record has an id (a UUIDv7), and the log keeps the ids of the records it applied, its
committed set. A writer whose write may have landed, but whose reply it never got, reads the log
and looks its id up: it learns that its commit landed or that it did not, and only an id older than
the set's retention leaves it unknown. A copy of a record that lands twice never applies twice.
Old ids are paged out of the checkpoint into immutable objects beside it, which replay never reads
([LOG.md](docs/LOG.md) "The committed set and GC", [COMMITTED_PAGING.md](docs/COMMITTED_PAGING.md)).

### One write per commit

An Iceberg data commit writes its manifests, a manifest list (rewritten whole), a table metadata
file (rewritten whole), and then swaps the catalog's pointer. With inline storage
(`fileio.catalog.inline`, `fileio.catalog.inline.manifests`) the catalog holds a table's metadata
and manifest lists itself, and a commit's record carries only what changed: the new snapshot, the
manifests it adds and the ones it drops from its parent's list, the refs it moves. A commit then
writes its manifests and makes one write to the catalog object, a record of about 240 bytes on
average in the ingest benchmark's workload ([FORMAT.md](docs/FORMAT.md)). Engines read inline
tables as they read any other: the table's FileIO serves their metadata and lists, and Spark and
Flink ship them to their workers as usual. A table whose update is too large for a record moves to
a metadata file, and moves back once an update fits ([SPEC_TM.md](docs/SPEC_TM.md),
[SPEC_ML.md](docs/SPEC_ML.md)).

A table's history would grow the catalog object without bound, so replay seals old snapshots into
immutable pages beside it. Replay never reads a page; loads of old history, expiries and time travel
do ([SNAPSHOT_PAGING.md](docs/SNAPSHOT_PAGING.md)). A client keeps the tables it has decoded within
a memory budget ([CLIENT_MEMORY.md](docs/CLIENT_MEMORY.md)).

### Conflicts judged where a commit lands

Because replay judges a record against the state where it lands, the catalog can commit a change to
an inline table that moved since its writer read it, wherever Iceberg's own retry of that change
would commit the same thing. The fork's snapshot producers attach to each commit what its retry
would check: nothing for a blind append, the checks of an overwrite, a row delta or a rewrite, or
everything for an operation that says nothing. A **conflict encoding** decides with version stamps
the catalog keeps for each table, branch bucket and partition bucket. The default,
`partition-vector`, lets appends to one branch land together, and lets an overwrite or a row delta
land where nothing it checks has changed; `lamport`, a table's version, is the strict baseline.
Every encoding commits only what Iceberg's retry would, which a fuzzer checks against Iceberg's
retry itself ([SPEC.md](docs/SPEC.md) "Conflict Encodings",
[design.md](docs/design.md) "Operation × Operation Conflict Matrix").

### Multi-table transactions

A catalog transaction is one record, so all of its changes commit or none do: table updates,
creates, drops and renames, namespace and view changes, across any number of tables. Transactions
take snapshot or serializable isolation. A serializable transaction's record names what it read (each
branch, and the schema its scans read with), and replay rejects it if any of that changed. The API,
`SupportsCatalogTransactions`, is the fork's; its JDBC and REST catalogs implement it too
([CATALOG_TRANSACTIONS.md](docs/CATALOG_TRANSACTIONS.md)).

## Using it

An engine loads the catalog by name, as any Iceberg catalog. In Spark:

```
spark.sql.catalog.lake                                  org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lake.catalog-impl                     org.apache.iceberg.io.FileIOCatalog
spark.sql.catalog.lake.io-impl                          org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.lake.warehouse                        s3://my-bucket/lake
spark.sql.catalog.lake.fileio.catalog.inline            true
spark.sql.catalog.lake.fileio.catalog.inline.manifests  true
```

with the fork's Spark runtime (`iceberg-spark-runtime-4.2_2.13`), the store's bundle
(`iceberg-aws-bundle`, `iceberg-gcp-bundle` or `iceberg-azure-bundle`) and this project's
`iceberg-fileio-catalog-runtime` jar on the class path. Flink 2.3 takes the same properties, with
`iceberg-flink-runtime-2.3` ([ENGINE_INTEGRATION.md](docs/ENGINE_INTEGRATION.md)). In Java:

```java
FileIOCatalog catalog = new FileIOCatalog();
catalog.initialize("lake", Map.of(
    "warehouse", "s3://my-bucket/lake",
    "io-impl", "org.apache.iceberg.aws.s3.S3FileIO",
    "fileio.catalog.inline", "true"));

CatalogTransaction txn = catalog.createTransaction(IsolationLevel.SERIALIZABLE);
Table orders = txn.asCatalog().loadTable(TableIdentifier.of("sales", "orders"));
orders.newAppend().appendFile(file).commit();          // staged in the transaction
txn.asCatalog().dropTable(TableIdentifier.of("sales", "orders_tmp"), false);
txn.commitTransaction();                                // one record: both, or neither
```

The defaults are the settings to run with. [CONFIGURATION.md](docs/CONFIGURATION.md) lists every
property: the log, inline storage, compaction, conflicts, the logs on Azure and Kafka, and the
switches the paper's ablations turn. Two calls are maintenance for an operator to schedule:
`deleteOrphanPages()` deletes pages no state can name (left by a writer that crashed, or a delete
that failed), and `reinline(TableIdentifier)` brings a table that left inline storage back.

## The Iceberg fork

The catalog runs on a fork of Iceberg 1.12.0,
[github.com/cdouglas/iceberg](https://github.com/cdouglas/iceberg), branch `atomicio`, published as
`1.12.0-atomicio-SNAPSHOT`. It is three branches, each on the one before:

- `core-fixes`: fixes for the Iceberg bugs this project's fuzzers and reviews found, C2-C46, one
  upstreamable commit each ([ICEBERG_ISSUES.md](docs/ICEBERG_ISSUES.md); `TestIcebergCoreIssues`
  holds a canary for each).
- `core-perf`: performance fixes, and the catalog-transaction API with JDBC's and REST's
  implementations. The benchmark's baseline catalogs (JDBC, and Polaris through REST) run on it,
  so they share every fix of the client code.
- `atomicio`: atomic operations on the stores, and the hooks inline storage needs.

| Addition | What it provides |
|---|---|
| `SupportsAtomicOperations`, `AtomicOutputFile` (api) | A FileIO's conditional writes: `CAS` (replace the version a file read), `APPEND` (at the end it read), `CREATE` (only if absent); `supportsAppend(location)`, `readsRecordVersion()`; the exceptions that tell a lost race (`CASException`) from throttling, a refused request and a stale read |
| `S3FileIO` | If-Match and If-None-Match puts; appends in S3 Express directory buckets; reads pinned to a version |
| `GCSFileIO` | Puts conditioned on the generation, one request a write; reads pinned to a generation |
| `ADLSFileIO` | As Append Blobs (hierarchical accounts): an append is one conditional Append Block, a replace a staged blob renamed with If-Match. As Block Blobs (`adls.atomic.blob-type`, any account): a replace is one conditional Put Blob |
| `SupportsCatalogTransactions`, `CatalogTransaction`, `BaseCatalogTransaction` (core) | Multi-table transactions through Iceberg's API |
| `ManifestListSink`, `InlineSnapshot` (core) | A snapshot producer hands its manifest list to the catalog instead of writing `snap-*.avro`; a snapshot whose manifests the catalog holds |
| `CommitFootprint` (core) | What a snapshot producer's retry would check, on its `InlineSnapshot`, for the conflict encodings |
| `SerializableTable` (core) | A table without a metadata file ships to Spark's and Flink's workers with its metadata as JSON and its snapshots' manifests |

[SPEC_ML.md](docs/SPEC_ML.md) "Iceberg-Core Hooks" lists the smaller changes inline storage needs
in core, and [errata.md](docs/errata.md) S1 and S2 the integration debt.

## Building

The fork builds with JDK 17 or 21, and this project targets Java 17. Publish the fork to a local
Maven repository first:

```bash
git clone --branch atomicio https://github.com/cdouglas/iceberg.git
cd iceberg
./gradlew publishToMavenLocal -x test -x integrationTest
```

This also publishes the fork's `tests` jars, from which this project runs Iceberg's abstract
`CatalogTests`, `CatalogTransactionTests` and `ViewCatalogTests`, and its Spark and Flink runtimes,
which the engine tests use. Then, in this repository:

```bash
mvn test                                  # unit tests, Iceberg's suites in memory, property tests
mvn verify                                # also the runtime jar's, engines' and stores' suites
mvn install -DskipTests                   # install the modules (catalog-bench uses them)
mvn test -Dtest=TestProtoActions          # one class, in whichever module holds it
mvn -pl iceberg-fileio-catalog -am test   # one module, and what it depends on
```

The catalog module's tests depend on catalog-bench's `bench-core` (the contention driver's shared
classes), installed from the catalog-bench repository. Where several checkouts share a machine,
each can keep its own local repository in an untracked `.mvn/maven.config`:
`-Dmaven.repo.local=<its own>` takes its installs, and `-Dmaven.repo.local.tail=<fork>,<shared>`
(Maven 3.9) reads, without writing, a directory the fork was published to and the shared
repository, so that no checkout's install rewrites a jar another's build is reading.

`mvn verify` runs the engines' integration tests (left out by `-DskipEngineIT`; some run an S3
emulator in Docker) and the stores' suites, on emulators or, given credentials, on real cloud
([INTEGRATION_TESTING.md](docs/INTEGRATION_TESTING.md), [COMPAT.md](docs/COMPAT.md)).

## Repository layout

```
intentlog-core/                   the intention log: state machine and log SPIs, replay, committed
                                  set, commit loop (LogRuntime); JDK only
intentlog-memory/                 a shared log in memory, with fault hooks (InMemorySharedLog)
intentlog-fileio/                 the log in one object of a store (AtomicFileLog); the segmented
                                  log (SegmentedLog) and the stream log (StreamLog) over it
intentlog-azure/                  the segmented log's segments on Azure Append Blobs
intentlog-kafka/                  the stream log's records in Kafka
intentlog-testkit/                what log providers' tests share: the SharedLog contract and the
                                  commit-protocol fuzzer
iceberg-fileio-catalog/           the catalog: LogCatalog (over any log), FileIOCatalog (over one
                                  object), its state machine, codecs and catalog.proto
iceberg-fileio-catalog-runtime/   the jar an engine loads beside Iceberg's runtime
iceberg-fileio-spark-it/          Spark 4.2 on the runtime jar, held to Iceberg's JdbcCatalog;
                                  smoke/ runs it as an application on real cloud
iceberg-fileio-flink-it/          Flink 2.3 on the runtime jar, likewise; cloud/ on real cloud
iceberg-fileio-kafka-connect-it/  Kafka Connect's sink coordinator committing to the catalog
docs/                             the documents below
spec/tla/                         TLA+ models of the commit loop and the fuzzers' oracles
fuzz/                             long fuzz rounds and mutant calibration, in a container
bench/                            the contention driver's campaigns (run.sh; havoc/ for shards on
                                  another host; endive/ for the simulator's predictions)
lab/                              the campaigns' results, in labbook (DuckDB, MyST pages)
```

## Testing

- **Iceberg's suites.** `TestLocalCatalog`, `TestLocalCatalogTransaction` and
  `TestLocalViewCatalog` run Iceberg's `CatalogTests`, `CatalogTransactionTests` and
  `ViewCatalogTests` in every local mode: appending, replacing and compacting, each with pointer,
  inline-metadata and inline-list tables, on one object in an in-memory store that enforces the
  conditions of every write, on a shared log in memory, on the segmented log and on the stream log.
  The cloud suites run them on each store.
- **Fuzzers** ([jqwik](https://jqwik.net/) properties, in `mvn test`, longer in `fuzz/` rounds):
  `TestCatalogFaultProperties` runs concurrent writers, each in its own mode, through Iceberg's
  table and catalog APIs on storage that fails, throttles, lands writes and loses their replies,
  and requires each outcome to match a model; `TestCatalogRaceProperties` runs operations into
  each other's catalog writes and requires a serial run's result; `TestRebaseProperties` lands an
  operation after commits it did not see and requires what each conflict encoding admits to be
  what Iceberg's retry commits; `TestInlineDifferentialProperties` requires an inline table and a
  pointer table to commit and read alike; the `CommitProtocol` fuzzer drives the log runtime on each
  provider with faults, compactions, stale reads and copies of records. Each is calibrated against
  mutants of the code, each of which it must catch (`fuzz/mutants/`).
- **Format checks.** `CheckpointRoundTrip` checks every catalog file the suites write: against
  `catalog.proto`, its replay against its checkpoint, and its pages. `spec/` properties check the
  format's own rules, such as that a record rejected once is rejected on every later state.
- **Regressions.** Every bug the fuzzers and reviews found here has a test in
  `TestCatalogRegressions`; Iceberg's own are in `TestIcebergCoreIssues`.
- **Model checking.** [spec/tla/](spec/tla/README.md) models the commit loop on one object, on a
  shared log and on segments; each bug the fuzzers found in the protocol is a switch that must break
  a property.

## Benchmarks

`ReplayBench` (JMH) measures replay, reads and loads ([REPLAY_BENCH_RESULTS.md](docs/REPLAY_BENCH_RESULTS.md));
`IngestBench` replays a log real writers wrote, on one thread with no storage, at a production
rate; the contention driver runs N writers over an in-memory store with a provider's latencies, and
`bench/run.sh` runs its campaigns, which [lab/](lab/NOTES.md) compares with the predictions of
endive, a simulator of Iceberg's commits. The paper's cross-catalog benchmark, with JDBC and Polaris
as baselines, is the separate catalog-bench repository.

## Documentation

Start with [FORMAT.md](docs/FORMAT.md), a map of the format and what each part costs, and
[design.md](docs/design.md), the invariants and the conflict matrices.

| Document | What it covers |
|---|---|
| [CONFIGURATION.md](docs/CONFIGURATION.md) | Every property, its default and its effect |
| [LOG.md](docs/LOG.md) | The intention log: its SPIs and their obligations, the envelope, replay, the committed set, the commit loop, compaction, providers |
| [ATOMIC_FILE_LOG.md](docs/ATOMIC_FILE_LOG.md) | The catalog object: its layout, and how commits map onto a store's conditional writes |
| [TAIL_READS.md](docs/TAIL_READS.md) | Reading only what follows a replica, and compaction after a commit |
| [COMMITTED_PAGING.md](docs/COMMITTED_PAGING.md) | Paging the committed set out of the checkpoint |
| [SPEC.md](docs/SPEC.md) | The catalog's state machine: checkpoint, actions, conflict encodings, property changes |
| [SPEC_TM.md](docs/SPEC_TM.md), [SPEC_ML.md](docs/SPEC_ML.md) | Inline table metadata, and inline manifest lists |
| [SNAPSHOT_PAGING.md](docs/SNAPSHOT_PAGING.md) | Sealing old snapshots into pages |
| [CLIENT_MEMORY.md](docs/CLIENT_MEMORY.md) | What a client keeps in memory |
| [VIEWS.md](docs/VIEWS.md), [CATALOG_TRANSACTIONS.md](docs/CATALOG_TRANSACTIONS.md) | Views, and catalog transactions through Iceberg's API |
| [LOG_SEGMENTS.md](docs/LOG_SEGMENTS.md), [AZURE_LOG.md](docs/AZURE_LOG.md), [AZURE_LOG_FORMAT.md](docs/AZURE_LOG_FORMAT.md) | The segmented log, on Azure Append Blobs |
| [KAFKA_LOG.md](docs/KAFKA_LOG.md) | The stream log, on Kafka |
| [INLINE_MANIFESTS.md](docs/INLINE_MANIFESTS.md), [INLINE_DATA.md](docs/INLINE_DATA.md) | Manifests' content in the catalog (partly built, deferred), and small writes' data (designed, deferred) |
| [ENGINE_INTEGRATION.md](docs/ENGINE_INTEGRATION.md) | How Spark and Flink load and run the catalog, and the tests that hold them to it |
| [INTEGRATION_TESTING.md](docs/INTEGRATION_TESTING.md), [COMPAT.md](docs/COMPAT.md) | Running the store suites, and their results by store and mode |
| [manual/](docs/manual/README.md) | The format manual: a page for each record, message and checkpoint entity, with generated examples |
| [format-explorer/](docs/format-explorer/README.md) | A byte-level viewer of catalog files, in the browser |
| [errata.md](docs/errata.md) | Shortcuts, deferred work, test gaps and what is not yet measured |
| [ICEBERG_ISSUES.md](docs/ICEBERG_ISSUES.md), [iceberg-issues/](docs/iceberg-issues/README.md) | Bugs in Iceberg the fuzzers found, and their fixes on the fork |
| `docs/*_BENCH_RESULTS.md`, [sample/](docs/sample/README.md) | Measurements behind the codecs and encodings, and each inline mode's footprint |
