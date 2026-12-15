# Configuration

A `FileIOCatalog` is configured by its catalog properties, as any Iceberg catalog is: an engine
passes them through (Spark as `spark.sql.catalog.<name>.<key>`, Flink as the options of `CREATE
CATALOG`), and code passes them to `initialize`. This page lists every property the catalog
reads, its default, and what it changes. The properties are defined in `LogCatalogProperties`
(how the log commits, reads and judges conflicts), `LogCatalog` (inline storage) and
`FileIOCatalog` (the store); their javadoc is the source of this page.

Most settings are a writer's own: no record carries them, so writers that share a catalog may set
them differently, and the catalog stays correct whatever each sets. A few are named by the record a
writer sends, so writers may differ there too and replay judges each record by its own form
(`fileio.catalog.create.condition`, `fileio.catalog.property.merge`, the inline codec). The
settings under [Fixed when the catalog is created](#fixed-when-the-catalog-is-created) are set by
the catalog's first record: every reader judges by them, and a client that opens an existing
catalog uses the log's, whatever its own properties say.

A setting marked *for ablation* has a value that turns an optimization off, to measure what it
contributes; the default is the one to run with.

## Opening the catalog

| Property | Default | Effect |
|---|---|---|
| `catalog-impl` | | `org.apache.iceberg.io.FileIOCatalog`, for an engine that loads the catalog by name. It has a public no-arg constructor; `initialize` opens the catalog |
| `warehouse` | required | The catalog keeps its log's object at `<warehouse>/catalog` (its pages under `<warehouse>/catalog.committed/`), and a table without a location of its own under `<warehouse>/<namespace levels>/<table>` |
| `io-impl` | required | The FileIO of the catalog object and the tables' files. It must support atomic operations (the fork's `SupportsAtomicOperations`): `org.apache.iceberg.aws.s3.S3FileIO`, `org.apache.iceberg.gcp.gcs.GCSFileIO` or `org.apache.iceberg.azure.adlsv2.ADLSFileIO`. One without them is closed and refused. Its own properties (credentials, region, endpoints) go beside the catalog's, as for any Iceberg catalog |
| `fileio.catalog.log` | `atomic-file` | The log the catalog keeps. `atomic-file`: one object at `<warehouse>/catalog`, appended to where the store takes appends and replaced otherwise ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md)). `azure-append`: a segmented log, its catalog object there and its records in Azure Append Blobs ([LOG_SEGMENTS.md](LOG_SEGMENTS.md), [AZURE_LOG.md](AZURE_LOG.md)). `kafka`: a stream log, its catalog object there and its records in a Kafka topic ([KAFKA_LOG.md](KAFKA_LOG.md)). See [The log on Azure](#the-log-on-azure) and [The log on Kafka](#the-log-on-kafka) |

A catalog built in code, `new FileIOCatalog(name, location, io, properties)`, is given its object's
location and its FileIO, and closes neither; one loaded by name closes the FileIO it loaded.

The catalog refuses a namespace whose location would be the catalog object's or under it (at the
default location, the top-level namespace `catalog`), and a table without a location whose
default location would be: a store with directories (ADLS with a hierarchical namespace) cannot
hold a path as a file and a directory at once.

## Inline storage

By default the catalog keeps a pointer to each table's metadata file, as other Iceberg catalogs do.
Inline storage moves the table's metadata, and then its manifest lists, into the catalog's records
([SPEC_TM.md](SPEC_TM.md), [SPEC_ML.md](SPEC_ML.md)), so that a commit is one write to the catalog
object. Tables move in and out of inline storage as their updates fit; a catalog may hold both
kinds, and writers in different modes may share it.

| Property | Default | Effect |
|---|---|---|
| `fileio.catalog.inline` | `false` | Inline table metadata: a table's metadata in the catalog, no `metadata.json` |
| `fileio.catalog.inline.manifests` | `false` | Inline manifest lists too, no `snap-*.avro`. Requires `fileio.catalog.inline` |
| `fileio.catalog.inline.max.update.size` | `4190208` (4 MiB - 4 KiB) | The largest inline table update a writer sends, a delta or the full metadata, in bytes. A table whose update does not fit gets a metadata file and leaves inline storage until an update fits in full. On a log that bounds a record (the segmented log on Append Blobs: a block), a commit whose record is over the bound also sends its largest inline updates to metadata files until it fits ([SPEC_TM.md](SPEC_TM.md) "Size Budget") |
| `fileio.catalog.inline.tm.codec` | `structural` | How a writer encodes a table's full inline metadata: `structural` (binary, by column) or `gzip` (Iceberg's JSON, gzipped). Each record names its codec, so writers may differ |
| `fileio.catalog.inline.strict` | `false` | Refuse to load a table that has both inline manifest lists and list files, instead of logging a warning (a table between modes has both) |
| `fileio.catalog.inline.manifest.content` | `false` | Hold small manifests' content in the catalog too, instead of writing their files ([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md)). Requires inline manifest lists |
| `fileio.catalog.inline.manifest.content.max.bytes` | `65536` | The largest manifest a commit holds inline, in bytes of its body (provisional) |
| `fileio.catalog.inline.manifest.content.table.bytes` | `262144` | The most manifest content a table holds after a commit of this writer: a commit that would pass it first writes the table's oldest held manifests to their files (provisional) |
| `fileio.catalog.drop.materialize` | `true` | A drop that keeps an inline table's files (purge false) first writes the table to its metadata directory as a pointer table's is (a manifest list file per inline list, then a metadata file), so `registerTable` brings it back. A drop that loses its race deletes what it wrote. `false` drops the metadata with the record |
| `fileio.catalog.drop.force` | `false` | A drop that cannot write an inline table to its metadata directory (storage gone or read-only) drops it anyway and logs a warning; the table's files stay, with no metadata file to register, for a GC by listing |

## Commits and compaction

A commit is one record, appended to the log or, on a store or location that takes no appends,
written by replacing the catalog object with a checkpoint and the record. Past the limits below a
writer compacts: it replaces the object with a checkpoint of the state its commit landed in
([LOG.md](LOG.md) "Compaction", [TAIL_READS.md](TAIL_READS.md) "Compaction after the commit").

| Property | Default | Effect |
|---|---|---|
| `fileio.catalog.max.append.count` | `1000` | The records after the checkpoint at which a writer compacts (provisional, errata D14). A soft limit: writers that race may pass it. `0` replaces the object on every commit. Where the store takes no appends at the catalog's location (GCS; S3 general-purpose buckets, where `S3FileIO` appends only in directory buckets; an ADLS catalog object kept as a Block Blob) every commit replaces it, whatever this says. A store's cap on appends to one object (S3 Express about 10,000, Azure 50,000 blocks) makes the commit that meets it replace the object |
| `fileio.catalog.max.append.size` | `16777216` (16 MiB) | The bytes of records after the checkpoint past which a writer compacts: what a cold reader replays |
| `fileio.catalog.max.append.size.basis` | `tail` | What `max.append.size` bounds: `tail`, the records after the checkpoint; `object`, the whole object, so that a checkpoint past it compacts on every commit (for ablation) |
| `fileio.catalog.compact.after.commit` | `true` | Past the limits a commit still appends, and its writer compacts after it landed, at a point past the limits it draws so that writers seldom compact at once; a compaction that loses to appends is sent again with the records that beat it while it likely lands, else dropped, and the commit stands. `false` has the commit past the limits replace the object with a checkpoint and its record (for ablation) |
| `fileio.catalog.checkpoint.memoize` | `true` | A checkpoint writes each inline table unchanged since a decode or an earlier encode as the bytes it had. `false` encodes every table (for ablation) |
| `fileio.catalog.commit.refresh` | `auto` | What a commit's first attempt through Iceberg's snapshot producers stages on ([TAIL_READS.md](TAIL_READS.md) "A commit's first attempt"). `auto`: `never` on a log whose appends are blind (segmented, stream), `stale` on one object. `stale`: it refreshes only a table its operations read longer ago than the log's observed read latency. `never`: it stages on the table its operations hold, however old (a record is judged where it lands). `always`: every attempt refreshes, as Iceberg's (for ablation). A retry always refreshes |
| `fileio.catalog.throttle.retry.min-wait-ms` | `200` | The first wait before a write that storage throttled is retried; each later wait doubles, up to 5 s |
| `fileio.catalog.race.retry.basis` | `latency` | What bounds the random wait after a commit loses a race for the catalog object, or sends a write whose outcome is unknown, before it reads again. `latency`: 4 of the writer's observed write latency (a moving average), doubling with each loss up to 64 of it (about 88 ms and 1.4 s on S3 Express as modeled). `fixed`: `race.retry.min-wait-ms`, doubling up to 1 s (for ablation) |
| `fileio.catalog.race.retry.min-wait-ms` | `100` | With basis `fixed`, or `latency` before the writer has timed a write, the first bound of that wait. `0` resends at once under either basis |

A catalog operation that is not a table commit (a create, a drop, a rename, a namespace change)
makes up to 5 attempts, each staged on a fresh read and waiting as above after a conflict, before
it throws `ServiceUnavailableException`.

## Reads and loads

| Property | Default | Effect |
|---|---|---|
| `fileio.catalog.read.tail` | `true` | A catalog's loads, refreshes and commit-loop reads read only what follows the replica it holds, where the log still continues it ([TAIL_READS.md](TAIL_READS.md)). `false` reads the whole log each time, and the commit loop probes after a lost append race (for ablation) |
| `fileio.catalog.read.lookup` | `false` | Look the catalog object up (a HEAD) before each read of it. `false`: a read is one GET on a store whose reads report the version they read (S3, ADLS); GCS, whose reads do not, looks up first either way. `true`: a HEAD and a GET a read (for ablation) |
| `fileio.catalog.load.lazy` | `true` | A load of an inline table holds only its refs' snapshots and makes the rest, and each snapshot's manifest list, on first use ([SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md) "Loads"). `false` makes everything at the load (for ablation) |
| `fileio.catalog.decoded.budget` | an eighth of the max heap | The bytes (estimated) a catalog keeps of its inline tables' decoded forms: loads' metadata, snapshots and lists, pages its history reads read. Past it, it drops those of the tables it used least recently ([CLIENT_MEMORY.md](CLIENT_MEMORY.md); provisional). `0` keeps nothing past each use; negative, no bound |

## Conflicts and transactions

Replay judges each record where it lands: it applies only if its preconditions still hold there.
These settings choose the preconditions a writer's records carry ([SPEC.md](SPEC.md) "Conflict
Encodings", "Property Changes"; [design.md](design.md) "Operation × Operation Conflict Matrix").
The conflict encoding itself is fixed when the catalog is created (below).

| Property | Default | Effect |
|---|---|---|
| `fileio.catalog.create.condition` | `name` | What each name a writer binds (a table's create, `registerTable`, a create transaction, a rename's new name, a namespace's create, in catalog transactions too) requires of its namespace where the record lands. `name`: the namespace exists, has freed no name since the read, and the name is free, so creates of different names in one namespace do not conflict. `namespace`: the namespace is at the version read, so creates in it land one at a time (for ablation). Each record says which it sent |
| `fileio.catalog.property.merge` | `false` | How a change of a namespace's, a view's or an inline table's properties alone applies. `false`, versioned: only on the properties as the writer read them; any property change since rejects it and Iceberg's retry applies it on a fresh read. `true`, by key: on the entity as it is, the last writer winning on a key, as Iceberg's retry, JDBC and a REST server commit it. Each record says its form |
| `fileio.catalog.expiry.merge` | `true` | An expiry (snapshots removed, nothing else) may land on a table changed since its writer read it, under `concern-vector` and the encodings built on it, if no ref was reset, no snapshot removed and the table, its schemas and specs are unchanged since; it removes what it chose on its base. `false` pins an expiry to the version read (for ablation) |
| `fileio.catalog.txn.read.witness` | `true` | A serializable catalog transaction's record names the branches and tags it read of each table and the schema each scan used, and replay holds the transaction to those, so a change that leaves them alone (a property, an expiry, another branch) does not fail it. `false` holds each table it read to its version (for ablation) |

## Fixed when the catalog is created

The catalog's first record sets these, and the checkpoint keeps them; a reader that does not know
a value refuses the catalog.

| Property | Default | Effect |
|---|---|---|
| `fileio.catalog.conflict.encoding` | `partition-vector` | How replay decides whether a table update conflicts with what landed since its writer read the table. `lamport`: the table's version. `lamport-minus-properties`: an update that leaves properties alone applies on a table whose properties alone changed. `concern-vector`: by the table's concerns and refs. `blind-append`: also appends that validate nothing land on one branch concurrently. `partition-vector`: also commits that say what their retry checks (overwrites, row deltas, rewrites, deletes) land on a moved branch where those checks hold, by partition buckets. `manifest-window`: as `partition-vector`, judged by reading the manifests written since, which merges more but costs every reader's replay a walk of the window. Every one commits only what Iceberg's retry would ([SPEC.md](SPEC.md) "Conflict Encodings") |
| `fileio.catalog.conflict.ref.buckets` | `16` | Under every encoding but `lamport` and `lamport-minus-properties`, the buckets a ref's name hashes into: refs that share a bucket conflict where apart they would not. 1 to 4,096 |
| `fileio.catalog.conflict.partition.buckets` | `64` | Under `blind-append` and `partition-vector`, the buckets a partition hashes into, as above. 1 to 4,096 |
| `fileio.catalog.conflict.bucket.hash` | `murmur3_x86_32` | How refs and partitions are hashed into buckets: Iceberg's bucket hash (the table spec's Appendix B), the only one |
| `fileio.catalog.snapshot.block` | `256` | The sequence numbers in each block of a table's snapshot history that replay seals into a page once it is `snapshot.window` behind the table's last ([SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md) "Blocks"; provisional). `0` pages nothing |
| `fileio.catalog.snapshot.window` | `1024` | How far behind a table's last sequence number a block is sealed: the snapshots a stale commit may still build on or merge past (provisional) |

## The committed set

The log keeps the ids of the records it applied, so that a writer learns whether its commit landed
and no copy of a record applies twice ([LOG.md](LOG.md) "The committed set and GC",
[COMMITTED_PAGING.md](COMMITTED_PAGING.md)).

| Property | Default | Effect |
|---|---|---|
| `fileio.catalog.committed.retention.ms` | `1800000` (30 min) | How long the committed set keeps an id. A compaction's GC record drops ids older than this, and replay then rejects a record whose id is at or below the horizon. `Long.MAX_VALUE` keeps every id; a retention shorter than a commit takes leaves a slow writer unable to learn its outcome |
| `fileio.catalog.committed.admission.ms` | `300000` (5 min) | The admission window A: a compaction pages out only blocks of ids older than A, and replay admits no record at or below the floor that paging raises; a commit the floor passed is sent again under a new id (provisional, errata D16) |
| `fileio.catalog.committed.page.threshold` | `1048576` (1 MiB) | The page threshold T: a compaction pages out the oldest blocks while the ids kept in the checkpoint take more. `Long.MAX_VALUE` never pages |

## The log on Azure

With `fileio.catalog.log` = `azure-append` the catalog object is a Block Blob that each change
replaces with one conditional Put Blob, on any account (the catalog gives a FileIO it loads the
fork's `adls.atomic.blob-type` = `block-blob` unless its properties name one), and its records are
in Append Blob segments ([AZURE_LOG.md](AZURE_LOG.md) "Configuration"). Credentials are the ADLS
FileIO's: an account key (`adls.auth.shared-key.account.name`, `adls.auth.shared-key.account.key`)
or a SAS (`adls.sas-token.<account>`).

| Property | Default | Effect |
|---|---|---|
| `fileio.catalog.log.location` | beside the catalog object | Where a log this catalog creates keeps its segments, a Blob URL. The catalog object records it, so a client opening the log needs only credentials, and one given another location is warned that it is ignored. By default the segments are at the catalog object's Blob URL with `.segments` appended, and nothing is recorded; a catalog object off Azure needs it ([LOG_SEGMENTS.md](LOG_SEGMENTS.md) D13) |
| `fileio.catalog.log.segment.records` | the store's: `5000` on Append Blobs | K, the record limit each Install sets for its segment, at most the store's block limit (50,000). Reads of an Append Blob slow as it fills under appends (provisional) |
| `fileio.catalog.log.copies` | `false` | An append near its segment's limit also sends a copy to the next segment ([LOG_SEGMENTS.md](LOG_SEGMENTS.md) D11) |
| `fileio.catalog.log.retire.ttl.ms` | `60000` | How long a retired segment stays before it is deleted |
| `fileio.catalog.log.checkpoint.share` | `1.0` | The log compacts once the records after its checkpoint reach this share of the checkpoint's bytes, within `checkpoint.min.bytes` and `max.append.size`, or `checkpoint.records` records |
| `fileio.catalog.log.checkpoint.min.bytes` | `1048576` | The records' bytes below which the log never compacts by size |
| `fileio.catalog.log.checkpoint.records` | `10000` | The records after the checkpoint at which the log compacts whatever their bytes; it takes `max.append.count`'s place on this log (provisional) |

## The log on Kafka

With `fileio.catalog.log` = `kafka` the catalog object holds the checkpoint and names the topic;
writers produce records to the topic blind ([KAFKA_LOG.md](KAFKA_LOG.md) "Configuration"). Every
property under `fileio.catalog.log.kafka.` but the log's own is a Kafka client setting, passed to
its producer, consumers and admin client: `bootstrap.servers` (required), authentication, and
`client.rack` (the creator's zone: a topic it creates puts a broker of that zone first). Brokers
must not create topics automatically.

| Property | Default | Effect |
|---|---|---|
| `fileio.catalog.log.kafka.topic.prefix` | `batavia-` | The prefix of the topic a log this catalog creates is named under (the rest is the log's id) |
| `fileio.catalog.log.kafka.topic` | | A topic, never written to, to create the log in instead of one named after it |
| `fileio.catalog.log.kafka.topic.replication.factor` | `3` | The replication factor of a topic this catalog creates |
| `fileio.catalog.log.kafka.topic.min.insync.replicas` | `2` | `min.insync.replicas` of a topic this catalog creates |
| `fileio.catalog.log.kafka.topic.max.message.bytes` | `4194304` (4 MiB) | `max.message.bytes` of a topic this catalog creates, and the largest record its producer sends; a topic that takes less bounds its records lower |
| `fileio.catalog.log.kafka.trim.lag.ms` | none: no trim | How far the topic's trim lags behind the newest checkpoint; unset, the log deletes no records ([KAFKA_LOG.md](KAFKA_LOG.md) K7) |

## Operations

| Property | Default | Effect |
|---|---|---|
| `fileio.catalog.replay.skip` | none | Record ids (UUIDs, comma-separated) that replay rejects unread, as `log: skipped by the operator`. A record this build cannot replay fails every read of the log, naming its id, rather than being guessed at; an operator who knows no engine can apply it names it here. Every engine that reads the log must skip the same records |

Two calls on the catalog are maintenance for an operator to schedule, as a table's orphan-file
removal and expiry are: `deleteOrphanPages()`, which deletes the pages of the catalog's page store
that are garbage under one read of the log, one listing (run it daily, say, and after a writer
crashed; [SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md) "Page GC"), and `reinline(TableIdentifier)`,
which brings a pointer table back into inline storage without a data commit
([SNAPSHOT_PAGING.md](SNAPSHOT_PAGING.md) "Re-inlining").

## Properties the catalog sets

A table's FileIO, as `Table.io()` returns it, carries properties under `fileio.catalog.table-io.`
that the catalog sets. `fileio.catalog.table-io.delegate-impl` names the store's FileIO, so that a
copy loaded by name (as Flink loads one for a metadata table's split) wraps the same store; where a
table holds manifests' content, the others name the catalog a copy reads that content through.
They are not for users to set.

## Test and check switches

These are JVM system properties, not catalog properties. The builds set them in their tests
(surefire's `systemPropertyVariables`); none changes a byte a writer writes.

| System property | Builds' setting | Effect |
|---|---|---|
| `intentlog.replay.check` | `true` | Each fold of records onto a replica is checked against a replay of the whole view; a failure throws `ReplayCheckError` |
| `intentlog.fileio.tail.check` | `true` | Each tail read of one object is checked against a whole read of the version it found |
| `intentlog.committed.block.ids` | `16`; `4` in the catalog module | The ids a committed-set block holds before it splits (2^16 in a log), so that tests' catalogs split, merge and page blocks |
| `fileio.catalog.replay.check` | `true` in the catalog module | Each native replay of a delta is checked against Iceberg's builder, and each inline encode must round-trip exactly |
| `fileio.catalog.test.map.buckets`, `fileio.catalog.test.map.bucket.target` | `4`, `2` | A catalog's maps start with this many buckets and double past this many entries a bucket (256 and 32 otherwise), so tests' maps grow |
| `fileio.catalog.test.decoded.budget` | `0` | `fileio.catalog.decoded.budget` where a catalog's properties set none |
| `fileio.catalog.test.commit.refresh` | `never` | `fileio.catalog.commit.refresh` where a catalog's properties set none |
| `fileio.catalog.test.snapshot.block`, `fileio.catalog.test.snapshot.window` | unset | Page every `LocalCatalogMode` catalog at this block and window |
| `fileio.catalog.test.manifest.content` | unset | `true` runs the suites with inline manifest content |
| `fileio.catalog.test.azure.block-blobs` | unset | `false` keeps the `AZLOG*` modes' catalog object on a store with appends |
