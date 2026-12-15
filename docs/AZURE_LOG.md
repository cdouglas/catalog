# The Azure log

The catalog's log on Azure (`fileio.catalog.log` `azure-append`) is the segmented log of
[LOG_SEGMENTS.md](LOG_SEGMENTS.md): a catalog object, which holds the checkpoint and installs
segments, and segments that are Azure Append Blobs, appended blind. The format and protocol are
specified in [AZURE_LOG_FORMAT.md](AZURE_LOG_FORMAT.md).

Writers append their records to an Append Blob **without a position condition** (blind
appends). The service picks where each record lands and says so in its reply. So no writer ever
loses a race to append. A commit is rejected only when replay finds that its intention no longer
holds where its record landed: the case the conflict encodings exist for ([SPEC.md](SPEC.md)
"Conflict Encodings").

To the runtime the log is a `SharedLog` ([LOG.md](LOG.md)) of blind appends and separate
checkpoints, so everything it needs is the runtime's already: the commit loop's branch for logs
without conditional appends, `compact()` for logs whose checkpoints are stored apart, and the
rules for unconditional appends (LOG.md "Unconditional appends"). This document is what is
particular to Azure: why blind appends, why a segment's end is in the segment, how the log's
requests map onto Azure's, when it compacts, and what was measured.

## Why: the measurement

Several writers can share one appendable object without conditioning each append on the length
they last saw only if the store picks each append's offset and nothing replaces the object under
them. The one-object log ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md)) needs the
condition, because a CAS compaction replaces the object, and so does S3 Express, whose append
must name the object's current size (`x-amz-write-offset-bytes`; any other value fails with
`InvalidWriteOffset`). An Azure Append Blob does not. Append Block's position condition
(`x-ms-blob-condition-appendpos`) is optional, and its reply names the offset where the block
landed (`x-ms-blob-append-offset`).

`AzureAppendSpike` (catalog-bench's `spikes` module, docs/AZURE_APPENDS.md; written in rmow-bench,
whose VM it ran on) measured both kinds of append on 2026-11-10:
- **Setup:** one D8as_v6 VM in westus, beside an account with a hierarchical namespace;
  4 KiB blocks; a new blob for each level; each level 2 s of warm-up and then 20 s measured.
- **Retries and connections:** the SDK's retries were off and every writer had its own
  connection.
- **The check:** after each level the blob was read back. Every acknowledged block had to be
  intact (CRC32C), appear once, and sit at the offset its reply named.
- **Where:** the run `azure-appends-20261110T192545Z` (catalog-bench's lab, runs source
  `spike`), built at rmow-bench ee7f046.

| Writers | Blind appends landed/s | Conditional appends landed/s | Conditional appends that lost |
|---:|---:|---:|---:|
| 1 | 94 | 96 | 0% |
| 2 | 192 | 100 | 38% |
| 4 | 341 | 101 | 65% |
| 8 | 640 | 98 | 81% |
| 16 | 1,178 | 98 | 90% |
| 32 | 2,043 | 99 | 95% |
| 64 | 3,113 | 95 | 97% |

The 64-writer blind level filled its blob: it reached the 50,000-block limit 14.1 s into
its 20 s window. Its rate here is over the 14.1 s it ran; the run's own `levels.jsonl` says
2,199, dividing by the full 20 s. The table is computed from the run's requests in
catalog-bench's lab (`append_requests`).

What the run showed:
- **Conditional appends** land at about one writer's rate (a 10 ms median append), however
  many writers there are. A lost race costs a lost append (8–11 ms median) and a HEAD
  (7 ms), not the 2 s of catalog-bench's `azure` profile.
- **Blind appends** scale with the writers up to 64, with no throttling, no errors and no
  lost appends. Their median latency rose from 10 ms to 16 ms, and their p99 reached 99 ms
  at 64 writers. The client's CPU share stayed at or below 7.4%, so the VM was not the
  limit.
- **The check passed at every level.**
- **One blob is not enough:** at 64 writers a blob fills in about 16 s, which is the case
  for moving to a new segment.

The limits of that run, which the spikes in [Open questions](#open-questions) address:
- one run of 20-second levels, the last cut short by its full blob;
- every writer on one VM;
- 4 KiB blocks only;
- one account, which has a hierarchical namespace;
- no reads while appends landed;
- no moving from one blob to the next. Closing a blob was probed separately (next section).

### Closing a segment: Seal and leases don't work

A log of several blobs must be able to end one: no append may land in its records after
the end. `AzureSealProbe` (catalog-bench's `spikes` module) tried
three ways on 2026-11-10. It ran from the laptop against the same account, and against Azurite
3.37.0 (catalog-bench's `results/spike/azure-seal-20261110T224335Z`, `azure-lease-20261110T224617Z`,
`azure-fill-20261110T224935Z` and `azure-fill-paced-20261110T225107Z`):

| Fence | Azurite 3.37.0 | The account (hierarchical namespace) |
|---|---|---|
| Append Blob Seal | works as documented: appends after it fail with `409 BlobIsSealed` | doesn't exist. Seal fails with `400 InvalidQueryParameterValue` (`comp=seal`) at service versions 2019-12-12, 2021-12-02 and 2025-05-05, and appends after it land |
| An infinite lease, whose id no appender sends | appends without the id fail with `412 LeaseIdMissing` | appends without the id land (201), on an empty blob too. Overwrite and Delete without the id do fail with `412 LeaseIdMissing`: Append Block alone ignores the lease |
| Filling the blob to its size limit | holds | holds. Each writer appends with `x-ms-blob-condition-maxsize` set below the blob's limit, and a pad that reaches the limit closes the blob |

The fill fence ran 12 times on the account, on a 256 KiB blob with 1 KiB blocks:
- **Six runs with 16 writers.** The pad lost its position race 3–4 times in the runs where
  it started at half full, and then landed once the writers had filled the blob. In every
  run, each writer's next append failed with `412 MaxBlobSizeConditionNotMet`.
- **Six runs with 2 writers, paced so the pad could win early.** In three of them the pad
  landed at 134, 142 and 194 KiB while both writers were still appending. The writers kept
  sending for a second after each pad, 37–45 appends a run, and none landed.
- **Every run** ended at exactly the limit, holding the acknowledged blocks and then the pad.

The size condition is checked by Append Block itself, as the position condition is, so a log
could close a blob by filling it: writers append with the size condition, and a pad fills the
blob to its limit. The segmented log needs no fence at all. A segment ends in its own order,
at its Kth record or at its first seal frame (LOG_SEGMENTS.md D1), so a record that lands after
the end is void for every reader alike, and appends carry no condition. Append Block's reply
says the blob's committed block count (`x-ms-blob-committed-block-count`), the frame's index, so
a writer whose record landed past the limit knows it with no read.

## The design

[LOG_SEGMENTS.md](LOG_SEGMENTS.md) is the design. In brief:
- **The catalog object** is the catalog's FileIO's object at `<warehouse>/catalog`, in format 4
  ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md)): the checkpoint, the position it covers, where the
  segments are (unless at the default), the Installs of the segments from its own on (each
  setting its segment's record limit K), and the retired segments. It is a Block Blob, on any
  account: a catalog on this log gives the fork's ADLS FileIO `adls.atomic.blob-type`
  `block-blob` unless its properties name a type, and each change, a checkpoint or an Install,
  is one Put Blob of the whole object conditioned on the version read (an Install writes the
  bytes an append would have left: "The catalog object's blob type").
- **The segments** are Append Blobs under the prefix the catalog object records (LOG_SEGMENTS.md
  D13): the `fileio.catalog.log.location` its creator was given, or by default, for a catalog
  object on Azure, beside it: `https://<account>.blob.<suffix>/<container>/<path>.segments` for
  the object `abfss://<container>@<account>.dfs.<suffix>/<path>`, which the object then doesn't
  record. So every client finds them, whatever it is configured with, and needs only the
  account's credentials. Each log's are under its id: `<prefix>/<log id>/seg-<ordinal>-<nonce>`
  (D12), so catalogs whose creators were given one location keep their logs apart. A segment
  ends at its Kth record or its first seal frame. Its records count only once every earlier
  segment has ended.
- **Appends** go to the first segment a writer knows open; near its end a writer installs the
  next ahead. A read through an append seals any earlier segment that hasn't ended, and an
  append past its segment's end is void, a lost race (D4).
- **Compaction** writes the checkpoint by replacing the catalog object, retiring the segments
  before its own. A retired segment is deleted by name once its TTL has passed, and its entry
  dropped only then; the sweep also lists its log's segments for unnamed blobs no Install can
  name any more (empty ones: a credential that can't list leaks only those), and never another
  log's.
- **A record** is one block, so the log bounds a record (its `maxRecordBytes`: the smaller of a
  block and a 49,999th of a blob less a seal frame, less a frame's 17 bytes: 4,194,370 B, at any
  K, since a record may land in a segment whose installer set any K up to the blob's 50,000
  blocks (LOG_SEGMENTS.md, SG8; 4,194,287 B on a service version before 2022-11-02, whose blocks
  are 4 MiB)), and
  cannot write a larger one in a replace as the one-object log does. A commit whose record is
  over the bound sends its inline table updates to metadata files, largest first, until it fits
  (SPEC_TM.md "Size Budget"); one that still does not fit fails (`RecordTooLargeException`).

A read is two requests (the catalog object, then the segment), a refresh one. A compaction
after a commit is its GC record's append, the checkpoint's replace of the catalog object and the
sweep's listing, with no read of the catalog object where its writer holds the current one
(LOG_SEGMENTS.md "Compaction, retirement and the sweep").

## The store's requests

`AppendBlobSegments` (intentlog-azure) is the log's `SegmentStore` on an `AppendBlobStore`:

| Segment store | Azure request |
|---|---|
| create a segment | Put Blob (Append Blob), `If-None-Match: *` |
| append a frame | Append Block with no condition; the reply's `x-ms-blob-append-offset` and `x-ms-blob-committed-block-count` |
| read from an offset | Get Blob with `Range: bytes=<from−1>-`, the first byte dropped (a read from the end is then a `206`, not a `416` and a Get Blob Properties; Azurite answers `206` either way) |
| delete | Delete Blob |
| list (the sweep, for unnamed blobs) | List Blobs under `<prefix>/<log id>/seg-` |
| limits | 50,000 blocks a blob; blocks of 4 MiB before service version 2022-11-02, 100 MiB since; a blob of 50,000 × 4 MiB |

The catalog object's requests are its FileIO's (on Azure, the fork's ADLS FileIO: one
conditional Put Blob of a Block Blob for each change, `If-Match` the version read, or
`If-None-Match: *` to create the log; with `adls.atomic.blob-type` `append-blob`, conditional
appends and CAS by rename, on a hierarchical account only: "The catalog object's blob type"),
and its pages are under `<warehouse>/catalog.committed/`, each put by one conditional
Put Blob of a Block Blob (a CREATE). A segment
is named by its Blob URL (`BlobUrlSegments`), and its requests go to the container that URL
names, through a store opened for it on first use, signed by the key or signature the
catalog's properties give for its account.

## The catalog object's blob type

Each checkpoint replaces the catalog object whole, and on this log so does each Install, so the
object is kept as the blob type whose conditional replace an account does in one request. The
fork's ADLS FileIO keeps an atomic object as one of two, by `adls.atomic.blob-type`:

- `block-blob`: a replace is one Put Blob of a Block Blob, conditioned on the version its writer
  read (`If-Match`) or on the object's absence (`If-None-Match: *`), carrying its MD5. Nothing
  appends: `supportsAppend(location)` is false, `maxAppendBytes` 0, and an APPEND fails in
  `prepare`, unsent. A Put Blob refused with 409 `InvalidBlobType` on its only attempt (onto an
  Append Blob) is a `StorageRefusedException`.
- `append-blob`: an append is one conditional Append Block, and a replace stages a temporary
  Append Blob and renames it onto the object with `If-Match`. The rename is atomic only on an
  account with a hierarchical namespace, and is billed as an iterative write, about a hundred
  writes.
- `auto`, the FileIO's default: `block-blob` where the account has no hierarchical namespace,
  else `append-blob`, asked once an account (Get Account Information's `x-ms-is-hns-enabled`
  header; the SDK's container-level `StorageAccountInfo` reports false whatever the header says).

A catalog on this log that loads its FileIO gives it `block-blob` unless its properties name a
type (`FileIOCatalog.ioProperties`), so its catalog object is a Block Blob on any account; a
catalog given its FileIO keeps the FileIO's setting. The one-object log keeps `auto`, so on a
hierarchical account its commits append. Where the store takes no append, `AtomicFileLog.append`
(an Install) is a Put Blob, conditioned on the tail's version, of that version's bytes and the new
frame with the same incarnation: the object the append would have left, byte for byte, so tail
reads continue across it ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md) "Operations"). The runtime
never appends there (`capabilities()` says no append); only the segmented log's Installs do.

| Object | Blob type | Operation | Request |
|---|---|---|---|
| catalog object | Block Blob | create; checkpoint (`putCheckpoint`) | Put Blob, `If-None-Match: *`; Put Blob, `If-Match` |
| | | Install of a segment | Put Blob, `If-Match`: the object's bytes and the Install's frame |
| | | read, tail read | Get Blob (whole, or from N - 20) |
| segment | Append Blob | create, append, read, sweep | as above |
| page | Block Blob | put | Put Blob, `If-None-Match: *` |

The log's bytes and format are the same whichever the blob type. An object keeps the type it was
created with, so the writers of one catalog object must agree on it, as the segmented log's do by
the catalog's default. A checkpoint as one Put Blob costs about 130 times less than the staged
rename; an Install uploads the whole object where an Append Block would send about 80 bytes,
which is the cost errata D58 (Install uploads whole object) tracks, with prices and latencies.

**What the accounts do** (the fork's `AzureBlockBlobProbe`, 2026-12-10, on a flat-namespace
Standard account and, alike, on the hierarchical Standard and Premium accounts):

- Iceberg's `ADLSFileIO` works on a flat account at `abfss://` and `wasbs://` locations: Data
  Lake creates (create, append, flush), existence, length, reads and ranged reads, `listPrefix`,
  `deleteFile`, `deleteFiles`, `deletePrefix`, a CREATE (Put Blob), an APPEND to an Append Blob
  (probe `adlsFileIO`). The Data Lake endpoint answers on a flat account.
- The staged rename does not: it fails with 404 `RenameDestinationParentPathNotFound` where the
  target's parent is no directory (a warehouse prefix never is on a flat namespace), and with 409
  `InvalidSourceOrDestinationResourceType` onto a parent that Create Directory made
  (`renameOnto`).
- Put Blob is an atomic CAS: a stale `If-Match` fails 412, `If-None-Match: *` on a blob 409
  `BlobAlreadyExists`; six rounds of eight racing 8 MiB replaces landed one each, and four
  readers polling meanwhile (about 2,800 reads an account) read only whole versions
  (`putBlobCas`). A GET streaming 32 MiB while a Put Blob replaced the blob ended with the version
  it began on (`streamedReadAcrossReplace`); `ADLSInputStream`'s reads of more than one block ask
  for that version and fail as stale, and the log reads again, as across a rename.
- Neither blob type replaces the other: Put Blob onto an Append Blob fails 409 `InvalidBlobType`,
  with `If-Match` or without, as do Append Block and an Append Blob's creation onto a Block Blob
  (`typeChange`).

**Which logs run on a flat account.** This log, as above. The stream log (`kafka`), whose catalog
object only a checkpoint replaces. The one-object log in CAS-only mode, as on GCS and S3
general-purpose buckets: sound, but each commit replaces the whole object (checkpoint and record,
a fresh incarnation, so readers read it whole) and the writers' conditional writes take turns, so
it is not for contended catalogs.

**Soundness.** A Put Blob that the SDK sent again after an attempt that landed fails its
`If-Match` and reads as a lost race; a conflict proves nothing (LOG.md "Failures"), and an
Install's or a checkpoint's writer reads again and finds its own write (its segment's name; I11's
same checkpoint).

**Tests.** The fork's `AdlsFileIOAtomicTest` (block-blob cases besides the contract) on the flat
account (`auto`), and on Standard and Premium in `block-blob` and `auto` (`append-blob` there);
`TestADLSOutputFileCreate` (a stub of the service) for the Put Blob CAS's requests and errors.
fileio's `TestAtomicFileLog` and `TestSegmentedLog` for appends by replace; the `AZLOG` modes of
`TestLocalCatalog`, `TestLocalCatalogTransaction` and `TestLocalViewCatalog` on a store without
appends (`-Dfileio.catalog.test.azure.block-blobs=false` appends); the fuzzers
(`TestSegmentedCommitProtocol`, `TestCatalogFaultProperties`, `TestCatalogRaceProperties`) draw a
catalog object with appends or without, one per catalog; the calibration set `segments`'
append-by-replace mutants (`replacedrops`, `replacereorders`, `replaceincarnation`,
`reincarnate`, `replacelive`); `TestLoadableByName` for the default. On real accounts,
`ADLS*Segmented*` (`CatalogTests` and `CatalogTransactionTests` on this log, catalogs loaded by
name, the catalog object through `ADLSFileIO` and checked a Block Blob, its segments Append
Blobs).

## Failures

Azure's responses, mapped onto the SPI's signals (LOG.md "Failures"):

| Response | From | Signal |
|---|---|---|
| 201 | Append Block | a receipt; a block count past K is a void append, sent on to the next segment |
| 409 `BlockCountExceedsLimit` | Append Block | nothing landed: the segment has ended; send to the next |
| 404 `BlobNotFound` | Append Block | nothing landed: the catalog object held was stale. Read it and send again (within `append`) |
| 503 `ServerBusy`, 500 `OperationTimedOut`, 500 `InternalError`, 429, 408 | any write | `LogThrottledException`: backpressure, or a request that did not arrive whole in time; it may have landed, and sending it again is safe |
| another 4xx (403, 400, 413) | any write | `LogRefusedException`: the service refused it and nothing landed; sending it again would not change that, so the commit fails at once (`REFUSED`, the catalog's `CommitRefusedException`, which Iceberg does not retry; `TestSegmentedLog#aWriteTheStoreRefusesIsARefusal`) |
| a timeout, a reset connection, any other exception | a write | unknown outcome (the exception itself) |
| a reset connection, a premature close (a transfer that broke off) | a read | the store keeps the bytes the Get Blob brought and reads on from there with a Get Blob of the live segment, whose bytes up to its length never change; after 3 breaks in a row that brought nothing, or 16 in all, the log could not be read (`TestAzureAppendBlobStore#aReadThatBreaksOffReadsOnFromItsBytes`, `#aReadThatBringsNothingGivesUp`; Azure resets long reads under appends: "Measurements") |
| any other failure | a read | the log could not be read |

**The Azure SDK's own retries are off**: `RequestRetryOptions` with `maxTries` 1, for every
request (`AzureAppendBlobStore.create`; a client given to its constructor must be built the same
way, which it cannot check). An SDK that sends a timed-out Append Block again can land the
record twice and report only the second copy. The runtime would never know about the first,
which is the bug `SegmentedLog.tla`'s `sdkretry` switch puts back. The SDK's resumption of a
broken download is off too: it asks for the ETag the read began with, which every append to the
segment changes, so under appends it fails where the store's own reading on succeeds.

## When to compact

Nothing about the store bounds the records after the checkpoint here: segments move on at
their limit, and a checkpoint never races an append. What the threshold trades is a cold
reader's cost (the checkpoint and every record after it) against the checkpoints' cost (each
encodes the whole catalog). A record count does that badly across modes: pointer records are
about a KB and inline ML's tens of KB, and the checkpoint grows with the catalog. So this log
compacts by a share of its checkpoint (`CompactionPolicy.share`, `TestCompactionPolicy`):

- **When the records reach a share of the checkpoint.** Once the bytes of the records since
  the checkpoint reach `fileio.catalog.log.checkpoint.share` of the checkpoint's, but not before
  `checkpoint.min.bytes` of them; and at `fileio.catalog.max.append.size` or
  `checkpoint.records` records whatever the checkpoint's size. A cold read then costs at most
  (1 + share) checkpoints (or a checkpoint and the floor), and a checkpoint's bytes per byte of
  records are at most 1 / share: at the default share of 1, two checkpoints and a byte.
- **Counted from the last GC record.** A writer that reads only what follows its own tail
  never sees another writer's checkpoint, so counting from the checkpoint it last read would
  make every writer compact at every threshold. But every compaction begins with a GC record,
  which every writer replays, so replay also counts the records and bytes since the last GC
  record (`Replica.recordsSinceGc`, `bytesSinceGc`), and the policy counts those.
- **By the newest checkpoint's size.** Nor does such a writer read the checkpoint that followed
  the GC record, which in a growing catalog is larger than the one it read. Once the records
  since the GC record make the log due by the size it knows, it asks the log the newest
  checkpoint's size (`SharedLog.newestCheckpointBytes`: a HEAD of the catalog object, the
  checkpoint and a few bytes for each entry naming a segment), once per GC record, and compacts by
  that; a writer that compacted knows the size of the checkpoint it put. A catalog that shrank
  leaves a writer compacting by the larger size it knows, later than the share, within
  `max.append.size`.
- **At a point each writer draws.** Past the threshold, a writer compacts once the log's
  progress reaches a point it drew in [1, 2) times the threshold (`LogRuntime`'s
  `compactApart`, as the one-object log's compaction after the commit draws), and after a
  compaction that did not land, twice as far on for each in a row. The first writer to reach
  its point compacts, and the rest replay its GC record before they reach theirs.

Counting from the checkpoint each writer last read, a scratch run in catalog-bench (2026-11-10:
pointer mode, 50 tables, 16 writers, 25 commits a second on the `azure-2026-11` profile, a
checkpoint every 200 records) had all 16 writers compact at each of the four thresholds it
crossed with blind appends, and 3 or 4 with conditional ones, whose writers land one at a time.
LOG.md "Compaction" measures how often writers compact at their drawn points.

## Configuration

A catalog keeps this log with `fileio.catalog.log` = `azure-append`.
[CONFIGURATION.md](CONFIGURATION.md) "The log on Azure" lists its settings and their defaults;
what they mean here:

- **Credentials.** A segment's requests are signed with the credentials the catalog's
  properties give for its account, as the ADLS FileIO names them: an account key
  (`adls.auth.shared-key.account.name` and `.key`), or else a shared access signature
  (`adls.sas-token.<account>`, or keyed by the account's `.dfs.core.windows.net` or `.blob.`
  host). A catalog on this log needs one or the other, and a container of an account it has
  neither for fails the request, naming the account. A signature that cannot list leaks only
  unnamed blobs (LOG_SEGMENTS.md "Compaction, retirement and the sweep").
- **The catalog object's blob type.** A catalog on this log that loads its FileIO (`io-impl`)
  gives the fork's ADLS FileIO `adls.atomic.blob-type` `block-blob` unless its properties name
  one: a Block Blob that each change replaces with one conditional Put Blob, on any account.
  `append-blob` keeps an Append Blob that Installs append to and a staged rename replaces, on a
  hierarchical account only. A catalog given its FileIO keeps the FileIO's setting. The writers
  of one catalog must agree: neither blob type replaces the other ("The catalog object's blob
  type").
- **Where the segments are.** `fileio.catalog.log.location`, a Blob URL
  `https://<account>.blob.core.windows.net/<container>/<path>`, is where a log this catalog
  creates keeps them; each log's are under `<path>/<log id>/`, so catalogs may share one. The
  catalog object records it (LOG_SEGMENTS.md D13), so a client opening a log needs none, and one
  given another is warned that it is ignored. Without it, a catalog object
  `abfs[s]://<container>@<account>.dfs.<suffix>/<path>` (or `wasb[s]://`, `.blob.`) keeps its
  segments at `https://<account>.blob.<suffix>/<container>/<path>.segments`, which the object
  doesn't record; a catalog object elsewhere has no default, and a client creating its log
  needs the property.
- **K** (`fileio.catalog.log.segment.records`): 5,000 records on Append Blobs by default, at
  most the blob's 50,000 blocks, since Azure's reads of an Append Blob slow as it gains blocks
  under appends ("Measurements"; provisional, errata D43 (segment limit not derived)). The
  largest record is the same at any K ("The design").
- **Copies** (`fileio.catalog.log.copies`): an append of an intention near its segment's end
  also sends a copy to the next (LOG_SEGMENTS.md D11). Off by default.
- **Retirement** (`fileio.catalog.log.retire.ttl.ms`): how long a retired segment stays, for
  readers holding an older catalog object, before a checkpoint or the sweep deletes it.
- **Compaction** (`fileio.catalog.log.checkpoint.share`, `.min.bytes` and `.records`, with
  `fileio.catalog.max.append.size`): "When to compact". `checkpoint.records` takes
  `fileio.catalog.max.append.count`'s place on this log.

## Modules

- **intentlog-core:** the `SegmentStore` SPI, segment frames, positions (`org.intentlog.segments`).
- **intentlog-fileio:** `SegmentedLog`, over `AtomicFileLog.segmented` for the catalog object.
- **intentlog-azure:** `AppendBlobSegments`, `BlobUrlSegments` (segments named by their Blob
  URLs, in the containers those name), `AzureAppendBlobStore` (the Azure SDK, its retries off),
  and `InMemoryAppendBlobStore` (the account's semantics in memory, with fault hooks).
- **iceberg-fileio-catalog:** `AzureLogs` opens the log from the catalog's properties, and
  derives the default prefix (`AzureLogs.defaultPrefix`); `FileIOCatalog.ioProperties` gives a
  FileIO it loads the Block Blob type.

## Testing

- **The model** `spec/tla/SegmentedLog.tla` (configurations `sg-*`; spec/tla/README.md "The
  segmented log").
- **The contract** (`TestSegmentedLogContract`), the regressions (`TestSegmentedLog`), and the
  commit-protocol fuzzer (`TestSegmentedCommitProtocol`), which draws the segments' store: in
  memory, or Append Blobs in memory through `AppendBlobSegments`, whose replies say the block
  count or don't; calibrated by `fuzz/mutants/segments.sh`. A fuzz round's `azure` job runs it.
- **The catalog's suites** in the `AZLOG` modes of `TestLocalCatalog`,
  `TestLocalCatalogTransaction` and `TestLocalViewCatalog`, every checkpoint checked against a
  replay of the log's history (`SegmentedLogHistory`), the catalog object on a store without
  appends (a Block Blob's; `-Dfileio.catalog.test.azure.block-blobs=false`, one with); and
  `TestCatalogFaultProperties` and `TestCatalogRaceProperties`, which draw this log, and its
  catalog object's store with appends or without, as does `TestSegmentedCommitProtocol`.
- **Clients configured alike or not** (`TestAzureLogs`): catalogs given another location, or
  none, share the log its creator made; a catalog object on Azure keeps its segments at the
  default and records nothing; a client without credentials for the recorded account fails,
  naming it.
- **One store contract** (`AppendBlobStoreContract`): what the log relies on of an Append Blob
  store (creates once, appends where they land and with their block index, the size, position and
  block-size conditions refused with nothing landed, reads from any offset, block blobs by ETag,
  listings without directories), run on `InMemoryAppendBlobStore` (`TestInMemoryAppendBlobStore`,
  also the block-count limit, lowered), on Azurite (`TestAzureAppendBlobStore`, with
  `AZURITE_BLOB_ENDPOINT`) and on a real account (`AzureAppendBlobStoreIT`, an account key), so
  the store every fuzzer runs on answers as the service does.
- **A real account:** `AzureAppendBlobStoreIT` (the store's requests); `AzureLogCatalogIT`
  (the catalog suites with their segments on the account, its catalog objects in memory, so each
  records its prefix; run explicitly with `AZURE_LOG_IT_CONTAINER_URL` and `AZURE_STORAGE_KEY` or
  `AZURE_STORAGE_SAS`); and `ADLS*Segmented*` (Iceberg's `CatalogTests` and
  `CatalogTransactionTests` on catalogs loaded by name on this log, the catalog object through the
  fork's ADLS FileIO, checked a Block Blob beside its segments' Append Blobs, at the default
  prefix: `mvn verify` with the ADLS suites' `AZURE_STORAGE_ACCOUNT`, `AZURE_TEST_CONTAINER` and
  `AZURE_STORAGE_SAS_TOKEN`, `-Dit.test='ADLS*Segmented*'`; on a flat-namespace account or a
  hierarchical one).

## Measurements

**Reads slow as a segment fills under appends** (catalog-bench `w1segk`, 2026-12-05, Azure
Standard, West US, an F32as_v6 driver in the region). w1's ten tables at 300 and 1,000 commits a
second offered: with segments of the blob's 50,000 blocks, each commit's three GETs of the log
took ~100 ms at a run's start and ~480 ms (64 writers) or ~750 ms (128) at its end, the same
requests and bytes throughout; with segments of 5,000 records they stayed at ~95 and ~140 ms,
and the log took 300 commits a second where it took 189 (300 offered), and 531 where it took 175
(1,000 offered; the driver CPU-bound then). Without appends in flight a tail read barely slows:
~101 ms at 0 blocks and ~113 ms at 40,000 from outside the region (`lab run`
azure-tailread-blocks). Hence K's default of 5,000 (`AppendBlobSegments.defaultLimit`),
provisional until a sweep of K derives it (errata D43 (segment limit not derived)).

Reads of a segment, on a real account (westus, Standard, 2026-12-04; `AppendBlobReadsUnderAppends`
in intentlog-azure's tests, from an F16as_v6 in the region):

- Azure resets a long Get Blob of an Append Blob that writers are appending to. With no replace
  anywhere, whole reads of one blob broke off with `Connection reset by peer` in 10 of 15 reads at
  32 writers (about 2,300 appends a second) and 11 of 14 at 64 (about 3,200), none at 8 writers
  (about 700), and none of the same blob's reads once the appends stopped. With the store reading
  on from a break, every read succeeded (10 of 10, 6 of 6). Without it, catalog-bench's u2 reader
  failed 24 and 70 of 270 whole loads at 32 writers and above, on Standard and Premium.
- A read of an Append Blob costs by its blocks, not its bytes: the same 3.8 MB read in about
  0.4 s as 4 blocks or as a block blob, and in about 11 s as 20,000 blocks (from outside the
  region); in the region, about 12,000 blocks a second (43,511 blocks of 191 B in 3.5 s). A
  whole segment of K records therefore costs about K / 12,000 s to read, and a cold load reads
  every record since the checkpoint: the checkpoint's frequency bounds it, as it bounds a cold
  load of one object on S3 Express, whose reads pay for each append since the last replace.

What blind appends buy apart from what segments with checkpoints apart buy would take appends
at the tail on segments, the segmented log's conditional ablation, which is not built
(LOG_SEGMENTS.md "Later").

## Open questions

Each is a spike's to answer, as `AzureAppendSpike` modes run by catalog-bench's
`bin/azure-spike.sh`, on a VM of the rmow-bench deploy:

| | Question | How to answer it |
|---|---|---|
| Q2 | While appends land, does a ranged GET return only whole blocks, with its length and block count consistent with its body? | readers parsing frames during the spike's blind levels |
| Q3 | How long do appends stall when a segment ends at 32–64 writers? | the spike with a small K, from the VM |
| Q4 | Where does a blob's rate stop growing? Blind appends had not stopped at 64 writers (3,113 landed/s, the client's CPU share 7.4%) | the spike at 128 and 256 writers, from two VMs, moving on to new segments so that no level fills its blob |
| Q5 | Do the rates hold at 64 KiB and across repeated runs, and on an account without a hierarchical namespace? | `--bytes 4096,65536 --reps 3`; a second account |

## Later

- **Several records in one block** (group commit): fewer blocks, so rarer new segments, at the
  cost of latency. Each record keeps its own frame and id, so replay doesn't change.
- **The FileIO's other credentials** for the segments (a connection string, the default
  credential), beside an account key or a SAS: the store takes a `TokenCredential` already.
- **Other stores** (LOG_SEGMENTS.md "Later").

## Related work

AirDB ("Eliminating Servers in State Machine Replication", arXiv 2611.01363, Nov 2026) also
keeps a command log in Azure Append Blob segments, created if absent and listed in a meta
segment, and its writers validate after appending. Cite it as concurrent work. What this log
adds:
- segments installed by conditional writes to the catalog object, and ended in their own order,
  so that no read sees a record a later read doesn't (D1, SG3);
- positions that every read checks;
- the runtime's exactly-once commit with its proofs;
- conflict rules carried in the records, which judge each record where it lands.
