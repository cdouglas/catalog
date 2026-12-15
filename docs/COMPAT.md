---
last-verified: 2026-10-31 — fileio-catalog 87ff156 on fork atomicio 0f44056ccf (contract tests at 8bbeeeed83, docs on top of it). Every one-object suite below on real cloud, five stores: 3,072 tests, 0 failures, 280 skipped. All runs wrote the default structural codec and the conflict encoding manifest-window (see "How to update this doc").
---

# Cloud-store compatibility matrix

The results of `FileIOCatalog`'s cloud store suites (Iceberg's
`CatalogTests` and `CatalogTransactionTests`, run as
[INTEGRATION_TESTING.md](INTEGRATION_TESTING.md) describes) on real
cloud, across the **cloud-store × commit-mode × inline-mode** grid, and
what they do not cover ("Not covered").

- **Commit mode** — how the catalog (`LogRuntime` over `AtomicFileLog`)
  commits the catalog object:
  - `CAS` — every commit is a compare-and-swap replace. Requested via
    `fileio.catalog.max.append.count=0`. Supported by every
    `SupportsAtomicOperations` FileIO.
  - `append` — appends to the catalog object using offset-validated
    atomic writes, and compacts it with a replace once the records after
    its checkpoint pass `max.append.count` or `max.append.size`
    ([CONFIGURATION.md](CONFIGURATION.md)). Only where the FileIO takes
    appends at the object's location (`supportsAppend(location)`): an S3
    Express directory bucket, and an ADLS account with a hierarchical
    namespace, where `ADLSFileIO` keeps the object an Append Blob.
    Elsewhere every commit replaces the object, whatever
    `max.append.count` says. The append suites set it to 10,000, the CAS
    suites to 0.
- **Inline mode** — how table metadata is stored:
  - `file` — catalog stores `metadata-location` pointers; `metadata.json`
    blobs live next to data (the original Iceberg layout).
  - `TM` — `fileio.catalog.inline=true`. Table metadata is embedded in the
    catalog file; no `metadata.json` is written.
  - `TM+ML` — `fileio.catalog.inline=true` plus
    `fileio.catalog.inline.manifests=true`. Manifest lists are also
    embedded; only data files and per-snapshot manifests round-trip through
    storage.
- **Inline-TM codec** — how full inline `TableMetadata` bytes are encoded.
  Selected via `fileio.catalog.inline.tm.codec` (default `structural`).
  Decode is always driven by the per-record codec discriminator on the wire,
  so the matrix run for one codec verifies that records *written* with that
  codec round-trip correctly. See
  [TM_ENCODING_BENCH_RESULTS.md](TM_ENCODING_BENCH_RESULTS.md).
  - `gzip` — Iceberg-style `Codec.GZIP` JSON. Portable / diagnostic
    fallback.
  - `structural` — purpose-built columnar layout. 40% smaller at the corpus
    median, 4–7× faster on lazy-decode workloads. Default.
  Cells in the matrix below are reported as `gzip / structural`. The cloud
  runs never selected `gzip`, so its column was not separately exercised on
  cloud storage. Locally, `TestInlineManifestEndToEnd`'s codec axis,
  `TestCatalogFaultProperties` and `TestInlineDifferentialProperties`
  write both codecs.
- **Conflict encoding** — how replay decides whether a table update
  conflicts with what landed since its writer read the table
  (`fileio.catalog.conflict.encoding`; SPEC.md "Conflict Encodings"). An
  encoding changes replay's judgment, not the requests a commit makes of
  the store; the suites run the catalog's default. The recorded run used
  `manifest-window`; the default is now `partition-vector`, which has not
  run on cloud ("Not covered"). Every encoding runs locally (their
  contracts, `TestRebaseProperties`, `TestConflictMatrix`, and the
  fuzzers, which draw the encoding).

Cell legend:

| Code  | Meaning                                                      |
|-------|--------------------------------------------------------------|
| `OK`  | green — full `CatalogTests` + `CatalogTransactionTests` pass |
| `NR`  | not run: the suite exists, but has not run on this store or with this codec |
| `WIP` | partial — known failures tracked in `errata.md`              |
| `BAD` | broken                                                       |
| `--`  | no suite for this cell yet                                   |
| `NA`  | unsupported by the store                                     |

## Matrix

The catalog on one object (`fileio.catalog.log` `atomic-file`, the
default):

| Store | CAS · file | CAS · TM  | CAS · TM+ML | append · file | append · TM | append · TM+ML |
|-------|------------|-----------|-------------|---------------|-------------|----------------|
| GCS, standard bucket | OK | NR / OK | NR / OK | NA | NA | NA |
| GCS, zonal bucket    | OK | NR / OK | NR / OK | NA | NA | NA |
| S3, general-purpose bucket | OK | NR / OK | NR / OK | NA | NA | NA |
| S3 Express One Zone  | OK | NR / OK | NR / OK | OK | NR / OK | NR / OK |
| ADLS Gen2 (hierarchical namespace) | OK | NR / OK | NR / OK | OK | NR / OK | NR / OK |
| ADLS, flat namespace | NR | NR | NR | NA | NA | NA |

The run of 2026-10-31, by store (fileio-catalog 87ff156 on fork atomicio
0f44056ccf; conflict encoding `manifest-window`, codec `structural`):

| Store | Suites | Tests | Failed | Skipped |
|---|---|---|---|---|
| GCS, standard bucket | `GCS*` | 438 | 0 | 40 |
| GCS, zonal bucket | `GCS*` | 438 | 0 | 40 |
| S3, general-purpose bucket | `TestS3*CAS*` | 438 | 0 | 40 |
| S3 Express One Zone | `TestS3*` | 876 | 0 | 80 |
| ADLS Gen2 (hierarchical namespace) | `ADLS*` | 882 | 0 | 80 |

In that run each `CatalogTests` class skipped 12 tests of features the
suites don't declare (`supportsEmptyNamespace`, `supportsVariant`,
`supportsServerSideRetry`); an inline one skipped 2 more, which needed a
`metadata.json` (`testLoadTableWithMissingMetadataFile`, and
`testRegisterTable`). The `CatalogTransactionTests` classes skipped none.
The suites have since gained cases that have not run on these stores:
an inline class runs `testRegisterTable`, registering the metadata file
that a drop keeping the table's files writes
([manual/records/DropTable.md](manual/records/DropTable.md)); the inline
classes that compact within a test (CAS, and every inline class on GCS)
run `testPageSweep`; and the inline transaction classes run
`ViewPropertyTransactionCase`.

The segmented log (`fileio.catalog.log` `azure-append`: the catalog
object a Block Blob that each change replaces with one conditional Put
Blob, its segments Append Blobs; [AZURE_LOG.md](AZURE_LOG.md)) has suites
of its own on ADLS, `ADLSCatalogTestSegmented`,
`ADLSCatalogTestSegmentedInlineML`,
`ADLSFileIOCatalogTransactionTestsSegmented` and
`ADLSFileIOCatalogTransactionTestsSegmentedInlineML`: catalogs loaded by
name (`io-impl`), pointer and inline-ML. Their run of 2026-12-10
(fileio-catalog 9cd2d63, the fork with `adls.atomic.blob-type`):

| Account | Suites | Tests | Failed | Skipped |
|---|---|---|---|---|
| ADLS, flat namespace | `ADLS*Segmented*` | 510 | 0 | 31 |
| ADLS Gen2 (hierarchical namespace), Standard | `ADLS*Segmented*` | 510 | 0 | 31 |

The fork's `SupportsAtomicOperations` contract tests (the fork's README,
"Testing on real cloud storage") passed on all five stores on
2026-10-31, at atomicio 8bbeeeed83 (its contract classes: 91 tests, 0
failures, 24 skipped; the GCS Rapid canaries and the ADLS
vended-credentials test pass too), and on S3 Express, S3 Standard, ADLS
and GCS on 2026-11-15, with reads of one version in one request
(TAIL_READS.md); GCS Rapid did not run then. The ADLS contract with the
catalog object kept as a Block Blob (`adls.atomic.blob-type`) passed on
2026-12-10: on the flat account (`auto` and `block-blob`) and on Standard
and Premium accounts with `block-blob`, 27 pass and 16 skip (APPEND); on
Standard and Premium with `auto` (Append Blobs), 38 pass and 5 skip.

## Not covered

- **The catalog since 87ff156.** No later run of the one-object suites
  on cloud is recorded here: none under the default conflict encoding
  `partition-vector`, nor with the suites' later cases above.
- **ADLS without a hierarchical namespace, on one object.** The suites
  exist and the catalog object would be a Block Blob replaced by each
  commit (as the segmented log's is), but they have not run on a flat
  account.
- **The log on Kafka** (`fileio.catalog.log` `kafka`). It runs locally
  on a broker in Docker (`KafkaLogCatalogIT`, `StreamLogOnKafkaIT`,
  `KafkaRecordStreamsIT`), with its catalog object in memory; no suite
  runs it with its catalog object on a cloud store.
- **The segmented log with its catalog object off Azure.** Its segments
  are always Azure Append Blobs; on cloud the `ADLS*Segmented*` suites
  keep the catalog object on the same account, and `AzureLogCatalogIT`
  runs the local suites with the segments on a real account and the
  catalog object in memory.
- **The `gzip` codec** (see "Inline-TM codec").
- **Inline manifest content** (`fileio.catalog.inline.manifest.content`).
  The cloud suites run the catalog's defaults, with it off; it runs
  locally and in the engines' integration tests
  ([ENGINE_INTEGRATION.md](ENGINE_INTEGRATION.md) "Tests").

## Notes

### GCS

- **Append is unsupported.** `GCSOutputFile.prepare` rejects
  `Strategy.APPEND` with a `Preconditions` check; the only honest
  implementation would already be a CAS replace. `GCSFileIO.supportsAppend()`
  returns false, and `AtomicFileLog` reports no append, so the catalog
  commits by CAS whatever `max.append.count` says.
- **Zonal buckets** take a different write path: each CAS is one XML API
  PUT, and regular writes (manifests, data files) an appendable upload.
  The same suites run on them with `GCS_TEST_BUCKET` set to a zonal
  bucket.
- **CAS · file** — `GCSCatalogTest`, `GCSFileIOCatalogTransactionTests`.
- **CAS · TM** — `GCSCatalogTestInlineTM`,
  `GCSFileIOCatalogTransactionTestsInlineTM`.
- **CAS · TM+ML** — `GCSCatalogTestInlineML`,
  `GCSFileIOCatalogTransactionTestsInlineML`.

### S3

- **append · file** — `TestS3Catalog`,
  `TestS3FileIOCatalogTransaction`. Runs against an S3 Express One Zone
  bucket, where `S3FileIO` appends with `WriteOffsetBytes`. On a
  general-purpose bucket `S3FileIO` takes no appends
  (`supportsAppend(location)` is false), so the append suites would
  commit by replace there, as the CAS suites do; the matrix runs only the
  CAS suites on it.
- **CAS · file** — `TestS3CatalogCAS`,
  `TestS3FileIOCatalogTransactionCAS`.
- **CAS · TM** — `TestS3CatalogCASInlineTM`,
  `TestS3FileIOCatalogTransactionCASInlineTM`.
- **CAS · TM+ML** — `TestS3CatalogCASInlineML`,
  `TestS3FileIOCatalogTransactionCASInlineML`.
- **append · TM** — `TestS3CatalogInlineTM`,
  `TestS3FileIOCatalogTransactionInlineTM`.
- **append · TM+ML** — `TestS3CatalogInlineML`,
  `TestS3FileIOCatalogTransactionInlineML`.

### ADLS

- **append · file** — `ADLSCatalogTest`,
  `ADLSFileIOCatalogTransactionTests`. On an account with a hierarchical
  namespace `ADLSFileIO` keeps the catalog object an Append Blob:
  `Strategy.APPEND` is one conditional `AppendBlock`, and CAS stages a
  temp Append Blob and renames it onto the object. On a flat account it
  keeps a Block Blob that one conditional Put Blob replaces, so these
  suites commit by replace there.
- **CAS · file** — `ADLSCatalogTestCAS`,
  `ADLSFileIOCatalogTransactionTestsCAS`. One-line subclasses that flip
  `maxAppendCount()` to 0, mirroring the S3 CAS suites.
- **CAS · TM** — `ADLSCatalogTestCASInlineTM`,
  `ADLSFileIOCatalogTransactionTestsCASInlineTM`.
- **append · TM** — `ADLSCatalogTestInlineTM`,
  `ADLSFileIOCatalogTransactionTestsInlineTM`.
- **CAS · TM+ML** — `ADLSCatalogTestCASInlineML`,
  `ADLSFileIOCatalogTransactionTestsCASInlineML`.
- **append · TM+ML** — `ADLSCatalogTestInlineML`,
  `ADLSFileIOCatalogTransactionTestsInlineML`.
- **Segmented log** — `ADLSCatalogTestSegmented`,
  `ADLSFileIOCatalogTransactionTestsSegmented` (pointer tables),
  `ADLSCatalogTestSegmentedInlineML`,
  `ADLSFileIOCatalogTransactionTestsSegmentedInlineML` (inline ML). Each
  also checks that the catalog object is a Block Blob and its segments
  Append Blobs.

## How to update this doc

After running a meaningful slice of the cloud matrix, with the fork
published to the local Maven repository (see the
[README](../README.md#building)) and the env vars of
[INTEGRATION_TESTING.md](INTEGRATION_TESTING.md) set:

```bash
# The -Preal-cloud profile fails fast if any provider's env vars are missing.
mvn verify -Preal-cloud -pl iceberg-fileio-catalog -am > target/compat.log 2>&1
```

or one provider or bucket at a time with `-Dit.test`, as
INTEGRATION_TESTING.md describes.

A `-Dfileio.catalog.inline.tm.codec=<codec>` flag on this command has
no effect: `FileIOCatalog` reads the codec only from its catalog
properties, and the cloud test bases do not pass the system property
through, so every cloud run writes the default `structural` codec. A
`gzip` column needs the bases to set `fileio.catalog.inline.tm.codec`
in their catalog properties.

Update the cell codes, replace the run's table and setup with the new
run's, and bump `last-verified` in the frontmatter to match the date of
the run. Keep notes terse — link to `errata.md` for details rather than
duplicating them here.
