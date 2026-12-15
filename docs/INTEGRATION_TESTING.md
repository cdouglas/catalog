# Integration testing

The store suites in the catalog module's `aws/`, `gcp/` and `azure/`
test packages run Iceberg's `CatalogTests` and `CatalogTransactionTests`
on each cloud store, as JUnit integration tests through Maven Failsafe
(`mvn verify`). By default each provider falls back to a local
Testcontainers emulator (versitygw / fake-gcs-server / Azurite); set the
provider's env vars to run against the real service instead. Their
results by store and mode are in [COMPAT.md](COMPAT.md). This page also
says how to run the other integration tests: the runtime jar's and the
engines' ([ENGINE_INTEGRATION.md](ENGINE_INTEGRATION.md) "Tests"), the
Kafka log's on a broker in Docker, and the Azure log's on a real account.

## Modes

| Command | What runs |
|---|---|
| `mvn test` | Unit tests, the in-memory catalog suites, the property tests, and the Kafka Connect coordinator test (`iceberg-fileio-kafka-connect-it`, on Kafka's mock clients). No Docker required. |
| `mvn verify` | Unit + integration. Each provider's store suites use real cloud if its credentials are set; otherwise they fall back to an emulator in Docker. Also: the Kafka log's tests on one broker in Docker (`KafkaLogCatalogIT`, `KafkaRecordStreamsIT`, `StreamLogOnKafkaIT`; each skips without Docker); the runtime jar's checks (`iceberg-fileio-catalog-runtime`, no Docker); and Spark's and Flink's integration tests (`iceberg-fileio-spark-it`, `iceberg-fileio-flink-it`), each in two passes: in the test JVM over in-memory stores (about three minutes each), then with the engine's workers in processes of their own over an S3 emulator in Docker (four to five minutes more each). The runtime jar's checks and the engines read the fork's Spark and Flink runtimes from the local Maven repository. `-DskipEngineIT` leaves the engines' modules out of the build; `-DskipClusterIT` (Spark) and `-DskipProcessIT` (Flink) leave out their passes in Docker. |
| `mvn verify -Preal-cloud` | As `mvn verify`, but the store suites run on **real cloud only**: a provider whose env vars are missing fails its suites at once, with no emulator fallback, and a test that would skip for an emulator's gap fails instead. |
| `iceberg-fileio-spark-it/smoke/run.sh <out> [stores]` | Spark as an application on real cloud ([ENGINE_INTEGRATION.md](ENGINE_INTEGRATION.md) "Spark on real cloud"): `spark-submit` of the runtime jar on S3 Express, S3 Standard, GCS and ADLS, every scenario held to a `JdbcCatalog`. Needs a Spark 4.2 distribution (`SPARK_HOME`), the fork's publish (`FORK_REPO`) and, for GCS, Google's Hadoop connector (`GCS_CONNECTOR`); see the script's header. |
| `iceberg-fileio-flink-it/cloud/run.sh <out> [stores]` | Flink's scenarios on a cluster of processes with the FileIOCatalogs' files on S3 Express, S3 Standard, GCS or ADLS ([ENGINE_INTEGRATION.md](ENGINE_INTEGRATION.md) "Flink on real cloud"); see the script's header. |
| `mvn -pl iceberg-fileio-catalog test -Dtest='AzureLogCatalogIT*'` | The local catalog suites on the segmented log with its segments on a real account's Append Blobs ("The Azure log on a real account" below). Run explicitly. |
| `mvn -pl intentlog-azure test -Dtest=AzureAppendBlobStoreIT` | The Append Blob store's contract on a real account. Run explicitly. |

Both cloud scripts read each store's credentials from the directory
`CLOUD` names (default `~/work/.cloud`) and run on the buckets and the
account written in them; edit those for another deployment.

The `-Preal-cloud` profile is the right target for CI matrix jobs that
validate against live storage.

## Environment variables

The store suites' constants live in
[`IntegTestEnv`](../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/IntegTestEnv.java).

### AWS (S3)

| Var | Required for real-S3 | Example | Notes |
|---|---|---|---|
| `AWS_ACCESS_KEY_ID` | yes | `AKIA…` | Standard AWS SDK env var. Presence is the gate for real-S3 mode. |
| `AWS_SECRET_ACCESS_KEY` | yes | `…` | Standard AWS SDK. |
| `AWS_SESSION_TOKEN` | optional | `…` | Standard AWS SDK; needed for SSO/STS. |
| `AWS_REGION` | recommended | `us-west-2` | Standard AWS SDK. |
| `AWS_TEST_BUCKET` | yes | `my-test-bucket--usw2-az3--x-s3` | Bucket the tests use. Must already exist. An S3 Express directory bucket runs every S3 suite. A standard bucket takes no `writeOffsetBytes` appends (`S3FileIO.supportsAppend(location)` is false there), so the catalog commits by replace whatever a suite's mode sets: the APPEND-mode suites test appends only on a directory bucket. |

### GCP (GCS)

| Var | Required for real-GCS | Example | Notes |
|---|---|---|---|
| `GOOGLE_APPLICATION_CREDENTIALS` | yes | `/path/to/svc-account.json` | Standard GCP SDK env var. Path to a service account key JSON; a file that exists there is the gate for real-GCS mode. |
| `GCS_TEST_BUCKET` | yes | `my-test-bucket` | Bucket the tests use. Must already exist. A zonal (Rapid Storage) bucket exercises `GCSFileIO`'s zonal write paths; run the suites on one of each kind. |

### Azure (ADLS)

We authenticate with SAS tokens because they outperform the default
credential chain on this workload by a meaningful margin. Microsoft's
`az` CLI uses these same env-var names.

| Var | Required for real-ADLS | Example | Notes |
|---|---|---|---|
| `AZURE_STORAGE_ACCOUNT` | yes | `mystorageacct` | Storage account name. Presence is the gate for real-ADLS mode. |
| `AZURE_STORAGE_SAS_TOKEN` | yes | `?sv=2024-…&sig=…` | SAS token (include the leading `?`). |
| `AZURE_TEST_CONTAINER` | yes | `my-container` | Filesystem / container name (must already exist). |

The account decides how the one-object suites commit. On an account with
a hierarchical namespace the fork's `ADLSFileIO` keeps the catalog object
as an Append Blob: an APPEND is one conditional Append Block, and a
replace stages a temp Append Blob and renames it onto the object. On an
account without one it keeps a Block Blob that each commit replaces with
one conditional Put Blob, so the catalog commits by replace whatever a
suite's mode sets, as on an S3 general-purpose bucket (the fork's
`adls.atomic.blob-type`, default `auto`). The segmented log's suites
(`ADLS*Segmented*`: `fileio.catalog.log` `azure-append`, the catalog
object a Block Blob, its segments Append Blobs) run on either kind.

### The Azure log on a real account

`AzureLogCatalogIT` (catalog module) and `AzureAppendBlobStoreIT`
(intentlog-azure) run only when `AZURE_LOG_IT_CONTAINER_URL` is set; no
profile runs them. `AzureLogCatalogIT` keeps its catalog objects and
tables in memory and its log's segments on the account, so it needs no
ADLS FileIO; the `ADLS*Segmented*` suites above put the whole catalog on
the account.

| Var | Example | Notes |
|---|---|---|
| `AZURE_LOG_IT_CONTAINER_URL` | `https://mystorageacct.blob.core.windows.net/my-container` | A container's URL on the primary (Blob) endpoint. Presence is the gate. |
| `AZURE_STORAGE_KEY` | `…` | The account key. Either this or `AZURE_STORAGE_SAS`; the key when both are set. |
| `AZURE_STORAGE_SAS` | `sv=2024-…&sig=…` | A signature for the container's objects. `AzureAppendBlobStoreIT` needs one that can list; for `AzureLogCatalogIT`, one that cannot leaves the cleanup to the names the catalog objects recorded. |

`TestAzureAppendBlobStore` (intentlog-azure, in `mvn test`) runs the
same store contract on Azurite when `AZURITE_BLOB_ENDPOINT` names
Azurite's Blob endpoint, and skips otherwise.

## Quickstart

Publish the Iceberg fork to the local Maven repository first (see the
[README](../README.md#building)). Then:

```bash
# Unit tests only
mvn test

# Default integration: real cloud where creds exist, emulator otherwise
mvn verify

# Real cloud only — fails fast if creds missing
export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=… AWS_REGION=us-west-2 AWS_TEST_BUCKET=…
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json GCS_TEST_BUCKET=…
export AZURE_STORAGE_ACCOUNT=… AZURE_STORAGE_SAS_TOKEN='?sv=…' AZURE_TEST_CONTAINER=…
mvn verify -Preal-cloud
```

## Mixed creds

Each provider's `@BeforeAll` decides its mode independently. With only
AWS credentials set under default `mvn verify`, S3 hits real S3, GCS uses
fake-gcs-server, and ADLS uses Azurite, where every test of the ADLS
catalog suites skips: each test's `@BeforeEach` calls `assumeRealCloud`,
since Azurite has no Data Lake rename (see [`errata.md`](errata.md) §T3).
Only `AzuriteEmulatorCanaries` runs. On versitygw the S3 APPEND-mode
suites skip the same way (no `writeOffsetBytes`), and the CAS suites run.

Under `mvn verify -Preal-cloud` the same configuration fails — the
profile requires every provider's env vars.

To run one provider, or one bucket kind, select its classes with
`-Dit.test`; under `-Preal-cloud` only the selected providers need
their env vars:

```bash
mvn verify -Preal-cloud -pl iceberg-fileio-catalog -am -Dtest=NONE \
  -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false \
  -Dit.test='GCS*'    # or 'TestS3*', 'TestS3*CAS*', 'ADLS*', 'ADLS*Segmented*'
```

`ADLS*` includes the segmented log's suites. Each provider's suites take
15 to 30 minutes against real cloud, so run them in parallel, from
separate checkouts (`git worktree add`), each with its provider's env
vars. Every run writes under a fresh prefix of the bucket or container.
The GCS suites delete what a passing test wrote; the S3 and ADLS suites
leave it, so give test buckets a lifecycle rule.

## Provisioning

Out of scope for this repo. Use whatever you prefer: existing buckets,
your cloud provider's console, or Terraform. The suites need:

- **S3**: an S3 Express One Zone directory bucket (APPEND and CAS), and
  optionally a standard bucket (CAS only).
- **GCS**: a standard bucket, and optionally a zonal (Rapid Storage)
  bucket. GCS limits mutations of one object to about one a second, so
  a catalog commits a few times a second at most; the catalog retries
  the throttled writes.
- **ADLS**: a storage account with a hierarchical namespace (APPEND, and
  CAS by rename), and optionally one without (CAS by Put Blob), each with
  an account SAS token for its blob and dfs services with read, write,
  delete, list, add and create permissions on container and object
  resource types (`srt=co`; listings need the container).
